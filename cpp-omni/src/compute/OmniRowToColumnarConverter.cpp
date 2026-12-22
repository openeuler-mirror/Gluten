/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0.
 */

#include "OmniRowToColumnarConverter.h"

#include <nlohmann/json.hpp>

#include "type/decimal128.h"
#include "util/omni_exception.h"
#include "vector/string_view.h"
#include "vector/vector_helper.h"

namespace gluten {
using omniruntime::type::DataTypeId;
using omniruntime::type::Decimal128;
using omniruntime::type::int128_t;
using omniruntime::type::OMNI_BOOLEAN;
using omniruntime::type::OMNI_BYTE;
using omniruntime::type::OMNI_DECIMAL128;
using omniruntime::type::OMNI_DECIMAL64;
using omniruntime::type::OMNI_DOUBLE;
using omniruntime::type::OMNI_FLOAT;
using omniruntime::type::OMNI_INT;
using omniruntime::type::OMNI_LONG;
using omniruntime::type::OMNI_SHORT;
using omniruntime::type::OMNI_STRING_VIEW;
using omniruntime::type::OMNI_VARCHAR;
using omniruntime::vec::BaseVector;
using omniruntime::vec::LargeStringContainer;
using omniruntime::vec::StringView;
using omniruntime::vec::Vector;

namespace {
DataTypeId ParseStringOmniType(const nlohmann::json &field)
{
    if (!field.contains("omniType")) {
        return OMNI_STRING_VIEW;
    }

    const auto omniType = field["omniType"].get<std::string>();
    if (omniType == "string_view" || omniType == "OMNI_STRING_VIEW") {
        return OMNI_STRING_VIEW;
    }
    if (omniType == "varchar" || omniType == "OMNI_VARCHAR") {
        return OMNI_VARCHAR;
    }

    throw omniruntime::exception::OmniException("UNSUPPORTED_ERROR",
        "Unsupported Omni string type for native row-to-columnar: " + omniType);
}

DataTypeId SparkTypeToOmniType(const nlohmann::json &typeNode)
{
    if (!typeNode.is_string()) {
        throw omniruntime::exception::OmniException("UNSUPPORTED_ERROR",
            "Omni native row-to-columnar currently supports only flat primitive Spark types");
    }

    const auto typeName = typeNode.get<std::string>();
    if (typeName == "boolean") {
        return OMNI_BOOLEAN;
    }
    if (typeName == "byte") {
        return OMNI_BYTE;
    }
    if (typeName == "short") {
        return OMNI_SHORT;
    }
    if (typeName == "integer" || typeName == "date") {
        return OMNI_INT;
    }
    if (typeName == "long" || typeName == "timestamp") {
        return OMNI_LONG;
    }
    if (typeName == "float") {
        return OMNI_FLOAT;
    }
    if (typeName == "double") {
        return OMNI_DOUBLE;
    }
    if (typeName == "string") {
        return OMNI_STRING_VIEW;
    }
    // Spark's DecimalType.typeName serializes as "decimal(precision,scale)"; scale isn't needed
    // here (it's carried by the query's own output schema, not by this raw-bytes converter). Only
    // precision decides the UnsafeRow layout: Spark stores a "compact" decimal (precision <=
    // Decimal.MAX_LONG_DIGITS, i.e. 18) as a fixed 8-byte long in the row's fixed-width region
    // (same layout FillPrimitiveColumn<int64_t> already reads for OMNI_LONG); a wider decimal is
    // stored like a variable-length field (offset+length pointing at a big-endian two's-complement
    // BigInteger byte array), matching OMNI_VARCHAR's (offset,length) layout but different content.
    if (typeName.rfind("decimal(", 0) == 0) {
        const auto commaPos = typeName.find(',');
        if (commaPos != std::string::npos && commaPos > 8) {
            const auto precision = std::stoi(typeName.substr(8, commaPos - 8));
            constexpr int32_t kMaxCompactDecimalPrecision = 18; // Spark Decimal.MAX_LONG_DIGITS
            return precision <= kMaxCompactDecimalPrecision ? OMNI_DECIMAL64 : OMNI_DECIMAL128;
        }
    }

    throw omniruntime::exception::OmniException("UNSUPPORTED_ERROR",
        "Unsupported Spark type for Omni native row-to-columnar: " + typeName);
}

// Spark's UnsafeRow stores a non-compact Decimal's unscaled value the same way it stores a
// variable-length field: an (offset, length) pair pointing at `BigInteger.toByteArray()` — the
// minimal-length, big-endian, two's-complement byte encoding. Convert that directly into an
// int128_t (sign-extending from the leading byte's sign bit), then into a Decimal128.
Decimal128 BigEndianBytesToDecimal128(const uint8_t *bytes, int32_t length)
{
    int128_t value = (length > 0 && (bytes[0] & 0x80) != 0) ? -1 : 0;
    for (int32_t i = 0; i < length; ++i) {
        value = static_cast<int128_t>((static_cast<unsigned __int128>(value) << 8)) | bytes[i];
    }
    return Decimal128(value);
}

template <typename T>
void FillPrimitiveColumn(BaseVector *vector, int32_t columnIdx, int64_t fieldOffset,
    const std::vector<int64_t> &rowOffsets, uint8_t *memoryAddress)
{
    auto *typedVector = reinterpret_cast<Vector<T> *>(vector);
    for (int32_t pos = 0; pos < static_cast<int32_t>(rowOffsets.size()); ++pos) {
        auto *rowAddress = memoryAddress + rowOffsets[pos];
        if (OmniRowToColumnarConverter::IsNull(rowAddress, columnIdx)) {
            typedVector->SetNull(pos);
            continue;
        }
        typedVector->SetValue(pos, *reinterpret_cast<T *>(rowAddress + fieldOffset));
    }
}

std::string_view ReadUnsafeRowString(uint8_t *rowAddress, int64_t fieldOffset)
{
    int64_t offsetAndSize = *reinterpret_cast<int64_t *>(rowAddress + fieldOffset);
    int32_t length = static_cast<int32_t>(offsetAndSize);
    int32_t wordOffset = static_cast<int32_t>(offsetAndSize >> 32);
    return {reinterpret_cast<char *>(rowAddress + wordOffset), static_cast<size_t>(length)};
}
} // namespace

OmniRowToColumnarConverter::OmniRowToColumnarConverter(
    const std::string &schemaJson,
    omniruntime::mem::OmniTaskMemoryPool *taskPool)
    : fieldTypes_(ParseSchema(schemaJson)), taskPool_(taskPool)
{
}

omniruntime::vec::VectorBatch *OmniRowToColumnarConverter::Convert(
    int64_t numRows, int64_t *rowLength, uint8_t *memoryAddress) const
{
    const auto numFields = static_cast<int32_t>(fieldTypes_.size());
    const int64_t nullBitsetWidthInBytes = CalculateBitSetWidthInBytes(numFields);

    std::vector<int64_t> rowOffsets(numRows);
    for (int64_t i = 1; i < numRows; ++i) {
        rowOffsets[i] = rowOffsets[i - 1] + rowLength[i - 1];
    }

    auto *batch = new omniruntime::vec::VectorBatch(static_cast<size_t>(numRows));
    try {
        for (int32_t columnIdx = 0; columnIdx < numFields; ++columnIdx) {
            const auto typeId = fieldTypes_[columnIdx];
            auto *vector = omniruntime::vec::VectorHelper::CreateFlatVector(
                taskPool_, typeId, static_cast<int32_t>(numRows));
            FillColumn(vector, typeId, columnIdx, GetFieldOffset(nullBitsetWidthInBytes, columnIdx),
                rowOffsets, memoryAddress);
            batch->Append(vector);
        }
    } catch (...) {
        delete batch;
        throw;
    }
    return batch;
}

std::vector<DataTypeId> OmniRowToColumnarConverter::ParseSchema(const std::string &schemaJson)
{
    const auto schema = nlohmann::json::parse(schemaJson);
    if (!schema.contains("fields") || !schema["fields"].is_array()) {
        throw omniruntime::exception::OmniException("INVALID_ARGUMENT",
            "Spark schema JSON does not contain a fields array");
    }

    std::vector<DataTypeId> fieldTypes;
    for (const auto &field : schema["fields"]) {
        if (!field.contains("type")) {
            throw omniruntime::exception::OmniException("INVALID_ARGUMENT",
                "Spark schema field does not contain a type");
        }
        auto typeId = SparkTypeToOmniType(field["type"]);
        if (typeId == OMNI_STRING_VIEW) {
            typeId = ParseStringOmniType(field);
        }
        fieldTypes.emplace_back(typeId);
    }
    return fieldTypes;
}

int64_t OmniRowToColumnarConverter::CalculateBitSetWidthInBytes(int32_t numFields)
{
    return ((numFields + 63) / 64) * 8;
}

int64_t OmniRowToColumnarConverter::GetFieldOffset(int64_t nullBitsetWidthInBytes, int32_t index)
{
    return nullBitsetWidthInBytes + 8L * index;
}

bool OmniRowToColumnarConverter::IsNull(uint8_t *rowAddress, int32_t index)
{
    int64_t mask = 1L << (index & 0x3f);
    int64_t wordOffset = (index >> 6) * 8;
    int64_t value = *reinterpret_cast<int64_t *>(rowAddress + wordOffset);
    return (value & mask) != 0;
}

void OmniRowToColumnarConverter::FillColumn(BaseVector *vector,
    DataTypeId typeId,
    int32_t columnIdx,
    int64_t fieldOffset,
    const std::vector<int64_t> &rowOffsets,
    uint8_t *memoryAddress)
{
    switch (typeId) {
        case OMNI_BOOLEAN:
            FillPrimitiveColumn<bool>(vector, columnIdx, fieldOffset, rowOffsets, memoryAddress);
            return;
        case OMNI_BYTE:
            FillPrimitiveColumn<int8_t>(vector, columnIdx, fieldOffset, rowOffsets, memoryAddress);
            return;
        case OMNI_SHORT:
            FillPrimitiveColumn<int16_t>(vector, columnIdx, fieldOffset, rowOffsets, memoryAddress);
            return;
        case OMNI_INT:
            FillPrimitiveColumn<int32_t>(vector, columnIdx, fieldOffset, rowOffsets, memoryAddress);
            return;
        case OMNI_LONG:
            FillPrimitiveColumn<int64_t>(vector, columnIdx, fieldOffset, rowOffsets, memoryAddress);
            return;
        case OMNI_FLOAT:
            FillPrimitiveColumn<float>(vector, columnIdx, fieldOffset, rowOffsets, memoryAddress);
            return;
        case OMNI_DOUBLE:
            FillPrimitiveColumn<double>(vector, columnIdx, fieldOffset, rowOffsets, memoryAddress);
            return;
        case OMNI_DECIMAL64:
            // Compact decimal (precision <= 18): Spark stores the unscaled value as a plain 8-byte
            // long in the row's fixed-width region, identical layout to OMNI_LONG.
            FillPrimitiveColumn<int64_t>(vector, columnIdx, fieldOffset, rowOffsets, memoryAddress);
            return;
        case OMNI_DECIMAL128: {
            auto *typedVector = reinterpret_cast<Vector<Decimal128> *>(vector);
            for (int32_t pos = 0; pos < static_cast<int32_t>(rowOffsets.size()); ++pos) {
                auto *rowAddress = memoryAddress + rowOffsets[pos];
                if (IsNull(rowAddress, columnIdx)) {
                    typedVector->SetNull(pos);
                    continue;
                }
                const auto bytes = ReadUnsafeRowString(rowAddress, fieldOffset);
                typedVector->SetValue(pos,
                    BigEndianBytesToDecimal128(
                        reinterpret_cast<const uint8_t *>(bytes.data()), static_cast<int32_t>(bytes.size())));
            }
            return;
        }
        case OMNI_VARCHAR: {
            auto *typedVector = reinterpret_cast<Vector<LargeStringContainer<std::string_view>> *>(vector);
            for (int32_t pos = 0; pos < static_cast<int32_t>(rowOffsets.size()); ++pos) {
                auto *rowAddress = memoryAddress + rowOffsets[pos];
                if (IsNull(rowAddress, columnIdx)) {
                    typedVector->SetNull(pos);
                    continue;
                }
                typedVector->SetValue(pos, ReadUnsafeRowString(rowAddress, fieldOffset));
            }
            return;
        }
        case OMNI_STRING_VIEW: {
            auto *typedVector = reinterpret_cast<Vector<StringView> *>(vector);
            for (int32_t pos = 0; pos < static_cast<int32_t>(rowOffsets.size()); ++pos) {
                auto *rowAddress = memoryAddress + rowOffsets[pos];
                if (IsNull(rowAddress, columnIdx)) {
                    typedVector->SetNull(pos);
                    continue;
                }
                const auto value = ReadUnsafeRowString(rowAddress, fieldOffset);
                typedVector->SetValue(pos, StringView(value));
            }
            return;
        }
        default:
            throw omniruntime::exception::OmniException("UNSUPPORTED_ERROR",
                "Unsupported Omni type for native row-to-columnar converter");
    }
}

} // namespace gluten
