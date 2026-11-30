#include "jni/jni_common.h"

#include <cmath>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <type_traits>
#include <vector>

#include "lz4.h"
#include "type/data_type.h"
#include "vector/array_vector.h"
#include "vector/map_vector.h"
#include "vector/row_vector.h"
#include "vector/vector.h"
#include "vector/vector_helper.h"

using namespace omniruntime::vec;
using namespace omniruntime::type;

namespace {

constexpr int32_t kMagic = 0x4E433031;

int32_t ValueWidth(DataTypeId typeId)
{
    switch (typeId) {
        case OMNI_BOOLEAN:
        case OMNI_BYTE:
            return 1;
        case OMNI_SHORT:
            return 2;
        case OMNI_INT:
        case OMNI_DATE32:
        case OMNI_TIME32:
        case OMNI_FLOAT:
            return 4;
        case OMNI_LONG:
        case OMNI_DOUBLE:
        case OMNI_DECIMAL64:
        case OMNI_DATE64:
        case OMNI_TIMESTAMP:
        case OMNI_TIME64:
            return 8;
        case OMNI_DECIMAL128:
            return 16;
        default:
            return 0;
    }
}

bool HasNumericBound(DataTypeId typeId)
{
    return typeId == OMNI_BOOLEAN || typeId == OMNI_BYTE || typeId == OMNI_SHORT || typeId == OMNI_INT ||
        typeId == OMNI_DATE32 || typeId == OMNI_LONG || typeId == OMNI_DECIMAL64 || typeId == OMNI_DATE64 ||
        typeId == OMNI_TIMESTAMP || typeId == OMNI_FLOAT || typeId == OMNI_DOUBLE;
}

template <typename T>
void ScanFixed(BaseVector *vector, int32_t rowCount, int64_t &minBits, int64_t &maxBits, bool &hasBound)
{
    auto *typed = static_cast<Vector<T> *>(vector);
    bool seen = false;
    T minValue{};
    T maxValue{};
    for (int32_t i = 0; i < rowCount; ++i) {
        if (typed->IsNull(i)) {
            continue;
        }
        T value = typed->GetValue(i);
        if constexpr (std::is_floating_point<T>::value) {
            if (std::isnan(value) || std::isinf(value)) {
                hasBound = false;
                return;
            }
        }
        if (!seen || value < minValue) {
            minValue = value;
        }
        if (!seen || value > maxValue) {
            maxValue = value;
        }
        seen = true;
    }
    hasBound = seen;
    if (seen) {
        std::memcpy(&minBits, &minValue, sizeof(T));
        std::memcpy(&maxBits, &maxValue, sizeof(T));
    }
}

void AppendInt32(std::vector<char> &out, int32_t value)
{
    char bytes[4];
    bytes[0] = static_cast<char>((value >> 24) & 0xff);
    bytes[1] = static_cast<char>((value >> 16) & 0xff);
    bytes[2] = static_cast<char>((value >> 8) & 0xff);
    bytes[3] = static_cast<char>(value & 0xff);
    out.insert(out.end(), bytes, bytes + 4);
}

int32_t ReadInt32(const char *&cursor)
{
    auto b0 = static_cast<unsigned char>(cursor[0]);
    auto b1 = static_cast<unsigned char>(cursor[1]);
    auto b2 = static_cast<unsigned char>(cursor[2]);
    auto b3 = static_cast<unsigned char>(cursor[3]);
    cursor += 4;
    return (b0 << 24) | (b1 << 16) | (b2 << 8) | b3;
}

std::vector<char> Compress(const std::vector<char> &plain)
{
    const int bound = LZ4_compressBound(static_cast<int>(plain.size()));
    std::vector<char> compressed(static_cast<size_t>(bound));
    const int written = LZ4_compress_default(plain.data(), compressed.data(), static_cast<int>(plain.size()), bound);
    std::vector<char> out;
    AppendInt32(out, static_cast<int32_t>(plain.size()));
    if (written <= 0 || written >= static_cast<int>(plain.size())) {
        AppendInt32(out, 0);
        out.insert(out.end(), plain.begin(), plain.end());
        return out;
    }
    AppendInt32(out, written);
    out.insert(out.end(), compressed.begin(), compressed.begin() + written);
    return out;
}

std::vector<char> Decompress(const char *bytes, int32_t length)
{
    const char *cursor = bytes;
    const int32_t plainSize = ReadInt32(cursor);
    const int32_t compressedSize = ReadInt32(cursor);
    if (plainSize < 0 || compressedSize < 0 || cursor + (compressedSize == 0 ? plainSize : compressedSize) > bytes + length) {
        throw std::runtime_error("truncated native cache column");
    }
    if (compressedSize == 0) {
        return std::vector<char>(cursor, cursor + plainSize);
    }
    std::vector<char> plain(static_cast<size_t>(plainSize));
    const int decoded = LZ4_decompress_safe(cursor, plain.data(), compressedSize, plainSize);
    if (decoded != plainSize) {
        throw std::runtime_error("failed to decompress native cache column");
    }
    return plain;
}

int32_t NarrowOffset(int64_t offset)
{
    if (offset < 0 || offset > std::numeric_limits<int32_t>::max()) {
        throw std::runtime_error("native cache offset does not fit int32");
    }
    return static_cast<int32_t>(offset);
}

void WriteNullBits(std::vector<char> &plain, BaseVector *vector, int32_t rowCount)
{
    const int32_t nullBytes = rowCount == 0 ? 0 : (rowCount + 7) / 8;
    std::vector<char> nullBits(static_cast<size_t>(nullBytes), 0);
    for (int32_t i = 0; i < rowCount; ++i) {
        if (vector->IsNull(i)) {
            nullBits[static_cast<size_t>(i >> 3)] |= static_cast<char>(1u << (i & 7));
        }
    }
    AppendInt32(plain, nullBytes);
    plain.insert(plain.end(), nullBits.begin(), nullBits.end());
}

void WriteVector(std::vector<char> &plain, BaseVector *vector);
BaseVector *ReadVector(const char *&cursor, const char *end);

void WriteFlat(std::vector<char> &plain, BaseVector *vector)
{
    const auto typeId = vector->GetTypeId();
    const int32_t rowCount = vector->GetSize();
    AppendInt32(plain, kMagic);
    AppendInt32(plain, static_cast<int32_t>(typeId));
    AppendInt32(plain, rowCount);
    const int32_t nullBytes = rowCount == 0 ? 0 : (rowCount + 7) / 8;
    std::vector<char> nullBits(static_cast<size_t>(nullBytes), 0);
    for (int32_t i = 0; i < rowCount; ++i) {
        if (vector->IsNull(i)) {
            nullBits[static_cast<size_t>(i >> 3)] |= static_cast<char>(1u << (i & 7));
        }
    }
    if (typeId == OMNI_VARCHAR || typeId == OMNI_CHAR) {
        auto *strings = static_cast<Vector<LargeStringContainer<std::string_view>> *>(vector);
        std::vector<int32_t> offsets(static_cast<size_t>(rowCount) + 1, 0);
        std::string blob;
        for (int32_t i = 0; i < rowCount; ++i) {
            if (!strings->IsNull(i)) {
                auto value = strings->GetValue(i);
                blob.append(value.data(), value.size());
            }
            offsets[static_cast<size_t>(i) + 1] = static_cast<int32_t>(blob.size());
        }
        AppendInt32(plain, 0);
        AppendInt32(plain, nullBytes);
        AppendInt32(plain, static_cast<int32_t>(sizeof(int32_t) * offsets.size() + blob.size()));
        plain.insert(plain.end(), nullBits.begin(), nullBits.end());
        for (int32_t offset : offsets) {
            AppendInt32(plain, offset);
        }
        plain.insert(plain.end(), blob.begin(), blob.end());
        return;
    }
    const int32_t width = ValueWidth(typeId);
    if (width == 0) {
        throw std::runtime_error("native cache serializer does not support this vector");
    }
    auto *values = static_cast<char *>(VectorHelper::UnsafeGetValues(vector));
    const int32_t valueBytes = width * rowCount;
    AppendInt32(plain, width);
    AppendInt32(plain, nullBytes);
    AppendInt32(plain, valueBytes);
    plain.insert(plain.end(), nullBits.begin(), nullBits.end());
    if (valueBytes > 0) {
        plain.insert(plain.end(), values, values + valueBytes);
    }
}

void WriteVector(std::vector<char> &plain, BaseVector *vector)
{
    if (vector == nullptr) {
        throw std::runtime_error("native cache serializer does not support this vector");
    }
    std::unique_ptr<BaseVector> decoded;
    if (vector->GetEncoding() == OMNI_DICTIONARY) {
        decoded.reset(VectorHelper::DecodeDictionaryVector(vector));
        vector = decoded.get();
    }
    const auto encoding = vector->GetEncoding();
    if (encoding == OMNI_ENCODING_ARRAY || vector->GetTypeId() == OMNI_ARRAY) {
        auto *array = static_cast<ArrayVector *>(vector);
        const int32_t rowCount = array->GetSize();
        auto elements = array->GetElementVector();
        if (elements == nullptr) {
            throw std::runtime_error("native cache array has no element vector");
        }
        AppendInt32(plain, kMagic);
        AppendInt32(plain, static_cast<int32_t>(OMNI_ARRAY));
        AppendInt32(plain, rowCount);
        WriteNullBits(plain, array, rowCount);
        AppendInt32(plain, rowCount + 1);
        for (int32_t i = 0; i <= rowCount; ++i) {
            AppendInt32(plain, NarrowOffset(array->GetOffset(i)));
        }
        WriteVector(plain, elements.get());
        return;
    }
    if (encoding == OMNI_ENCODING_MAP || vector->GetTypeId() == OMNI_MAP) {
        auto *map = static_cast<MapVector *>(vector);
        const int32_t rowCount = map->GetSize();
        auto keys = map->GetKeyVector();
        auto values = map->GetValueVector();
        if (keys == nullptr || values == nullptr) {
            throw std::runtime_error("native cache map has no child vector");
        }
        AppendInt32(plain, kMagic);
        AppendInt32(plain, static_cast<int32_t>(OMNI_MAP));
        AppendInt32(plain, rowCount);
        WriteNullBits(plain, map, rowCount);
        AppendInt32(plain, rowCount + 1);
        for (int32_t i = 0; i <= rowCount; ++i) {
            AppendInt32(plain, NarrowOffset(map->GetOffset(i)));
        }
        WriteVector(plain, keys.get());
        WriteVector(plain, values.get());
        return;
    }
    if (encoding == OMNI_ENCODING_STRUCT || vector->GetTypeId() == OMNI_ROW) {
        auto *row = static_cast<RowVector *>(vector);
        const int32_t rowCount = row->GetSize();
        AppendInt32(plain, kMagic);
        AppendInt32(plain, static_cast<int32_t>(OMNI_ROW));
        AppendInt32(plain, rowCount);
        WriteNullBits(plain, row, rowCount);
        AppendInt32(plain, row->ChildSize());
        for (int32_t i = 0; i < row->ChildSize(); ++i) {
            auto child = row->ChildAt(i);
            if (child == nullptr) {
                throw std::runtime_error("native cache struct has no child vector");
            }
            WriteVector(plain, child.get());
        }
        return;
    }
    if (encoding != OMNI_FLAT) {
        throw std::runtime_error("native cache serializer does not support this vector");
    }
    WriteFlat(plain, vector);
}

void ApplyNullBits(BaseVector *vector, const char *nullBits, int32_t rowCount)
{
    for (int32_t i = 0; i < rowCount; ++i) {
        if ((nullBits[i >> 3] & (1u << (i & 7))) != 0) {
            vector->SetNull(i);
        }
    }
}

const char *ReadNullBits(const char *&cursor, const char *end, int32_t rowCount, int32_t &nullBytes)
{
    nullBytes = ReadInt32(cursor);
    if (nullBytes < 0 || cursor + nullBytes > end) {
        throw std::runtime_error("truncated native cache null bits");
    }
    const char *nullBits = cursor;
    cursor += nullBytes;
    (void)rowCount;
    return nullBits;
}

BaseVector *ReadVector(const char *&cursor, const char *end)
{
    if (cursor + 12 > end || ReadInt32(cursor) != kMagic) {
        throw std::runtime_error("bad native cache column");
    }
    const auto typeId = static_cast<DataTypeId>(ReadInt32(cursor));
    const int32_t rowCount = ReadInt32(cursor);
    if (typeId == OMNI_ARRAY || typeId == OMNI_MAP || typeId == OMNI_ROW) {
        int32_t nullBytes = 0;
        const char *nullBits = ReadNullBits(cursor, end, rowCount, nullBytes);
        if (typeId == OMNI_ROW) {
            const int32_t childCount = ReadInt32(cursor);
            if (childCount < 0) {
                throw std::runtime_error("bad native cache struct");
            }
            auto *row = new RowVector(rowCount);
            for (int32_t i = 0; i < childCount; ++i) {
                row->AddChild(std::shared_ptr<BaseVector>(ReadVector(cursor, end)));
            }
            ApplyNullBits(row, nullBits, rowCount);
            return row;
        }
        const int32_t offsetCount = ReadInt32(cursor);
        if (offsetCount != rowCount + 1 || cursor + static_cast<int64_t>(offsetCount) * 4 > end) {
            throw std::runtime_error("truncated native cache offsets");
        }
        std::vector<int32_t> offsets(static_cast<size_t>(offsetCount));
        for (int32_t i = 0; i < offsetCount; ++i) {
            offsets[static_cast<size_t>(i)] = ReadInt32(cursor);
        }
        if (typeId == OMNI_ARRAY) {
            auto *array = new ArrayVector(rowCount);
            for (int32_t i = 0; i < offsetCount; ++i) {
                array->SetOffset(i, offsets[static_cast<size_t>(i)]);
            }
            array->SetElementVector(std::shared_ptr<BaseVector>(ReadVector(cursor, end)));
            ApplyNullBits(array, nullBits, rowCount);
            return array;
        }
        auto *map = new MapVector(rowCount);
        for (int32_t i = 0; i < offsetCount; ++i) {
            map->SetOffset(i, offsets[static_cast<size_t>(i)]);
        }
        map->SetKeyVector(std::shared_ptr<BaseVector>(ReadVector(cursor, end)));
        map->SetValueVector(std::shared_ptr<BaseVector>(ReadVector(cursor, end)));
        ApplyNullBits(map, nullBits, rowCount);
        return map;
    }

    const int32_t width = ReadInt32(cursor);
    const int32_t nullBytes = ReadInt32(cursor);
    const int32_t valueBytes = ReadInt32(cursor);
    if (cursor + nullBytes + valueBytes > end) {
        throw std::runtime_error("truncated native cache column body");
    }
    const char *nullBits = cursor;
    cursor += nullBytes;
    const char *values = cursor;
    cursor += valueBytes;
    int32_t capacity = valueBytes > 0 ? valueBytes : 1;
    BaseVector *vector = VectorHelper::CreateVector(OMNI_FLAT, static_cast<int32_t>(typeId), rowCount, capacity);
    if (vector == nullptr) {
        throw std::runtime_error("failed to create native cache vector");
    }
    ApplyNullBits(vector, nullBits, rowCount);
    if (typeId == OMNI_VARCHAR || typeId == OMNI_CHAR) {
        auto *strings = static_cast<Vector<LargeStringContainer<std::string_view>> *>(vector);
        std::vector<int32_t> offsets(static_cast<size_t>(rowCount) + 1);
        const char *valueCursor = values;
        for (size_t i = 0; i < offsets.size(); ++i) {
            offsets[i] = ReadInt32(valueCursor);
        }
        const char *blob = valueCursor;
        for (int32_t i = 0; i < rowCount; ++i) {
            if (!vector->IsNull(i)) {
                const int32_t start = offsets[static_cast<size_t>(i)];
                const int32_t len = offsets[static_cast<size_t>(i) + 1] - start;
                strings->SetValue(i, std::string_view(blob + start, static_cast<size_t>(len)));
            }
        }
    } else if (width > 0 && valueBytes > 0) {
        auto *raw = static_cast<char *>(VectorHelper::UnsafeGetValues(vector));
        std::memcpy(raw, values, static_cast<size_t>(valueBytes));
    }
    return vector;
}

} // namespace

extern "C" {

JNIEXPORT jbyteArray JNICALL Java_org_apache_gluten_vectorized_NativeColumnCache_serialize(
    JNIEnv *env, jclass, jlong nativeVector, jlongArray stats)
{
    try {
        auto *vector = reinterpret_cast<BaseVector *>(nativeVector);
        if (vector == nullptr) {
            return nullptr;
        }
        std::unique_ptr<BaseVector> decoded;
        if (vector->GetEncoding() == OMNI_DICTIONARY) {
            decoded.reset(VectorHelper::DecodeDictionaryVector(vector));
            vector = decoded.get();
        }
        if (vector == nullptr) {
            return nullptr;
        }
        const auto typeId = vector->GetTypeId();
        const int32_t rowCount = vector->GetSize();
        int32_t nullCount = 0;
        int64_t minBits = 0;
        int64_t maxBits = 0;
        bool hasBound = false;
        for (int32_t i = 0; i < rowCount; ++i) {
            if (vector->IsNull(i)) {
                ++nullCount;
            }
        }
        if (vector->GetEncoding() == OMNI_FLAT && HasNumericBound(typeId)) {
            switch (typeId) {
                case OMNI_BOOLEAN:
                    ScanFixed<bool>(vector, rowCount, minBits, maxBits, hasBound);
                    break;
                case OMNI_BYTE:
                    ScanFixed<int8_t>(vector, rowCount, minBits, maxBits, hasBound);
                    break;
                case OMNI_SHORT:
                    ScanFixed<int16_t>(vector, rowCount, minBits, maxBits, hasBound);
                    break;
                case OMNI_INT:
                case OMNI_DATE32:
                    ScanFixed<int32_t>(vector, rowCount, minBits, maxBits, hasBound);
                    break;
                case OMNI_FLOAT:
                    ScanFixed<float>(vector, rowCount, minBits, maxBits, hasBound);
                    break;
                case OMNI_DOUBLE:
                    ScanFixed<double>(vector, rowCount, minBits, maxBits, hasBound);
                    break;
                default:
                    ScanFixed<int64_t>(vector, rowCount, minBits, maxBits, hasBound);
                    break;
            }
        }
        std::vector<char> plain;
        WriteVector(plain, vector);

        jlong statsValues[5] = {hasBound ? 1 : 0, nullCount, rowCount, minBits, maxBits};
        env->SetLongArrayRegion(stats, 0, 5, statsValues);
        auto compressed = Compress(plain);
        jbyteArray result = env->NewByteArray(static_cast<jsize>(compressed.size()));
        env->SetByteArrayRegion(result, 0, static_cast<jsize>(compressed.size()),
            reinterpret_cast<const jbyte *>(compressed.data()));
        return result;
    } catch (const std::exception &e) {
        env->ThrowNew(runtimeExceptionClass, e.what());
        return nullptr;
    }
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_NativeColumnCache_deserialize(
    JNIEnv *env, jclass, jbyteArray bytes)
{
    try {
        const jsize length = env->GetArrayLength(bytes);
        std::vector<char> input(static_cast<size_t>(length));
        env->GetByteArrayRegion(bytes, 0, length, reinterpret_cast<jbyte *>(input.data()));
        auto plain = Decompress(input.data(), length);
        const char *cursor = plain.data();
        const char *end = plain.data() + plain.size();
        BaseVector *vector = ReadVector(cursor, end);
        return reinterpret_cast<jlong>(vector);
    } catch (const std::exception &e) {
        env->ThrowNew(runtimeExceptionClass, e.what());
        return 0;
    }
}

JNIEXPORT jint JNICALL Java_org_apache_gluten_vectorized_NativeColumnCache_typeId(
    JNIEnv *env, jclass, jlong nativeVector)
{
    try {
        auto *vector = reinterpret_cast<BaseVector *>(nativeVector);
        return static_cast<jint>(vector->GetTypeId());
    } catch (const std::exception &e) {
        env->ThrowNew(runtimeExceptionClass, e.what());
        return 0;
    }
}

} // extern "C"
