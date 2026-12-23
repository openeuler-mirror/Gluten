/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026-2026. All rights reserved.
 * Description: native row-to-columnar reads Spark UnsafeRow decimals: a compact decimal (precision <= 18)
 *              from the fixed-width slot, a wider one from its big-endian two's-complement byte array.
 */
#include <cstring>
#include <memory>
#include <vector>
#include "gtest/gtest.h"
#include "../src/compute/OmniRowToColumnarConverter.h"
#include "vector/vector.h"
#include "vector/vector_helper.h"

using namespace omniruntime::type;
using namespace omniruntime::vec;

namespace {
// UnsafeRow with two fields: 8-byte null bitset, two 8-byte fixed slots, then an 8-byte aligned
// variable-length region holding the wide decimal's bytes.
constexpr int64_t kRowBytes = 8 + 2 * 8 + 16;

void WriteRow(uint8_t *row, bool nullCompact, int64_t compact, bool nullWide, const std::vector<uint8_t> &wide)
{
    std::memset(row, 0, kRowBytes);
    int64_t nullBits = (nullCompact ? 1 : 0) | (nullWide ? 2 : 0);
    std::memcpy(row, &nullBits, sizeof(nullBits));
    if (!nullCompact) {
        std::memcpy(row + 8, &compact, sizeof(compact));
    }
    if (!nullWide) {
        const int64_t wordOffset = 8 + 2 * 8;
        const int64_t offsetAndSize = (wordOffset << 32) | static_cast<int64_t>(wide.size());
        std::memcpy(row + 16, &offsetAndSize, sizeof(offsetAndSize));
        std::memcpy(row + wordOffset, wide.data(), wide.size());
    }
}
} // namespace

TEST(OmniRowToColumnarDecimal, CompactAndWideDecimalsWithNulls)
{
    gluten::OmniRowToColumnarConverter converter(
        R"json({"type":"struct","fields":[)json"
        R"json({"name":"compact","type":"decimal(10,2)","nullable":true,"metadata":{}},)json"
        R"json({"name":"wide","type":"decimal(25,3)","nullable":true,"metadata":{}}]})json",
        /*taskPool=*/nullptr);

    const int64_t numRows = 3;
    std::vector<uint8_t> rows(kRowBytes * numRows);
    // 2^64 needs nine bytes; {0xFF, 0x7F} is -129 in two's complement.
    WriteRow(rows.data(), false, 12345, false, {0x01, 0, 0, 0, 0, 0, 0, 0, 0});
    WriteRow(rows.data() + kRowBytes, true, 0, true, {});
    WriteRow(rows.data() + 2 * kRowBytes, false, -7, false, {0xFF, 0x7F});
    std::vector<int64_t> rowLength(numRows, kRowBytes);

    std::unique_ptr<VectorBatch> batch(converter.Convert(numRows, rowLength.data(), rows.data()));
    ASSERT_EQ(batch->GetVectorCount(), 2);
    auto *compact = batch->Get(0);
    auto *wide = batch->Get(1);
    ASSERT_EQ(compact->GetTypeId(), OMNI_DECIMAL64);
    ASSERT_EQ(wide->GetTypeId(), OMNI_DECIMAL128);

    EXPECT_EQ(static_cast<Vector<int64_t> *>(compact)->GetValue(0), 12345);
    EXPECT_TRUE(compact->IsNull(1));
    EXPECT_EQ(static_cast<Vector<int64_t> *>(compact)->GetValue(2), -7);

    EXPECT_TRUE(static_cast<Vector<Decimal128> *>(wide)->GetValue(0).ToInt128() ==
        (static_cast<int128_t>(1) << 64));
    EXPECT_TRUE(wide->IsNull(1));
    EXPECT_TRUE(static_cast<Vector<Decimal128> *>(wide)->GetValue(2).ToInt128() == static_cast<int128_t>(-129));
    VectorHelper::FreeVecBatch(batch.release());
}
