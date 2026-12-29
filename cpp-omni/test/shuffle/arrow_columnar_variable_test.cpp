/**
 * Copyright (C) 2020-2022. Huawei Technologies Co., Ltd. All rights reserved.
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/**
 * Task 10: 列式写侧·阶段B —— 变长列 gather 改 Arrow buffer
 * Arrow 专项单测（WIP：旧 shuffle_test.cpp 不作基线，以 ArrowColumnarVariable.* 绿为准）
 *
 * 测试范围：
 *   1. 混合 schema (INT+VARCHAR) split → 验证变长列 offsets + values buffer 结构正确
 *   2. 含 null 的 VARCHAR split → 验证 validity bitmap 非空（取反后 Arrow 置位=有效）
 *
 * 说明：使用混合 schema（定宽+VARCHAR）确保 CacheVectorBatch 被触发。
 *       缓存批 buffers 按 schema 列序展开：
 *         INT:    [validity(int)][values(int)]
 *         VARCHAR:[validity(varchar)][offsets(varchar)][values(varchar)]
 *       全有效时 validity 为 nullptr 哨兵。
 */

#include "gtest/gtest.h"
#include "../utils/test_utils.h"
#include <cstdlib>
#include "arrow_columnar_test_util.h"
#include <string>
#include <memory>
#include <set>
#include <tuple>

static std::string tmpShuffleFilePath = "/tmp/shuffleTests/arrow_varchar";

// ==================================================================================================
// TEST 1: INT + VARCHAR（全有效）→ 验证变长列 offsets + values buffer 结构正确
// ==================================================================================================
TEST(ArrowColumnarVariable, VarcharBuffersBuilt)
{
    const int32_t numPartitions = 2;
    const int32_t numCols = 2;  // INT + VARCHAR
    const int32_t numRows = 10;

    int32_t inputVecTypeIds[] = {OMNI_INT, OMNI_VARCHAR};
    InputDataTypes inputDataTypes;
    inputDataTypes.inputVecTypeIds = inputVecTypeIds;
    inputDataTypes.inputDataPrecisions = new uint32_t[numCols]{};
    inputDataTypes.inputDataScales = new uint32_t[numCols]{};

    const std::string path = tmpShuffleFilePath + "_buffers";
    long splitterAddr = Test_splitter_nativeMake("hash", numPartitions, inputDataTypes, numCols,
        1024, "uncompressed", path, 0, "/tmp/shuffleTests");

    // Build VectorBatch: PID + INT + VARCHAR
    using namespace omniruntime::vec;
    auto pidVec = new Vector<int32_t>(numRows);
    auto intVec = new Vector<int32_t>(numRows);
    using VarcharVector = Vector<LargeStringContainer<std::string_view>>;
    auto varcharVec = new VarcharVector(numRows);

    std::string strData[] = {"hello", "world", "foo", "bar", "baz", "qux", "alpha", "beta", "gamma", "delta"};
    for (int32_t i = 0; i < numRows; ++i) {
        pidVec->SetValue(i, i % numPartitions);
        intVec->SetValue(i, i * 100);
        std::string_view sv(strData[i].data(), strData[i].length());
        varcharVec->SetValue(i, sv);
    }

    auto vb = new VectorBatch(numRows);
    vb->Append(pidVec);
    vb->Append(intVec);
    vb->Append(varcharVec);

    Test_splitter_split(splitterAddr, vb);
    Test_splitter_stop(splitterAddr);

    auto* splitter = reinterpret_cast<Splitter*>(splitterAddr);
    auto parsed = shuffle_test::ReadColumnarPartitionBatches(path, splitter->PartitionLengths());

    // 检查落盘文件中每个非空批的变长列 buffer 结构
    // Schema: INT(2 buf) + VARCHAR(3 buf)
    // buffers[0]=validity(int), buffers[1]=values(int)
    // buffers[2]=validity(varchar), buffers[3]=offsets(varchar), buffers[4]=values(varchar)
    bool foundVarchar = false;
    for (const auto& batches : parsed.batches) {
        for (const auto& b : batches) {
            if (b.rowCount > 0) {
                ASSERT_GE(b.buffers.size(), 5u) << "Expected at least 5 buffers (2 INT + 3 VARCHAR)";

                // 全有效 → VARCHAR validity 应为 nullptr 哨兵
                EXPECT_EQ(b.buffers[2], nullptr) << "Varchar validity should be nullptr (all valid)";

                // offsets buffer: int32 数组，(rowCount+1) × 4 字节
                auto offsets = b.buffers[3];
                ASSERT_NE(offsets, nullptr) << "Varchar offsets buffer should not be null";
                EXPECT_EQ(offsets->size(), static_cast<int64_t>(b.rowCount + 1) * sizeof(int32_t));

                // values buffer: 串体字节应有内容
                auto values = b.buffers[4];
                ASSERT_NE(values, nullptr) << "Varchar values buffer should not be null";
                EXPECT_GT(values->size(), 0) << "Varchar values should have content";

                foundVarchar = true;
            }
        }
    }
    EXPECT_TRUE(foundVarchar) << "At least one cached batch should contain varchar buffers";

    Test_splitter_close(splitterAddr);
    delete[] inputDataTypes.inputDataPrecisions;
    delete[] inputDataTypes.inputDataScales;
}

// ==================================================================================================
// TEST 2: INT + VARCHAR（VARCHAR 含 null）→ 验证变长列 validity bitmap 非空
// ==================================================================================================
TEST(ArrowColumnarVariable, VarcharWithNull)
{
    const int32_t numPartitions = 2;
    const int32_t numCols = 2;  // INT + VARCHAR
    const int32_t numRows = 10;

    int32_t inputVecTypeIds[] = {OMNI_INT, OMNI_VARCHAR};
    InputDataTypes inputDataTypes;
    inputDataTypes.inputVecTypeIds = inputVecTypeIds;
    inputDataTypes.inputDataPrecisions = new uint32_t[numCols]{};
    inputDataTypes.inputDataScales = new uint32_t[numCols]{};

    const std::string path = tmpShuffleFilePath + "_null";
    long splitterAddr = Test_splitter_nativeMake("hash", numPartitions, inputDataTypes, numCols,
        1024, "uncompressed", path, 0, "/tmp/shuffleTests");

    // Build VectorBatch: PID + INT + VARCHAR（VARCHAR 含 null）
    using namespace omniruntime::vec;
    auto pidVec = new Vector<int32_t>(numRows);
    auto intVec = new Vector<int32_t>(numRows);
    using VarcharVector = Vector<LargeStringContainer<std::string_view>>;
    auto varcharVec = new VarcharVector(numRows);

    std::string strData[] = {"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"};
    for (int32_t i = 0; i < numRows; ++i) {
        pidVec->SetValue(i, i % numPartitions);
        intVec->SetValue(i, i * 10);
        std::string_view sv(strData[i].data(), strData[i].length());
        varcharVec->SetValue(i, sv);
    }
    // 设置几行为 null
    varcharVec->SetNull(0);
    varcharVec->SetNull(3);
    varcharVec->SetNull(7);

    auto vb = new VectorBatch(numRows);
    vb->Append(pidVec);
    vb->Append(intVec);
    vb->Append(varcharVec);

    Test_splitter_split(splitterAddr, vb);
    Test_splitter_stop(splitterAddr);

    auto* splitter = reinterpret_cast<Splitter*>(splitterAddr);
    auto parsed = shuffle_test::ReadColumnarPartitionBatches(path, splitter->PartitionLengths());

    // 含 null 变长列：buffers[2] = validity bitmap 应非空
    // Schema: INT(2 buf) + VARCHAR(3 buf)
    // buffers[0]=validity(int), buffers[1]=values(int)
    // buffers[2]=validity(varchar), buffers[3]=offsets(varchar), buffers[4]=values(varchar)
    bool foundValidity = false;
    for (const auto& batches : parsed.batches) {
        for (const auto& b : batches) {
            if (b.rowCount > 0 && b.buffers.size() >= 3 && b.buffers[2] != nullptr) {
                // validity bitmap size 应为 (rowCount + 7) / 8 字节
                int32_t expectedByteCount = (b.rowCount + 7) / 8;
                EXPECT_EQ(b.buffers[2]->size(), expectedByteCount);
                foundValidity = true;
            }
        }
    }
    EXPECT_TRUE(foundValidity) << "Varchar validity bitmap should be present when column has nulls";

    Test_splitter_close(splitterAddr);
    delete[] inputDataTypes.inputDataPrecisions;
    delete[] inputDataTypes.inputDataScales;
}


namespace {
// Non-inline payload bytes of `values`. A flat StringView vector whose string buffer is sized to
// this stays under the splitter's retention gate (buffer <= 2x payload) and is retained.
int32_t NonInlineBytes(const std::vector<std::string> &values)
{
    int32_t bytes = 0;
    for (const auto &value : values) {
        if (!omniruntime::vec::StringView(value).isInline()) {
            bytes += static_cast<int32_t>(value.size());
        }
    }
    return bytes;
}
} // namespace

// ==================================================================================================
// TEST 4: dictionary / const / flat STRING_VIEW columns over several input batches. Each input
// vector is copied into one contiguous block before the batch is released; every row must come
// back with its own bytes (inline and non-inline, NULL as a zero-width slot).
// ==================================================================================================
TEST(ArrowColumnarVariable, StringViewEncodingsSurviveAcrossBatches)
{
    const int32_t numPartitions = 3;
    const int32_t numCols = 3;
    const int32_t numRows = 7;
    const int32_t numBatches = 3;

    int32_t inputVecTypeIds[] = {OMNI_STRING_VIEW, OMNI_STRING_VIEW, OMNI_STRING_VIEW};
    InputDataTypes inputDataTypes;
    inputDataTypes.inputVecTypeIds = inputVecTypeIds;
    inputDataTypes.inputDataPrecisions = new uint32_t[numCols]{};
    inputDataTypes.inputDataScales = new uint32_t[numCols]{};

    const std::string path = tmpShuffleFilePath + "_string_view_encodings";
    long splitterAddr = Test_splitter_nativeMake("hash", numPartitions, inputDataTypes, numCols,
        1024, "uncompressed", path, 0, "/tmp/shuffleTests");

    using namespace omniruntime::vec;
    const std::string dictEntries[] = {"dict_a", "dictionary_entry_longer_than_inline", ""};
    const std::string constValue = "constant_payload_longer_than_inline_storage";
    std::multiset<std::tuple<std::string, std::string, std::string>> expected;
    for (int32_t b = 0; b < numBatches; ++b) {
        auto dictionary = std::make_unique<Vector<StringView>>(3);
        for (int32_t i = 0; i < 3; ++i) {
            dictionary->SetValue(i, StringView(dictEntries[i]));
        }
        int32_t ids[numRows];
        auto pidVec = new Vector<int32_t>(numRows);
        std::vector<std::string> flatValues;
        for (int32_t r = 0; r < numRows; ++r) {
            ids[r] = (r + b) % 3;
            pidVec->SetValue(r, (r + b) % numPartitions);
            flatValues.push_back(r % 2 == 0 ? "f" + std::to_string(b * 10 + r)
                                            : "flat_value_longer_than_inline_" + std::to_string(b * 10 + r));
        }
        // Buffer sized to the payload, so the retention gate keeps the vector.
        auto flatVec = new Vector<StringView>(numRows, NonInlineBytes(flatValues));
        for (int32_t r = 0; r < numRows; ++r) {
            flatVec->SetValue(r, StringView(flatValues[r]));
        }
        auto *dictVec = VectorHelper::CreateDictionary(ids, numRows, dictionary.get());
        dictVec->SetNull(4);
        auto vb = new VectorBatch(numRows);
        vb->Append(pidVec);
        vb->Append(dictVec);
        vb->Append(new ConstVector<StringView>(StringView(constValue), OMNI_STRING_VIEW, numRows));
        vb->Append(flatVec);
        for (int32_t r = 0; r < numRows; ++r) {
            expected.emplace(r == 4 ? std::string() : dictEntries[ids[r]], constValue, flatValues[r]);
        }
        Test_splitter_split(splitterAddr, vb);
    }

    auto* splitter = reinterpret_cast<Splitter*>(splitterAddr);
    // Only the flat column of each batch is retained; dictionary and const columns are still
    // copied into string_view_payload_arena_.
    EXPECT_EQ(splitter->RetainedVarcharVectorCount(), static_cast<size_t>(numBatches));
    Test_splitter_stop(splitterAddr);

    auto parsed = shuffle_test::ReadColumnarPartitionBatches(path, splitter->PartitionLengths());
    std::multiset<std::tuple<std::string, std::string, std::string>> actual;
    for (const auto& batches : parsed.batches) {
        for (const auto& batch : batches) {
            if (batch.rowCount == 0) {
                continue;
            }
            ASSERT_GE(batch.buffers.size(), 9u);
            auto column = [&batch](int32_t col, int32_t row) {
                auto* offsets = reinterpret_cast<const int32_t*>(batch.buffers[col * 3 + 1]->data());
                auto* values = reinterpret_cast<const char*>(batch.buffers[col * 3 + 2]->data());
                return std::string(values + offsets[row], offsets[row + 1] - offsets[row]);
            };
            for (int32_t row = 0; row < batch.rowCount; ++row) {
                actual.emplace(column(0, row), column(1, row), column(2, row));
            }
        }
    }
    EXPECT_EQ(actual, expected);

    Test_splitter_close(splitterAddr);
    delete[] inputDataTypes.inputDataPrecisions;
    delete[] inputDataTypes.inputDataScales;
}

// ==================================================================================================
// TEST 4b: retained flat STRING_VIEW sources sit in varcharVectorCache next to VARCHAR vectors.
// reclaimableBytes() must read them as Vector<StringView>. Casting them to
// Vector<LargeStringContainer> read the string buffer's control block as a container and crashed in
// GetCapacityInBytes when Spark asked the writer to spill (TPC-DS q24b SF10000).
// ==================================================================================================
TEST(ArrowColumnarVariable, ReclaimableBytesCountsRetainedStringViewSources)
{
    const int32_t numPartitions = 3;
    const int32_t numCols = 1;
    const int32_t numRows = 7;
    const int32_t numBatches = 3;

    int32_t inputVecTypeIds[] = {OMNI_STRING_VIEW};
    InputDataTypes inputDataTypes;
    inputDataTypes.inputVecTypeIds = inputVecTypeIds;
    inputDataTypes.inputDataPrecisions = new uint32_t[numCols]{};
    inputDataTypes.inputDataScales = new uint32_t[numCols]{};

    long splitterAddr = Test_splitter_nativeMake("hash", numPartitions, inputDataTypes, numCols,
        1024, "uncompressed", tmpShuffleFilePath + "_string_view_reclaimable", 0, "/tmp/shuffleTests");

    using namespace omniruntime::vec;
    uint64_t retainedBufferBytes = 0;
    for (int32_t b = 0; b < numBatches; ++b) {
        auto pidVec = new Vector<int32_t>(numRows);
        std::vector<std::string> flatValues;
        for (int32_t r = 0; r < numRows; ++r) {
            pidVec->SetValue(r, (r + b) % numPartitions);
            flatValues.push_back("flat_value_longer_than_inline_" + std::to_string(b * 10 + r));
        }
        auto flatVec = new Vector<StringView>(numRows, NonInlineBytes(flatValues));
        for (int32_t r = 0; r < numRows; ++r) {
            flatVec->SetValue(r, StringView(flatValues[r]));
        }
        retainedBufferBytes += flatVec->GetStringBuffer()->Capacity();
        auto vb = new VectorBatch(numRows);
        vb->Append(pidVec);
        vb->Append(flatVec);
        Test_splitter_split(splitterAddr, vb);
    }

    auto* splitter = reinterpret_cast<Splitter*>(splitterAddr);
    ASSERT_EQ(splitter->RetainedVarcharVectorCount(), static_cast<size_t>(numBatches));
    EXPECT_GE(splitter->reclaimableBytes(), retainedBufferBytes);
    Test_splitter_stop(splitterAddr);

    Test_splitter_close(splitterAddr);
    delete[] inputDataTypes.inputDataPrecisions;
    delete[] inputDataTypes.inputDataScales;
}

// ==================================================================================================
// TEST 4c: a few-row batch whose StringView buffer is the default 32KB is copied, not retained.
// Retained vectors live until spill or stop; keeping one mostly empty 32KB buffer per small batch
// made q24b SF10000 hash-join tasks hold GBs and spill. The rows must still come back intact.
// ==================================================================================================
TEST(ArrowColumnarVariable, SmallStringViewBatchWithLargeBufferIsCopied)
{
    const int32_t numPartitions = 3;
    const int32_t numCols = 1;
    const int32_t numRows = 7;
    const int32_t numBatches = 3;

    int32_t inputVecTypeIds[] = {OMNI_STRING_VIEW};
    InputDataTypes inputDataTypes;
    inputDataTypes.inputVecTypeIds = inputVecTypeIds;
    inputDataTypes.inputDataPrecisions = new uint32_t[numCols]{};
    inputDataTypes.inputDataScales = new uint32_t[numCols]{};

    const std::string path = tmpShuffleFilePath + "_string_view_small_batch";
    long splitterAddr = Test_splitter_nativeMake("hash", numPartitions, inputDataTypes, numCols,
        1024, "uncompressed", path, 0, "/tmp/shuffleTests");

    using namespace omniruntime::vec;
    std::multiset<std::string> expected;
    for (int32_t b = 0; b < numBatches; ++b) {
        auto pidVec = new Vector<int32_t>(numRows);
        auto flatVec = new Vector<StringView>(numRows);  // default 32KB buffer
        std::vector<std::string> flatValues;
        for (int32_t r = 0; r < numRows; ++r) {
            pidVec->SetValue(r, (r + b) % numPartitions);
            flatValues.push_back("flat_value_longer_than_inline_" + std::to_string(b * 10 + r));
        }
        for (int32_t r = 0; r < numRows; ++r) {
            flatVec->SetValue(r, StringView(flatValues[r]));
            expected.insert(flatValues[r]);
        }
        ASSERT_GT(flatVec->GetStringBuffer()->Capacity(), 2u * NonInlineBytes(flatValues));
        auto vb = new VectorBatch(numRows);
        vb->Append(pidVec);
        vb->Append(flatVec);
        Test_splitter_split(splitterAddr, vb);
    }

    auto* splitter = reinterpret_cast<Splitter*>(splitterAddr);
    EXPECT_EQ(splitter->RetainedVarcharVectorCount(), 0u);
    Test_splitter_stop(splitterAddr);

    auto parsed = shuffle_test::ReadColumnarPartitionBatches(path, splitter->PartitionLengths());
    std::multiset<std::string> actual;
    for (const auto& batches : parsed.batches) {
        for (const auto& batch : batches) {
            if (batch.rowCount == 0) {
                continue;
            }
            ASSERT_GE(batch.buffers.size(), 3u);
            auto* offsets = reinterpret_cast<const int32_t*>(batch.buffers[1]->data());
            auto* values = reinterpret_cast<const char*>(batch.buffers[2]->data());
            for (int32_t row = 0; row < batch.rowCount; ++row) {
                actual.emplace(values + offsets[row], offsets[row + 1] - offsets[row]);
            }
        }
    }
    EXPECT_EQ(actual, expected);

    Test_splitter_close(splitterAddr);
    delete[] inputDataTypes.inputDataPrecisions;
    delete[] inputDataTypes.inputDataScales;
}

namespace {
// Every flushed row of a three-column variable-width schema, NULL read back as a zero-width slot.
std::multiset<std::tuple<std::string, std::string, std::string>> CachedRows(
    const std::string &path, Splitter *splitter)
{
    auto parsed = shuffle_test::ReadColumnarPartitionBatches(path, splitter->PartitionLengths());
    std::multiset<std::tuple<std::string, std::string, std::string>> rows;
    for (const auto& batches : parsed.batches) {
        for (const auto& batch : batches) {
            if (batch.rowCount == 0) {
                continue;
            }
            EXPECT_GE(batch.buffers.size(), 9u);
            if (batch.buffers.size() < 9u) {
                continue;
            }
            auto column = [&batch](int32_t col, int32_t row) {
                auto* offsets = reinterpret_cast<const int32_t*>(batch.buffers[col * 3 + 1]->data());
                auto* values = reinterpret_cast<const char*>(batch.buffers[col * 3 + 2]->data());
                return std::string(values + offsets[row], offsets[row + 1] - offsets[row]);
            };
            for (int32_t row = 0; row < batch.rowCount; ++row) {
                rows.emplace(column(0, row), column(1, row), column(2, row));
            }
        }
    }
    return rows;
}
} // namespace

// ==================================================================================================
// TEST 5: dictionary and const VARCHAR columns, with and without NULL, over several input batches.
// ==================================================================================================
TEST(ArrowColumnarVariable, VarcharDictionaryAndConstEncodingsAcrossBatches)
{
    const int32_t numPartitions = 3;
    const int32_t numCols = 3;
    const int32_t numRows = 7;
    const int32_t numBatches = 4;

    int32_t inputVecTypeIds[] = {OMNI_VARCHAR, OMNI_VARCHAR, OMNI_VARCHAR};
    InputDataTypes inputDataTypes;
    inputDataTypes.inputVecTypeIds = inputVecTypeIds;
    inputDataTypes.inputDataPrecisions = new uint32_t[numCols]{};
    inputDataTypes.inputDataScales = new uint32_t[numCols]{};

    const std::string path = tmpShuffleFilePath + "_varchar_encodings";
    long splitterAddr = Test_splitter_nativeMake("hash", numPartitions, inputDataTypes, numCols,
        1024, "uncompressed", path, 0, "/tmp/shuffleTests");

    using namespace omniruntime::vec;
    using VarcharVector = Vector<LargeStringContainer<std::string_view>>;
    const std::string dictEntries[] = {"dict_a", "dictionary_entry_longer_than_inline", ""};
    const std::string constValue = "constant_varchar_payload";
    std::multiset<std::tuple<std::string, std::string, std::string>> expected;
    for (int32_t b = 0; b < numBatches; ++b) {
        // Odd batches carry NULLs in every column (a NULL constant), even batches carry none.
        const bool withNulls = b % 2 == 1;
        auto dictionary = std::make_unique<VarcharVector>(3);
        for (int32_t i = 0; i < 3; ++i) {
            dictionary->SetValue(i, std::string_view(dictEntries[i]));
        }
        int32_t ids[numRows];
        auto pidVec = new Vector<int32_t>(numRows);
        auto flatVec = new VarcharVector(numRows);
        std::vector<std::string> flatValues;
        for (int32_t r = 0; r < numRows; ++r) {
            ids[r] = (r + b) % 3;
            pidVec->SetValue(r, (r + b) % numPartitions);
            flatValues.push_back("flat_" + std::to_string(b * 10 + r));
            flatVec->SetValue(r, std::string_view(flatValues[r]));
        }
        auto *dictVec = VectorHelper::CreateStringDictionary(ids, numRows, dictionary.get());
        auto *constVec = new ConstVector<std::string_view>(std::string_view(constValue), OMNI_VARCHAR, numRows);
        if (withNulls) {
            dictVec->SetNull(4);
            constVec->SetNull(0);
        }
        auto vb = new VectorBatch(numRows);
        vb->Append(pidVec);
        vb->Append(dictVec);
        vb->Append(constVec);
        vb->Append(flatVec);
        for (int32_t r = 0; r < numRows; ++r) {
            expected.emplace(withNulls && r == 4 ? std::string() : dictEntries[ids[r]],
                withNulls ? std::string() : constValue, flatValues[r]);
        }
        Test_splitter_split(splitterAddr, vb);
    }

    auto* splitter = reinterpret_cast<Splitter*>(splitterAddr);
    Test_splitter_stop(splitterAddr);
    EXPECT_EQ(CachedRows(path, splitter), expected);

    Test_splitter_close(splitterAddr);
    delete[] inputDataTypes.inputDataPrecisions;
    delete[] inputDataTypes.inputDataScales;
}
