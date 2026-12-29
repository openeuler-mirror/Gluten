/**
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

#ifndef CPP_OMNI_TEST_ARROW_COLUMNAR_TEST_UTIL_H
#define CPP_OMNI_TEST_ARROW_COLUMNAR_TEST_UTIL_H

#include <cstdint>
#include <fstream>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "shuffle/arrow_frame.h"

namespace shuffle_test {

struct ParsedColumnarPartitions {
    std::vector<uint8_t> storage;
    std::vector<std::vector<ColumnarBatchBody>> batches;
};

// Parse an uncompressed columnar stream made of [4B big-endian frameSize][file header][batch frame].
// Validates frame bounds and that headerConsumed + batchConsumed == frameSize for every frame.
inline bool ParseColumnarStream(
    const uint8_t *data,
    int64_t size,
    std::vector<ColumnarBatchBody> &outBatches)
{
    if (size < 0 || (size > 0 && data == nullptr)) {
        return false;
    }
    int64_t consumed = 0;
    while (consumed < size) {
        if (size - consumed < 4) {
            return false;
        }
        const uint32_t payloadSize =
            (static_cast<uint32_t>(data[consumed]) << 24) |
            (static_cast<uint32_t>(data[consumed + 1]) << 16) |
            (static_cast<uint32_t>(data[consumed + 2]) << 8) |
            static_cast<uint32_t>(data[consumed + 3]);
        consumed += 4;
        const int64_t frameSize = static_cast<int64_t>(payloadSize);
        if (frameSize <= 0 || frameSize > size - consumed) {
            return false;
        }
        int64_t headerConsumed = 0;
        auto header = ReadFileHeader(data + consumed, frameSize, &headerConsumed);
        if (!header.ok() || headerConsumed < 0 || headerConsumed > frameSize) {
            return false;
        }
        int64_t batchConsumed = 0;
        auto batch = ReadColumnarBatch(
            data + consumed + headerConsumed, frameSize - headerConsumed,
            (*header).schema, &batchConsumed);
        if (!batch.ok() || batchConsumed < 0 || headerConsumed + batchConsumed != frameSize) {
            return false;
        }
        consumed += frameSize;
        outBatches.push_back(std::move(*batch));
    }
    return consumed == size;
}

inline ParsedColumnarPartitions ReadColumnarPartitionBatches(
    const std::string &path,
    const std::vector<int64_t> &partitionLengths)
{
    ParsedColumnarPartitions out;
    out.batches.resize(partitionLengths.size());
    std::ifstream file(path, std::ios::binary | std::ios::ate);
    EXPECT_TRUE(file.is_open()) << "Failed to open split file: " << path;
    if (!file.is_open()) {
        return out;
    }
    const std::streamoff endOff = static_cast<std::streamoff>(file.tellg());
    EXPECT_GE(endOff, 0) << "tellg failed for: " << path;
    if (endOff < 0) {
        return out;
    }
    const int64_t fileSize = static_cast<int64_t>(endOff);
    file.seekg(0);
    out.storage.resize(static_cast<size_t>(fileSize));
    if (fileSize > 0) {
        file.read(reinterpret_cast<char *>(out.storage.data()), fileSize);
        EXPECT_EQ(static_cast<int64_t>(file.gcount()), fileSize) << "short read for: " << path;
        if (static_cast<int64_t>(file.gcount()) != fileSize) {
            return out;
        }
    }

    int64_t partitionStart = 0;
    for (size_t pid = 0; pid < partitionLengths.size(); ++pid) {
        const int64_t partLen = partitionLengths[pid];
        EXPECT_GE(partLen, 0) << "negative partition length at pid=" << pid;
        EXPECT_LE(partLen, fileSize - partitionStart) << "partition exceeds file size at pid=" << pid;
        if (partLen < 0 || partLen > fileSize - partitionStart) {
            return out;
        }
        EXPECT_TRUE(ParseColumnarStream(out.storage.data() + partitionStart, partLen, out.batches[pid]))
            << "corrupt columnar frame in pid=" << pid;
        partitionStart += partLen;
    }
    EXPECT_EQ(partitionStart, fileSize);
    return out;
}

} // namespace shuffle_test

#endif // CPP_OMNI_TEST_ARROW_COLUMNAR_TEST_UTIL_H
