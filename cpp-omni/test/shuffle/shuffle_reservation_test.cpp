/**
 * Copyright (C) 2020-2022. Huawei Technologies Co., Ltd. All rights reserved.
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with this
 * work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0.
 */

#include "gtest/gtest.h"
#include "../utils/test_utils.h"
#include "arrow_columnar_test_util.h"
#include "jni/OmniBlockAllocationListener.h"
#include "memory/AllocationListener.h"
#include "memory/omni_task_memory_pool.h"
#include "memory/OmniPoolAllocationListener.h"
#include "memory/reservation_denied.h"
#include "common/OmniStlAllocator.h"
#include "shuffle/arrow_frame.h"
#include "shuffle/arrow_row_deserializer.h"
#include "shuffle/omni_rss_push_client.h"

#include <chrono>
#include <condition_variable>
#include <cstdarg>
#include <functional>
#include <jni.h>
#include <map>
#include <mutex>
#include <sys/stat.h>
#include <thread>

#include <algorithm>
#include <cstring>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>

namespace {

TEST(OmniStlAllocatorTest, RejectsOverflowBeforeAllocating)
{
    OmniStlAllocator<int64_t> allocator;
    EXPECT_THROW(allocator.allocate(std::numeric_limits<std::size_t>::max()), std::bad_array_new_length);
    EXPECT_THROW(OmniStlAllocBytes(nullptr, std::numeric_limits<std::size_t>::max()), std::bad_alloc);
}

TEST(OmniStlAllocatorTest, NoPoolStorageRemainsUsable)
{
    std::vector<int64_t, OmniStlAllocator<int64_t>> values;
    for (int64_t i = 0; i < 100; ++i) {
        values.push_back(i);
    }
    for (int64_t i = 0; i < 100; ++i) {
        EXPECT_EQ(values[i], i);
    }
}

constexpr int64_t kMiB = int64_t{1} << 20;
std::string tmpTestingDir;
std::string tmpShuffleFilePath;

class ShuffleReservationTest : public testing::Test {
protected:
    static void SetUpTestSuite()
    {
        tmpTestingDir = s_shuffle_tests_dir;
        if (!IsFileExist(tmpTestingDir)) {
            mkdir(tmpTestingDir.c_str(), S_IRWXU | S_IRWXG | S_IROTH | S_IXOTH);
        }
    }

    void TearDown() override
    {
        if (IsFileExist(tmpShuffleFilePath)) {
            remove(tmpShuffleFilePath.c_str());
        }
    }
};

class CappedAllocationListener final : public gluten::AllocationListener {
public:
    explicit CappedAllocationListener(int64_t capacity) : capacity_(capacity) {}

    void allocationChanged(int64_t diff) override
    {
        ++callCount_;
        if (diff > 0 && current_ > capacity_ - diff) {
            throw std::runtime_error("test memory capacity exceeded");
        }
        current_ += diff;
        peak_ = std::max(peak_, current_);
    }

    int64_t currentBytes() override { return current_; }
    int64_t peakBytes() override { return peak_; }
    int64_t callCount() const { return callCount_; }

private:
    int64_t capacity_;
    int64_t current_{0};
    int64_t peak_{0};
    int64_t callCount_{0};
};

// While denyGrowth is set, denies growth above the usage it was set at, like Spark while it is
// spilling this task.
class DenyGrowthAllocationListener final : public gluten::AllocationListener {
public:
    void DenyGrowth(bool deny)
    {
        denyGrowth_ = deny;
        ceiling_ = current_;
    }

    void allocationChanged(int64_t diff) override
    {
        if (diff > 0 && denyGrowth_ && current_ + diff > ceiling_) {
            throw omniruntime::mem::ReservationDenied("test growth denied during reclaim");
        }
        current_ += diff;
    }

    int64_t currentBytes() override { return current_; }

private:
    bool denyGrowth_{false};
    int64_t ceiling_{0};
    int64_t current_{0};
};

class RejectFirstPositiveAllocationListener final : public gluten::AllocationListener {
public:
    void allocationChanged(int64_t diff) override
    {
        if (diff > 0 && !rejected_) {
            rejected_ = true;
            // The pool treats only ReservationDenied as an advisory denial;
            // any other exception is fatal by contract. Simulate the typed
            // Spark denial so the best-effort paths are exercised.
            throw omniruntime::mem::ReservationDenied("test speculative reservation denied");
        }
        current_ += diff;
        peak_ = std::max(peak_, current_);
    }

    int64_t currentBytes() override { return current_; }
    int64_t peakBytes() override { return peak_; }
    bool rejected() const { return rejected_; }

private:
    bool rejected_{false};
    int64_t current_{0};
    int64_t peak_{0};
};

std::unique_ptr<Splitter> MakeFixedWidthSplitter(
    int32_t numPartitions,
    const std::string &dataFile,
    omniruntime::mem::OmniTaskMemoryPool *pool)
{
    static int32_t inputVecTypeIds[] = {
        OMNI_BOOLEAN, OMNI_SHORT, OMNI_INT, OMNI_LONG, OMNI_DOUBLE};
    static uint32_t precisions[5] = {};
    static uint32_t scales[5] = {};
    InputDataTypes inputDataTypes;
    inputDataTypes.inputVecTypeIds = inputVecTypeIds;
    inputDataTypes.inputDataPrecisions = precisions;
    inputDataTypes.inputDataScales = scales;

    setenv("NATIVESQL_SPARK_LOCAL_DIRS", tmpTestingDir.c_str(), 1);
    auto options = SplitOptions::Defaults();
    options.buffer_size = 4096;
    options.compression_type = GetCompressionType("lz4");
    options.data_file = dataFile;
    return std::unique_ptr<Splitter>(Splitter::Make(
        "hash", inputDataTypes, 5, numPartitions, std::move(options), pool));
}

std::unique_ptr<Splitter> MakeWideLongSplitter(
    int32_t numPartitions,
    const std::string &dataFile,
    omniruntime::mem::OmniTaskMemoryPool *pool)
{
    static int32_t inputVecTypeIds[10] = {
        OMNI_LONG, OMNI_LONG, OMNI_LONG, OMNI_LONG, OMNI_LONG,
        OMNI_LONG, OMNI_LONG, OMNI_LONG, OMNI_LONG, OMNI_LONG};
    static uint32_t precisions[10] = {};
    static uint32_t scales[10] = {};
    InputDataTypes inputDataTypes;
    inputDataTypes.inputVecTypeIds = inputVecTypeIds;
    inputDataTypes.inputDataPrecisions = precisions;
    inputDataTypes.inputDataScales = scales;

    setenv("NATIVESQL_SPARK_LOCAL_DIRS", tmpTestingDir.c_str(), 1);
    auto options = SplitOptions::Defaults();
    options.buffer_size = 4096;
    options.compression_type = GetCompressionType("lz4");
    options.data_file = dataFile;
    return std::unique_ptr<Splitter>(Splitter::Make(
        "hash", inputDataTypes, 10, numPartitions, std::move(options), pool));
}

std::unique_ptr<Splitter> MakeVarcharSplitter(
    int32_t numPartitions,
    const std::string &dataFile,
    omniruntime::mem::OmniTaskMemoryPool *pool)
{
    static int32_t inputVecTypeIds[2] = {OMNI_VARCHAR, OMNI_LONG};
    static uint32_t precisions[2] = {256, 0};
    static uint32_t scales[2] = {};
    InputDataTypes inputDataTypes;
    inputDataTypes.inputVecTypeIds = inputVecTypeIds;
    inputDataTypes.inputDataPrecisions = precisions;
    inputDataTypes.inputDataScales = scales;

    setenv("NATIVESQL_SPARK_LOCAL_DIRS", tmpTestingDir.c_str(), 1);
    auto options = SplitOptions::Defaults();
    options.buffer_size = 4096;
    options.compression_type = GetCompressionType("uncompressed"); // CountColumnarRows reads raw frames
    options.data_file = dataFile;
    return std::unique_ptr<Splitter>(Splitter::Make(
        "hash", inputDataTypes, 2, numPartitions, std::move(options), pool));
}

VectorBatch *CreateVarcharBatch(int32_t numPartitions, int32_t numRows, int32_t width)
{
    auto *batch = new VectorBatch(numRows);
    auto *partitionIds = new Vector<int32_t>(numRows);
    auto *strings = new Vector<LargeStringContainer<std::string_view>>(numRows);
    auto *longs = new Vector<int64_t>(numRows);
    std::string value(width, 'v');
    const int32_t partitions = numPartitions > 0 ? numPartitions : 1;
    for (int32_t row = 0; row < numRows; ++row) {
        partitionIds->SetValue(row, row % partitions);
        const std::string digits = std::to_string(row);
        value.replace(0, digits.size(), digits);
        strings->SetValue(row, std::string_view(value));
        longs->SetValue(row, row);
    }
    batch->Append(partitionIds);
    batch->Append(strings);
    batch->Append(longs);
    return batch;
}

// Rows in a columnar shuffle data file: each batch is [4-byte size][file header][batch frame].
int64_t CountColumnarRows(const std::string &path)
{
    std::ifstream file(path, std::ios::binary | std::ios::ate);
    if (!file.is_open()) {
        return -1;
    }
    std::vector<uint8_t> bytes(static_cast<size_t>(file.tellg()));
    file.seekg(0);
    file.read(reinterpret_cast<char *>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    const auto size = static_cast<int64_t>(bytes.size());
    int64_t consumed = 0;
    int64_t rows = 0;
    while (consumed + 4 <= size) {
        consumed += 4;
        int64_t headerConsumed = 0;
        auto header = ReadFileHeader(bytes.data() + consumed, size - consumed, &headerConsumed);
        if (!header.ok()) {
            return -1;
        }
        consumed += headerConsumed;
        int64_t batchConsumed = 0;
        auto batch = ReadColumnarBatch(bytes.data() + consumed, size - consumed, (*header).schema, &batchConsumed);
        if (!batch.ok()) {
            return -1;
        }
        consumed += batchConsumed;
        rows += (*batch).rowCount;
    }
    return consumed == size ? rows : -1;
}

std::unique_ptr<Splitter> MakeIntLongSplitter(
    int32_t numPartitions,
    const std::string &dataFile,
    omniruntime::mem::OmniTaskMemoryPool *pool,
    int64_t taskOffHeapBytes)
{
    static int32_t inputVecTypeIds[2] = {OMNI_INT, OMNI_LONG};
    static uint32_t precisions[2] = {};
    static uint32_t scales[2] = {};
    InputDataTypes inputDataTypes;
    inputDataTypes.inputVecTypeIds = inputVecTypeIds;
    inputDataTypes.inputDataPrecisions = precisions;
    inputDataTypes.inputDataScales = scales;

    setenv("NATIVESQL_SPARK_LOCAL_DIRS", tmpTestingDir.c_str(), 1);
    auto options = SplitOptions::Defaults();
    options.buffer_size = 4096;
    options.compression_type = GetCompressionType("uncompressed"); // ForEachShuffledIntLongRow reads raw frames
    options.data_file = dataFile;
    options.task_offheap_bytes = taskOffHeapBytes;
    return std::unique_ptr<Splitter>(Splitter::Make(
        "hash", inputDataTypes, 2, numPartitions, std::move(options), pool));
}

// Row ids firstRow.. go to partition id % numPartitions. The INT column holds the id, null when
// nullEvery > 0 divides it; the LONG column holds 3 x id.
VectorBatch *CreateIntLongBatch(int32_t numPartitions, int32_t firstRow, int32_t numRows, int32_t nullEvery)
{
    auto *batch = new VectorBatch(numRows);
    auto *partitionIds = new Vector<int32_t>(numRows);
    auto *ints = new Vector<int32_t>(numRows);
    auto *longs = new Vector<int64_t>(numRows);
    const int32_t partitions = numPartitions > 0 ? numPartitions : 1;
    for (int32_t row = 0; row < numRows; ++row) {
        const int32_t id = firstRow + row;
        partitionIds->SetValue(row, id % partitions);
        if (nullEvery > 0 && id % nullEvery == 0) {
            ints->SetNull(row);
        } else {
            ints->SetValue(row, id);
        }
        longs->SetValue(row, int64_t{3} * id);
    }
    batch->Append(partitionIds);
    batch->Append(ints);
    batch->Append(longs);
    return batch;
}

// Calls visit(partition, id, intIsNull, intValue) for every row of an uncompressed INT/LONG shuffle
// data file, where id is the LONG value / 3. Returns the number of batches, or -1 when the file
// does not parse into the splitter's partition lengths.
int64_t ForEachShuffledIntLongRow(const std::string &path, const std::vector<int64_t> &partitionLengths,
    const std::function<void(int32_t, int64_t, bool, int32_t)> &visit)
{
    std::ifstream file(path, std::ios::binary | std::ios::ate);
    if (!file.is_open()) {
        return -1;
    }
    std::vector<uint8_t> bytes(static_cast<size_t>(file.tellg()));
    file.seekg(0);
    file.read(reinterpret_cast<char *>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    int64_t batches = 0;
    int64_t partitionStart = 0;
    for (int32_t pid = 0; pid < static_cast<int32_t>(partitionLengths.size()); ++pid) {
        const int64_t end = partitionStart + partitionLengths[pid];
        int64_t consumed = partitionStart;
        while (consumed < end) {
            consumed += 4;
            int64_t headerConsumed = 0;
            auto header = ReadFileHeader(bytes.data() + consumed, end - consumed, &headerConsumed);
            if (!header.ok()) {
                return -1;
            }
            consumed += headerConsumed;
            int64_t batchConsumed = 0;
            auto batch = ReadColumnarBatch(bytes.data() + consumed, end - consumed, (*header).schema, &batchConsumed);
            if (!batch.ok()) {
                return -1;
            }
            consumed += batchConsumed;
            ++batches;
            // Buffers: INT [validity][values], LONG [validity][values]. A null validity is all valid.
            const auto &buffers = (*batch).buffers;
            const uint8_t *intValidity = buffers[0] != nullptr ? buffers[0]->data() : nullptr;
            const auto *ints = reinterpret_cast<const int32_t *>(buffers[1]->data());
            const auto *longs = reinterpret_cast<const int64_t *>(buffers[3]->data());
            for (int32_t row = 0; row < (*batch).rowCount; ++row) {
                const bool isNull = intValidity != nullptr && (intValidity[row / 8] & (1u << (row % 8))) == 0;
                visit(pid, longs[row] / 3, isNull, ints[row]);
            }
        }
        if (consumed != end) {
            return -1;
        }
        partitionStart = end;
    }
    return partitionStart == static_cast<int64_t>(bytes.size()) ? batches : -1;
}

VectorBatch *CreateWideLongBatch(int32_t numPartitions, int32_t numRows)
{
    auto *batch = new VectorBatch(numRows);
    auto *partitionIds = new Vector<int32_t>(numRows);
    for (int32_t row = 0; row < numRows; ++row) {
        partitionIds->SetValue(row, numPartitions > 0 ? row % numPartitions : 0);
    }
    batch->Append(partitionIds);
    for (int32_t column = 0; column < 10; ++column) {
        auto *values = new Vector<int64_t>(numRows);
        for (int32_t row = 0; row < numRows; ++row) {
            values->SetValue(row, static_cast<int64_t>(column) * numRows + row);
        }
        batch->Append(values);
    }
    return batch;
}

int64_t CountColumnarRowsInBytes(const std::vector<uint8_t> &bytes)
{
    std::vector<ColumnarBatchBody> batches;
    if (!shuffle_test::ParseColumnarStream(bytes.data(), static_cast<int64_t>(bytes.size()), batches)) {
        return -1;
    }
    int64_t rows = 0;
    for (const auto &batch : batches) {
        rows += batch.rowCount;
    }
    return rows;
}

int64_t CountRowRowsInBytes(const std::vector<uint8_t> &bytes)
{
    const auto size = static_cast<int64_t>(bytes.size());
    int64_t offset = 0;
    int64_t rows = 0;
    while (offset < size) {
        if (size - offset < 4) return -1;
        uint32_t payloadSize = 0;
        std::memcpy(&payloadSize, bytes.data() + offset, 4);
        payloadSize = ((payloadSize & 0xFF) << 24) | ((payloadSize & 0xFF00) << 8) |
                      ((payloadSize & 0xFF0000) >> 8) | ((payloadSize & 0xFF000000) >> 24);
        offset += 4;
        if (payloadSize == 0 || static_cast<int64_t>(payloadSize) > size - offset) return -1;
        auto ctxR = RowShuffleParseInit(bytes.data() + offset, static_cast<int64_t>(payloadSize));
        if (!ctxR.ok()) return -1;
        auto ctx = std::move(*ctxR);
        if (!RowShuffleParseNextBatch(*ctx).ok()) {
            RowShuffleParseClose(std::move(ctx));
            return -1;
        }
        rows += ctx->rowCnt;
        RowShuffleParseClose(std::move(ctx));
        offset += static_cast<int64_t>(payloadSize);
    }
    return rows;
}

// Returns -1 when dirPath cannot be opened (distinguished from 0 = empty directory).
int CountDataFilesInDir(const std::string &dirPath)
{
    DIR *dir = opendir(dirPath.c_str());
    if (dir == nullptr) return -1;
    int count = 0;
    while (struct dirent *ent = readdir(dir)) {
        const std::string name = ent->d_name;
        if (name == "." || name == "..") continue;
        const std::string full = dirPath + "/" + name;
        struct stat st{};
        if (stat(full.c_str(), &st) != 0) continue;
        if (S_ISDIR(st.st_mode)) {
            const int sub = CountDataFilesInDir(full);
            if (sub < 0) {
                closedir(dir);
                return -1;
            }
            count += sub;
        } else if (name.size() >= 5 && name.compare(name.size() - 5, 5, ".data") == 0) {
            ++count;
        }
    }
    closedir(dir);
    return count;
}

// RAII guard for an isolated temp local-dir and NATIVESQL_SPARK_LOCAL_DIRS restoration.
class ScopedLocalDirEnv {
public:
    explicit ScopedLocalDirEnv(std::string dir) : dir_(std::move(dir))
    {
        if (const char *cur = std::getenv("NATIVESQL_SPARK_LOCAL_DIRS")) {
            hadPrev_ = true;
            prev_ = cur;
        }
        ResetDir();
        setenv("NATIVESQL_SPARK_LOCAL_DIRS", dir_.c_str(), 1);
    }
    ScopedLocalDirEnv(const ScopedLocalDirEnv &) = delete;
    ScopedLocalDirEnv &operator=(const ScopedLocalDirEnv &) = delete;
    ~ScopedLocalDirEnv()
    {
        DeletePathAll(dir_.c_str());
        if (hadPrev_) {
            setenv("NATIVESQL_SPARK_LOCAL_DIRS", prev_.c_str(), 1);
        } else {
            unsetenv("NATIVESQL_SPARK_LOCAL_DIRS");
        }
    }
    void ResetDir() const
    {
        DeletePathAll(dir_.c_str());
        mkdir(dir_.c_str(), S_IRWXU | S_IRWXG | S_IROTH | S_IXOTH);
    }
    const std::string &path() const { return dir_; }

private:
    std::string dir_;
    bool hadPrev_{false};
    std::string prev_;
};

// Wraps a real FileOutputStream to inject deterministic write/close failures after creating .data.
class FailingOutputStream final : public spark::OutputStream {
public:
    FailingOutputStream(std::unique_ptr<spark::OutputStream> inner, int failOnWriteCall, bool failOnClose)
        : inner_(std::move(inner)), failOnWriteCall_(failOnWriteCall), failOnClose_(failOnClose) {}
    uint64_t getLength() const override { return inner_->getLength(); }
    uint64_t getNaturalWriteSize() const override { return inner_->getNaturalWriteSize(); }
    const std::string &getName() const override { return inner_->getName(); }
    void write(const void *buf, size_t length) override
    {
        ++writeCalls_;
        if (failOnWriteCall_ > 0 && writeCalls_ == failOnWriteCall_) {
            throw std::runtime_error("injected spill write failure on call " + std::to_string(writeCalls_));
        }
        inner_->write(buf, length);
    }
    void close() override
    {
        inner_->close();
        if (failOnClose_) {
            throw std::runtime_error("injected spill close failure");
        }
    }

private:
    std::unique_ptr<spark::OutputStream> inner_;
    int failOnWriteCall_;
    bool failOnClose_;
    int writeCalls_{0};
};

// Simulated JNI transport for OmniRssPushClient: captures per-partition pushed bytes and
// optionally injects a Java exception on a chosen push call.
class FakeRssJniHarness {
public:
    struct ByteArrayBox {
        std::vector<uint8_t> data;
    };

    FakeRssJniHarness()
    {
        active_ = this;
        invoke_.GetEnv = [](JavaVM *, void **out, jint) -> jint {
            *out = &active_->env_;
            return JNI_OK;
        };
        vm_.functions = &invoke_;

        funcs_.NewGlobalRef = [](JNIEnv *, jobject obj) -> jobject { return obj; };
        funcs_.DeleteGlobalRef = [](JNIEnv *, jobject obj) {
            auto &boxes = active_->boxes_;
            auto it = std::find(boxes.begin(), boxes.end(), reinterpret_cast<ByteArrayBox *>(obj));
            if (it != boxes.end()) {
                delete *it;
                boxes.erase(it);
            }
        };
        funcs_.NewByteArray = [](JNIEnv *, jsize len) -> jbyteArray {
            auto *box = new ByteArrayBox{std::vector<uint8_t>(static_cast<size_t>(len), 0)};
            active_->boxes_.push_back(box);
            return reinterpret_cast<jbyteArray>(box);
        };
        funcs_.GetArrayLength = [](JNIEnv *, jarray arr) -> jsize {
            return static_cast<jsize>(reinterpret_cast<ByteArrayBox *>(arr)->data.size());
        };
        funcs_.GetByteArrayElements = [](JNIEnv *, jbyteArray arr, jboolean *isCopy) -> jbyte * {
            if (isCopy) *isCopy = JNI_FALSE;
            return reinterpret_cast<jbyte *>(reinterpret_cast<ByteArrayBox *>(arr)->data.data());
        };
        funcs_.ReleaseByteArrayElements = [](JNIEnv *, jbyteArray, jbyte *, jint) {};
        funcs_.SetByteArrayRegion = [](JNIEnv *, jbyteArray arr, jsize start, jsize len, const jbyte *buf) {
            auto *box = reinterpret_cast<ByteArrayBox *>(arr);
            std::memcpy(box->data.data() + start, buf, static_cast<size_t>(len));
        };
        funcs_.CallIntMethodV = [](JNIEnv *, jobject, jmethodID, va_list args) -> jint {
            const jint pid = va_arg(args, jint);
            auto arr = va_arg(args, jbyteArray);
            const jint size = va_arg(args, jint);
            return active_->HandlePush(pid, arr, size);
        };
        funcs_.ExceptionCheck = [](JNIEnv *) -> jboolean {
            return active_->pendingException_ ? JNI_TRUE : JNI_FALSE;
        };
        funcs_.ExceptionOccurred = [](JNIEnv *) -> jthrowable {
            return active_->pendingException_ ? reinterpret_cast<jthrowable>(&active_->dummyThrowable_) : nullptr;
        };
        funcs_.ExceptionClear = [](JNIEnv *) { active_->pendingException_ = false; };
        funcs_.FindClass = [](JNIEnv *, const char *) -> jclass {
            return reinterpret_cast<jclass>(&active_->dummyClass_);
        };
        funcs_.GetStaticMethodID = [](JNIEnv *, jclass, const char *, const char *) -> jmethodID {
            return reinterpret_cast<jmethodID>(&active_->dummyMethod_);
        };
        funcs_.CallStaticObjectMethodV = [](JNIEnv *, jclass, jmethodID, va_list) -> jobject {
            return reinterpret_cast<jobject>(&active_->dummyString_);
        };
        funcs_.GetStringUTFLength = [](JNIEnv *, jstring) -> jsize {
            return static_cast<jsize>(active_->errMsg_.size());
        };
        funcs_.GetStringLength = [](JNIEnv *, jstring) -> jsize {
            return static_cast<jsize>(active_->errMsg_.size());
        };
        funcs_.GetStringUTFRegion = [](JNIEnv *, jstring, jsize start, jsize len, char *out) {
            std::memcpy(out, active_->errMsg_.data() + start, static_cast<size_t>(len));
        };
        env_.functions = &funcs_;
    }

    ~FakeRssJniHarness()
    {
        for (auto *box : boxes_) delete box;
        boxes_.clear();
        active_ = nullptr;
    }

    std::shared_ptr<OmniRssPushClient> MakeClient()
    {
        return std::make_shared<OmniRssPushClient>(
            &vm_, reinterpret_cast<jobject>(&dummyPusher_), reinterpret_cast<jmethodID>(&dummyMethod_));
    }

    int failOnPushCall = -1; // 1-based push call index that fails; <= 0 disables
    int pushCount = 0;
    std::map<int32_t, std::vector<uint8_t>> partitionData;

private:
    jint HandlePush(jint pid, jbyteArray arr, jint size)
    {
        ++pushCount;
        if (failOnPushCall > 0 && pushCount == failOnPushCall) {
            pendingException_ = true;
            return 0;
        }
        auto *box = reinterpret_cast<ByteArrayBox *>(arr);
        auto &dst = partitionData[pid];
        dst.insert(dst.end(), box->data.begin(), box->data.begin() + size);
        return size;
    }

    static FakeRssJniHarness *active_;
    JNIInvokeInterface_ invoke_{};
    JNINativeInterface_ funcs_{};
    JavaVM vm_{};
    JNIEnv env_{};
    std::vector<ByteArrayBox *> boxes_;
    int dummyPusher_{0}, dummyThrowable_{0}, dummyClass_{0}, dummyMethod_{0}, dummyString_{0};
    bool pendingException_{false};
    std::string errMsg_{"injected rss push failure"};
};

FakeRssJniHarness *FakeRssJniHarness::active_ = nullptr;

} // namespace

TEST_F(ShuffleReservationTest, TeardownRetainsReservationWhenRepaymentFails)
{
    class ThrowingRepaymentListener final : public gluten::AllocationListener {
    public:
        bool rejectRepayment = false;
        int64_t current = 0;
        void allocationChanged(int64_t diff) override
        {
            if (diff < 0 && rejectRepayment) throw std::runtime_error("repayment failed");
            current += diff;
        }
        int64_t currentBytes() override { return current; }
    } listener;
    gluten::OmniPoolAllocationListener poolListenerBridge(listener);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
    tmpShuffleFilePath = tmpTestingDir + "/shuffle_teardown_repayment_failure";
    auto splitter = MakeFixedWidthSplitter(2, tmpShuffleFilePath, &pool);
    ASSERT_TRUE(pool.reserve(kMiB));
    listener.rejectRepayment = true;
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
    EXPECT_GT(pool.reservedBytes(), 0);
    EXPECT_EQ(pool.reservedBytes(), listener.current);
    listener.rejectRepayment = false;
    pool.releaseUnusedReservation();
    EXPECT_EQ(listener.current, 0);
}

TEST_F(ShuffleReservationTest, PreReservationAllowsQ78ShapedFixedWidthBatch)
{
    tmpShuffleFilePath = tmpTestingDir + "/shuffle_split_pre_reservation_q78_shape";
    CappedAllocationListener delegate(8 * kMiB);
    gluten::OmniBlockAllocationListener blockListener(&delegate);
    gluten::OmniPoolAllocationListener poolListenerBridge(blockListener);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
    auto splitter = MakeFixedWidthSplitter(48, tmpShuffleFilePath, &pool);

    auto *vb = CreateVectorBatch_5fixedCols_withPid(48, 999);
    EXPECT_NO_THROW(splitter->Split(*vb));
    EXPECT_GT(pool.currentBytes(), 0);
    EXPECT_LE(delegate.peakBytes(), 8 * kMiB);

    EXPECT_NO_THROW(splitter->Stop());
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
    EXPECT_EQ(delegate.currentBytes(), 0);
}

TEST_F(ShuffleReservationTest, PreReservationDenialIsBestEffort)
{
    tmpShuffleFilePath = tmpTestingDir + "/shuffle_split_pre_reservation_denied";
    RejectFirstPositiveAllocationListener delegate;
    gluten::OmniBlockAllocationListener blockListener(&delegate);
    gluten::OmniPoolAllocationListener poolListenerBridge(blockListener);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
    auto splitter = MakeFixedWidthSplitter(48, tmpShuffleFilePath, &pool);

    auto *vb = CreateVectorBatch_5fixedCols_withPid(48, 999);
    EXPECT_NO_THROW(splitter->Split(*vb));
    EXPECT_TRUE(delegate.rejected());

    EXPECT_NO_THROW(splitter->Stop());
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
    EXPECT_EQ(pool.reservedBytes(), 0);
    EXPECT_EQ(delegate.currentBytes(), 0);
}

TEST_F(ShuffleReservationTest, WidePreReservationDenialIsBestEffort)
{
    tmpShuffleFilePath = tmpTestingDir + "/shuffle_split_pre_reservation_wide_fixed";
    RejectFirstPositiveAllocationListener delegate;
    gluten::OmniBlockAllocationListener blockListener(&delegate);
    gluten::OmniPoolAllocationListener poolListenerBridge(blockListener);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
    auto splitter = MakeWideLongSplitter(48, tmpShuffleFilePath, &pool);

    auto *vb = CreateWideLongBatch(48, 999);
    EXPECT_NO_THROW(splitter->Split(*vb));
    EXPECT_TRUE(delegate.rejected());

    EXPECT_NO_THROW(splitter->Stop());
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
    EXPECT_EQ(pool.reservedBytes(), 0);
    EXPECT_EQ(delegate.currentBytes(), 0);
}

TEST_F(ShuffleReservationTest, AllowsWideFixedWidthFanoutAtEstimate)
{
    tmpShuffleFilePath = tmpTestingDir + "/shuffle_split_pre_reservation_wide_allowed";
    CappedAllocationListener delegate(16 * kMiB);
    gluten::OmniBlockAllocationListener blockListener(&delegate);
    gluten::OmniPoolAllocationListener poolListenerBridge(blockListener);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
    auto splitter = MakeWideLongSplitter(48, tmpShuffleFilePath, &pool);

    auto *vb = CreateWideLongBatch(48, 999);
    EXPECT_NO_THROW(splitter->Split(*vb));
    EXPECT_GT(pool.currentBytes(), 8 * kMiB);
    EXPECT_LE(delegate.peakBytes(), 16 * kMiB);

    EXPECT_NO_THROW(splitter->Stop());
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
    EXPECT_EQ(delegate.currentBytes(), 0);
}

TEST_F(ShuffleReservationTest, SkipsReserveWhenFixedBuffersHaveRoom)
{
    tmpShuffleFilePath = tmpTestingDir + "/shuffle_split_pre_reservation_reuse";
    CappedAllocationListener delegate(8 * kMiB);
    gluten::OmniBlockAllocationListener blockListener(&delegate);
    gluten::OmniPoolAllocationListener poolListenerBridge(blockListener);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
    auto splitter = MakeFixedWidthSplitter(48, tmpShuffleFilePath, &pool);

    EXPECT_NO_THROW(splitter->Split(*CreateVectorBatch_5fixedCols_withPid(48, 999)));
    const int64_t callsAfterFirstBatch = delegate.callCount();
    EXPECT_NO_THROW(splitter->Split(*CreateVectorBatch_5fixedCols_withPid(48, 999)));
    EXPECT_EQ(splitter->TotalBytesSpilled(), 0);
    EXPECT_LE(delegate.peakBytes(), 8 * kMiB);
    EXPECT_EQ(delegate.callCount(), callsAfterFirstBatch)
        << "reused buffers must retain bounded reservation headroom between batches";

    EXPECT_NO_THROW(splitter->Stop());
    EXPECT_EQ(pool.availableReservation(), 0)
        << "native stop must return batch-reuse headroom before the writer is destroyed";
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
    EXPECT_EQ(delegate.currentBytes(), 0);
}

TEST_F(ShuffleReservationTest, DestructorRepaysReservationWithoutStop)
{
    tmpShuffleFilePath = tmpTestingDir + "/shuffle_split_cancel_cleanup";
    CappedAllocationListener delegate(8 * kMiB);
    gluten::OmniBlockAllocationListener blockListener(&delegate);
    gluten::OmniPoolAllocationListener poolListenerBridge(blockListener);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
    auto splitter = MakeFixedWidthSplitter(48, tmpShuffleFilePath, &pool);

    EXPECT_NO_THROW(splitter->Split(*CreateVectorBatch_5fixedCols_withPid(48, 999)));
    EXPECT_GT(pool.currentBytes(), 0);
    EXPECT_GT(pool.reservedBytes(), 0);

    // Cancellation closes the native writer without a preceding Stop().  All
    // Arrow buffers must be destroyed before the writer returns its unused
    // Spark reservation, otherwise reservedBytes remains pinned until the
    // task-wide memory manager itself is destroyed.
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
    EXPECT_EQ(pool.reservedBytes(), 0);
    EXPECT_EQ(delegate.currentBytes(), 0);
}

TEST_F(ShuffleReservationTest, RowFanoutReservesForRowsInsteadOfColumnarCapacity)
{
    for (int partitions : {200, 2000}) {
        tmpShuffleFilePath = tmpTestingDir + "/shuffle_row_fanout_reservation";
        // Since 9e2a6071, SplitByRow honestly bills partition_rows pointer-array
        // bookkeeping (~32 MiB at 2000x2000) to the task pool in addition to
        // the 4 KiB per-partition arenas (~8 MiB) — still ~10x below the old
        // 655 MiB columnar estimate.
        const int64_t cap = partitions <= 200 ? 16 * kMiB : 64 * kMiB;
        CappedAllocationListener delegate(cap);
        gluten::OmniBlockAllocationListener blockListener(&delegate);
        gluten::OmniPoolAllocationListener poolListenerBridge(blockListener);
        omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
        auto splitter = MakeWideLongSplitter(partitions, tmpShuffleFilePath, &pool);
        // Touch every partition. The old columnar estimate requests roughly
        // 65/655 MiB, although each row arena starts with only a 4 KiB chunk.
        EXPECT_NO_THROW(splitter->SplitByRow(CreateWideLongBatch(partitions, partitions)));
        EXPECT_GT(pool.currentBytes(), 0);
        EXPECT_LE(delegate.peakBytes(), cap);
        EXPECT_NO_THROW(splitter->StopByRow());
        splitter.reset();
        EXPECT_EQ(pool.currentBytes(), 0);
        EXPECT_EQ(delegate.currentBytes(), 0);
    }
}

TEST_F(ShuffleReservationTest, RowFanoutLaterBatchesReserveFromObservedRowSize)
{
    // Only the first row batch is measured row by row; later batches size the
    // pre-reservation from the observed average row length. The result must
    // stay within the same bound and still drain to zero.
    tmpShuffleFilePath = tmpTestingDir + "/shuffle_row_fanout_estimate";
    constexpr int partitions = 200;
    CappedAllocationListener delegate(16 * kMiB);
    gluten::OmniBlockAllocationListener blockListener(&delegate);
    gluten::OmniPoolAllocationListener poolListenerBridge(blockListener);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
    auto splitter = MakeWideLongSplitter(partitions, tmpShuffleFilePath, &pool);
    for (int batch = 0; batch < 3; ++batch) {
        EXPECT_NO_THROW(splitter->SplitByRow(CreateWideLongBatch(partitions, partitions)));
    }
    EXPECT_GT(pool.currentBytes(), 0);
    EXPECT_LE(delegate.peakBytes(), 16 * kMiB);
    EXPECT_NO_THROW(splitter->StopByRow());
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
    EXPECT_EQ(delegate.currentBytes(), 0);
}

TEST_F(ShuffleReservationTest, ReclaimSpillBuildsBuffersOutsideTheTaskPool)
{
    // 64 partitions x 625 rows of 200-byte strings: 8 MiB of string bodies, below buffer_size, so
    // nothing has been cached before reclaim. Reclaim runs inside Spark's spill of this task with
    // no headroom left, so any growth of the task pool there is denied (mt_case q3 stage 9).
    tmpShuffleFilePath = tmpTestingDir + "/varchar-reclaim-spill";
    DenyGrowthAllocationListener delegate;
    gluten::OmniPoolAllocationListener poolListenerBridge(delegate);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
    constexpr int32_t kPartitions = 64;
    constexpr int32_t kBatches = 4;
    constexpr int32_t kRowsPerBatch = 10000;
    auto splitter = MakeVarcharSplitter(kPartitions, tmpShuffleFilePath, &pool);
    for (int32_t batch = 0; batch < kBatches; ++batch) {
        auto *vb = CreateVarcharBatch(kPartitions, kRowsPerBatch, 200);
        ASSERT_EQ(splitter->Split(*vb), 0);
    }

    // Spark spills a task when it has no headroom left: drop the split pre-reservation so any
    // growth during reclaim reaches the listener.
    pool.releaseUnusedReservation();
    const int64_t before = pool.currentBytes();
    const int64_t peakBefore = pool.peakBytes();
    ASSERT_GT(splitter->reclaimableBytes(), 0u);
    delegate.DenyGrowth(true);
    int64_t freed = 0;
    EXPECT_NO_THROW(freed = splitter->reclaim(1));
    EXPECT_GT(freed, 0);
    // Releasing the raw buffers covers the request, so the compressed segment stays in memory.
    EXPECT_GT(splitter->TotalBytesCached(), 0);
    EXPECT_EQ(splitter->TotalBytesSpilled(), 0);
    // No raw buffers are left, so the next request writes the segment to disk.
    EXPECT_NO_THROW(splitter->reclaim(1));
    delegate.DenyGrowth(false);
    EXPECT_EQ(splitter->TotalBytesSpilled(), splitter->TotalBytesCached());
    EXPECT_EQ(pool.peakBytes(), peakBefore) << "reclaim grew the task pool from " << before;
    EXPECT_GT(splitter->ReclaimSpillScratchPeakBytes(), 0);

    EXPECT_NO_THROW(splitter->Stop());
    EXPECT_EQ(CountColumnarRows(tmpShuffleFilePath), int64_t{kBatches} * kRowsPerBatch);
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
}

TEST_F(ShuffleReservationTest, ForeignThreadReclaimDoesNotWaitForReservationCallback)
{
    class CallbackListener final : public gluten::AllocationListener {
    public:
        std::function<void()> onBorrow;
        void allocationChanged(int64_t delta) override {
            if (delta > 0 && onBorrow) {
                auto callback = std::move(onBorrow);
                onBorrow = nullptr;
                callback();
            }
        }
    } listener;
    gluten::OmniPoolAllocationListener bridge(listener);
    omniruntime::mem::OmniTaskMemoryPool pool(&bridge);
    tmpShuffleFilePath = tmpTestingDir + "/foreign-reclaim-callback";
    auto splitter = MakeWideLongSplitter(2, tmpShuffleFilePath, &pool);
    std::mutex mutex;
    std::condition_variable cv;
    bool completed = false;
    bool completedDuringCallback = false;
    uint64_t estimate = 1;
    int64_t freed = 1;
    std::thread worker;
    listener.onBorrow = [&] {
        worker = std::thread([&] {
            estimate = splitter->reclaimableBytes();
            freed = splitter->reclaim(1);
            {
                std::lock_guard<std::mutex> lock(mutex);
                completed = true;
            }
            cv.notify_one();
        });
        std::unique_lock<std::mutex> lock(mutex);
        completedDuringCallback = cv.wait_for(lock, std::chrono::seconds(2), [&] { return completed; });
    };
    auto *batch = CreateWideLongBatch(2, 64);
    try {
        splitter->Split(*batch);
    } catch (...) {
        if (worker.joinable()) worker.join();
        throw;
    }
    if (worker.joinable()) worker.join();
    EXPECT_TRUE(completedDuringCallback);
    EXPECT_EQ(estimate, 0);
    EXPECT_EQ(freed, 0);
    splitter->Stop();
}

TEST_F(ShuffleReservationTest, SmallTaskShareGrowsPartitionBuffersWithRows)
{
    // Full buffers for 600 partitions are 600 x 4096 rows x 14 bytes = 34 MB, mostly empty after
    // one batch. That is more than a quarter of a 64 MB task share, so the buffers start small
    // instead; with no share known they stay full size.
    constexpr int32_t kPartitions = 600;
    for (const int64_t taskOffHeapBytes : {int64_t{0}, 64 * kMiB}) {
        tmpShuffleFilePath = tmpTestingDir + "/shuffle_growable_partition_buffers";
        CappedAllocationListener delegate(256 * kMiB);
        gluten::OmniBlockAllocationListener blockListener(&delegate);
        gluten::OmniPoolAllocationListener poolListenerBridge(blockListener);
        omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
        auto splitter = MakeIntLongSplitter(kPartitions, tmpShuffleFilePath, &pool, taskOffHeapBytes);
        ASSERT_EQ(splitter->Split(*CreateIntLongBatch(kPartitions, 0, 2 * kPartitions, 0)), 0);
        if (taskOffHeapBytes == 0) {
            EXPECT_GT(pool.currentBytes(), 16 * kMiB);
        } else {
            EXPECT_LT(pool.currentBytes(), 2 * kMiB);
        }
        EXPECT_NO_THROW(splitter->Stop());
        splitter.reset();
        EXPECT_EQ(pool.currentBytes(), 0);
    }
}

TEST_F(ShuffleReservationTest, GrowablePartitionBuffersKeepEveryRow)
{
    // 200 rows per partition per batch: each partition's rows go through buffer growth, nulls that
    // first appear when a buffer already holds rows, reclaims that keep segments in memory and one
    // that writes them to disk, and full buffers that are cached and replaced.
    tmpShuffleFilePath = tmpTestingDir + "/shuffle_growable_partition_rows";
    CappedAllocationListener delegate(256 * kMiB);
    gluten::OmniBlockAllocationListener blockListener(&delegate);
    gluten::OmniPoolAllocationListener poolListenerBridge(blockListener);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
    constexpr int32_t kPartitions = 50;
    constexpr int32_t kBatches = 30;
    constexpr int32_t kRowsPerBatch = 10000;
    constexpr int32_t kFirstBatchWithNulls = 5;
    constexpr int32_t kNullEvery = 7;
    auto splitter = MakeIntLongSplitter(kPartitions, tmpShuffleFilePath, &pool, kMiB);
    for (int32_t batch = 0; batch < kBatches; ++batch) {
        const int32_t nullEvery = batch < kFirstBatchWithNulls ? 0 : kNullEvery;
        ASSERT_EQ(splitter->Split(*CreateIntLongBatch(kPartitions, batch * kRowsPerBatch, kRowsPerBatch, nullEvery)), 0);
        if (batch == 12 || batch == 20 || batch == 25) {
            const int64_t cachedBefore = splitter->TotalBytesCached();
            ASSERT_GT(splitter->reclaim(1), 0);
            EXPECT_GT(splitter->TotalBytesCached(), cachedBefore);
        }
        if (batch == 20) {
            // Nothing but memory segments is left to reclaim: both go to disk.
            EXPECT_EQ(splitter->TotalBytesSpilled(), 0);
            ASSERT_GT(splitter->reclaim(1), 0);
            EXPECT_EQ(splitter->TotalBytesSpilled(), splitter->TotalBytesCached());
        }
    }
    // Stop() merges the evicted segments, the one still in memory and the live buffers.
    EXPECT_GT(splitter->TotalBytesSpilled(), 0);
    EXPECT_GT(splitter->TotalBytesCached(), splitter->TotalBytesSpilled());
    ASSERT_EQ(splitter->Stop(), 0);

    constexpr int64_t kRows = int64_t{kBatches} * kRowsPerBatch;
    std::vector<bool> seen(kRows, false);
    int64_t unexpected = 0;
    int64_t misplaced = 0;
    int64_t wrong = 0;
    const int64_t batches = ForEachShuffledIntLongRow(tmpShuffleFilePath, splitter->PartitionLengths(),
        [&](int32_t pid, int64_t id, bool isNull, int32_t value) {
            if (id < 0 || id >= kRows || seen[id]) {
                ++unexpected;
                return;
            }
            seen[id] = true;
            misplaced += id % kPartitions != pid;
            const bool nullExpected = id >= int64_t{kFirstBatchWithNulls} * kRowsPerBatch && id % kNullEvery == 0;
            wrong += isNull != nullExpected || (!isNull && value != id);
        });
    EXPECT_GT(batches, 0);
    EXPECT_EQ(unexpected, 0);
    EXPECT_EQ(misplaced, 0);
    EXPECT_EQ(wrong, 0);
    EXPECT_EQ(std::count(seen.begin(), seen.end(), true), kRows);
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
}

TEST_F(ShuffleReservationTest, PreReservationDenialFlushesSmallMemorySpillsBeforeDoSplit)
{
    // A small (< 8 MiB) memory_spills_ segment left behind by reclaim's worthEvicting
    // threshold must be evicted to disk when a subsequent Split pre-reservation is denied,
    // freeing local headroom before DoSplit locks the writer in NonReclaimableSection.
    tmpShuffleFilePath = tmpTestingDir + "/shuffle_pre_reserve_denial_flushes_mem_spills";
    DenyGrowthAllocationListener delegate;
    gluten::OmniPoolAllocationListener poolListenerBridge(delegate);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
    constexpr int32_t kPartitions = 4;
    constexpr int32_t kWarmupBatches = 10;
    constexpr int32_t kWarmupRowsPerBatch = 20000;
    constexpr int32_t kPartialRows = 16; // leaves partially-filled 4096-row live buffers so Tier 1 frees > 1 B
    constexpr int32_t kTightRows = 100;
    auto splitter = MakeIntLongSplitter(kPartitions, tmpShuffleFilePath, &pool, 0);

    int32_t nextRow = 0;
    for (int32_t b = 0; b < kWarmupBatches; ++b) {
        ASSERT_EQ(splitter->Split(*CreateIntLongBatch(kPartitions, nextRow, kWarmupRowsPerBatch, 0)), 0);
        nextRow += kWarmupRowsPerBatch;
    }
    ASSERT_EQ(splitter->Split(*CreateIntLongBatch(kPartitions, nextRow, kPartialRows, 0)), 0);
    nextRow += kPartialRows;

    pool.releaseUnusedReservation();
    ASSERT_GT(splitter->reclaim(1), 0);
    // Tier 1 serialized rows into a ~2.4 MiB in-memory segment without evicting to disk.
    EXPECT_EQ(splitter->TotalBytesSpilled(), 0);
    ASSERT_GT(pool.currentBytes(), kMiB);

    pool.releaseUnusedReservation();
    delegate.DenyGrowth(true);
    int splitRc = -1;
    EXPECT_NO_THROW(splitRc = splitter->Split(*CreateIntLongBatch(kPartitions, nextRow, kTightRows, 0)));
    EXPECT_EQ(splitRc, 0);
    nextRow += kTightRows;
    delegate.DenyGrowth(false);

    EXPECT_GT(splitter->TotalBytesSpilled(), 0);
    int stopRc = -1;
    EXPECT_NO_THROW(stopRc = splitter->Stop());
    EXPECT_EQ(stopRc, 0);

    const int64_t totalRows = nextRow;
    std::vector<bool> seen(static_cast<size_t>(totalRows), false);
    int64_t badRows = 0;
    const int64_t batches = ForEachShuffledIntLongRow(tmpShuffleFilePath, splitter->PartitionLengths(),
        [&](int32_t pid, int64_t id, bool isNull, int32_t value) {
            if (id < 0 || id >= totalRows || seen[id] || isNull || value != id || id % kPartitions != pid) {
                ++badRows;
                return;
            }
            seen[id] = true;
        });
    EXPECT_GT(batches, 0);
    EXPECT_EQ(badRows, 0);
    EXPECT_EQ(std::count(seen.begin(), seen.end(), true), totalRows);
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
}

TEST_F(ShuffleReservationTest, PreReservationAccountsForVarcharCacheGatherGrowth)
{
    // When DoSplit overflows a partition's fixed buffer and calls CacheVectorBatch(pid, true),
    // gathered binary buffers (~12 MiB here) must be covered by ReserveForSplit before
    // DoSplit enters NonReclaimableSection.
    class DenyInsideNrsListener final : public gluten::AllocationListener {
    public:
        const Splitter *splitter = nullptr;
        bool armed = false;
        int64_t current = 0;

        void allocationChanged(int64_t diff) override
        {
            if (diff > 0 && armed && splitter != nullptr && splitter->isInNonReclaimableSection()) {
                throw omniruntime::mem::ReservationDenied("unreserved allocation inside DoSplit NRS");
            }
            current += diff;
        }
        int64_t currentBytes() override { return current; }
    } delegate;

    tmpShuffleFilePath = tmpTestingDir + "/shuffle_pre_reserve_varchar_cache_gather";
    gluten::OmniBlockAllocationListener blockListener(&delegate);
    gluten::OmniPoolAllocationListener poolListenerBridge(blockListener);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
    constexpr int32_t kPartitions = 2;
    constexpr int32_t kRowsPerBatch = 6000; // 3000 rows/partition; 2nd batch crosses buffer_size=4096
    auto splitter = MakeVarcharSplitter(kPartitions, tmpShuffleFilePath, &pool);
    delegate.splitter = splitter.get();

    ASSERT_EQ(splitter->Split(*CreateVarcharBatch(kPartitions, kRowsPerBatch, 2048)), 0);
    pool.releaseUnusedReservation();

    delegate.armed = true;
    int splitRc = -1;
    EXPECT_NO_THROW(splitRc = splitter->Split(*CreateVarcharBatch(kPartitions, kRowsPerBatch, 2048)));
    EXPECT_EQ(splitRc, 0);
    delegate.armed = false;

    int stopRc = -1;
    EXPECT_NO_THROW(stopRc = splitter->Stop());
    EXPECT_EQ(stopRc, 0);
    EXPECT_EQ(CountColumnarRows(tmpShuffleFilePath), int64_t{2} * kRowsPerBatch);
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
    EXPECT_EQ(delegate.currentBytes(), 0);
}

TEST_F(ShuffleReservationTest, StopFlushesVarcharPartitionsWithoutTaskPoolAllocation)
{
    // Stop() runs inside NonReclaimableSection. Under overAcquiredMemoryRatio=0.0,
    // a full task pool has zero headroom left when writing final wide-varchar
    // partitions; WriteSplit() must gather one partition at a time in
    // reclaim_spill_pool_ without requesting any additional task-pool bytes.
    tmpShuffleFilePath = tmpTestingDir + "/shuffle_stop_varchar_no_pool_alloc";
    DenyGrowthAllocationListener delegate;
    gluten::OmniBlockAllocationListener blockListener(&delegate);
    gluten::OmniPoolAllocationListener poolListenerBridge(blockListener);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
    constexpr int32_t kPartitions = 64;
    constexpr int32_t kBatches = 4;
    constexpr int32_t kRowsPerBatch = 10000;
    auto splitter = MakeVarcharSplitter(kPartitions, tmpShuffleFilePath, &pool);
    for (int32_t batch = 0; batch < kBatches; ++batch) {
        ASSERT_EQ(splitter->Split(*CreateVarcharBatch(kPartitions, kRowsPerBatch, 200)), 0);
    }

    pool.releaseUnusedReservation();
    const int64_t peakBefore = pool.peakBytes();
    delegate.DenyGrowth(true);
    int stopRc = -1;
    EXPECT_NO_THROW(stopRc = splitter->Stop());
    delegate.DenyGrowth(false);
    EXPECT_EQ(stopRc, 0);
    EXPECT_EQ(pool.peakBytes(), peakBefore);
    EXPECT_GT(splitter->ReclaimSpillScratchPeakBytes(), 0);
    EXPECT_EQ(CountColumnarRows(tmpShuffleFilePath), int64_t{kBatches} * kRowsPerBatch);
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
    EXPECT_EQ(delegate.currentBytes(), 0);
}

TEST_F(ShuffleReservationTest, StopMergeSpilledFlushesVarcharPartitionsWithoutTaskPoolAllocation)
{
    // Same guarantee for MergeSpilled(): after an earlier disk spill followed by
    // additional buffered varchar rows, Stop() must gather remaining partitions
    // outside the task pool so an 8 MiB block reservation cannot be denied inside NRS.
    tmpShuffleFilePath = tmpTestingDir + "/shuffle_stop_merge_spilled_varchar_no_pool_alloc";
    DenyGrowthAllocationListener delegate;
    gluten::OmniBlockAllocationListener blockListener(&delegate);
    gluten::OmniPoolAllocationListener poolListenerBridge(blockListener);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolListenerBridge);
    constexpr int32_t kPartitions = 32;
    constexpr int32_t kRowsPerBatch = 10000;
    auto splitter = MakeVarcharSplitter(kPartitions, tmpShuffleFilePath, &pool);

    for (int32_t batch = 0; batch < 2; ++batch) {
        ASSERT_EQ(splitter->Split(*CreateVarcharBatch(kPartitions, kRowsPerBatch, 200)), 0);
    }
    pool.releaseUnusedReservation();
    splitter->TestForceSpill();
    EXPECT_GT(splitter->TotalBytesSpilled(), 0);

    for (int32_t batch = 0; batch < 2; ++batch) {
        ASSERT_EQ(splitter->Split(*CreateVarcharBatch(kPartitions, kRowsPerBatch, 200)), 0);
    }
    pool.releaseUnusedReservation();
    const int64_t peakBefore = pool.peakBytes();
    delegate.DenyGrowth(true);
    int stopRc = -1;
    EXPECT_NO_THROW(stopRc = splitter->Stop());
    delegate.DenyGrowth(false);
    EXPECT_EQ(stopRc, 0);
    EXPECT_EQ(pool.peakBytes(), peakBefore);
    EXPECT_EQ(CountColumnarRows(tmpShuffleFilePath), int64_t{4} * kRowsPerBatch);
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
    EXPECT_EQ(delegate.currentBytes(), 0);
}

TEST_F(ShuffleReservationTest, RssColumnarAndRowSpillZeroTaskPoolGrowth)
{
    // VG-02 + VG-04: both columnar SpillToRss/WriteSplitRss and row PushRowPartitionToRss
    // must avoid task-pool growth under DenyGrowth, drain bookkeeping before destruction,
    // and keep accounting consistent if a push throws.
    {
        FakeRssJniHarness rss;
        DenyGrowthAllocationListener delegate;
        gluten::OmniPoolAllocationListener poolBridge(delegate);
        omniruntime::mem::OmniTaskMemoryPool pool(&poolBridge);

        static int32_t typeIds[2] = {OMNI_VARCHAR, OMNI_LONG};
        static uint32_t prec[2] = {256, 0};
        static uint32_t scale[2] = {};
        InputDataTypes schema{typeIds, prec, scale};
        setenv("NATIVESQL_SPARK_LOCAL_DIRS", tmpTestingDir.c_str(), 1);
        auto options = SplitOptions::Defaults();
        options.buffer_size = 4096;
        options.compression_type = GetCompressionType("uncompressed");
        options.rss_mode = true;
        constexpr int32_t kPartitions = 8;
        constexpr int32_t kRowsPerBatch = 1000;
        std::unique_ptr<Splitter> splitter(
            Splitter::Make("hash", schema, 2, kPartitions, std::move(options), &pool));
        splitter->SetRssPushClient(rss.MakeClient());

        // Two consecutive self-spills + final Stop(), each under DenyGrowth(true).
        for (int round = 0; round < 2; ++round) {
            ASSERT_EQ(splitter->Split(*CreateVarcharBatch(kPartitions, kRowsPerBatch, 128)), 0);
            pool.releaseUnusedReservation();
            const int64_t peak = pool.peakBytes();
            delegate.DenyGrowth(true);
            EXPECT_GT(splitter->reclaim(1), 0);
            delegate.DenyGrowth(false);
            EXPECT_EQ(pool.peakBytes(), peak);
        }
        ASSERT_EQ(splitter->Split(*CreateVarcharBatch(kPartitions, kRowsPerBatch, 128)), 0);
        pool.releaseUnusedReservation();
        const int64_t peakStop = pool.peakBytes();
        delegate.DenyGrowth(true);
        EXPECT_NO_THROW(splitter->Stop());
        delegate.DenyGrowth(false);
        EXPECT_EQ(pool.peakBytes(), peakStop);
        EXPECT_GT(splitter->ReclaimSpillScratchPeakBytes(), 0);

        int64_t totalRows = 0;
        for (int32_t pid = 0; pid < kPartitions; ++pid) {
            const int64_t pidRows = CountColumnarRowsInBytes(rss.partitionData[pid]);
            EXPECT_EQ(pidRows, int64_t{3} * (kRowsPerBatch / kPartitions));
            totalRows += pidRows;
        }
        EXPECT_EQ(totalRows, int64_t{3} * kRowsPerBatch);

        // Push exception path still releases all task-pool bytes cleanly.
        rss.failOnPushCall = rss.pushCount + 1;
        ASSERT_EQ(splitter->Split(*CreateVarcharBatch(kPartitions, 64, 64)), 0);
        EXPECT_THROW(splitter->Stop(), std::exception);
        splitter.reset();
        EXPECT_EQ(pool.currentBytes(), 0);
    }

    // Row RSS path (includes empty partitions and push failure bookkeeping trim).
    {
        FakeRssJniHarness rss;
        DenyGrowthAllocationListener delegate;
        gluten::OmniPoolAllocationListener poolBridge(delegate);
        omniruntime::mem::OmniTaskMemoryPool pool(&poolBridge);

        static int32_t typeIds[2] = {OMNI_VARCHAR, OMNI_LONG};
        static uint32_t prec[2] = {256, 0};
        static uint32_t scale[2] = {};
        InputDataTypes schema{typeIds, prec, scale};
        auto options = SplitOptions::Defaults();
        options.buffer_size = 1024;
        options.compression_type = GetCompressionType("uncompressed");
        options.rss_mode = true;
        constexpr int32_t kPartitions = 8;
        constexpr int32_t kActivePartitions = 4; // partitions 4..7 stay empty
        std::unique_ptr<Splitter> splitter(
            Splitter::Make("hash", schema, 2, kPartitions, std::move(options), &pool));
        splitter->SetRssPushClient(rss.MakeClient());

        ASSERT_EQ(splitter->SplitByRow(CreateVarcharBatch(kActivePartitions, 400, 64)), 0);
        pool.releaseUnusedReservation();
        int64_t peak = pool.peakBytes();
        delegate.DenyGrowth(true);
        EXPECT_GT(splitter->reclaim(1), 0);
        delegate.DenyGrowth(false);
        EXPECT_EQ(pool.peakBytes(), peak);
        // Reset() retains only the 4 KiB first chunk per active partition; empty partitions & bookkeeping are 0.
        EXPECT_EQ(splitter->reclaimableBytes(), 0u);
        EXPECT_EQ(pool.currentBytes(), int64_t{kActivePartitions} * 4096);

        ASSERT_EQ(splitter->SplitByRow(CreateVarcharBatch(kActivePartitions, 400, 64)), 0);
        pool.releaseUnusedReservation();
        peak = pool.peakBytes();
        delegate.DenyGrowth(true);
        EXPECT_NO_THROW(splitter->StopByRow());
        delegate.DenyGrowth(false);
        EXPECT_EQ(pool.peakBytes(), peak);
        // VG-04: drained completely before ~Splitter() runs (including empty partitions & arena chunks).
        EXPECT_EQ(pool.currentBytes(), 0);
        EXPECT_EQ(pool.reservedBytes(), 0);
        EXPECT_EQ(splitter->reclaimableBytes(), 0u);

        int64_t totalRows = 0;
        for (int32_t pid = 0; pid < kActivePartitions; ++pid) {
            const int64_t pidRows = CountRowRowsInBytes(rss.partitionData[pid]);
            EXPECT_EQ(pidRows, 200);
            totalRows += pidRows;
        }
        EXPECT_EQ(totalRows, 800);
        splitter.reset();

        // Fail on the 3rd partition push and verify outer RowBookkeepingTrimmer still trims.
        auto failOpts = SplitOptions::Defaults();
        failOpts.buffer_size = 1024;
        failOpts.compression_type = GetCompressionType("uncompressed");
        failOpts.rss_mode = true;
        std::unique_ptr<Splitter> failSplitter(
            Splitter::Make("hash", schema, 2, kPartitions, std::move(failOpts), &pool));
        failSplitter->SetRssPushClient(rss.MakeClient());
        ASSERT_EQ(failSplitter->SplitByRow(CreateVarcharBatch(kActivePartitions, 200, 64)), 0);
        const int64_t beforeFail = pool.currentBytes();
        rss.failOnPushCall = rss.pushCount + 3;
        EXPECT_THROW(failSplitter->StopByRow(), std::exception);
        EXPECT_LT(pool.currentBytes(), beforeFail);
        failSplitter.reset();
        EXPECT_EQ(pool.currentBytes(), 0);
    }
}

TEST_F(ShuffleReservationTest, ReclaimTier2EvictsCachedMemorySpillsWhenWorthEvicting)
{
    // VG-19: build an in-memory Tier 1 cache, then call reclaim with shortfall > 0
    // and cached >= worthEvicting to verify Tier 2 disk eviction, pool debit and readback.
    tmpShuffleFilePath = tmpTestingDir + "/shuffle_reclaim_tier2_worth_evicting";
    DenyGrowthAllocationListener delegate;
    gluten::OmniPoolAllocationListener poolBridge(delegate);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolBridge);
    constexpr int32_t kPartitions = 4;
    constexpr int32_t kWarmupBatches = 10;
    constexpr int32_t kRowsPerBatch = 20000;
    auto splitter = MakeIntLongSplitter(kPartitions, tmpShuffleFilePath, &pool, 0);

    int32_t nextRow = 0;
    for (int32_t b = 0; b < kWarmupBatches; ++b) {
        ASSERT_EQ(splitter->Split(*CreateIntLongBatch(kPartitions, nextRow, kRowsPerBatch, 0)), 0);
        nextRow += kRowsPerBatch;
    }
    ASSERT_EQ(splitter->Split(*CreateIntLongBatch(kPartitions, nextRow, 16, 0)), 0);
    nextRow += 16;

    pool.releaseUnusedReservation();
    ASSERT_GT(splitter->reclaim(1), 0);
    EXPECT_GT(splitter->TotalBytesCached(), 0);
    EXPECT_EQ(splitter->TotalBytesEvicted(), 0);
    EXPECT_EQ(splitter->TotalBytesSpilled(), 0);

    const int64_t cachedInPool = pool.currentBytes();
    ASSERT_GT(cachedInPool, kMiB);
    pool.releaseUnusedReservation();
    const int64_t peakBeforeTier2 = pool.peakBytes();
    delegate.DenyGrowth(true);
    const int64_t evictedFreed = splitter->reclaim(cachedInPool);
    delegate.DenyGrowth(false);

    EXPECT_GE(evictedFreed, cachedInPool);
    EXPECT_EQ(pool.peakBytes(), peakBeforeTier2);
    EXPECT_EQ(pool.currentBytes(), 0);
    EXPECT_GT(splitter->TotalBytesEvicted(), 0);
    EXPECT_EQ(splitter->TotalBytesSpilled(), splitter->TotalBytesEvicted());

    ASSERT_EQ(splitter->Split(*CreateIntLongBatch(kPartitions, nextRow, 100, 0)), 0);
    nextRow += 100;
    ASSERT_EQ(splitter->Stop(), 0);

    std::vector<bool> seen(static_cast<size_t>(nextRow), false);
    int64_t bad = 0;
    EXPECT_GT(ForEachShuffledIntLongRow(tmpShuffleFilePath, splitter->PartitionLengths(),
        [&](int32_t pid, int64_t id, bool isNull, int32_t value) {
            if (id < 0 || id >= nextRow || seen[id] || isNull || value != id || id % kPartitions != pid) {
                ++bad;
                return;
            }
            seen[id] = true;
        }), 0);
    EXPECT_EQ(bad, 0);
    EXPECT_EQ(std::count(seen.begin(), seen.end(), true), nextRow);
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
}

TEST_F(ShuffleReservationTest, PreReservationDenialCoexistingMemSpillsAndRawRowsDirectDiskSpill)
{
    // VG-08 + VG-03: when memory_spills_ and raw rows coexist and pre-reservation is denied,
    // old segments evict via EvictMemorySpills and raw rows stream straight to disk via
    // SpillToTmpFile(true) without staging into memory_spills_.
    ScopedLocalDirEnv localDir(tmpTestingDir + "/vg08_coexist_tmp");

    tmpShuffleFilePath = tmpTestingDir + "/shuffle_vg08_coexisting_direct_spill";
    DenyGrowthAllocationListener delegate;
    gluten::OmniPoolAllocationListener poolBridge(delegate);
    omniruntime::mem::OmniTaskMemoryPool pool(&poolBridge);
    constexpr int32_t kPartitions = 8;
    constexpr int32_t kActivePartitions = 6; // leave partitions 6..7 empty

    static int32_t typeIds[2] = {OMNI_INT, OMNI_LONG};
    static uint32_t prec[2] = {};
    static uint32_t scale[2] = {};
    InputDataTypes schema{typeIds, prec, scale};
    auto options = SplitOptions::Defaults();
    options.buffer_size = 4096;
    options.compression_type = GetCompressionType("uncompressed");
    options.data_file = tmpShuffleFilePath;
    std::unique_ptr<Splitter> splitter(
        Splitter::Make("hash", schema, 2, kPartitions, std::move(options), &pool));

    int32_t nextRow = 0;
    for (int32_t b = 0; b < 8; ++b) {
        ASSERT_EQ(splitter->Split(*CreateIntLongBatch(kActivePartitions, nextRow, 20000, 0)), 0);
        nextRow += 20000;
    }
    ASSERT_EQ(splitter->Split(*CreateIntLongBatch(kActivePartitions, nextRow, 16, 0)), 0);
    nextRow += 16;

    pool.releaseUnusedReservation();
    ASSERT_GT(splitter->reclaim(1), 0);
    ASSERT_EQ(splitter->TotalBytesSpilled(), 0);

    // Add fresh raw rows so both memory_spills_ and raw partition buffers are populated.
    ASSERT_EQ(splitter->Split(*CreateIntLongBatch(kActivePartitions, nextRow, 4000, 0)), 0);
    nextRow += 4000;
    const int64_t cachedBeforeDenial = splitter->TotalBytesCached();

    // Next batch overflows buffer_size=4096 per active partition (666 + 4096 > 4096), forcing
    // ReserveForSplit() to request a fresh quantized reservation that DenyGrowth rejects.
    const int32_t triggerRows = kActivePartitions * 4096;
    pool.releaseUnusedReservation();
    delegate.DenyGrowth(true);
    int splitRc = -1;
    EXPECT_NO_THROW(splitRc = splitter->Split(*CreateIntLongBatch(kActivePartitions, nextRow, triggerRows, 0)));
    delegate.DenyGrowth(false);
    ASSERT_EQ(splitRc, 0);
    nextRow += triggerRows;

    EXPECT_EQ(splitter->TotalBytesCached(), cachedBeforeDenial)
        << "raw rows must stream straight to disk rather than staging through SpillToMemory";
    EXPECT_GT(splitter->TotalBytesEvicted(), 0);
    EXPECT_GT(splitter->TotalBytesSpilled(), splitter->TotalBytesEvicted());
    ASSERT_EQ(splitter->spilled_tmp_files_info_.size(), 1u);
    EXPECT_EQ(splitter->spilled_tmp_files_info_.begin()->second.size(), static_cast<size_t>(kPartitions + 1));

    ASSERT_EQ(splitter->Stop(), 0);
    EXPECT_EQ(CountDataFilesInDir(localDir.path()), 0);

    std::vector<bool> seen(static_cast<size_t>(nextRow), false);
    int64_t bad = 0;
    EXPECT_GT(ForEachShuffledIntLongRow(tmpShuffleFilePath, splitter->PartitionLengths(),
        [&](int32_t pid, int64_t id, bool isNull, int32_t value) {
            if (id < 0 || id >= nextRow || seen[id] || isNull || value != id || id % kActivePartitions != pid) {
                ++bad;
                return;
            }
            seen[id] = true;
        }), 0);
    EXPECT_EQ(bad, 0);
    EXPECT_EQ(std::count(seen.begin(), seen.end(), true), nextRow);
    splitter.reset();
    EXPECT_EQ(pool.currentBytes(), 0);
}

TEST_F(ShuffleReservationTest, SpillWriteFailureLeavesNoOrphanDataFileAndPreservesMemorySpills)
{
    // VG-03 + VG-08 + B2: verify RAII temp cleanup, second-segment write/close failure
    // preserving source memory_spills_ offsets, and destructor cleanup of registered temp
    // files across (a) cancel without Stop, (b) old-segment ok + second spill open/write fail,
    // and (c) MergeSpilled read failure without touching options_.data_file.
    ScopedLocalDirEnv localDir(tmpTestingDir + "/vg03_vg08_failure_tmp");

    auto makeIsolatedSplitter = [&](const std::string &outPath,
                                    int32_t numPartitions,
                                    omniruntime::mem::OmniTaskMemoryPool *pool) {
        static int32_t typeIds[2] = {OMNI_INT, OMNI_LONG};
        static uint32_t prec[2] = {};
        static uint32_t scale[2] = {};
        InputDataTypes schema{typeIds, prec, scale};
        auto options = SplitOptions::Defaults();
        options.buffer_size = 4096;
        options.compression_type = GetCompressionType("uncompressed");
        options.data_file = outPath;
        return std::unique_ptr<Splitter>(
            Splitter::Make("hash", schema, 2, numPartitions, std::move(options), pool));
    };

    auto readFileString = [](const std::string &p) -> std::string {
        std::ifstream f(p, std::ios::binary);
        if (!f.is_open()) return {};
        return std::string((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
    };

    // 1) Columnar & row SpillToTmpFile* throw after creating .data -> RAII guard unlinks it.
    {
        omniruntime::mem::OmniTaskMemoryPool pool(nullptr);
        auto splitter = makeIsolatedSplitter(tmpTestingDir + "/fail_col", 4, &pool);
        ASSERT_EQ(splitter->Split(*CreateIntLongBatch(4, 0, 128, 0)), 0);
        std::vector<DataTypePtr> emptyTypes;
        splitter->SetInputDataTypes(emptyTypes);
        EXPECT_THROW(splitter->SpillToTmpFile(true), std::runtime_error);
        EXPECT_TRUE(splitter->spilled_tmp_files_info_.empty());
        EXPECT_EQ(CountDataFilesInDir(localDir.path()), 0);
    }
    {
        omniruntime::mem::OmniTaskMemoryPool pool(nullptr);
        auto splitter = makeIsolatedSplitter(tmpTestingDir + "/fail_row", 4, &pool);
        ASSERT_EQ(splitter->SplitByRow(CreateIntLongBatch(4, 0, 128, 0)), 0);
        std::vector<DataTypePtr> emptyTypes;
        splitter->SetInputDataTypes(emptyTypes);
        EXPECT_THROW(splitter->SpillToTmpFileByRow(true), std::runtime_error);
        EXPECT_TRUE(splitter->spilled_tmp_files_info_.empty());
        EXPECT_EQ(CountDataFilesInDir(localDir.path()), 0);
    }

    // 2) EvictMemorySpills fails on 2nd segment write and on close -> .data removed and
    //    source memory_spills_ offsets remain intact for subsequent Stop() readback.
    {
        localDir.ResetDir();
        tmpShuffleFilePath = tmpTestingDir + "/evict_fail_preserve";
        omniruntime::mem::OmniTaskMemoryPool pool(nullptr);
        auto splitter = makeIsolatedSplitter(tmpShuffleFilePath, 4, &pool);

        int32_t nextRow = 0;
        for (int seg = 0; seg < 2; ++seg) {
            ASSERT_EQ(splitter->Split(*CreateIntLongBatch(4, nextRow, 8000, 0)), 0);
            nextRow += 8000;
            ASSERT_GT(splitter->reclaim(1), 0);
        }
        ASSERT_EQ(splitter->TotalBytesEvicted(), 0);
        const int64_t cached = pool.currentBytes();
        ASSERT_GT(cached, 0);

        // Inject failure on 2nd segment write (after 1st segment was written to disk).
        splitter->TestSetSpillFileOpener([](const std::string &path) {
            return std::make_unique<FailingOutputStream>(spark::writeLocalFile(path), 2, false);
        });
        EXPECT_THROW(splitter->reclaim(cached), std::runtime_error);
        EXPECT_EQ(splitter->TotalBytesEvicted(), 0);
        EXPECT_EQ(splitter->TotalBytesSpilled(), 0);
        EXPECT_EQ(CountDataFilesInDir(localDir.path()), 0);

        // Inject failure on close (after both segments were written to disk).
        splitter->TestSetSpillFileOpener([](const std::string &path) {
            return std::make_unique<FailingOutputStream>(spark::writeLocalFile(path), 0, true);
        });
        EXPECT_THROW(splitter->reclaim(cached), std::runtime_error);
        EXPECT_EQ(splitter->TotalBytesEvicted(), 0);
        EXPECT_EQ(splitter->TotalBytesSpilled(), 0);
        EXPECT_EQ(CountDataFilesInDir(localDir.path()), 0);

        splitter->TestSetSpillFileOpener(nullptr);
        ASSERT_EQ(splitter->Stop(), 0);
        EXPECT_EQ(CountDataFilesInDir(localDir.path()), 0);
        std::vector<bool> seen(static_cast<size_t>(nextRow), false);
        int64_t bad = 0;
        EXPECT_GT(ForEachShuffledIntLongRow(tmpShuffleFilePath, splitter->PartitionLengths(),
            [&](int32_t pid, int64_t id, bool isNull, int32_t value) {
                if (id < 0 || id >= nextRow || seen[id] || isNull || value != id || id % 4 != pid) {
                    ++bad;
                    return;
                }
                seen[id] = true;
            }), 0);
        EXPECT_EQ(bad, 0);
        EXPECT_EQ(std::count(seen.begin(), seen.end(), true), nextRow);
        splitter.reset();
        EXPECT_EQ(pool.currentBytes(), 0);
    }

    // 3a) B2: Registered spill file + skip Stop() -> destructor unlinks temp .data, keeps data_file.
    {
        localDir.ResetDir();
        tmpShuffleFilePath = tmpTestingDir + "/b2_cancel_after_spill";
        {
            std::ofstream sentinel(tmpShuffleFilePath, std::ios::binary | std::ios::trunc);
            sentinel << "keep-final-output";
        }
        omniruntime::mem::OmniTaskMemoryPool pool(nullptr);
        auto splitter = makeIsolatedSplitter(tmpShuffleFilePath, 4, &pool);
        ASSERT_EQ(splitter->Split(*CreateIntLongBatch(4, 0, 512, 0)), 0);
        ASSERT_EQ(splitter->SpillToTmpFile(true), 0);
        ASSERT_EQ(CountDataFilesInDir(localDir.path()), 1);

        splitter.reset(); // Skip Stop(), simulating task cancellation.
        EXPECT_EQ(CountDataFilesInDir(localDir.path()), 0);
        EXPECT_EQ(readFileString(tmpShuffleFilePath), "keep-final-output");
        DeletePathAll(tmpShuffleFilePath.c_str());
    }

    // 3b) B2: ReserveForSplit evicts old memory segment (ok), then 2nd spill open fails ->
    //     destructor unlinks the previously registered evicted file and leaves data_file intact.
    {
        localDir.ResetDir();
        tmpShuffleFilePath = tmpTestingDir + "/b2_second_spill_fail";
        {
            std::ofstream sentinel(tmpShuffleFilePath, std::ios::binary | std::ios::trunc);
            sentinel << "keep-final-output-b2b";
        }
        DenyGrowthAllocationListener delegate;
        gluten::OmniPoolAllocationListener poolBridge(delegate);
        omniruntime::mem::OmniTaskMemoryPool pool(&poolBridge);
        auto splitter = makeIsolatedSplitter(tmpShuffleFilePath, 4, &pool);

        int32_t nextRow = 0;
        for (int b = 0; b < 6; ++b) {
            ASSERT_EQ(splitter->Split(*CreateIntLongBatch(4, nextRow, 20000, 0)), 0);
            nextRow += 20000;
        }
        ASSERT_EQ(splitter->Split(*CreateIntLongBatch(4, nextRow, 16, 0)), 0);
        nextRow += 16;
        pool.releaseUnusedReservation();
        ASSERT_GT(splitter->reclaim(1), 0);

        ASSERT_EQ(splitter->Split(*CreateIntLongBatch(4, nextRow, 4000, 0)), 0);
        nextRow += 4000;

        int openCount = 0;
        splitter->TestSetSpillFileOpener([&](const std::string &path) -> std::unique_ptr<spark::OutputStream> {
            ++openCount;
            if (openCount == 2) {
                throw std::runtime_error("injected second spill open failure");
            }
            return spark::writeLocalFile(path);
        });
        pool.releaseUnusedReservation();
        delegate.DenyGrowth(true);
        std::unique_ptr<VectorBatch> triggerVb(CreateIntLongBatch(4, nextRow, 4 * 4096, 0));
        EXPECT_THROW(splitter->Split(*triggerVb), std::runtime_error);
        delegate.DenyGrowth(false);
        EXPECT_EQ(openCount, 2);
        EXPECT_EQ(CountDataFilesInDir(localDir.path()), 1);

        splitter.reset();
        EXPECT_EQ(CountDataFilesInDir(localDir.path()), 0);
        EXPECT_EQ(readFileString(tmpShuffleFilePath), "keep-final-output-b2b");
        EXPECT_EQ(pool.currentBytes(), 0);
        DeletePathAll(tmpShuffleFilePath.c_str());
    }

    // 3c) B2: MergeSpilled fails reading one temp file -> destructor cleans all remaining temp files
    //     without deleting options_.data_file.
    {
        localDir.ResetDir();
        tmpShuffleFilePath = tmpTestingDir + "/b2_merge_read_fail";
        omniruntime::mem::OmniTaskMemoryPool pool(nullptr);
        auto splitter = makeIsolatedSplitter(tmpShuffleFilePath, 4, &pool);

        ASSERT_EQ(splitter->Split(*CreateIntLongBatch(4, 0, 512, 0)), 0);
        splitter->TestForceSpill();
        ASSERT_EQ(splitter->spilled_tmp_files_info_.size(), 1u);
        const std::string firstTmpData = splitter->spilled_tmp_files_info_.begin()->first + ".data";

        ASSERT_EQ(splitter->Split(*CreateIntLongBatch(4, 512, 8000, 0)), 0);
        ASSERT_GT(splitter->reclaim(1), 0);
        const int64_t cached = pool.currentBytes();
        ASSERT_GT(cached, 0);
        ASSERT_GT(splitter->reclaim(cached), 0); // EvictMemorySpills registers a 2nd temp file
        ASSERT_EQ(CountDataFilesInDir(localDir.path()), 2);

        // Remove the first spill file so MergeSpilled throws when mmap'ing it.
        ASSERT_EQ(::unlink(firstTmpData.c_str()), 0);
        ASSERT_EQ(CountDataFilesInDir(localDir.path()), 1);
        EXPECT_THROW(splitter->Stop(), std::runtime_error);
        EXPECT_EQ(CountDataFilesInDir(localDir.path()), 1);

        splitter.reset();
        EXPECT_EQ(CountDataFilesInDir(localDir.path()), 0);
        EXPECT_TRUE(IsFileExist(tmpShuffleFilePath));
        EXPECT_EQ(pool.currentBytes(), 0);
    }
}
