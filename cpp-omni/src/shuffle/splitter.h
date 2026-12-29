/**
 * Copyright (C) 2020-2022. Huawei Technologies Co., Ltd. All rights reserved.
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef CPP_SPLITTER_H
#define CPP_SPLITTER_H

#include <vector/vector_common.h>
#include <cstring>
#include <vector>
#include <chrono>
#include <memory>
#include <optional>
#include <list>
#include <atomic>
#include <functional>
#include <mutex>
#include <stdio.h>
#include <fcntl.h>
#include <unistd.h>

#include "type.h"
#include "shuffle/arrow_frame.h"
#include "../io/ColumnWriter.hh"
#include "../common/common.h"
#include "vector/omni_row.h"
#include "shuffle/omni_arrow_memory_pool.h"
#include <arrow/buffer.h>
#include "operator/spillable_operator.h"

// Forward declaration for TransferSpilledSegments
class ArrowOutputStream;
class OmniRssPushClient;

// Per-task pool forward decls.
// Splitter stores `OmniTaskMemoryPool*` (decoded from the nmmHandle in
// nativeMake) and a pool-bound `Allocator*` so each `partition_arena_`
// SimpleArenaAllocator binds to the same pool as the rest of the task.
// Forward decl block keeps splitter.h cheap to include — no full
// `omni_task_memory_pool.h` pull here.
namespace omniruntime { namespace mem {
class OmniTaskMemoryPool;
class Allocator;
}}

using namespace std;
using namespace spark;
using namespace omniruntime::vec;
using namespace omniruntime::type;

// Arrow 化后的列式缓存批：一个缓存批 = 一帧，持有各列 arrow::Buffer 列表
// 定宽列 buffers 顺序 = [validity?][values]（validity 仅在该列含 null 时存在，全有效置 nullptr）
struct ArrowColumnarCachedBatch {
    int32_t rowCount = 0;
    std::vector<std::shared_ptr<arrow::Buffer>> buffers;   // 按列 schema 顺序、复杂类型递归展开
};

// =====================================================================================
// ComplexColumnAccumulator: 复杂类型列在一个分区中的 Arrow buffer 增量累积器（方案 C）
// 递归持有 offsets / validity / child values 及写入游标，多批数据首尾接续追加，
// 消除 MergeArrowBufferLists 合并步骤。
// =====================================================================================
struct ComplexColumnAccumulator {
    enum class Kind { FIXED, VARLEN, LIST, MAP, STRUCT, ROOT };

    // --- 物理缓冲（nullptr = 该层级无此 buffer）---
    std::shared_ptr<arrow::ResizableBuffer> offsets;    // int32 offsets（LIST/MAP/变长 child 有；STRUCT/定宽 child 无）
    std::shared_ptr<arrow::ResizableBuffer> validity;   // Arrow validity bitmap（bit=1=valid，全有效时 nullptr）
    std::shared_ptr<arrow::ResizableBuffer> values;     // 定宽 child 值缓冲 或 变长 child 串体缓冲（叶子节点才有）

    // --- 写入游标 ---
    int64_t rowCursor = 0;          // 已写入行数
    int64_t elemCursor = 0;         // 已写入子元素总数（LIST/MAP offsets 基址）
    int64_t valueBytesCursor = 0;   // 变长 child 串体已写字节数

    // --- 递归子节点 ---
    std::vector<std::unique_ptr<ComplexColumnAccumulator>> children;

    // --- 列元数据 ---
    Kind kind = Kind::ROOT;
    int32_t fixedElemSize = 0;      // kind==FIXED 时为元素字节数

    // --- 内存池（所有节点共享 splitter 的 arrow_pool_）---
    arrow::MemoryPool* pool = nullptr;

    // --- 预分配行容量上限（通常 = options_.buffer_size）---
    int32_t rowCapacity = 0;

    // --- 方法 ---
    void Init(const DataTypePtr& dataType, int32_t bufferSize, arrow::MemoryPool* arrowPool);
    void EnsureOffsetsCapacity(int64_t needEntries);
    void EnsureValidityCapacity(int64_t needBits);
    void EnsureValuesCapacity(int64_t needBytes);
    void AppendValidBit(bool isValid);
    void CollectBuffers(std::vector<std::shared_ptr<arrow::Buffer>>& out,
                        arrow::MemoryPool* allocPool = nullptr,
                        bool shrinkToFit = true);
    void CollectEmptyBuffers(std::vector<std::shared_ptr<arrow::Buffer>>& out,
                             int32_t numRows,
                             arrow::MemoryPool* allocPool = nullptr);
    void Reset();
    void Release();
};

class Splitter : public omniruntime::op::SpillableOperator {
    class NonReclaimableSection {
    public:
        explicit NonReclaimableSection(Splitter *splitter) : splitter_(splitter)
        {
            splitter_->nonReclaimableDepth_.fetch_add(1, std::memory_order_acq_rel);
        }
        ~NonReclaimableSection()
        {
            splitter_->nonReclaimableDepth_.fetch_sub(1, std::memory_order_acq_rel);
        }
    private:
        Splitter *splitter_;
    };

    virtual int DoSplit(VectorBatch& vb);

    // reclaimCachePool != nullptr: cache each partition with that pool right before writing it.
    int WriteDataFileArrow(arrow::MemoryPool *reclaimCachePool = nullptr);

    // `scratchPool` builds each batch outside the task pool; a reclaim passes one because the
    // task pool has no headroom left while it spills.
    int WriteDataFileArrowByRow(OmniMemoryPoolAdapter *scratchPool = nullptr);

    void CaculateSpilledTmpFilePartitionOffsets(std::vector<uint64_t> &offsets);

    int SplitComplexColumns(VectorBatch& vb);

    // --- 方案 C: 复杂类型增量直接写入 accumulator (替代 Serialize*ToArrow + MergeArrowBufferLists) ---
    void AppendColumnToArrow(BaseVector *vector, std::vector<uint32_t> row_ids,
                             DataTypePtr dataType, ComplexColumnAccumulator& acc);
    void AppendFlatToArrow(BaseVector *vector, std::vector<uint32_t> row_ids,
                           ComplexColumnAccumulator& acc);
    void AppendStringToArrow(BaseVector *vector, std::vector<uint32_t> row_ids,
                             ComplexColumnAccumulator& acc);
    void AppendArrayToArrow(BaseVector *vector, std::vector<uint32_t> row_ids,
                            DataTypePtr dataType, ComplexColumnAccumulator& acc);
    void AppendMapToArrow(BaseVector *vector, std::vector<uint32_t> row_ids,
                          DataTypePtr dataType, ComplexColumnAccumulator& acc);
    void AppendRowToArrow(BaseVector *vector, std::vector<uint32_t> row_ids,
                          DataTypePtr dataType, ComplexColumnAccumulator& acc);

    // 将 Omni null bytes (byte!=0=null) 转为 Arrow validity bitmap (bit=1=valid, 取反)
    std::shared_ptr<arrow::Buffer> OmniNullsToArrowBitmap(
        const uint8_t* nullBytes, int32_t numRows, arrow::MemoryPool *pool = nullptr);

    int ComputeAndCountPartitionId(VectorBatch& vb, bool updateCachedCounts = true);

    int AllocatePartitionBuffers(int32_t partition_id, int32_t new_size);

    // Growable buffers keep their rows while they grow, up to buffer_size rows.
    bool GrowsInPlace(int32_t partition_id, int32_t rows) const;

    // Capacity, in rows, of the buffer that takes `rows` more rows once the current one is full.
    int32_t NextPartitionBufferRows(int32_t partition_id, int32_t rows) const;

    int GrowPartitionBuffers(int32_t partition_id, int32_t new_size);

    int SplitFixedWidthValueBuffer(VectorBatch& vb);

    int SplitFixedWidthValidityBuffer(VectorBatch& vb);

    int SplitBinaryArray(VectorBatch& vb);

    template<bool HasNull>
    void SplitBinaryVector(BaseVector *varcharVector, int col_schema);

    template<bool HasNull>
    void SplitStringViewVector(BaseVector *stringViewVector, int col_schema);

    // True when a flat StringView input vector may be kept in varcharVectorCache until cache
    // materialization (like a VARCHAR vector), so its payload is copied exactly once. Requires every
    // non-inline descriptor to point into the vector's own string buffer (kept alive by the vector)
    // and the buffer not to be much larger than the payload it backs. `retainedOverhead` returns the
    // extra bytes kept alive beyond the payload, for spill accounting.
    bool CanRetainStringViewSource(BaseVector *vector, uint64_t &retainedOverhead) const;

    template<bool HasNull>
    void SplitRetainedStringViewRows(BaseVector *stringViewVector, const StringView *flatValues, int col_schema);

    // bufferPool: where newly built buffers come from; nullptr means arrow_pool_.
    int CacheVectorBatch(int32_t partition_id, bool reset_buffers, arrow::MemoryPool *bufferPool = nullptr);

    void ToSplitterTypeId(int num_cols);

    void CastOmniToShuffleType(DataTypeId omniType, ShuffleTypeId shuffleType);

    void WriteFinalColumnar(bool mergeSpilled);

    void WriteFinalRow(bool mergeSpilled);

    // Task 15: mmap 零拷贝透传临时文件段（行/列共用），消除 C8 拷贝
    uint64_t TransferSpilledSegments(ArrowOutputStream& out,
                                 const std::string& tmpDataFilePath,
                                 uint64_t partitionOffset,
                                 uint64_t partitionSize);

    void WriteSplitRss();

    int SpillToRss();

    int32_t PushColumnarPartitionToRss(int32_t pid);

    void WriteSplitRssByRow();

    int SpillToRssByRow();

    int32_t PushRowPartitionToRss(int32_t pid);

    ArrowFileHeader BuildArrowHeader(ShuffleLayout layout) const;
    std::shared_ptr<ArrowOutputStream> MakeArrowOutputStream(
        std::unique_ptr<spark::OutputStream> outStream) const;
    std::shared_ptr<ArrowOutputStream> MakeArrowOutputStream(spark::OutputStream &outStream) const;
    void TransferSpilledTmpFilesForPartition(ArrowOutputStream &out, int32_t pid);
    void ResetColumnarBuffers(bool clearBatches = false);
    void ClearRowPartition(int32_t pid);
    int32_t FindComplexColIndex(int schemaColIdx) const;
    void WriteAndRegisterSpillTmpFile(bool byRow);
    void FinishRssPartitionPush(
        int32_t pid,
        ArrowOutputStream &arrowOut,
        const spark::MemoryOutputStream &memOut,
        int32_t written,
        std::chrono::steady_clock::time_point pushStart,
        const char *ctx);

    // Common structures for row formats and col formats
    bool isSpill = false;
    bool rss_mode_ = false;
    std::shared_ptr<OmniRssPushClient> rss_push_client_;
    int64_t total_push_time_ = 0;
    int64_t total_bytes_written_ = 0;
    int64_t total_bytes_spilled_ = 0;
    int64_t total_write_time_ = 0;
    int64_t total_spill_time_ = 0;
    int64_t total_spill_row_num_ = 0;

    // configured local dirs for spilled file
    int32_t dir_selection_ = 0;
    std::vector<int32_t> sub_dir_selection_;
    std::vector<std::string> configured_dirs_;

    // Data structures required to handle col formats
    int64_t total_compute_pid_time_ = 0;
    std::vector<int64_t> partition_lengths_;
    std::vector<int32_t> partition_id_; // 记录当前vb每一行的pid
    int32_t *partition_id_cnt_cur_; // 统计不同partition记录的行数(当前处理中的vb)
    uint64_t *partition_id_cnt_cache_; // 统计不同partition记录的行数，cache住的
    std::vector<uint32_t> row_offset_row_id_;
    std::vector<uint32_t> partition_used_;
    std::vector<uint32_t> partition_row_offset_base_;
    std::vector<SimpleArenaAllocator> partition_arena_;
    // StringView shuffle payloads: one contiguous copy per input vector (see SplitStringViewVector),
    // released together with varcharVectorCache in ReleaseVarcharVector. SimpleArenaAllocator has no
    // default ctor any more (it must be bound to an allocator), so this is built in Split_Init with the
    // same pool-bound allocator as partition_arena_.
    std::optional<SimpleArenaAllocator> string_view_payload_arena_;
    // Retain eligible StringView source vectors instead of copying their payload into
    // string_view_payload_arena_ (single copy at cache materialization). Executor env
    // OMNI_SHUFFLE_SV_RETAIN_SOURCE=0 restores the copy-per-input-vector path for A/B tests.
    bool retain_string_view_source_ = true;
    // A retained StringView buffer may back at most this multiple of the payload it carries (plus
    // retain_slack_bytes_) before copying the payload compactly becomes cheaper in memory than
    // keeping the whole buffer alive until the next cache materialization. Executor env
    // OMNI_SHUFFLE_SV_RETAIN_MAX_RATIO / OMNI_SHUFFLE_SV_RETAIN_SLACK_BYTES override them.
    // No slack by default: retained vectors live until spill or stop, and every StringView vector
    // starts with a 32KB buffer. A 64KB slack retained that buffer for every few-row batch (q24b
    // SF10000 hash-join output, ~13 rows per batch), so one task kept GBs of mostly empty buffers
    // and forced its shuffled hash join to spill.
    uint64_t retain_max_buffer_to_payload_ratio_ = 2;
    uint64_t retain_slack_bytes_ = 0;
    std::vector<uint32_t> string_view_row_offsets_;
    // column number
    uint32_t num_row_splited_; // cached row number
    uint64_t cached_vectorbatch_size_; // cache total vectorbatch size in bytes
    uint32_t *fixed_valueBuffer_size_; // 当前定长omniAlloc已经分配value内存大小byte
    uint32_t *fixed_nullBuffer_size_; // 当前定长omniAlloc已分配null内存大小byte
    // int32_t num_cache_vector_;
    std::vector<ShuffleTypeId> column_type_id_; // 各列映射SHUFFLE类型，schema列id序列
    std::vector<std::vector<uint8_t*>> partition_fixed_width_validity_addrs_;
    std::vector<std::vector<uint8_t*>> partition_fixed_width_value_addrs_; //
    std::vector<std::vector<std::vector<std::shared_ptr<Buffer>>>> partition_fixed_width_buffers_;
    std::vector<std::vector<std::shared_ptr<Buffer>>> partition_binary_builders_;
    std::vector<int32_t> fixed_width_array_idx_; // 记录各定长类型列的序号，VB 列id序列
    std::vector<int32_t> binary_array_idx_; //记录各变长类型列序号
    std::vector<int32_t> complex_type_array_idx_; // 记录各复杂类型列序号 (array, map, struct)
    // Schema-invariant inputs of EstimateSplitReservation(), computed once by
    // Split_Init() when the shuffle-typed schema is final: total fixed-width
    // value bytes added by one capacity unit, and the schema indices of the
    // SHUFFLE_BINARY columns whose VCLocation indexes grow per batch.
    uint64_t fixed_value_width_bytes_ = 0;
    // Set by Split_Init() when full partition buffers would not fit the task's
    // offheap share: buffers then start small and grow with the rows instead.
    bool growPartitionBuffers_ = false;
    std::vector<int32_t> binary_value_column_idx_;
    // Reusable scratch for EstimateSplitReservation(): the per-batch HasNull
    // flags of the fixed-width columns. Sized once in Split_Init() so the
    // estimator adds no per-batch heap allocation. Both call paths (Split and
    // SplitByRow) hold reclaimMutex_ across the reservation, so the scratch
    // reuse is serialized with its only writer.
    mutable std::vector<uint8_t> fixed_column_has_null_scratch_;
    // Row shuffle sizes its pre-reservation from the largest per-batch
    // average serialized row length written so far, instead of serializing
    // every row a second time just to measure it. Zero until the first row
    // batch is written; that first batch is still measured row by row.
    uint64_t row_estimate_max_avg_bytes_ = 0;
    int32_t *partition_buffer_size_; // 各分区的buffer大小
    int32_t *partition_buffer_idx_base_; //当前已缓存的各partition行数据记录，用于定位缓冲buffer当前可用位置
    int32_t *partition_buffer_idx_offset_; //split定长列时用于统计offset的临时变量
    uint32_t *partition_serialization_size_; // 记录序列化后的各partition大小，用于stop返回partition偏移 in bytes
    /*
     * varchar buffers:
     *  partition_array_buffers_[partition_id][col_id][varcharBatch_id]
     *
     */
    std::vector<std::vector<std::vector<VCBatchInfo>>> vc_partition_array_buffers_;

    // --- Arrow 化新增成员 (Task 9: 定宽列散列改 Arrow ResizableBuffer) ---
    std::shared_ptr<OmniMemoryPoolAdapter> arrow_pool_;                            // Arrow 内存统一记账适配器
    // A reclaim spill runs inside Spark's spill of this task, when the task pool has no headroom
    // left, so the buffers it builds to write a partition come from here: outside the task pool,
    // released as soon as that partition is written.
    Allocator unpooledAllocator_{nullptr};
    std::shared_ptr<OmniMemoryPoolAdapter> reclaim_spill_pool_;
    // Compressed partition segments kept in memory instead of a spill file. A
    // reclaim serializes the raw partition buffers (and the input string vectors
    // they reference) into the spill-file layout in memory, like Velox's cached
    // payloads, which is about a quarter of the raw bytes; only a later reclaim
    // that the raw buffers cannot serve writes these segments to disk.
    struct MemorySpillSegment {
        std::vector<uint8_t> data;
        std::vector<uint64_t> offsets; // num_partitions_ + 1 partition boundaries in data
    };
    std::vector<MemorySpillSegment> memory_spills_;
    int64_t memory_spill_bytes_ = 0;          // bytes of memory_spills_ charged to the task pool
    int64_t memory_spill_uncharged_ = 0;      // bytes of memory_spills_ not yet charged
    int64_t total_bytes_cached_ = 0;          // telemetry: bytes serialized into memory_spills_
    int64_t total_bytes_evicted_ = 0;         // telemetry: memory_spills_ bytes written to disk
    struct EvictedSpillFile {
        std::string path;
        std::vector<std::vector<uint64_t>> segments; // per segment: num_partitions_ + 1 file offsets
    };
    std::vector<EvictedSpillFile> evicted_spill_files_;
    int SpillToMemory();
    int64_t EvictMemorySpills();
    void ChargeMemorySpills();
    void UnchargeMemorySpills();
    std::vector<std::vector<std::shared_ptr<arrow::ResizableBuffer>>> partition_fixed_width_arrow_buffers_; // [col][pid] 定宽列 Arrow 值缓冲
    std::vector<std::vector<ArrowColumnarCachedBatch>> partition_arrow_batch_;     // [pid][batchIdx] Arrow 化缓存批

    // --- 方案 C: 复杂类型列在每个分区的增量累积器 ---
    // [partition_id][complex_col_idx] → unique_ptr<ComplexColumnAccumulator>
    std::vector<std::vector<std::unique_ptr<ComplexColumnAccumulator>>> partition_complex_accumulators_;

    // Data structures required to handle row formats
    std::vector<std::vector<std::unique_ptr<RowInfo>>> partition_rows; // pid : std::vector<row>
    RowBatch *array_partition_rows;
    std::vector<std::vector<RowBatch *>> partition_row_batch;
    std::vector<uint32_t> partition_row_batch_count;
    uint64_t total_input_size = 0; // total row size in bytes
    uint32_t expansion = 2; // expansion coefficient
    // Row shuffle keeps one RowInfo object and one pointer slot per buffered row
    // outside the partition arenas. These bytes are charged to the task pool
    // (accounting only; the memory itself stays with operator new).
    int64_t row_bookkeeping_bytes_ = 0;

    std::vector<DataTypePtr> inputDataTypes_;

    // Per-task pool decoded from the
    // nmmHandle JNI argument at nativeMake time. Non-owning; the Spark task
    // (via OmniNativeMemoryManager / OmniRuntime TaskResources) outlives the
    // Splitter. Used to construct pool-bound allocators for partition arenas
    // and any owned AlignedBuffers. nullptr means "no task pool was supplied"
    // (test path / legacy caller); arena allocations then fall back to the
    // bridge default-ctor allocator (Wave-4 deletes that path).
    omniruntime::mem::OmniTaskMemoryPool *taskMemoryPool_ = nullptr;

private:
    int64_t EstimateSplitReservation(VectorBatch& vb);
    int64_t RowBookkeepingBytes(bool includeCurrentBatch) const;
    void ChargeRowBookkeeping();
    // Pointer slots partition `pid` needs to take `incomingRows` more rows.
    uint64_t RowSlotCapacity(int32_t pid, uint64_t incomingRows) const;
    void TrimRowBookkeeping();
    struct RowBookkeepingTrimmer {
        Splitter *self;
        ~RowBookkeepingTrimmer() { self->TrimRowBookkeeping(); }
    };
    void ReserveForSplit(VectorBatch& vb, const char *site);

    // JNI supplies the full logical schema before the first batch. Direct C++
    // callers historically did not, which left complex/row serialization to
    // index an empty vector. Infer it once from the actual input batch for that
    // compatibility path; production takes only the already-populated check.
    void EnsureInputDataTypes(VectorBatch& vb);

    void BuildPartition2Row(int32_t row_count);

    void ReleaseVarcharVector()
    {
        std::set<BaseVector *>::iterator it;
        for (it = varcharVectorCache.begin(); it != varcharVectorCache.end(); it++) {
            delete *it;
        }
        varcharVectorCache.clear();
        // StringView payload copies have the same lifetime as the retained VARCHAR vectors.
        if (string_view_payload_arena_) {
            string_view_payload_arena_->Reset();
        }
    }

    void ReleaseVectorBatch(VectorBatch *vb)
    {
        int vectorCnt = vb->GetVectorCount();
        std::set<BaseVector *> vectorAddress; // vector deduplication
        for (int vecIndex = 0; vecIndex < vectorCnt; vecIndex++) {
            BaseVector *vector = vb->Get(vecIndex);
            // not varchar vector can be released;
            if (varcharVectorCache.find(vector) == varcharVectorCache.end() &&
                vectorAddress.find(vector) == vectorAddress.end()) {
                vectorAddress.insert(vector);
                delete vector;
            }
        }
        vectorAddress.clear();
        vb->ClearVectors();
        delete vb;
    }



    // Data structures required to handle col formats
    std::set<BaseVector *> varcharVectorCache;
    mutable std::recursive_mutex reclaimMutex_;
    std::atomic<int32_t> nonReclaimableDepth_{0};
    std::atomic_flag reclaimInProgress_ = ATOMIC_FLAG_INIT;
    bool registeredWithTaskPool_ = false;
    bool columnarMode_ = false;
    bool row_stopped_ = false;
    bool row_reservation_released_ = false;
    using SpillFileOpener = std::function<std::unique_ptr<spark::OutputStream>(const std::string &)>;
    SpillFileOpener spillFileOpener_;
    std::unique_ptr<spark::OutputStream> OpenSpillFile(const std::string &path) const;
    void CleanupSpilledTmpFilesNoexcept() noexcept;
public:
    // Common structures for row formats and col formats
    bool singlePartitionFlag = false;
    int32_t num_partitions_;
    SplitOptions options_;
    // 分区数
    int32_t num_fields_;
    InputDataTypes input_col_types;
    omniruntime::vec::VectorBatch *inputVecBatch = nullptr;
    std::map<std::string, std::vector<uint64_t>> spilled_tmp_files_info_;

    virtual int Split_Init();

    virtual int Split(VectorBatch& vb);

    virtual int SplitByRow(VectorBatch* vb);

    int Stop();

    int StopByRow();

    int SpillToTmpFile(bool inReclaim = false);

    int SpillToTmpFileByRow(bool inReclaim = false);

    uint64_t reclaimableBytes() const override;
    int64_t reclaim(int64_t targetBytes) override;
    bool isInNonReclaimableSection() const noexcept override
    {
        return nonReclaimableDepth_.load(std::memory_order_acquire) != 0;
    }
    omniruntime::op::Operator *operatorBase() noexcept override { return nullptr; }
    const char *reclaimableName() const noexcept override { return "ShuffleSplitter"; }

    void RegisterWithTaskPool();

    Splitter(InputDataTypes inputDataTypes,
             int32_t num_cols,
             int32_t num_partitions,
             SplitOptions options,
             bool flag,
             omniruntime::mem::OmniTaskMemoryPool *taskMemoryPool = nullptr);

    static Splitter *Make(
            const std::string &short_name,
            InputDataTypes inputDataTypes,
            int32_t num_cols,
            int num_partitions,
            SplitOptions options,
            omniruntime::mem::OmniTaskMemoryPool *taskMemoryPool = nullptr);

    // Non-owning accessor for the per-task pool. Used
    // by TransRowBatchFromVectorBatch and other splitter-internal allocators
    // to bind to the same pool as the rest of the task.
    omniruntime::mem::OmniTaskMemoryPool *GetTaskMemoryPool() const { return taskMemoryPool_; }

    std::string NextSpilledFileDir();

    int DeleteSpilledTmpFile();

    int64_t TotalBytesWritten() const { return total_bytes_written_; }

    int64_t TotalBytesSpilled() const { return total_bytes_spilled_; }
    int64_t TotalBytesCached() const { return total_bytes_cached_; }
    int64_t TotalBytesEvicted() const { return total_bytes_evicted_; }

    // Largest working memory a reclaim spill held outside the task pool. Reported only.
    int64_t ReclaimSpillScratchPeakBytes() const { return reclaim_spill_pool_->max_memory(); }

    // Testing helper: force spill and set isSpill flag so Stop() calls MergeSpilled()
    void TestForceSpill();
    void TestSetSpillFileOpener(SpillFileOpener opener) { spillFileOpener_ = std::move(opener); }

    int64_t TotalWriteTime() const { return total_write_time_; }

    int64_t TotalPushTime() const { return total_push_time_; }

    bool IsRssMode() const { return rss_mode_; }

    void SetRssPushClient(std::shared_ptr<OmniRssPushClient> client);

    int64_t TotalSpillTime() const { return total_spill_time_; }

    int64_t TotalComputePidTime() const { return total_compute_pid_time_; }

    // Arrow 化缓存批访问器 (Task 9)
    int64_t TotalCachedArrowRows() const {
        int64_t sum = 0;
        for (const auto& batches : partition_arrow_batch_)
            for (const auto& b : batches) sum += b.rowCount;
        return sum;
    }
    // Number of VARCHAR source vectors retained until cache materialization (test observability).
    size_t RetainedVarcharVectorCount() const { return varcharVectorCache.size(); }

    const std::vector<std::vector<ArrowColumnarCachedBatch>>& ArrowCachedBatches() const {
        return partition_arrow_batch_;
    }

    const std::vector<int64_t>& PartitionLengths() const { return partition_lengths_; }


    virtual ~Splitter();

private:
    void ReleaseOwnedState()
    {
        // Drop every pool-backed owner before returning the task's unused
        // reservation.  This path also covers cancellation, where Stop() never
        // got a chance to flush and clear the cached columnar batches.
        ReleaseVarcharVector();
        partition_rows.clear();
        TrimRowBookkeeping();
	partition_arrow_batch_.clear();
	partition_fixed_width_arrow_buffers_.clear();
	partition_complex_accumulators_.clear();
	vc_partition_array_buffers_.clear();
	partition_arena_.clear();
	delete[] partition_id_cnt_cur_;
	delete[] partition_id_cnt_cache_;
	delete[] partition_buffer_size_;
	delete[] partition_buffer_idx_base_;
	delete[] partition_buffer_idx_offset_;
	delete[] partition_serialization_size_;
	delete[] fixed_valueBuffer_size_;
	delete[] fixed_nullBuffer_size_;
	partition_fixed_width_buffers_.clear();
	partition_binary_builders_.clear();
	CleanupSpilledTmpFilesNoexcept();
	spilled_tmp_files_info_.clear();
	memory_spills_.clear();
	evicted_spill_files_.clear();
    }

public:

    omniruntime::vec::VectorBatch *GetInputVecBatch()
    {
        return inputVecBatch;
    }

    void SetInputVecBatch(omniruntime::vec::VectorBatch *inVecBatch)
    {
        inputVecBatch = inVecBatch;
    }

    void SetInputDataTypes(std::vector<DataTypePtr>& inputDataTypes)
    {
        inputDataTypes_ = inputDataTypes;
    }

    // no need to clear memory when exception, so we have to reset
    void ResetInputVecBatch()
    {
        inputVecBatch = nullptr;
    }
};


#endif // CPP_SPLITTER_H
