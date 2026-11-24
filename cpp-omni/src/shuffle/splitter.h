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
#include <list>
#include <stdio.h>
#include <fcntl.h>
#include <unistd.h>

#include "type.h"
#include "../io/ColumnWriter.hh"
#include "../common/common.h"
#include "omni_rss_push_client.h"
#include "vec_data.pb.h"
#include "google/protobuf/io/zero_copy_stream_impl.h"
#include "vector/omni_row.h"
#include "vector/mixed_vector.h"

using namespace std;
using namespace spark;
using namespace google::protobuf::io;
using namespace omniruntime::vec;
using namespace omniruntime::type;

struct SplitRowInfo {
    uint32_t copyedRow = 0;
    uint32_t onceCopyRow = 0;
    uint64_t remainCopyRow = 0;
    vector<uint32_t> cacheBatchIndex; // 记录各定长列的溢写Batch下标
    vector<uint32_t> cacheBatchCopyedLen; // 记录各定长列的溢写Batch内部偏移
};

class Splitter {
    // Borrows partition row indices, or owns coalesced child-element ranges.
    // Serialization consumes selections before the input batch is released.
    class RowSelection {
        struct Range { uint32_t offset; uint32_t count; };
    public:
        RowSelection() = default;
        RowSelection(const uint32_t *indices, uint32_t count) : indices_(indices), count_(count) {}

        uint32_t size() const { return count_; }

        bool SingleRangeStart(uint32_t &start) const
        {
            if (ranges_.size() != 1) return false;
            start = ranges_.front().offset;
            return true;
        }

        void AddRange(uint32_t offset, uint32_t count)
        {
            if (count == 0) return;
            if (!ranges_.empty() && ranges_.back().offset + ranges_.back().count == offset) {
                ranges_.back().count += count;
            } else {
                ranges_.push_back({offset, count});
            }
            count_ += count;
        }

        template <typename Visit>
        void ForEach(Visit visit) const
        {
            uint32_t index = 0;
            if (indices_ != nullptr) {
                for (; index < count_; ++index) visit(index, indices_[index]);
            } else {
                for (const auto &range : ranges_) {
                    for (uint32_t row = 0; row < range.count; ++row) {
                        visit(index++, range.offset + row);
                    }
                }
            }
        }

    private:
        const uint32_t *indices_ = nullptr;
        uint32_t count_ = 0;
        std::vector<Range> ranges_;
    };

    virtual int DoSplit(VectorBatch& vb);

    int WriteDataFileProto();

    int WriteDataFileProtoByRow();

    std::shared_ptr<Buffer> CaculateSpilledTmpFilePartitionOffsets();

    spark::VecType::VecTypeId CastOmniTypeIdToProtoVecType(int32_t omniType);

    void SerializingFixedColumns(int32_t partitionId,
                                 spark::Vec& vec,
                                 int fixColIndexTmp,
                                 SplitRowInfo* splitRowInfoTmp);

    void SerializingBinaryColumns(int32_t partitionId,
                                  spark::Vec& vec,
                                  int colIndex,
                                  int curBatch);

    void SerializeColumn(BaseVector *vector,
                         const RowSelection &rows,
                         spark::Vec &vec,
                         DataTypePtr dataType = nullptr);

    template<typename T>
    void SerializeFlatVector(BaseVector *vector,
                             const RowSelection &rows,
                             spark::Vec &vec,
                             DataTypePtr dataType = nullptr);

    void SerializeStringVector(BaseVector *vector,
                               const RowSelection &rows,
                               spark::Vec &vec);

    void SerializeArrayVector(BaseVector *vector,
                              const RowSelection &rows,
                              spark::Vec &vec,
                              DataTypePtr dataType = nullptr);

    void SerializeMapVector(BaseVector *vector,
                            const RowSelection &rows,
                            spark::Vec &vec,
                            DataTypePtr dataType = nullptr);

    void SerializeRowVector(BaseVector *vector,
                            const RowSelection &rows,
                            spark::Vec &vec,
                            DataTypePtr dataType = nullptr);

    int SplitComplexColumns(VectorBatch& vb);

    void AppendComplexTypeRows(std::vector<spark::Vec *> &protoBatches, BaseVector *vector,
                               const std::vector<uint32_t> &row_ids, DataTypePtr dataType);
    static bool SerializingComplexColumns(const std::vector<spark::Vec *> &protoBatches,
                                          spark::Vec &vec, int curBatch);
    static void ClearComplexTypeBatches(std::vector<spark::Vec *> &protoBatches);
    void MergeProtoVec(spark::Vec& dst, const spark::Vec& src);

    template <typename ListVector>
    RowSelection AppendListRows(ListVector *vector, const RowSelection &rows, spark::Vec &vec);

    int protoSpillPartition(int32_t partition_id, std::unique_ptr<BufferedOutputStream> &bufferStream);

    int protoSpillPartitionByRow(int32_t partition_id, std::unique_ptr<BufferedOutputStream> &bufferStream);

    int32_t ProtoWritePartition(int32_t partition_id, std::unique_ptr<BufferedOutputStream> &bufferStream, void *bufferOut, int32_t &sizeOut);

    int32_t ProtoWritePartitionByRow(int32_t partition_id, std::unique_ptr<BufferedOutputStream> &bufferStream, void *bufferOut, int32_t &sizeOut);

    int ComputeAndCountPartitionId(VectorBatch& vb);

    int AllocatePartitionBuffers(int32_t partition_id, int32_t new_size);

    int SplitFixedWidthValueBuffer(VectorBatch& vb);

    int SplitFixedWidthValidityBuffer(VectorBatch& vb);

    int SplitBinaryArray(VectorBatch& vb);

    template<bool HasNull>
    void SplitBinaryVector(BaseVector *varcharVector, int col_schema);

    int CacheVectorBatch(int32_t partition_id, bool reset_buffers);

    void ToSplitterTypeId(int num_cols);

    void CastOmniToShuffleType(DataTypeId omniType, ShuffleTypeId shuffleType);

    void MergeSpilled();

    void MergeSpilledByRow();

    void WriteSplit();

    void WriteSplitByRow();

    // Mixed shuffle methods, implemented in splitter_mixed.cpp.
    int WriteDataFileProtoByMixed();
    int protoSpillPartitionByMixed(int32_t partition_id, std::unique_ptr<BufferedOutputStream> &bufferStream);
    int32_t ProtoWritePartitionByMixed(int32_t partition_id, std::unique_ptr<BufferedOutputStream> &bufferStream,
                                       void *bufferOut, int32_t &sizeOut);
    void MergeSpilledByMixed();
    void WriteSplitByMixed();
    void InitializeMixedColumnarIndices(MixedVectorBatch& mixedBatch);
    int AllocatePartitionBuffersForMixed(int32_t partition_id, int32_t new_size);
    int SplitFixedWidthValueBufferForMixed(MixedVectorBatch& mixedBatch);
    int SplitFixedWidthValidityBufferForMixed(MixedVectorBatch& mixedBatch);
    int SplitBinaryArrayForMixed(MixedVectorBatch& mixedBatch);
    template<bool HasNull>
    void SplitBinaryVectorForMixed(BaseVector *varcharVector, int col_schema);
    int SplitComplexColumnsForMixed(MixedVectorBatch& mixedBatch);
    int CacheVectorBatchForMixed(int32_t partition_id, bool reset_buffers);
    void SerializingFixedColumnsForMixed(int32_t partitionId, spark::Vec& vec,
                                         int fixColIndexTmp, SplitRowInfo* splitRowInfoTmp);
    void SerializingBinaryColumnsForMixed(int32_t partitionId, spark::Vec& vec,
                                          int colIndex, int curBatch);
    int DoSplitByMixed(MixedVectorBatch* mixedBatch);

    void InitVecType(spark::VecType *vt, DataTypePtr dataType);

    // Common structures for row formats and col formats
    bool isSpill = false;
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
    // column number
    uint32_t num_row_splited_; // cached row number
    uint64_t cached_vectorbatch_size_; // cache total vectorbatch size in bytes
    uint64_t current_fixed_alloc_buffer_size_ = 0;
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
    int32_t *partition_buffer_size_; // 各分区的buffer大小
    int32_t *partition_buffer_idx_base_; //当前已缓存的各partition行数据记录，用于定位缓冲buffer当前可用位置
    int32_t *partition_buffer_idx_offset_; //split定长列时用于统计offset的临时变量
    uint32_t *partition_serialization_size_; // 记录序列化后的各partition大小，用于stop返回partition偏移 in bytes
    std::vector<std::vector<std::vector<std::vector<std::shared_ptr<Buffer>>>>> partition_cached_vectorbatch_;
    /*
     * varchar buffers:
     *  partition_array_buffers_[partition_id][col_id][varcharBatch_id]
     * 
     */
    std::vector<std::vector<std::vector<VCBatchInfo>>> vc_partition_array_buffers_;

    /*
     * complex type protobuf vecs:
     *  partition_complex_type_proto_vecs_[partition_id][col_id][output_batch_id]
     *  Each chunk already has the final wire batch's row boundaries.
     */
    std::vector<std::vector<std::vector<std::unique_ptr<spark::Vec>>>> partition_complex_type_proto_vecs_;

    spark::VecBatch *vecBatchProto = new VecBatch(); // protobuf 序列化对象结构

    // Data structures required to handle row formats
    std::vector<std::vector<std::unique_ptr<RowInfo>>> partition_rows; // pid : std::vector<row>
    // Non-owning descriptors; row bytes remain owned by partition_arena_.
    struct CachedRowView { uint8_t *row; int32_t length; };
    std::vector<std::vector<CachedRowView>> partition_row_views_;
    bool row_info_pool_enabled_ = false;
    size_t CachedRowCount(int32_t pid) const {
        return row_info_pool_enabled_ ? partition_row_views_[pid].size() : partition_rows[pid].size();
    }
    CachedRowView CachedRowAt(int32_t pid, size_t index) const {
        if (row_info_pool_enabled_) { return partition_row_views_[pid][index]; }
        const auto &info = partition_rows[pid][index];
        return {info->row, info->length};
    }
    void ClearCachedRows(int32_t pid) {
        partition_rows[pid].clear();
        partition_row_views_[pid].clear();
    }
    RowBatch *array_partition_rows;
    std::vector<std::vector<RowBatch *>> partition_row_batch;
    std::vector<uint32_t> partition_row_batch_count;
    uint64_t total_input_size = 0; // total row size in bytes
    uint32_t expansion = 2; // expansion coefficient
    spark::ProtoRowBatch *protoRowBatch = new ProtoRowBatch();

    struct PartitionRowData {
        std::string rowBytes;
        std::vector<int32_t> offsets;
        std::vector<int32_t> keyLengths;
        std::vector<int32_t> stateOffsets;
    };
    std::vector<PartitionRowData> partition_row_data_;
    MixedBatchMode mixedBatchMode_ = MixedBatchMode::HYBRID_ROW_COLUMN;
    spark::ProtoMixedBatch *protoMixedBatch = new ProtoMixedBatch();
    int32_t mixed_vector_count_ = 0;
    int32_t mixed_column_count_ = 0;
    std::vector<int32_t> mixed_fixed_width_array_idx_;
    std::vector<int32_t> mixed_binary_array_idx_;
    std::vector<int32_t> mixed_complex_type_array_idx_;
    std::vector<std::vector<std::vector<std::shared_ptr<Buffer>>>> partition_mixed_fixed_width_buffers_;
    std::vector<std::vector<uint8_t*>> partition_mixed_fixed_width_value_addrs_;
    std::vector<std::vector<uint8_t*>> partition_mixed_fixed_width_validity_addrs_;
    std::vector<std::vector<std::vector<std::vector<std::shared_ptr<Buffer>>>>> partition_mixed_cached_vectorbatch_;
    std::vector<std::vector<std::vector<VCBatchInfo>>> vc_partition_mixed_array_buffers_;
    std::vector<std::vector<std::vector<spark::Vec *>>> partition_mixed_complex_type_proto_vecs_;

    std::vector<DataTypePtr> inputDataTypes_;

private:
    void BuildPartition2Row(int32_t row_count);

    void ReleaseVarcharVector()
    {
        std::set<BaseVector *>::iterator it;
        for (it = varcharVectorCache.begin(); it != varcharVectorCache.end(); it++) {
            delete *it;
        }
        varcharVectorCache.clear();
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

    void ClearPartitionMixedRefs(int partition_id)
    {
        partition_row_data_[partition_id].rowBytes.clear();
        partition_row_data_[partition_id].offsets.clear();
        partition_row_data_[partition_id].keyLengths.clear();
        partition_row_data_[partition_id].stateOffsets.clear();
    }



    // Data structures required to handle col formats
    std::set<BaseVector *> varcharVectorCache;
public:
    // Common structures for row formats and col formats
    bool singlePartitionFlag = false;
    bool rss_mode_ = false;
    int32_t num_partitions_;
    SplitOptions options_;
    std::shared_ptr<OmniRssPushClient> rss_push_client_;
    // 分区数
    int32_t num_fields_;
    InputDataTypes input_col_types;
    std::vector<spark::VecType::VecTypeId> proto_col_types_; // Avoid repeated type conversion during the split process.
    omniruntime::vec::VectorBatch *inputVecBatch = nullptr;
    std::map<std::string, std::shared_ptr<Buffer>> spilled_tmp_files_info_;

    virtual int Split_Init();

    virtual int Split(VectorBatch& vb);

    virtual int SplitByRow(VectorBatch* vb);

    int Stop();

    int StopByRow();

    int SpillToTmpFile();

    int SpillToTmpFileByRow();

    virtual int SplitByMixed(MixedVectorBatch* vb);
    int StopByMixed();
    int SpillToTmpFileByMixed();

    Splitter(InputDataTypes inputDataTypes,
             int32_t num_cols,
             int32_t num_partitions,
             SplitOptions options,
             bool flag);

    static Splitter *Make(
            const std::string &short_name,
            InputDataTypes inputDataTypes,
            int32_t num_cols,
            int num_partitions,
            SplitOptions options); 
    
    std::string NextSpilledFileDir();

    int DeleteSpilledTmpFile();

    int32_t PushProtoPartitionToRss(int32_t pid);

    int32_t PushProtoPartitionByRowToRss(int32_t pid);

    int SpillToRss();

    void WriteSplitRss();

    int SpillToRssByRow();

    void WriteSplitRssByRow();

    int64_t TotalBytesWritten() const { return total_bytes_written_; }

    int64_t TotalBytesSpilled() const { return total_bytes_spilled_; }

    int64_t TotalWriteTime() const { return total_write_time_; }

    int64_t TotalSpillTime() const { return total_spill_time_; }

    int64_t TotalComputePidTime() const { return total_compute_pid_time_; }

    const std::vector<int64_t>& PartitionLengths() const { return partition_lengths_; }

    virtual ~Splitter()
    {
	delete vecBatchProto; //free protobuf vecBatch memory
	delete protoRowBatch; //free protobuf rowBatch memory
	delete protoMixedBatch; //free protobuf mixedBatch memory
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
	partition_cached_vectorbatch_.clear();
	spilled_tmp_files_info_.clear();
    }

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

    void SetRssPushClient(std::shared_ptr<OmniRssPushClient> client)
    {
        rss_push_client_ = std::move(client);
    }

    // no need to clear memory when exception, so we have to reset
    void ResetInputVecBatch()
    {
        inputVecBatch = nullptr;
    }

    static void DeserializeProtoVecToOmniVector(const spark::Vec& protoVec,
        omniruntime::vec::BaseVector* omniVec);

    static std::shared_ptr<omniruntime::type::DataType> ProtoTypeToOmniType(const spark::VecType& protoType);
};


#endif // CPP_SPLITTER_H
