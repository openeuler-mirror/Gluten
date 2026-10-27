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

#include "splitter.h"
#include "utils.h"

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <string>

using namespace omniruntime::vec;
using namespace omniruntime::vec::unsafe;
using namespace omniruntime::type;

namespace {

// Slice the serialized column itself: a partition may span several output batches.
void SliceProtoVec(const spark::Vec &source, int32_t rowOffset, int32_t rowCount, spark::Vec &target)
{
    if (rowOffset == 0 && rowCount == source.size()) {
        target.CopyFrom(source);
        return;
    }
    target.mutable_vectype()->CopyFrom(source.vectype());
    target.set_size(rowCount);
    target.set_nulls(source.nulls().substr(rowOffset, rowCount));

    if (source.vectype().typeid_() == spark::VecType::VEC_TYPE_ROW) {
        for (const auto &child : source.subvectors()) {
            SliceProtoVec(child, rowOffset, rowCount, *target.add_subvectors());
        }
    } else if (!source.offsets().empty()) {
        auto offsetAt = [&](int32_t row) {
            int32_t offset;
            memcpy(&offset, source.offsets().data() + static_cast<size_t>(row) * sizeof(offset), sizeof(offset));
            return offset;
        };
        const int32_t begin = offsetAt(rowOffset);
        const int32_t end = offsetAt(rowOffset + rowCount);
        std::string offsets((static_cast<size_t>(rowCount) + 1) * sizeof(int32_t), '\0');
        for (int32_t row = 0; row <= rowCount; ++row) {
            const int32_t offset = offsetAt(rowOffset + row) - begin;
            memcpy(offsets.data() + static_cast<size_t>(row) * sizeof(offset), &offset, sizeof(offset));
        }
        target.set_offsets(std::move(offsets));
        if (source.subvectors_size() == 0) {
            target.set_values(source.values().substr(begin, end - begin));
        } else {
            for (const auto &child : source.subvectors()) {
                SliceProtoVec(child, begin, end - begin, *target.add_subvectors());
            }
        }
    } else if (source.size() != 0) {
        const size_t width = source.values().size() / source.size();
        target.set_values(source.values().substr(static_cast<size_t>(rowOffset) * width,
            static_cast<size_t>(rowCount) * width));
    }
}

// Direct serialization for SplitByRow complex columns.
bool IsEnvEnabledOrDefault(const char *name, bool defaultEnabled)
{
    const char *value = std::getenv(name);
    if (value == nullptr) {
        return defaultEnabled;
    }
    return value[0] == '1' && value[1] == '\0';
}

bool RowSplitDirectEnabled()
{
    static const bool enabled = IsEnvEnabledOrDefault("OMNI_ROW_SPLIT_DIRECT", true);
    return enabled;
}

// OMNI_ROW_SPLIT_VERIFY=1 runs both paths per row and memcmp's the serialized bytes.
bool RowSplitVerifyEnabled()
{
    static const bool enabled = IsEnvEnabledOrDefault("OMNI_ROW_SPLIT_VERIFY", false);
    return enabled;
}

} // namespace

SplitOptions SplitOptions::Defaults() { return SplitOptions(); }

void Splitter::BuildPartition2Row(int32_t num_rows)
{
    row_offset_row_id_.resize(num_rows);
    partition_row_offset_base_.resize(num_partitions_ + 1);
    for (auto pid = 1; pid <= num_partitions_; ++pid) {
        partition_row_offset_base_[pid] = partition_row_offset_base_[pid - 1] + partition_id_cnt_cur_[pid - 1];
    }
    for (auto row = 0; row < num_rows; ++row) {
        auto pid = partition_id_[row];
        row_offset_row_id_[partition_row_offset_base_[pid]++] = row;
    }
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        partition_row_offset_base_[pid] -= partition_id_cnt_cur_[pid];
    }
    partition_used_.clear();
    for (auto pid = 0; pid != num_partitions_; ++pid) {
        if (partition_id_cnt_cur_[pid] > 0) {
            partition_used_.push_back(pid);
        }
    }
}

// 计算分区id,每个batch初始化
int Splitter::ComputeAndCountPartitionId(VectorBatch& vb) {
    auto num_rows = vb.GetRowCount();
    memset(partition_id_cnt_cur_, 0, num_partitions_ * sizeof(int32_t));
    partition_id_.resize(num_rows);

    if (singlePartitionFlag) {
        partition_id_cnt_cur_[0] = num_rows;
        partition_id_cnt_cache_[0] += num_rows;
        for (auto i = 0; i < num_rows; ++i) {
            partition_id_[i] = 0;
        }
    } else {
        auto pidVector = vb.Get(0);
        if (pidVector->GetEncoding() == OMNI_ENCODING_CONST) {
            int32_t constPid = reinterpret_cast<ConstVector<int32_t> *>(pidVector)->GetConstValue();
            if (constPid >= num_partitions_) {
                LogsError(" Illegal pid Value: %d >= partition number %d .", constPid, num_partitions_);
                throw std::runtime_error("Shuffle pidVec Illegal pid Value!");
            }
            partition_id_cnt_cur_[constPid] += num_rows;
            partition_id_cnt_cache_[constPid] += num_rows;
            for (auto i = 0; i < num_rows; ++i) {
                partition_id_[i] = constPid;
            }
        } else if (pidVector->GetEncoding() == OMNI_DICTIONARY) {
            auto hash_vct = reinterpret_cast<Vector<DictionaryContainer<int32_t>> *>(pidVector);
            for (auto i = 0; i < num_rows; ++i) {
                int32_t pid = hash_vct->GetValue(i);
                if (pid >= num_partitions_) {
                    LogsError(" Illegal pid Value: %d >= partition number %d .", pid, num_partitions_);
                    throw std::runtime_error("Shuffle pidVec Illegal pid Value!");
                }
                partition_id_[i] = pid;
                partition_id_cnt_cur_[pid]++;
                partition_id_cnt_cache_[pid]++;
            }
        } else if (pidVector->GetEncoding() == OMNI_FLAT) {
            auto hash_vct = reinterpret_cast<Vector<int32_t> *>(pidVector);
            for (auto i = 0; i < num_rows; ++i) {
                // positive mod
                int32_t pid = hash_vct->GetValue(i);
                if (pid >= num_partitions_) {
                    LogsError(" Illegal pid Value: %d >= partition number %d .", pid, num_partitions_);
                    throw std::runtime_error("Shuffle pidVec Illegal pid Value!");
                }
                partition_id_[i] = pid;
                partition_id_cnt_cur_[pid]++;
                partition_id_cnt_cache_[pid]++;
            }
        } else {
         	throw std::runtime_error(
         	    std::string("ComputeAndCountPartitionId(pid column): unsupported vector encoding ") +
         	    std::to_string(static_cast<int>(pidVector->GetEncoding())));
        }
    }
    return 0;
}

//分区信息内存分配
int Splitter::AllocatePartitionBuffers(int32_t partition_id, int32_t new_size) {
    std::vector<std::shared_ptr<Buffer>> new_binary_builders;
    std::vector<std::shared_ptr<Buffer>> new_value_buffers;
    std::vector<std::shared_ptr<Buffer>> new_validity_buffers;

    int num_fields = column_type_id_.size();
    auto fixed_width_idx = 0;

    for (auto i = 0; i < num_fields; ++i) {
        switch (column_type_id_[i]) {
            case SHUFFLE_BINARY:
            case SHUFFLE_LARGE_BINARY:
            case SHUFFLE_ARRAY:
            case SHUFFLE_MAP:
            case SHUFFLE_ROW:
            case SHUFFLE_NULL:
                 break;
            case SHUFFLE_1BYTE:
            case SHUFFLE_2BYTE:
            case SHUFFLE_4BYTE:
            case SHUFFLE_8BYTE:
            case SHUFFLE_DECIMAL128:
            default: {
                void *ptr_tmp = static_cast<void *>(options_.allocator->Alloc(new_size * (1 << column_type_id_[i])));
                fixed_valueBuffer_size_[partition_id] += new_size * (1 << column_type_id_[i]);
                if (nullptr == ptr_tmp) {
                    throw std::runtime_error("Allocator for AllocatePartitionBuffers Failed! ");
                }
                std::shared_ptr<Buffer> value_buffer (new Buffer((uint8_t *)ptr_tmp, 0, new_size * (1 << column_type_id_[i])));
                new_value_buffers.push_back(std::move(value_buffer));
                new_validity_buffers.push_back(nullptr);
                fixed_width_idx++;
                break;
            }
        }
    }

    // point to newly allocated buffers
    fixed_width_idx = 0;
    for (auto i = 0; i < num_fields; ++i) {
        switch (column_type_id_[i]) {
            case SHUFFLE_1BYTE:
            case SHUFFLE_2BYTE:
            case SHUFFLE_4BYTE:
            case SHUFFLE_8BYTE:
            case SHUFFLE_DECIMAL128: {
                partition_fixed_width_value_addrs_[fixed_width_idx][partition_id] =
                        const_cast<uint8_t *>(new_value_buffers[fixed_width_idx].get()->data_);
                partition_fixed_width_validity_addrs_[fixed_width_idx][partition_id] = nullptr;
                // partition_fixed_width_buffers_[fixed_width_idx][partition_id] 位置0执行bitmap,位置1指向数据
                partition_fixed_width_buffers_[fixed_width_idx][partition_id] = {
                    std::move(new_validity_buffers[fixed_width_idx]),
                    std::move(new_value_buffers[fixed_width_idx])};
                fixed_width_idx++;
                break;
            }
            case SHUFFLE_BINARY:
            case SHUFFLE_ARRAY:
            case SHUFFLE_MAP:
            case SHUFFLE_ROW:
            default: {
                break;
            }
        }
    }

    partition_buffer_size_[partition_id] = new_size;
    return 0;
}

int Splitter::SplitFixedWidthValueBuffer(VectorBatch& vb) {
    const auto num_rows = vb.GetRowCount();
    for (uint col = 0; col < fixed_width_array_idx_.size(); ++col) {
        memset(partition_buffer_idx_offset_, 0, num_partitions_ * sizeof(int32_t));
        auto col_idx_vb = fixed_width_array_idx_[col];
        auto col_idx_schema = singlePartitionFlag ? col_idx_vb : (col_idx_vb - 1);
        const auto& dst_addrs =  partition_fixed_width_value_addrs_[col];
        if (vb.Get(col_idx_vb)->GetEncoding() == OMNI_ENCODING_CONST) {
            auto shuffleType = column_type_id_[col_idx_schema];
            const auto shuffle_size = (1 << shuffleType);
            uint8_t constValueBytes[16] = {}; // max size for Decimal128
            auto typeId = vb.Get(col_idx_vb)->GetTypeId();
            switch (typeId) {
                case OMNI_BYTE:
                case OMNI_BOOLEAN: {
                    auto v = reinterpret_cast<ConstVector<int8_t> *>(vb.Get(col_idx_vb))->GetConstValue();
                    memcpy(constValueBytes, &v, sizeof(v));
                    break;
                }
                case OMNI_SHORT: {
                    auto v = reinterpret_cast<ConstVector<int16_t> *>(vb.Get(col_idx_vb))->GetConstValue();
                    memcpy(constValueBytes, &v, sizeof(v));
                    break;
                }
                case OMNI_INT:
                case OMNI_DATE32: {
                    auto v = reinterpret_cast<ConstVector<int32_t> *>(vb.Get(col_idx_vb))->GetConstValue();
                    memcpy(constValueBytes, &v, sizeof(v));
                    break;
                }
                case OMNI_FLOAT: {
                    auto v = reinterpret_cast<ConstVector<float> *>(vb.Get(col_idx_vb))->GetConstValue();
                    memcpy(constValueBytes, &v, sizeof(v));
                    break;
                }
                case OMNI_LONG:
                case OMNI_TIMESTAMP:
                case OMNI_DATE64:
                case OMNI_DECIMAL64: {
                    auto v = reinterpret_cast<ConstVector<int64_t> *>(vb.Get(col_idx_vb))->GetConstValue();
                    memcpy(constValueBytes, &v, sizeof(v));
                    break;
                }
                case OMNI_DOUBLE: {
                    auto v = reinterpret_cast<ConstVector<double> *>(vb.Get(col_idx_vb))->GetConstValue();
                    memcpy(constValueBytes, &v, sizeof(v));
                    break;
                }
                case OMNI_DECIMAL128: {
                    auto v = reinterpret_cast<ConstVector<Decimal128> *>(vb.Get(col_idx_vb))->GetConstValue();
                    memcpy(constValueBytes, &v, sizeof(v));
                    break;
                }
                default: {
                    LogsError("SplitFixedWidthValueBuffer ConstVector unsupported DataTypeId: %d", typeId);
                    throw std::runtime_error("SplitFixedWidthValueBuffer ConstVector unsupported DataTypeId");
                }
            }
            for (auto &pid : partition_used_) {
                auto dst_offset = partition_buffer_idx_base_[pid] + partition_buffer_idx_offset_[pid];
                auto dstPidBase = dst_addrs[pid] + dst_offset * shuffle_size;
                auto pos = partition_row_offset_base_[pid];
                auto end = partition_row_offset_base_[pid + 1];
                auto count = end - pos;
                for (int32_t i = 0; i < count; ++i) {
                    memcpy(dstPidBase + i * shuffle_size, constValueBytes, shuffle_size);
                }
                partition_fixed_width_buffers_[col][pid][1]->size_ += shuffle_size * count;
                partition_buffer_idx_offset_[pid] += count;
            }
        } else if (vb.Get(col_idx_vb)->GetEncoding() == OMNI_DICTIONARY) {
            LogsDebug("Dictionary Columnar process!");

            auto ids_addr = static_cast<int32_t *>(VectorHelper::UnsafeGetValues(vb.Get(col_idx_vb)));
            auto src_addr = reinterpret_cast<int64_t>(VectorHelper::UnsafeGetDictionary(vb.Get(col_idx_vb)));
            auto process = [&]<typename CTYPE>(const ShuffleTypeId shuffleTypeId) {
                const auto shuffle_size = (1 << shuffleTypeId);
                for (auto &pid: partition_used_) {
                    auto dstPidBase = reinterpret_cast<CTYPE *>(dst_addrs[pid]) + partition_buffer_idx_base_[pid];
                    auto pos = partition_row_offset_base_[pid];
                    auto end = partition_row_offset_base_[pid + 1];
                    auto count = end - pos;
                    for (; pos < end; ++pos) {
                        auto rowId = row_offset_row_id_[pos];
                        *dstPidBase++ = reinterpret_cast<CTYPE *>(src_addr)[ids_addr[rowId]];
                    }
                    partition_fixed_width_buffers_[col][pid][1]->size_ += shuffle_size * count;
                    partition_buffer_idx_offset_[pid] += count;
                }
            };
            switch (column_type_id_[col_idx_schema]) {
                case SHUFFLE_1BYTE:
                    process.operator()<uint8_t>(SHUFFLE_1BYTE);
                    break;
                case SHUFFLE_2BYTE:
                    process.operator()<uint16_t>(SHUFFLE_2BYTE);
                    break;
                case SHUFFLE_4BYTE:
                    process.operator()<uint32_t>(SHUFFLE_4BYTE);
                    break;
                case SHUFFLE_8BYTE:
                    process.operator()<uint64_t>(SHUFFLE_8BYTE);
                    break;
                case SHUFFLE_DECIMAL128:
                    process.operator()<uint128_t>(SHUFFLE_DECIMAL128);
                    break;
                default: {
                    LogsError("SplitFixedWidthValueBuffer not match this type: %d", column_type_id_[col_idx_schema]);
                    throw std::runtime_error("SplitFixedWidthValueBuffer not match this type: " + column_type_id_[col_idx_schema]);
                }
            }
        } else if (vb.Get(col_idx_vb)->GetEncoding() == OMNI_FLAT) {
            auto src_addr = reinterpret_cast<int64_t>(VectorHelper::UnsafeGetValues(vb.Get(col_idx_vb)));
            auto process = [&]<typename CTYPE>(const ShuffleTypeId shuffleTypeId) {
                const auto shuffle_size = (1 << shuffleTypeId);
                for (auto &pid: partition_used_) {
                    auto dst_offset = partition_buffer_idx_base_[pid] + partition_buffer_idx_offset_[pid];
                    auto dstPidBase = reinterpret_cast<CTYPE *>(dst_addrs[pid]) + dst_offset;
                    auto pos = partition_row_offset_base_[pid];
                    auto end = partition_row_offset_base_[pid + 1];
                    auto count = end - pos;
                    for (; pos < end; ++pos) {
                        auto rowId = row_offset_row_id_[pos];
                        *dstPidBase++ = reinterpret_cast<CTYPE *>(src_addr)[rowId];
                    }
                    partition_fixed_width_buffers_[col][pid][1]->size_ += shuffle_size * count;
                    partition_buffer_idx_offset_[pid] += count;
                }
            };
            switch (column_type_id_[col_idx_schema]) {
                case SHUFFLE_1BYTE:
                    process.operator()<uint8_t>(SHUFFLE_1BYTE);
                    break;
                case SHUFFLE_2BYTE:
                    process.operator()<uint16_t>(SHUFFLE_2BYTE);
                    break;
                case SHUFFLE_4BYTE:
                    process.operator()<uint32_t>(SHUFFLE_4BYTE);
                    break;
                case SHUFFLE_8BYTE:
                    process.operator()<uint64_t>(SHUFFLE_8BYTE);
                    break;
                case SHUFFLE_DECIMAL128:
                    process.operator()<uint128_t>(SHUFFLE_DECIMAL128);
                    break;
                default: {
                    LogsError("ERROR: SplitFixedWidthValueBuffer not match this type: %d", column_type_id_[col_idx_schema]);
                    throw std::runtime_error("ERROR: SplitFixedWidthValueBuffer not match this type: " + column_type_id_[col_idx_schema]);
                }
            }
        } else {
         	throw std::runtime_error(
         	    std::string("SplitFixedWidthValueBuffer: unsupported vector encoding ") +
         	    std::to_string(static_cast<int>(vb.Get(col_idx_vb)->GetEncoding())));
        }
    }
    return 0;
}

void HandleNull(VCBatchInfo &vcbInfo, bool isNull) {
    if(isNull) {
        vcbInfo.SetNullFlag(isNull);
    }
}

template<bool hasNull>
void Splitter::SplitBinaryVector(BaseVector *varcharVector, int col_schema) {
    int32_t num_rows = varcharVector->GetSize();
    bool is_null = false;
    if (varcharVector->GetEncoding() == OMNI_ENCODING_CONST) {
        auto constVec = reinterpret_cast<ConstVector<std::string_view> *>(varcharVector);
        bool constIsNull = constVec->HasNull() && constVec->IsNull(0);
        uint8_t *constDst = nullptr;
        uint32_t constStrLen = 0;
        if (!constIsNull) {
            std::string_view constValue = constVec->GetConstValue();
            constDst = reinterpret_cast<uint8_t *>(reinterpret_cast<int64_t>(constValue.data()));
            constStrLen = static_cast<uint32_t>(constValue.length());
        }
        cached_vectorbatch_size_ += num_rows * (sizeof(bool) + sizeof(int32_t));
        for (auto &pid : partition_used_) {
            auto pos = partition_row_offset_base_[pid];
            auto end = partition_row_offset_base_[pid + 1];
            for (; pos < end; ++pos) {
                cached_vectorbatch_size_ += constStrLen;
                if ((vc_partition_array_buffers_[pid][col_schema].size() != 0) &&
                    (vc_partition_array_buffers_[pid][col_schema].back().getVcList().size() <
                        options_.spill_batch_row_num)) {
                    if constexpr (hasNull) {
                        HandleNull(vc_partition_array_buffers_[pid][col_schema].back(), constIsNull);
                    }
                    vc_partition_array_buffers_[pid][col_schema].back().getVcList().emplace_back(
                        (uint64_t)constDst, constStrLen, constIsNull);
                    vc_partition_array_buffers_[pid][col_schema].back().vcb_total_len += constStrLen;
                } else {
                    VCBatchInfo svc(options_.spill_batch_row_num);
                    svc.getVcList().emplace_back((uint64_t)constDst, constStrLen, constIsNull);
                    svc.vcb_total_len += constStrLen;
                    if constexpr (hasNull) {
                        HandleNull(svc, constIsNull);
                    }
                    vc_partition_array_buffers_[pid][col_schema].emplace_back(svc);
                }
            }
        }
        return;
    } else if (varcharVector->GetEncoding() == OMNI_DICTIONARY) {
        auto vc = reinterpret_cast<Vector<DictionaryContainer<std::string_view, LargeStringContainer>> *>(
                varcharVector);
	    cached_vectorbatch_size_ += num_rows * (sizeof(bool) + sizeof(int32_t));
        for (auto &pid: partition_used_) {
            uint8_t *dst = nullptr;
            uint32_t str_len = 0;
            auto index = 0;
            auto pos = partition_row_offset_base_[pid];
            auto end = partition_row_offset_base_[pid + 1];
            for (; pos < end; ++pos, ++index) {
                auto rowId = row_offset_row_id_[pos];
                if constexpr (hasNull) {
                    if (!vc->IsNull(rowId)) {
                        std::string_view value = vc->GetValue(rowId);
                        dst = reinterpret_cast<uint8_t *>(reinterpret_cast<int64_t>(value.data()));
                        str_len = static_cast<uint32_t>(value.length());
                    }
                } else {
                    std::string_view value = vc->GetValue(rowId);
                    dst = reinterpret_cast<uint8_t *>(reinterpret_cast<int64_t>(value.data()));
                    str_len = static_cast<uint32_t>(value.length());
                }
                if constexpr (hasNull) {
                    is_null = vc->IsNull(rowId);
                }
                cached_vectorbatch_size_ += str_len; // 累计变长部分cache数据
                if ((vc_partition_array_buffers_[pid][col_schema].size() != 0) &&
                    (vc_partition_array_buffers_[pid][col_schema].back().getVcList().size() <
                        options_.spill_batch_row_num)) {
                    if constexpr (hasNull) {
                        HandleNull(vc_partition_array_buffers_[pid][col_schema].back(), is_null);
                    }
                    vc_partition_array_buffers_[pid][col_schema].back().getVcList().emplace_back((uint64_t)dst, str_len, is_null);
                    vc_partition_array_buffers_[pid][col_schema].back().vcb_total_len += str_len;
                } else {
                    VCBatchInfo svc(options_.spill_batch_row_num);
                    svc.getVcList().emplace_back((uint64_t)dst, str_len, is_null);
                    svc.vcb_total_len += str_len;
                    if constexpr (hasNull) {
                        HandleNull(svc, is_null);
                    }
                    vc_partition_array_buffers_[pid][col_schema].emplace_back(svc);
                }
            }
        }
    } else if (varcharVector->GetEncoding() == OMNI_FLAT) {
        auto vc = reinterpret_cast<Vector<LargeStringContainer<std::string_view>> *>(varcharVector);
        cached_vectorbatch_size_ += num_rows * (sizeof(bool) + sizeof(int32_t)) + sizeof(int32_t);
        for (auto &pid: partition_used_) {
            auto &vc_partition_array = vc_partition_array_buffers_[pid];
            uint8_t *dst = nullptr;
            uint32_t str_len = 0;
            auto index = 0;
            auto pos = partition_row_offset_base_[pid];
            auto end = partition_row_offset_base_[pid + 1];
            for (; pos < end; ++pos, ++index) {
                auto rowId = row_offset_row_id_[pos];
                if constexpr (hasNull) {
                    if (!vc->IsNull(rowId)) {
                        std::string_view value = vc->GetValue(rowId);
                        dst = reinterpret_cast<uint8_t *>(reinterpret_cast<int64_t>(value.data()));
                        str_len = static_cast<uint32_t>(value.length());
                    }
                } else {
                    std::string_view value = vc->GetValue(rowId);
                    dst = reinterpret_cast<uint8_t *>(reinterpret_cast<int64_t>(value.data()));
                    str_len = static_cast<uint32_t>(value.length());
                }
                if constexpr (hasNull) {
                    is_null = vc->IsNull(rowId);
                }
                cached_vectorbatch_size_ += str_len; // 累计变长部分cache数据
                if ((vc_partition_array[col_schema].size() != 0) &&
                    (vc_partition_array[col_schema].back().getVcList().size() <
                        options_.spill_batch_row_num)) {
                    if constexpr (hasNull) {
                        HandleNull(vc_partition_array[col_schema].back(), is_null);
                    }
                    vc_partition_array[col_schema].back().getVcList().emplace_back((uint64_t)dst, str_len, is_null);
                    vc_partition_array[col_schema].back().vcb_total_len += str_len;
                } else {
                    VCBatchInfo svc(options_.spill_batch_row_num);
                    svc.getVcList().emplace_back((uint64_t)dst, str_len, is_null);
                    if constexpr (hasNull) {
                        HandleNull(svc, is_null);
                    }
                    svc.vcb_total_len += str_len;
                    vc_partition_array[col_schema].emplace_back(svc);
                }
            }
        }
     } else {
 	     throw std::runtime_error(
 	         std::string("SplitBinaryVector: unsupported vector encoding ") +
 	         std::to_string(static_cast<int>(varcharVector->GetEncoding())));
    }
}

void Splitter::SerializeColumn(BaseVector *vector, std::vector<uint32_t> row_ids, spark::Vec &vec, DataTypePtr dataType)
{
    if (vector == nullptr) {
        throw std::runtime_error("Splitter::SerializeColumn: vector is nullptr");
    }

    auto typeId = vector->GetTypeId();
    switch (typeId) {
        case OMNI_BYTE:
        case OMNI_BOOLEAN: {
            SerializeFlatVector<uint8_t>(vector, row_ids, vec, dataType);
            break;
        }
        case OMNI_SHORT: {
            SerializeFlatVector<uint16_t>(vector, row_ids, vec, dataType);
            break;
        }
        case OMNI_INT:
        case OMNI_DATE32: {
            SerializeFlatVector<uint32_t>(vector, row_ids, vec, dataType);
            break;
        }
        case OMNI_FLOAT: {
            SerializeFlatVector<float>(vector, row_ids, vec, dataType);
            break;
        }
        case OMNI_DOUBLE: {
            SerializeFlatVector<double>(vector, row_ids, vec, dataType);
            break;
        }
        case OMNI_LONG:
        case OMNI_TIMESTAMP:
        case OMNI_DATE64:
        case OMNI_DECIMAL64: {
            SerializeFlatVector<uint64_t>(vector, row_ids, vec, dataType);
            break;
        }
        case OMNI_DECIMAL128: {
            SerializeFlatVector<uint128_t>(vector, row_ids, vec, dataType);
            break;
        }
        case OMNI_VARBINARY:
        case OMNI_CHAR:
        case OMNI_VARCHAR: {
            SerializeStringVector(vector, row_ids, vec, typeId);
            break;
        }
        case OMNI_ARRAY: {
            SerializeArrayVector(vector, row_ids, vec, dataType);
            break;
        }
        case OMNI_MAP: {
            SerializeMapVector(vector, row_ids, vec, dataType);
            break;
        }
        case OMNI_ROW: {
            SerializeRowVector(vector, row_ids, vec, dataType);
            break;
        }
        default: throw std::runtime_error("Unsupported DataTypeId: " + typeId);
    }
}

template<typename T>
void Splitter::SerializeFlatVector(BaseVector *vector, std::vector<uint32_t> row_ids, spark::Vec &vec, DataTypePtr dataType)
{
    int num_rows = row_ids.size();
    auto typeId = dataType != nullptr ? dataType->GetId() : vector->GetTypeId();

    // set the type and size of Vec
    spark::VecType *vt = vec.mutable_vectype();
    vt->set_typeid_(CastOmniTypeIdToProtoVecType(typeId));
    vec.set_size(num_rows);

    // set the precision and scale for DECIMAL64 and DECIMAL128
    if (typeId == OMNI_DECIMAL64 || typeId == OMNI_DECIMAL128) {
        auto decimalType = std::dynamic_pointer_cast<omniruntime::type::DecimalDataType>(dataType);
        if (decimalType == nullptr) {
            throw std::runtime_error("DecimalDataType dynamic cast failed in SerializeFlatVector()");
        }
        vt->set_precision(decimalType->GetPrecision());
        vt->set_scale(decimalType->GetScale());
    }

    // initialize nulls of spark::Vec
    std::string nullsStr;
    nullsStr.resize(num_rows, 0);
    auto* nullsData = reinterpret_cast<uint8_t*>(nullsStr.data());

    // initialize values of spark::Vec
    std::string valuesStr;
    valuesStr.resize(num_rows * sizeof(T));
    auto* valuesData = reinterpret_cast<T*>(valuesStr.data());

    if (vector->GetEncoding() == OMNI_ENCODING_CONST) {
        auto constVec = reinterpret_cast<ConstVector<T> *>(vector);
        bool constIsNull = constVec->HasNull() && constVec->IsNull(0);
        T constValue = constIsNull ? T{} : constVec->GetConstValue();
        for (int32_t i = 0; i < num_rows; ++i) {
            if (constIsNull) {
                nullsData[i] = 1;
                valuesData[i] = T{};
            } else {
                valuesData[i] = constValue;
            }
        }
    } else if (vector->GetEncoding() == OMNI_DICTIONARY) {
        auto fillRow = [&](auto *dictVec) {
         	for (int32_t i = 0; i < num_rows; ++i) {
         	    auto rowId = row_ids[i];
         	    if (dictVec->IsNull(rowId)) {
         	        nullsData[i] = 1;
         	        valuesData[i] = T{};
         	    } else {
         	        valuesData[i] = static_cast<T>(dictVec->GetValue(rowId));
         	    }
         	}
        };
        switch (typeId) {
            case OMNI_BYTE: {
                fillRow(static_cast<Vector<DictionaryContainer<int8_t>> *>(vector));
                break;
            }
            case OMNI_BOOLEAN: {
                auto *dv = static_cast<Vector<DictionaryContainer<bool>> *>(vector);
                for (int32_t i = 0; i < num_rows; ++i) {
                    auto rowId = row_ids[i];
                    if (dv->IsNull(rowId)) {
                        nullsData[i] = 1;
                        valuesData[i] = T{};
                    } else {
                        valuesData[i] = dv->GetValue(rowId) ? static_cast<T>(1) : static_cast<T>(0);
                    }
                }
                break;
            }
            case OMNI_SHORT: {
                fillRow(static_cast<Vector<DictionaryContainer<int16_t>> *>(vector));
                break;
            }
            case OMNI_INT:
            case OMNI_DATE32: {
                fillRow(static_cast<Vector<DictionaryContainer<int32_t>> *>(vector));
                break;
            }
            case OMNI_FLOAT: {
                fillRow(static_cast<Vector<DictionaryContainer<float>> *>(vector));
                break;
            }
            case OMNI_DOUBLE: {
                fillRow(static_cast<Vector<DictionaryContainer<double>> *>(vector));
                break;
            }
            case OMNI_LONG:
            case OMNI_TIMESTAMP:
            case OMNI_DATE64:
            case OMNI_DECIMAL64: {
                fillRow(static_cast<Vector<DictionaryContainer<int64_t>> *>(vector));
                break;
            }
            case OMNI_DECIMAL128: {
                auto *dv = static_cast<Vector<DictionaryContainer<Decimal128>> *>(vector);
                for (int32_t i = 0; i < num_rows; ++i) {
                    auto rowId = row_ids[i];
                    if (dv->IsNull(rowId)) {
                        nullsData[i] = 1;
                        valuesData[i] = T{};
                    } else {
                        const Decimal128 &decVal = dv->GetValue(rowId);
                        valuesData[i] = *reinterpret_cast<const uint128_t *>(&decVal);
                    }
                }
                break;
            }
            default:
                throw std::runtime_error(
                    "SerializeFlatVector: OMNI_DICTIONARY not supported for type id " + std::to_string(static_cast<int>(typeId)));
        }
    } else if (vector->GetEncoding() == OMNI_FLAT) {
        auto* typedVec = static_cast<Vector<T>*>(vector);
        if (!typedVec) {
            throw std::runtime_error("SerializeFlatVector: vector is not Vector<T>!");
        }
        for (int32_t i = 0; i < num_rows; ++i) {
            auto rowId = row_ids[i];
            if (typedVec->IsNull(rowId)) {
                nullsData[i] = 1;
                valuesData[i] = T{}; // default value
            } else {
                valuesData[i] = typedVec->GetValue(rowId);
            }
        }
    } else {
     	throw std::runtime_error(
     	    std::string("SerializeFlatVector: unsupported vector encoding ") +
     	    std::to_string(static_cast<int>(vector->GetEncoding())));
    }

    vec.set_nulls(std::move(nullsStr));
    vec.set_values(std::move(valuesStr));
}

void Splitter::SerializeStringVector(BaseVector *vector, std::vector<uint32_t> row_ids, spark::Vec &vec, DataTypeId typeId)
{
    int num_rows = row_ids.size();

    spark::VecType *vt = vec.mutable_vectype();
    vt->set_typeid_(CastOmniTypeIdToProtoVecType(typeId));
    vec.set_size(num_rows);

    std::string nullsStr;
    nullsStr.resize(num_rows, 0);
    auto* nullsData = reinterpret_cast<uint8_t*>(nullsStr.data());

    std::string offsetsStr;
    offsetsStr.resize((num_rows + 1) * sizeof(int32_t));
    auto* offsetsData = reinterpret_cast<int32_t*>(offsetsStr.data());

    std::string valuesStr;
    int32_t currentOffset = 0;
    offsetsData[0] = 0;

    if (vector->GetEncoding() == OMNI_ENCODING_CONST) {
        auto constVec = reinterpret_cast<ConstVector<std::string_view> *>(vector);
        bool constIsNull = constVec->HasNull() && constVec->IsNull(0);
        std::string_view constValue;
        if (!constIsNull) {
            constValue = constVec->GetConstValue();
        }

        int64_t totalSize = constIsNull ? 0 : (int64_t)constValue.size() * num_rows;
        valuesStr.resize(totalSize);
        char* valuesDataPtr = valuesStr.data();

        for (int32_t i = 0; i < num_rows; ++i) {
            if (constIsNull) {
                nullsData[i] = 1;
                offsetsData[i + 1] = currentOffset;
            } else {
                memcpy(valuesDataPtr + currentOffset, constValue.data(), constValue.size());
                currentOffset += constValue.size();
                offsetsData[i + 1] = currentOffset;
            }
        }
    } else if (vector->GetEncoding() == OMNI_DICTIONARY) {
     	auto dictVec = reinterpret_cast<Vector<DictionaryContainer<std::string_view, LargeStringContainer>> *>(vector);

     	int64_t totalSize = 0;
     	for (int32_t i = 0; i < num_rows; ++i) {
     	    auto rowId = row_ids[i];
     	    if (!dictVec->IsNull(rowId)) {
     	        auto strValue = dictVec->GetValue(rowId);
     	        totalSize += strValue.size();
     	    }
     	}
     	valuesStr.resize(totalSize);

     	char* valuesDataPtr = valuesStr.data();
     	for (int32_t i = 0; i < num_rows; ++i) {
     	    auto rowId = row_ids[i];
     	    if (dictVec->IsNull(rowId)) {
     	        nullsData[i] = 1;
     	        offsetsData[i + 1] = currentOffset;
     	    } else {
     	        auto strValue = dictVec->GetValue(rowId);
     	        memcpy(valuesDataPtr + currentOffset, strValue.data(), strValue.size());
     	        currentOffset += strValue.size();
     	        offsetsData[i + 1] = currentOffset;
     	    }
     	}
    } else if (vector->GetEncoding() == OMNI_FLAT) {
        auto stringVec = reinterpret_cast<Vector<LargeStringContainer<std::string_view>> *>(vector);

        // calculate total size of strings
        int64_t totalSize = 0;
        for (int32_t i = 0; i < num_rows; ++i) {
            auto rowId = row_ids[i];
            if (!stringVec->IsNull(rowId)) {
                auto strValue = stringVec->GetValue(rowId);
                totalSize += strValue.size();
            }
        }
        valuesStr.resize(totalSize);

        char* valuesDataPtr = valuesStr.data();
        for (int32_t i = 0; i < num_rows; ++i) {
            auto rowId = row_ids[i];
            if (stringVec->IsNull(rowId)) {
                nullsData[i] = 1;
                offsetsData[i + 1] = currentOffset;
            } else {
                auto strValue = stringVec->GetValue(rowId);
                memcpy(valuesDataPtr + currentOffset, strValue.data(), strValue.size());
                currentOffset += strValue.size();
                offsetsData[i + 1] = currentOffset;
            }
        }
    } else {
     	throw std::runtime_error(
     	    std::string("SerializeStringVector: unsupported vector encoding ") +
     	    std::to_string(static_cast<int>(vector->GetEncoding())));
    }

    vec.set_nulls(std::move(nullsStr));
    vec.set_offsets(std::move(offsetsStr));
    vec.set_values(std::move(valuesStr));
}

void Splitter::SerializeArrayVector(BaseVector *vector, std::vector<uint32_t> row_ids, spark::Vec &vec, DataTypePtr dataType)
{
    if (dataType == nullptr) {
        throw runtime_error("dataType is nullptr in SerializeArrayVector()!");
    }
    if (vector->GetEncoding() != OMNI_ENCODING_ARRAY) {
        throw std::runtime_error(
            std::string("SerializeArrayVector: unsupported vector encoding ") +
            std::to_string(static_cast<int>(vector->GetEncoding())));
    }

    auto arrayVec = reinterpret_cast<ArrayVector *>(vector);
    int num_rows = row_ids.size();

    spark::VecType *vt = vec.mutable_vectype();
    vt->set_typeid_(spark::VecType::VEC_TYPE_ARRAY);
    vec.set_size(num_rows);

    std::string offsetsStr;
    offsetsStr.resize((num_rows + 1) * sizeof(int32_t));
    auto* offsetsData = reinterpret_cast<int32_t*>(offsetsStr.data());

    std::string nullsStr;
    nullsStr.resize(num_rows, 0);
    auto* nullsData = reinterpret_cast<uint8_t*>(nullsStr.data());

    // TODO: collect ranges instead of positions
    std::vector<uint32_t> elementPositions;
    int64_t currentOffset = 0;
    offsetsData[0] = 0;
    for (int32_t i = 0; i < num_rows; ++i) {
        auto rowId = row_ids[i];
        if (arrayVec->IsNull(rowId)) {
            nullsData[i] = 1;
            offsetsData[i + 1] = currentOffset;
        } else {
            int64_t startPos = arrayVec->GetOffset(rowId);
            int64_t arraySize = arrayVec->GetSize(rowId);
            for (int64_t j = 0; j < arraySize; ++j) {
                elementPositions.push_back(startPos + j);
            }
            currentOffset += arraySize;
            offsetsData[i + 1] = currentOffset;
        }
    }

    vec.set_offsets(std::move(offsetsStr));
    vec.set_nulls(std::move(nullsStr));

    auto arrayType = std::dynamic_pointer_cast<omniruntime::type::ArrayType>(dataType);
    DataTypePtr elementType = arrayType->ElementType();

    // serialize elementVector
    auto* subVec = vec.add_subvectors();
    auto* elementsVec = arrayVec->GetElementVector().get();
    SerializeColumn(elementsVec, elementPositions, *subVec, elementType);

    spark::VecType* childType = vt->add_children();
    childType->CopyFrom(subVec->vectype());
}

void Splitter::SerializeMapVector(BaseVector *vector, std::vector<uint32_t> row_ids, spark::Vec &vec, DataTypePtr dataType)
{
    if (dataType == nullptr) {
        throw runtime_error("dataType is nullptr in SerializeArrayVector()!");
    }
    if (vector->GetEncoding() != OMNI_ENCODING_MAP) {
        throw std::runtime_error(
            std::string("SerializeMapVector: unsupported vector encoding ") +
            std::to_string(static_cast<int>(vector->GetEncoding())));
    }

    auto mapVec =  reinterpret_cast<MapVector *>(vector);
    int num_rows = row_ids.size();

    spark::VecType *vt = vec.mutable_vectype();
    vt->set_typeid_(spark::VecType::VEC_TYPE_MAP);
    vec.set_size(num_rows);

    std::string offsetsStr;
    offsetsStr.resize((num_rows + 1) * sizeof(int32_t));
    auto* offsetsData = reinterpret_cast<int32_t*>(offsetsStr.data());

    std::string nullsStr;
    nullsStr.resize(num_rows, 0);
    auto* nullsData = reinterpret_cast<uint8_t*>(nullsStr.data());

    std::vector<uint32_t> keyValuePositions;
    int64_t currentOffset = 0;
    offsetsData[0] = 0;
    for (int32_t i = 0; i < num_rows; ++i) {
        auto rowId = row_ids[i];
        if (mapVec->IsNull(rowId)) {
            nullsData[i] = 1;
            offsetsData[i + 1] = currentOffset;
        } else {
            int64_t startPos = mapVec->GetOffset(rowId);
            int64_t mapSize = mapVec->GetSize(rowId);
            for (int64_t j = 0; j < mapSize; ++j) {
                keyValuePositions.push_back(startPos + j);
            }
            currentOffset += mapSize;
            offsetsData[i + 1] = currentOffset;
        }
    }
    vec.set_offsets(std::move(offsetsStr));
    vec.set_nulls(std::move(nullsStr));

    auto mapType = std::dynamic_pointer_cast<omniruntime::type::MapType>(dataType);
    DataTypePtr keyDataType = mapType->Key();
    DataTypePtr valueDataType = mapType->Value();

    // serialize keys
    auto* keysChildVec = vec.add_subvectors();
    auto* keysVec = mapVec->GetKeyVector().get();
    SerializeColumn(keysVec, keyValuePositions, *keysChildVec, keyDataType);

    // serialize values
    auto* valuesChildVec = vec.add_subvectors();
    auto* valuesVec = mapVec->GetValueVector().get();
    SerializeColumn(valuesVec, keyValuePositions, *valuesChildVec, valueDataType);

    // set the children of VecType
    spark::VecType* keyType = vt->add_children();
    keyType->CopyFrom(keysChildVec->vectype());

    spark::VecType* valueType = vt->add_children();
    valueType->CopyFrom(valuesChildVec->vectype());

}

void Splitter::SerializeRowVector(BaseVector *vector, std::vector<uint32_t> row_ids, spark::Vec &vec, DataTypePtr dataType)
{
    if (dataType == nullptr) {
        throw runtime_error("dataType is nullptr in SerializeArrayVector()!");
    }
    if (vector->GetEncoding() != OMNI_ENCODING_STRUCT) {
        throw std::runtime_error(
            std::string("SerializeRowVector: unsupported vector encoding ") +
            std::to_string(static_cast<int>(vector->GetEncoding())));
    }

    auto rowVec = reinterpret_cast<RowVector *>(vector);
    int num_rows = row_ids.size();

    spark::VecType *vt = vec.mutable_vectype();
    vt->set_typeid_(spark::VecType::VEC_TYPE_ROW);
    vec.set_size(num_rows);

    std::string nullsStr;
    nullsStr.resize(num_rows, 0);
    auto* nullsData = reinterpret_cast<uint8_t*>(nullsStr.data());

    for (int32_t i = 0; i < num_rows; ++i) {
        auto rowId = row_ids[i];
        if (rowVec->IsNull(rowId)) {
            nullsData[i] = 1;
        }
    }

    vec.set_nulls(std::move(nullsStr));

    auto& children = rowVec->Children();
    auto rowType = std::dynamic_pointer_cast<omniruntime::type::RowType>(dataType);

    for (size_t childIdx = 0; childIdx < children.size(); ++childIdx) {
        auto* childVec = vec.add_subvectors();
        DataTypePtr childDataType = rowType->childAt(childIdx);
        SerializeColumn(children[childIdx].get(), row_ids, *childVec, childDataType);

        spark::VecType* childType = vt->add_children();
        childType->CopyFrom(childVec->vectype());
    }
}

int Splitter::SplitComplexColumns(VectorBatch& vb)
{
    for (auto &pid: partition_used_) {
        auto pos = partition_row_offset_base_[pid];
        auto end = partition_row_offset_base_[pid + 1];
        auto num_rows = end - pos;
        std::vector<uint32_t> row_ids(num_rows);
        for (int32_t i = 0; pos < end; ++pos, ++i) {
            row_ids[i] = row_offset_row_id_[pos];
        }

        for (uint complex_col_idx = 0; complex_col_idx < complex_type_array_idx_.size(); ++complex_col_idx) {
            auto col_idx_vb = complex_type_array_idx_[complex_col_idx];
            auto *vector = vb.Get(col_idx_vb);
            int32_t col_idx_schema = singlePartitionFlag ? col_idx_vb : (col_idx_vb - 1);
            DataTypePtr dataType = inputDataTypes_[col_idx_schema];

            if (partition_complex_type_proto_vecs_[pid][complex_col_idx] == nullptr) {
                spark::Vec* proto_vec = new spark::Vec();
                partition_complex_type_proto_vecs_[pid][complex_col_idx] = proto_vec;
                SerializeColumn(vector, row_ids, *proto_vec, dataType);
            } else {
                spark::Vec tmpVec;
                SerializeColumn(vector, row_ids, tmpVec, dataType);
                MergeProtoVec(*partition_complex_type_proto_vecs_[pid][complex_col_idx], tmpVec);
            }
        }
    }

    return 0;
}

void Splitter::MergeProtoVec(spark::Vec& dst, const spark::Vec& src)
{
    dst.set_size(dst.size() + src.size());

    dst.mutable_nulls()->append(src.nulls());

    if (!src.values().empty()) {
        dst.mutable_values()->append(src.values());
    }

    if (!src.offsets().empty()) {
        auto* dstOffsetsStr = dst.mutable_offsets();
        int32_t dstCount = static_cast<int32_t>(dstOffsetsStr->size() / sizeof(int32_t));
        auto* dstOffsets = reinterpret_cast<const int32_t*>(dstOffsetsStr->data());
        int32_t baseOffset = dstOffsets[dstCount - 1];

        int32_t srcCount = static_cast<int32_t>(src.offsets().size() / sizeof(int32_t));
        auto* srcOffsets = reinterpret_cast<const int32_t*>(src.offsets().data());

        std::string adjusted;
        adjusted.resize((srcCount - 1) * sizeof(int32_t));
        auto* adjustedData = reinterpret_cast<int32_t*>(adjusted.data());
        for (int32_t i = 1; i < srcCount; ++i) {
            adjustedData[i - 1] = srcOffsets[i] + baseOffset;
        }
        dstOffsetsStr->append(adjusted);
    }

    for (int i = 0; i < src.subvectors_size(); ++i) {
        MergeProtoVec(*dst.mutable_subvectors(i), src.subvectors(i));
    }
}

int Splitter::SplitBinaryArray(VectorBatch& vb)
{
    auto vec_cnt_vb = vb.GetVectorCount(); // Total column count, possibly including partition ID
    auto vec_cnt_schema = singlePartitionFlag ? vec_cnt_vb : vec_cnt_vb - 1; // Schema column count: subtract partition ID column unless in single-partition mode
    for (auto col_schema = 0; col_schema < vec_cnt_schema; ++col_schema) {
        switch (column_type_id_[col_schema]) {
            case SHUFFLE_BINARY: {
                auto col_vb = singlePartitionFlag ? col_schema : col_schema + 1;
                auto *varcharVector = vb.Get(col_vb);
                varcharVectorCache.insert(varcharVector);
                if (varcharVector->HasNull()) {
                    this->template SplitBinaryVector<true>(varcharVector, col_schema);
                } else {
                    this->template SplitBinaryVector<false>(varcharVector, col_schema);
                }
                break;
            }
            case SHUFFLE_LARGE_BINARY:
                break;
            default:{
                break;
            }
        }
    }
    return 0;
}

int Splitter::SplitFixedWidthValidityBuffer(VectorBatch& vb){
    for (uint col = 0; col < fixed_width_array_idx_.size(); ++col) {
        auto col_idx = fixed_width_array_idx_[col];
        auto& dst_addrs = partition_fixed_width_validity_addrs_[col];

        if (vb.Get(col_idx)->HasNull()) {
            for (auto pid = 0; pid < num_partitions_; ++pid) {
                if (partition_id_cnt_cur_[pid] > 0 && dst_addrs[pid] == nullptr) {
                    // init bitmap if it's null
                    auto new_size = partition_id_cnt_cur_[pid] > options_.buffer_size
                        ? partition_id_cnt_cur_[pid]
                        : options_.buffer_size;
                    auto ptr_tmp = static_cast<uint8_t *>(options_.allocator->Alloc(new_size));
                    if (nullptr == ptr_tmp) {
                        throw std::runtime_error("Allocator for ValidityBuffer Failed! ");
                    }
                    std::shared_ptr<Buffer> validity_buffer (
                        new Buffer((uint8_t *)ptr_tmp, partition_id_cnt_cur_[pid], new_size));
                    dst_addrs[pid] = const_cast<uint8_t*>(validity_buffer->data_);
                    memset(validity_buffer->data_, 0, new_size);
                    partition_fixed_width_buffers_[col][pid][0] = std::move(validity_buffer);
                    fixed_nullBuffer_size_[pid] += new_size;
                }
            }

            Encoding validityEnc = vb.Get(col_idx)->GetEncoding();
            if (validityEnc == OMNI_ENCODING_CONST) {
                uint8_t constNullVal = vb.Get(col_idx)->IsNull(0) ? 1 : 0;
                for (auto &pid : partition_used_) {
                    auto dstPidBase = dst_addrs[pid] + partition_buffer_idx_base_[pid];
                    auto pos = partition_row_offset_base_[pid];
                    auto end = partition_row_offset_base_[pid + 1];
                    for (; pos < end; ++pos) {
                        *dstPidBase++ = constNullVal;
                    }
                }
            } else if (validityEnc == OMNI_DICTIONARY) {
                for (auto &pid: partition_used_) {
                    auto dstPidBase = dst_addrs[pid] + partition_buffer_idx_base_[pid];
                    auto pos = partition_row_offset_base_[pid];
                    auto end = partition_row_offset_base_[pid + 1];
                    for (; pos < end; ++pos) {
                        auto rowId = row_offset_row_id_[pos];
                        *dstPidBase++ = vb.Get(col_idx)->IsNull(rowId);
                    }
                }
            } else if (validityEnc == OMNI_FLAT) {
                auto src_addr = unsafe::UnsafeBaseVector::GetNulls(vb.Get(col_idx));
                for (auto &pid: partition_used_) {
                    auto dstPidBase = dst_addrs[pid] + partition_buffer_idx_base_[pid];
                    auto pos = partition_row_offset_base_[pid];
                    auto end = partition_row_offset_base_[pid + 1];
                    for (; pos < end; ++pos) {
                        auto rowId = row_offset_row_id_[pos];
                        *dstPidBase++ = omniruntime::BitUtil::IsBitSet(src_addr, rowId);
                    }
                }
            } else {
             	throw std::runtime_error(
             	    std::string("SplitFixedWidthValidityBuffer: unsupported vector encoding ") +
             	    std::to_string(static_cast<int>(validityEnc)));
            }
        }
    }
    return 0;
}

int Splitter::CacheVectorBatch(int32_t partition_id, bool reset_buffers) {
    if (partition_buffer_idx_base_[partition_id] > 0 && fixed_width_array_idx_.size() > 0) {
        auto fixed_width_idx = 0;
        auto num_fields = num_fields_;
        int64_t batch_partition_size = 0;
        std::vector<std::vector<std::shared_ptr<Buffer>>> bufferArrayTotal(num_fields);

        for (int i = 0; i < num_fields; ++i) {
            switch (column_type_id_[i]) {
                case SHUFFLE_BINARY:
                case SHUFFLE_LARGE_BINARY:
                case SHUFFLE_ARRAY:
                case SHUFFLE_MAP:
                case SHUFFLE_ROW:
                case SHUFFLE_NULL: {
                    break;
                }
                default: {
                    auto& buffers = partition_fixed_width_buffers_[fixed_width_idx][partition_id];
                    if (buffers[0] != nullptr) {
                        batch_partition_size += buffers[0]->capacity_;
                    }
                    batch_partition_size += buffers[1]->capacity_;
                    if (reset_buffers) {
                        bufferArrayTotal[fixed_width_idx] = std::move(buffers);
                        buffers = {nullptr};
                        partition_fixed_width_validity_addrs_[fixed_width_idx][partition_id] = nullptr;
                        partition_fixed_width_value_addrs_[fixed_width_idx][partition_id] = nullptr;
                    } else {
                        bufferArrayTotal[fixed_width_idx] = buffers;
                    }
                    fixed_width_idx++;
                    break;
                }
            }
        }
	cached_vectorbatch_size_ += batch_partition_size;
	partition_cached_vectorbatch_[partition_id].push_back(std::move(bufferArrayTotal));
	fixed_valueBuffer_size_[partition_id] = 0;
	fixed_nullBuffer_size_[partition_id] = 0;
	partition_buffer_idx_base_[partition_id] = 0;
    }
    return 0;
}

int Splitter::DoSplit(VectorBatch& vb) {
    // prepare partition buffers and spill if necessary
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        if (fixed_width_array_idx_.size() > 0 &&
            partition_id_cnt_cur_[pid] > 0 &&
            partition_buffer_idx_base_[pid] + partition_id_cnt_cur_[pid] > partition_buffer_size_[pid]) {
            auto new_size = partition_id_cnt_cur_[pid] > options_.buffer_size ? partition_id_cnt_cur_[pid] : options_.buffer_size;
            if (partition_buffer_size_[pid] == 0) {
                AllocatePartitionBuffers(pid, new_size);
            } else {
                    CacheVectorBatch(pid, true);
                    AllocatePartitionBuffers(pid, new_size);
            }
        }
    }
    BuildPartition2Row(vb.GetRowCount());

    SplitFixedWidthValueBuffer(vb);
    SplitFixedWidthValidityBuffer(vb);

    current_fixed_alloc_buffer_size_ = 0;
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        // update partition buffer base
        partition_buffer_idx_base_[pid] += partition_id_cnt_cur_[pid];
        current_fixed_alloc_buffer_size_ += fixed_valueBuffer_size_[pid];
        current_fixed_alloc_buffer_size_ += fixed_nullBuffer_size_[pid];
    }

    // Binary split last vector batch...
    SplitBinaryArray(vb);

    // Complex type split
    if (complex_type_array_idx_.size() > 0) {
        SplitComplexColumns(vb);
    }

    num_row_splited_ += vb.GetRowCount();
    // release the fixed width vector and release vectorBatch at the same time
    ReleaseVectorBatch(&vb);
    this->ResetInputVecBatch();

    // spill
    // process level: If the memory usage of the current executor exceeds the threshold, spill is triggered.
    uint64_t usedMemorySize = omniruntime::mem::MemoryManager::GetGlobalAccountedMemory();
    if (usedMemorySize > options_.executor_spill_mem_threshold) {
        LogsDebug(" Spill For Executor Memory Size Threshold.");
        if (rss_mode_) {
            TIME_NANO_OR_RAISE(total_spill_time_, SpillToRss());
        } else {
            TIME_NANO_OR_RAISE(total_spill_time_, SpillToTmpFile());
            isSpill = true;
        }
    }

    // task level: If the memory usage of the current task exceeds the threshold, spill is triggered.
    if (cached_vectorbatch_size_ + current_fixed_alloc_buffer_size_ >= options_.task_spill_mem_threshold) {
        LogsDebug(" Spill For Task Memory Size Threshold.");
        if (rss_mode_) {
            TIME_NANO_OR_RAISE(total_spill_time_, SpillToRss());
        } else {
            TIME_NANO_OR_RAISE(total_spill_time_, SpillToTmpFile());
            isSpill = true;
        }
    }
    return 0;
}

void Splitter::ToSplitterTypeId(int num_cols)
{
    for (int i = 0; i < num_cols; ++i) {
        switch (input_col_types.inputVecTypeIds[i]) {
            case OMNI_BYTE: {
                CastOmniToShuffleType(OMNI_BYTE, SHUFFLE_1BYTE);
                break;
            }
            case OMNI_BOOLEAN: {
                CastOmniToShuffleType(OMNI_BOOLEAN, SHUFFLE_1BYTE);
                break;
            }
            case OMNI_SHORT: {
                CastOmniToShuffleType(OMNI_SHORT, SHUFFLE_2BYTE);
                break;
            }
            case OMNI_INT: {
                CastOmniToShuffleType(OMNI_INT, SHUFFLE_4BYTE);
                break;
            }
            case OMNI_LONG: {
                CastOmniToShuffleType(OMNI_LONG, SHUFFLE_8BYTE);
                break;
            }
            case OMNI_TIMESTAMP: {
                CastOmniToShuffleType(OMNI_TIMESTAMP, SHUFFLE_8BYTE);
                break;
            }
            case OMNI_DOUBLE: {
                CastOmniToShuffleType(OMNI_DOUBLE, SHUFFLE_8BYTE);
                break;
            }
            case OMNI_FLOAT: {
                CastOmniToShuffleType(OMNI_FLOAT, SHUFFLE_4BYTE);
                break;
            }
            case OMNI_DATE32: {
                CastOmniToShuffleType(OMNI_DATE32, SHUFFLE_4BYTE);
                break;
            }
            case OMNI_DATE64: {
                CastOmniToShuffleType(OMNI_DATE64, SHUFFLE_8BYTE);
                break;
            }
            case OMNI_DECIMAL64: {
                CastOmniToShuffleType(OMNI_DECIMAL64, SHUFFLE_8BYTE);
                break;
            }
            case OMNI_DECIMAL128: {
                CastOmniToShuffleType(OMNI_DECIMAL128, SHUFFLE_DECIMAL128);
                break;
            }
            case OMNI_VARBINARY: {
                CastOmniToShuffleType(OMNI_VARBINARY, SHUFFLE_BINARY);
                break;
            }
            case OMNI_CHAR: {
                CastOmniToShuffleType(OMNI_CHAR, SHUFFLE_BINARY);
                break;
            }
            case OMNI_VARCHAR: {
                CastOmniToShuffleType(OMNI_VARCHAR, SHUFFLE_BINARY);
                break;
            }
            case OMNI_ARRAY: {
                CastOmniToShuffleType(OMNI_ARRAY, SHUFFLE_ARRAY);
                break;
            }
            case OMNI_MAP: {
                CastOmniToShuffleType(OMNI_MAP, SHUFFLE_MAP);
                break;
            }
            case OMNI_ROW: {
                CastOmniToShuffleType(OMNI_ROW, SHUFFLE_ROW);
                break;
            }
            default: throw std::runtime_error("Unsupported DataTypeId: " + input_col_types.inputVecTypeIds[i]);
        }
    }
}

void Splitter::CastOmniToShuffleType(DataTypeId omniType, ShuffleTypeId shuffleType)
{
    proto_col_types_.push_back(CastOmniTypeIdToProtoVecType(omniType));
    column_type_id_.push_back(shuffleType);
}

int Splitter::Split_Init(){
    num_row_splited_ = 0;
    cached_vectorbatch_size_ = 0;

    partition_id_cnt_cur_ = new int32_t[num_partitions_]();
    partition_id_cnt_cache_ = new uint64_t[num_partitions_]();
    partition_buffer_size_ = new int32_t[num_partitions_]();
    partition_buffer_idx_base_ = new int32_t[num_partitions_]();
    partition_buffer_idx_offset_ = new int32_t[num_partitions_]();
    partition_serialization_size_ = new uint32_t[num_partitions_]();

    partition_cached_vectorbatch_.resize(num_partitions_);
    fixed_width_array_idx_.clear();
    complex_type_array_idx_.clear();
    partition_lengths_.resize(num_partitions_);

    fixed_valueBuffer_size_ = new uint32_t[num_partitions_]();
    fixed_nullBuffer_size_ = new uint32_t[num_partitions_]();

    // obtain configed dir from Environment Variables
    configured_dirs_ = GetConfiguredLocalDirs();
    sub_dir_selection_.assign(configured_dirs_.size(), 0);

    // Both data_file and shuffle_index_file should be set through jni.
    // For test purpose, Create a temporary subdirectory in the system temporary
    // dir with prefix "columnar-shuffle"
    if (options_.data_file.length() == 0 && !options_.rss_mode) {
        options_.data_file = CreateTempShuffleFile(configured_dirs_[0]);
    }

    for (uint i = 0; i < column_type_id_.size(); ++i) {
        switch (column_type_id_[i]) {
            case ShuffleTypeId::SHUFFLE_1BYTE:
            case ShuffleTypeId::SHUFFLE_2BYTE:
            case ShuffleTypeId::SHUFFLE_4BYTE:
            case ShuffleTypeId::SHUFFLE_8BYTE:
            case ShuffleTypeId::SHUFFLE_DECIMAL128:
                if (singlePartitionFlag) {
                    fixed_width_array_idx_.push_back(i);
                } else {
                    fixed_width_array_idx_.push_back(i + 1);
                }
                break;
            case ShuffleTypeId::SHUFFLE_ARRAY:
            case ShuffleTypeId::SHUFFLE_MAP:
            case ShuffleTypeId::SHUFFLE_ROW:
               if (singlePartitionFlag) {
                   complex_type_array_idx_.push_back(i);
               } else {
                   complex_type_array_idx_.push_back(i + 1);
               }
               break;
            default:
                break;
        }
    }
    auto num_fixed_width = fixed_width_array_idx_.size();
    partition_fixed_width_validity_addrs_.resize(num_fixed_width);
    partition_fixed_width_value_addrs_.resize(num_fixed_width);
    partition_fixed_width_buffers_.resize(num_fixed_width);
    for (uint i = 0; i < num_fixed_width; ++i) {
        partition_fixed_width_validity_addrs_[i].resize(num_partitions_);
        partition_fixed_width_value_addrs_[i].resize(num_partitions_);
        partition_fixed_width_buffers_[i].resize(num_partitions_);
    }

    /* init varchar partition */
    vc_partition_array_buffers_.resize(num_partitions_);
    for (auto i = 0; i < num_partitions_; ++i) {
        vc_partition_array_buffers_[i].resize(column_type_id_.size());
    }

    /* init complex type (Array/Map/Struct) partition storage */
    auto num_complex_types = complex_type_array_idx_.size();
    partition_complex_type_proto_vecs_.resize(num_partitions_);
    for (auto i = 0; i < num_partitions_; ++i) {
        partition_complex_type_proto_vecs_[i].resize(num_complex_types);
    }

    partition_arena_.resize(num_partitions_);
    partition_row_batch.resize(num_partitions_);
    partition_row_batch_count.resize(num_partitions_);
    std::fill(partition_row_batch_count.begin(), partition_row_batch_count.end(), 0);
    partition_rows.resize(num_partitions_);
    return 0;
}

int Splitter::Split(VectorBatch& vb )
{
    LogsTrace(" split vb row number: %d ", vb.GetRowCount());
    TIME_NANO_OR_RAISE(total_compute_pid_time_, ComputeAndCountPartitionId(vb));

    DoSplit(vb);
    return 0;
}

int Splitter::SplitByRow(VectorBatch *vecBatch) {
    int32_t rowCount = vecBatch->GetRowCount();
    for (int pid = 0; pid < num_partitions_; ++pid) {
        if (row_info_pool_enabled_) {
            auto &rows = partition_row_views_[pid];
            auto needCapacity = rows.size() + rowCount;
            if (rows.capacity() < needCapacity) {
                rows.reserve(std::max(rows.capacity() * expansion, needCapacity));
            }
        } else {
            auto needCapacity = partition_rows[pid].size() + rowCount;
            if (partition_rows[pid].capacity() < needCapacity) {
                auto prepareCapacity = partition_rows[pid].capacity() * expansion;
                auto newCapacity = prepareCapacity > needCapacity ? prepareCapacity : needCapacity;
                partition_rows[pid].reserve(newCapacity);
            }
        }
    }

    if (singlePartitionFlag) {
        RowBatch *rowBatch = VectorHelper::TransRowBatchFromVectorBatch(vecBatch);
        for (int i = 0; i < rowCount; ++i) {
            RowInfo *rowInfo = rowBatch->Get(i);
            partition_rows[0].emplace_back(std::unique_ptr<RowInfo>(rowInfo));
            total_input_size += rowInfo->length;
        }
        delete rowBatch;
        delete vecBatch;
    } else {
        auto tmpVectorBatch = new VectorBatch(rowCount);
        partition_id_.resize(rowCount);
        memset(partition_id_cnt_cur_, 0, num_partitions_ * sizeof(int32_t));
        BaseVector *pidCol = vecBatch->Get(0);

        if (pidCol->GetEncoding() == OMNI_ENCODING_CONST) {
            int32_t constPid = reinterpret_cast<ConstVector<int32_t> *>(pidCol)->GetConstValue();
            if (constPid >= num_partitions_) {
                LogsError(" Illegal pid Value: %d >= partition number %d .", constPid, num_partitions_);
                throw std::runtime_error("Shuffle pidVec Illegal pid Value!");
            }
            partition_id_cnt_cur_[constPid] += rowCount;
            for (int i = 0; i < rowCount; ++i) {
                partition_id_[i] = constPid;
            }
        } else if (pidCol->GetEncoding() == OMNI_DICTIONARY) {
            auto pidVec = reinterpret_cast<Vector<DictionaryContainer<int32_t>> *>(pidCol);
            for (int i = 0; i < rowCount; ++i) {
                auto pid = pidVec->GetValue(i);
                if (pid >= num_partitions_) {
                    LogsError(" Illegal pid Value: %d >= partition number %d .", pid, num_partitions_);
                    throw std::runtime_error("Shuffle pidVec Illegal pid Value!");
                }
                partition_id_[i] = pid;
                partition_id_cnt_cur_[pid]++;
            }
        } else if (pidCol->GetEncoding() == OMNI_FLAT) {
            auto pidVec = reinterpret_cast<Vector<int32_t> *>(pidCol);
            for (int i = 0; i < rowCount; ++i) {
                auto pid = pidVec->GetValue(i);
                if (pid >= num_partitions_) {
                    LogsError(" Illegal pid Value: %d >= partition number %d .", pid, num_partitions_);
                    throw std::runtime_error("Shuffle pidVec Illegal pid Value!");
                }
                partition_id_[i] = pid;
                partition_id_cnt_cur_[pid]++;
            }
        } else {
         	throw std::runtime_error(
         	    std::string("SplitByRow(pid column): unsupported vector encoding ") +
         	    std::to_string(static_cast<int>(pidCol->GetEncoding())));
        }
        BuildPartition2Row(rowCount);
        for (int i = 1; i < vecBatch->GetVectorCount(); ++i) {
            tmpVectorBatch->Append(vecBatch->Get(i));
        }
        vecBatch->ResizeVectorCount(1);
        std::vector<DataTypeId> typeIds;
        std::vector<Encoding> encodings;
        int32_t vecCount = tmpVectorBatch->GetVectorCount();
        for (int i = 0; i < vecCount; i++) {
            typeIds.push_back(tmpVectorBatch->Get(i)->GetTypeId());
            encodings.push_back(tmpVectorBatch->Get(i)->GetEncoding());
        }
        auto rowBuffer = std::make_unique<RowBuffer>(typeIds, encodings, typeIds.size() - 1);
        // Legacy twin buffer for OMNI_ROW_SPLIT_VERIFY: serialized twice per row, memcmp'd.
        std::unique_ptr<RowBuffer> verifyRowBuffer;
        omniruntime::mem::SimpleArenaAllocator verifyArena;
        if (RowSplitVerifyEnabled()) {
            verifyRowBuffer = std::make_unique<RowBuffer>(typeIds, encodings, typeIds.size() - 1);
        }
        const bool directEnabled = RowSplitDirectEnabled();

        for (auto &pid: partition_used_) {
            auto pos = partition_row_offset_base_[pid];
            auto end = partition_row_offset_base_[pid + 1];
            for (; pos < end; ++pos) {
                const int32_t rowIdx = static_cast<int32_t>(row_offset_row_id_[pos]);
                int32_t oneRowLen;
                if (directEnabled) {
                    oneRowLen = rowBuffer->FillBufferDirect(tmpVectorBatch, rowIdx, partition_arena_[pid]);
                    if (verifyRowBuffer != nullptr) {
                        verifyRowBuffer->TransValueFromVectorBatch(tmpVectorBatch, rowIdx);
                        const int32_t legacyLen = verifyRowBuffer->FillBuffer(verifyArena);
                        const bool lengthMismatch = legacyLen != oneRowLen;
                        if (lengthMismatch
                            || std::memcmp(verifyRowBuffer->GetRowBuffer(), rowBuffer->GetRowBuffer(),
                                   std::min(oneRowLen, legacyLen)) != 0) {
                            LogsError("ROW_SPLIT_VERIFY mismatch pid=%d rowIdx=%d directLen=%d legacyLen=%d",
                                pid, rowIdx, oneRowLen, legacyLen);
                        }
                        verifyArena.Reset();
                    }
                } else {
                    rowBuffer->TransValueFromVectorBatch(tmpVectorBatch, rowIdx);
                    oneRowLen = rowBuffer->FillBuffer(partition_arena_[pid]);
                }
                if (row_info_pool_enabled_) {
                    partition_row_views_[pid].push_back({rowBuffer->TakeRowBuffer(), oneRowLen});
                } else {
                    partition_rows[pid].emplace_back(std::make_unique<RowInfo>(rowBuffer->TakeRowBuffer(), oneRowLen, false));
                }
                total_input_size += oneRowLen;
            }
        }

        delete vecBatch;
        delete tmpVectorBatch;
    }

    // spill
    // process level: If the memory usage of the current executor exceeds the threshold, spill is triggered.
    uint64_t usedMemorySize = omniruntime::mem::MemoryManager::GetGlobalAccountedMemory();
    if (usedMemorySize > options_.executor_spill_mem_threshold) {
        if (rss_mode_) {
            TIME_NANO_OR_RAISE(total_spill_time_, SpillToRssByRow());
        } else {
            TIME_NANO_OR_RAISE(total_spill_time_, SpillToTmpFileByRow());
            isSpill = true;
        }
        total_input_size = 0;
    }

    // task level: If the memory usage of the current task exceeds the threshold, spill is triggered.
    if (total_input_size > options_.task_spill_mem_threshold) {
        if (rss_mode_) {
            TIME_NANO_OR_RAISE(total_spill_time_, SpillToRssByRow());
        } else {
            TIME_NANO_OR_RAISE(total_spill_time_, SpillToTmpFileByRow());
            isSpill = true;
        }
        total_input_size = 0;
    }
    return 0;
}

std::shared_ptr<Buffer> Splitter::CaculateSpilledTmpFilePartitionOffsets() {
    void *ptr_tmp = static_cast<void *>(options_.allocator->Alloc((num_partitions_ + 1) * sizeof(uint64_t)));
    if (nullptr == ptr_tmp) {
        throw std::runtime_error("Allocator for partitionOffsets Failed! ");
    }
    std::shared_ptr<Buffer> ptrPartitionOffsets (new Buffer((uint8_t*)ptr_tmp, 0, (num_partitions_ + 1) * sizeof(uint64_t)));
    uint64_t pidOffset = 0;

    auto pid = 0;
    for (pid = 0; pid < num_partitions_; ++pid) {
        reinterpret_cast<uint64_t *>(ptrPartitionOffsets->data_)[pid] = pidOffset;
        pidOffset += partition_serialization_size_[pid];
        // reset partition_cached_vectorbatch_size_ to 0
        partition_serialization_size_[pid] = 0;
    }
    reinterpret_cast<uint64_t *>(ptrPartitionOffsets->data_)[pid] = pidOffset;
    return ptrPartitionOffsets;
}

std::unordered_map<int32_t, spark::VecType::VecTypeId> omniTypeToVecTypeMap = {
    {OMNI_NONE, spark::VecType::VEC_TYPE_NONE},
    {OMNI_INT, spark::VecType::VEC_TYPE_INT},
    {OMNI_LONG, spark::VecType::VEC_TYPE_LONG},
    {OMNI_DOUBLE, spark::VecType::VEC_TYPE_DOUBLE},
    {OMNI_FLOAT, spark::VecType::VEC_TYPE_FLOAT},
    {OMNI_BOOLEAN, spark::VecType::VEC_TYPE_BOOLEAN},
    {OMNI_SHORT, spark::VecType::VEC_TYPE_SHORT},
    {OMNI_DECIMAL64, spark::VecType::VEC_TYPE_DECIMAL64},
    {OMNI_DECIMAL128, spark::VecType::VEC_TYPE_DECIMAL128},
    {OMNI_DATE32, spark::VecType::VEC_TYPE_DATE32},
    {OMNI_DATE64, spark::VecType::VEC_TYPE_DATE64},
    {OMNI_TIME32, spark::VecType::VEC_TYPE_TIME32},
    {OMNI_TIME64, spark::VecType::VEC_TYPE_TIME64},
    {OMNI_TIMESTAMP, spark::VecType::VEC_TYPE_TIMESTAMP},
    {OMNI_INTERVAL_MONTHS, spark::VecType::VEC_TYPE_INTERVAL_MONTHS},
    {OMNI_INTERVAL_DAY_TIME, spark::VecType::VEC_TYPE_INTERVAL_DAY_TIME},
    {OMNI_VARCHAR, spark::VecType::VEC_TYPE_VARCHAR},
    {OMNI_CHAR, spark::VecType::VEC_TYPE_CHAR},
    {OMNI_VARBINARY, spark::VecType::VEC_TYPE_VARBINARY},
    {OMNI_CONTAINER, spark::VecType::VEC_TYPE_CONTAINER},
    {OMNI_BYTE, spark::VecType::VEC_TYPE_BYTE},
    {OMNI_VARBINARY, spark::VecType::VEC_TYPE_VARBINARY},
    {OMNI_INVALID, spark::VecType::VEC_TYPE_INVALID},
    {OMNI_ARRAY, spark::VecType::VEC_TYPE_ARRAY},
    {OMNI_MAP, spark::VecType::VEC_TYPE_MAP},
    {OMNI_ROW, spark::VecType::VEC_TYPE_ROW},
};

spark::VecType::VecTypeId Splitter::CastOmniTypeIdToProtoVecType(int32_t omniType) {
    auto result = omniTypeToVecTypeMap.find(omniType);
    if (result == omniTypeToVecTypeMap.end()) {
        throw std::runtime_error("CastOmniTypeIdToProtoVecType() unexpected OmniTypeId");
    } else {
        return result->second;
    }
}

std::shared_ptr<omniruntime::type::DataType> Splitter::ProtoTypeToOmniType(const spark::VecType& protoType)
{
    auto omniTypeId = static_cast<omniruntime::type::DataTypeId>(protoType.typeid_());

    switch (omniTypeId) {
        case OMNI_INT:
            return IntDataType::Instance();
        case OMNI_LONG:
            return LongDataType::Instance();
        case OMNI_DOUBLE:
            return DoubleDataType::Instance();
        case OMNI_FLOAT:
            return FloatDataType::Instance();
        case OMNI_BOOLEAN:
            return BooleanDataType::Instance();
        case OMNI_SHORT:
            return ShortDataType::Instance();
        case OMNI_BYTE:
            return ByteDataType::Instance();
        case OMNI_DATE32:
            return Date32DataType::Instance();
        case OMNI_DATE64:
            return Date64DataType::Instance();
        case OMNI_TIME32:
            return Time32DataType::Instance();
        case OMNI_TIME64:
            return Time64DataType::Instance();
        case OMNI_TIMESTAMP:
            return TimestampDataType::Instance();
        case OMNI_DECIMAL64:
            return std::make_shared<Decimal64DataType>(protoType.precision(), protoType.scale());
        case OMNI_DECIMAL128:
            return std::make_shared<Decimal128DataType>(protoType.precision(), protoType.scale());
        case OMNI_VARCHAR:
            return VarcharDataType::Instance();
        case OMNI_CHAR:
            return CharDataType::Instance();
        case OMNI_VARBINARY:
            return VarBinaryDataType::Instance();
        case OMNI_ARRAY: {
            auto elementType = ProtoTypeToOmniType(protoType.children(0));
            auto arrayType = std::make_shared<ArrayType>(elementType);
            return arrayType;
        }
        case OMNI_MAP: {
            auto keyType = ProtoTypeToOmniType(protoType.children(0));
            auto valueType = ProtoTypeToOmniType(protoType.children(1));
            auto mapType = std::make_shared<MapType>(keyType, valueType);
            return mapType;
        }
        // TODO: need fieldNames?
        case OMNI_ROW: {
            int childCount = protoType.children_size();
            std::vector<std::shared_ptr<DataType>> childTypes;
            for (int i = 0; i < childCount; ++i) {
                childTypes.push_back(ProtoTypeToOmniType(protoType.children(i)));
            }
            auto rowType = std::make_shared<RowType>(childTypes);
            return rowType;
        }
        default:
            throw std::runtime_error("Unexpected OmniTypeId in ProtoTypeToOmniType(): " + omniTypeId);
    }
}

void Splitter::SerializingFixedColumns(int32_t partitionId,
                                      spark::Vec& vec,
                                      int fixColIndexTmp,
                                      SplitRowInfo* splitRowInfoTmp)
{
    LogsDebug(" Fix col :%d th, partition_cached_vectorbatch_[%d].size: %ld", fixColIndexTmp, partitionId, partition_cached_vectorbatch_[partitionId].size());
    if (splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp] < partition_cached_vectorbatch_[partitionId].size()) {
        auto colIndexTmpSchema = 0;
        colIndexTmpSchema = singlePartitionFlag ? fixed_width_array_idx_[fixColIndexTmp] : fixed_width_array_idx_[fixColIndexTmp] - 1;
        auto onceCopyLen = splitRowInfoTmp->onceCopyRow * (1 << column_type_id_[colIndexTmpSchema]);

        std::string valueStr;
        valueStr.resize(onceCopyLen);
        std::string nullStr;

        std::shared_ptr<Buffer> ptr_value (new Buffer((uint8_t*)valueStr.data(), 0, onceCopyLen, false));
        std::shared_ptr<Buffer> ptr_validity;

        uint destCopyedLength = 0;
        uint memCopyLen = 0;
        uint cacheBatchSize = 0;
        bool nullAllocated = false;
        while (destCopyedLength < onceCopyLen) {
            if (splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp] >= partition_cached_vectorbatch_[partitionId].size()) {
                throw std::runtime_error("Columnar shuffle CacheBatchIndex out of bound.");
            }
            cacheBatchSize = partition_cached_vectorbatch_[partitionId][splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp]][fixColIndexTmp][1]->size_;
            LogsDebug(" partitionId:%d  splitRowInfoTmp.cacheBatchIndex[%d]:%d  cacheBatchSize:%d  onceCopyLen:%d  destCopyedLength:%d  splitRowInfoTmp->cacheBatchCopyedLen[fixColIndexTmp]:%d ",
                      partitionId,
                      fixColIndexTmp,
                      splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp],
                      cacheBatchSize,
                      onceCopyLen,
                      destCopyedLength,
                      splitRowInfoTmp->cacheBatchCopyedLen[fixColIndexTmp]);
            if (not nullAllocated && partition_cached_vectorbatch_[partitionId][splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp]][fixColIndexTmp][0] != nullptr) {
                nullStr.resize(splitRowInfoTmp->onceCopyRow);
                ptr_validity.reset(new Buffer((uint8_t*)nullStr.data(), 0, splitRowInfoTmp->onceCopyRow, false));
                nullAllocated = true;
            }
            if ((onceCopyLen - destCopyedLength) >= (cacheBatchSize - splitRowInfoTmp->cacheBatchCopyedLen[fixColIndexTmp])) {
                memCopyLen = cacheBatchSize - splitRowInfoTmp->cacheBatchCopyedLen[fixColIndexTmp];
                memcpy((uint8_t*)(ptr_value->data_) + destCopyedLength,
                       partition_cached_vectorbatch_[partitionId][splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp]][fixColIndexTmp][1]->data_ + splitRowInfoTmp->cacheBatchCopyedLen[fixColIndexTmp],
                       memCopyLen);

                if (partition_cached_vectorbatch_[partitionId][splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp]][fixColIndexTmp][0] != nullptr) {
                    memcpy((uint8_t*)(ptr_validity->data_) + (destCopyedLength / (1 << column_type_id_[colIndexTmpSchema])),
                           partition_cached_vectorbatch_[partitionId][splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp]][fixColIndexTmp][0]->data_ + (splitRowInfoTmp->cacheBatchCopyedLen[fixColIndexTmp] / (1 << column_type_id_[colIndexTmpSchema])),
                           memCopyLen / (1 << column_type_id_[colIndexTmpSchema]));

                    options_.allocator->Free(partition_cached_vectorbatch_[partitionId][splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp]][fixColIndexTmp][0]->data_,
                                             partition_cached_vectorbatch_[partitionId][splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp]][fixColIndexTmp][0]->capacity_);
                    partition_cached_vectorbatch_[partitionId][splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp]][fixColIndexTmp][0]->SetReleaseFlag();
                }
                options_.allocator->Free(partition_cached_vectorbatch_[partitionId][splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp]][fixColIndexTmp][1]->data_,
                                         partition_cached_vectorbatch_[partitionId][splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp]][fixColIndexTmp][1]->capacity_);
                partition_cached_vectorbatch_[partitionId][splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp]][fixColIndexTmp][1]->SetReleaseFlag();
                destCopyedLength += memCopyLen;
                splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp] += 1; // cacheBatchIndex下标后移
                splitRowInfoTmp->cacheBatchCopyedLen[fixColIndexTmp] = 0; // 初始化下一个cacheBatch的起始偏移
            } else {
                memCopyLen = onceCopyLen - destCopyedLength;
                memcpy((uint8_t*)(ptr_value->data_) + destCopyedLength,
                    partition_cached_vectorbatch_[partitionId][splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp]][fixColIndexTmp][1]->data_ + splitRowInfoTmp->cacheBatchCopyedLen[fixColIndexTmp],
                    memCopyLen);
                // (destCopyedLength / (1 << column_type_id_[colIndexTmpSchema])) 等比例计算null数组偏移

                if(partition_cached_vectorbatch_[partitionId][splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp]][fixColIndexTmp][0] != nullptr) {
                    memcpy((uint8_t*)(ptr_validity->data_) + (destCopyedLength / (1 << column_type_id_[colIndexTmpSchema])),
                                        partition_cached_vectorbatch_[partitionId][splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp]][fixColIndexTmp][0]->data_ + (splitRowInfoTmp->cacheBatchCopyedLen[fixColIndexTmp] / (1 << column_type_id_[colIndexTmpSchema])),
                                        memCopyLen / (1 << column_type_id_[colIndexTmpSchema]));
                }
                destCopyedLength = onceCopyLen; // copy目标完成，结束while循环
                splitRowInfoTmp->cacheBatchCopyedLen[fixColIndexTmp] += memCopyLen;
            }
            LogsDebug("  memCopyedLen=%d, splitRowInfoTmp.cacheBatchIndex[fix_col%d]=%d   splitRowInfoTmp.cacheBatchCopyedLen[fix_col%d]=%d ",
                    memCopyLen,
                    fixColIndexTmp,
                    splitRowInfoTmp->cacheBatchIndex[fixColIndexTmp],
                    fixColIndexTmp,
                    splitRowInfoTmp->cacheBatchCopyedLen[fixColIndexTmp]);
        }
        auto *protoValue = vec.mutable_values();
        *protoValue = std::move(valueStr);
        auto *protoNulls = vec.mutable_nulls();
        *protoNulls = std::move(nullStr);
        // 临时内存，拷贝拼接onceCopyRow批，用完释放
    }
    // partition_cached_vectorbatch_[partition_id][cache_index][col][0]代表ByteMap,
    // partition_cached_vectorbatch_[partition_id][cache_index][col][1]代表value
}

void Splitter::SerializingBinaryColumns(int32_t partitionId, spark::Vec& vec, int colIndex, int curBatch)
{
    LogsDebug(" vc_partition_array_buffers_[partitionId:%d][colIndex:%d] cacheBatchNum:%lu curBatch:%d", partitionId, colIndex, vc_partition_array_buffers_[partitionId][colIndex].size(), curBatch);
    VCBatchInfo vcb = vc_partition_array_buffers_[partitionId][colIndex][curBatch];
    int valuesTotalLen = vcb.getVcbTotalLen();
    std::vector<VCLocation> lst = vcb.getVcList();
    int itemsTotalLen = lst.size();

    std::string offsetsStr;
    offsetsStr.resize(sizeof(int32_t) * (itemsTotalLen + 1));
    std::string nullsStr;
    std::string valuesStr;
    valuesStr.resize(valuesTotalLen);
    if(vcb.hasNull()) {
        BytesGen<true>(reinterpret_cast<uint64_t>(offsetsStr.data()),
                 nullsStr,
                 reinterpret_cast<uint64_t>(valuesStr.data()), vcb);
    } else {
        BytesGen<false>(reinterpret_cast<uint64_t>(offsetsStr.data()),
                         nullsStr,
                         reinterpret_cast<uint64_t>(valuesStr.data()), vcb);
    }
    auto *protoValue = vec.mutable_values();
    *protoValue = std::move(valuesStr);
    auto *protoNulls = vec.mutable_nulls();
    *protoNulls = std::move(nullsStr);
    auto *protoOffset = vec.mutable_offsets();
    *protoOffset = std::move(offsetsStr);
}

int32_t Splitter::ProtoWritePartition(int32_t partition_id, std::unique_ptr<BufferedOutputStream> &bufferStream, void *bufferOut, int32_t &sizeOut) {
    SplitRowInfo splitRowInfoTmp;
    splitRowInfoTmp.copyedRow = 0;
    splitRowInfoTmp.remainCopyRow = partition_id_cnt_cache_[partition_id];
    splitRowInfoTmp.cacheBatchIndex.resize(fixed_width_array_idx_.size());
    splitRowInfoTmp.cacheBatchCopyedLen.resize(fixed_width_array_idx_.size());

    int curBatch = 0;
    while (0 < splitRowInfoTmp.remainCopyRow) {
        if (options_.spill_batch_row_num < splitRowInfoTmp.remainCopyRow) {
            splitRowInfoTmp.onceCopyRow = options_.spill_batch_row_num;
        } else {
            splitRowInfoTmp.onceCopyRow = splitRowInfoTmp.remainCopyRow;
        }

        vecBatchProto->set_rowcnt(splitRowInfoTmp.onceCopyRow);
        vecBatchProto->set_veccnt(column_type_id_.size());
        int fixColIndexTmp = 0;
        int complexColIndexTmp = 0;

        for (size_t indexSchema = 0; indexSchema < column_type_id_.size(); indexSchema++) {
            spark::Vec *vec = vecBatchProto->add_vecs();
            switch (column_type_id_[indexSchema]) {
                case ShuffleTypeId::SHUFFLE_1BYTE:
                case ShuffleTypeId::SHUFFLE_2BYTE:
                case ShuffleTypeId::SHUFFLE_4BYTE:
                case ShuffleTypeId::SHUFFLE_8BYTE:
                case ShuffleTypeId::SHUFFLE_DECIMAL128: {
                    SerializingFixedColumns(partition_id, *vec, fixColIndexTmp, &splitRowInfoTmp);
                    fixColIndexTmp++;
                    break;
                }
                case ShuffleTypeId::SHUFFLE_BINARY: {
                    SerializingBinaryColumns(partition_id, *vec, indexSchema, curBatch);
                    break;
                }
                case ShuffleTypeId::SHUFFLE_ARRAY:
                case ShuffleTypeId::SHUFFLE_MAP:
                case ShuffleTypeId::SHUFFLE_ROW: {
                    if (partition_complex_type_proto_vecs_[partition_id][complexColIndexTmp] != nullptr) {
                        SliceProtoVec(*partition_complex_type_proto_vecs_[partition_id][complexColIndexTmp],
                            splitRowInfoTmp.copyedRow, splitRowInfoTmp.onceCopyRow, *vec);
                    }
                    complexColIndexTmp++;
                    break;
                }
                default: {
                    throw std::runtime_error("ProtoWritePartition # Unsupported ShuffleType: " + std::to_string(column_type_id_[indexSchema]));
                }
            }
            spark::VecType *vt = vec->mutable_vectype();
            vt->set_typeid_(proto_col_types_[indexSchema]);
            if(vt->typeid_() == spark::VecType::VEC_TYPE_DECIMAL128 || vt->typeid_() == spark::VecType::VEC_TYPE_DECIMAL64){
                vt->set_precision(input_col_types.inputDataPrecisions[indexSchema]);
                vt->set_scale(input_col_types.inputDataScales[indexSchema]);
                 LogsDebug("precision[indexSchema %d]: %d , scale[indexSchema %d]: %d ",
                          indexSchema, input_col_types.inputDataPrecisions[indexSchema],
                          indexSchema, input_col_types.inputDataScales[indexSchema]);
            }
        }
        curBatch++;

        if (vecBatchProto->ByteSizeLong() > UINT32_MAX) {
            throw std::runtime_error("Unsafe static_cast long to uint_32t.");
        }
        uint32_t vecBatchProtoSize = reversebytes_uint32t(static_cast<uint32_t>(vecBatchProto->ByteSizeLong()));
        if (bufferStream->Next(&bufferOut, &sizeOut)) {
            memcpy(bufferOut, &vecBatchProtoSize, sizeof(vecBatchProtoSize));
            if (sizeof(vecBatchProtoSize) < static_cast<uint32_t>(sizeOut)) {
                bufferStream->BackUp(sizeOut - sizeof(vecBatchProtoSize));
            }
        }

        vecBatchProto->SerializeToZeroCopyStream(bufferStream.get());
        splitRowInfoTmp.remainCopyRow -= splitRowInfoTmp.onceCopyRow;
        splitRowInfoTmp.copyedRow += splitRowInfoTmp.onceCopyRow;
        vecBatchProto->Clear();
    }

    uint64_t partitionBatchSize = bufferStream->flush();
    total_bytes_written_ += partitionBatchSize;
    partition_lengths_[partition_id] += partitionBatchSize;
    LogsDebug(" partitionBatch write length: %lu", partitionBatchSize);

    partition_cached_vectorbatch_[partition_id].clear();
    for (size_t col = 0; col < column_type_id_.size(); col++) {
        vc_partition_array_buffers_[partition_id][col].clear();
    }
    for (size_t complexIdx = 0; complexIdx < complex_type_array_idx_.size(); ++complexIdx) {
        delete partition_complex_type_proto_vecs_[partition_id][complexIdx];
        partition_complex_type_proto_vecs_[partition_id][complexIdx] = nullptr;
    }

    return 0;
}

void Splitter::InitVecType(spark::VecType *vt, DataTypePtr dataType)
{
    if (dataType->GetId() == OMNI_DECIMAL64 || dataType->GetId() == OMNI_DECIMAL128) {
        vt->set_precision(std::dynamic_pointer_cast<omniruntime::type::DecimalDataType>(dataType)->GetPrecision());
        vt->set_scale(std::dynamic_pointer_cast<omniruntime::type::DecimalDataType>(dataType)->GetScale());
    }
    vt->set_typeid_(CastOmniTypeIdToProtoVecType(dataType->GetId()));

    switch (dataType->GetId()) {
        case OMNI_ARRAY: {
            spark::VecType* elementVt = vt->add_children();
            auto elementType = std::dynamic_pointer_cast<omniruntime::type::ArrayType>(dataType)->ElementType();
            spark::VecType::VecTypeId childProtoType = CastOmniTypeIdToProtoVecType(elementType->GetId()); 
            elementVt->set_typeid_(childProtoType);
            InitVecType(elementVt, elementType);
            break;
        }
        case OMNI_MAP: {
            spark::VecType* keyVt = vt->add_children();
            spark::VecType* valueVt = vt->add_children();
            auto keyType = std::dynamic_pointer_cast<omniruntime::type::MapType>(dataType)->Key();
            auto valueType = std::dynamic_pointer_cast<omniruntime::type::MapType>(dataType)->Value();
            spark::VecType::VecTypeId keyProtoType = CastOmniTypeIdToProtoVecType(keyType->GetId());
            spark::VecType::VecTypeId valueProtoType = CastOmniTypeIdToProtoVecType(valueType->GetId());
            keyVt->set_typeid_(keyProtoType);
            valueVt->set_typeid_(valueProtoType);
            InitVecType(keyVt, keyType);
            InitVecType(valueVt, valueType);
            break;
        }
        case OMNI_ROW: {
            auto rowType = std::dynamic_pointer_cast<omniruntime::type::RowType>(dataType);
            for (auto i = 0; i < rowType->size(); i++) {
                spark::VecType* childVt = vt->add_children();
                auto childType = rowType->childAt(i);
                spark::VecType::VecTypeId childProtoType = CastOmniTypeIdToProtoVecType(childType->GetId());
                childVt->set_typeid_(childProtoType);
                InitVecType(childVt, childType);
            }
            break;
        }
        default:
            break;
    }
}

int32_t Splitter::ProtoWritePartitionByRow(int32_t partition_id, std::unique_ptr<BufferedOutputStream> &bufferStream, void *bufferOut, int32_t &sizeOut) {
    uint64_t rowCount = partition_rows[partition_id].size();
    uint64_t onceCopyRow = 0;
    uint32_t batchCount = 0;
    while (0 < rowCount) {
        if (options_.spill_batch_row_num < rowCount) {
            onceCopyRow = options_.spill_batch_row_num;
        } else {
            onceCopyRow = rowCount;
        }

        protoRowBatch->set_rowcnt(onceCopyRow);
        protoRowBatch->set_veccnt(proto_col_types_.size());
        for (uint32_t i = 0; i < proto_col_types_.size(); ++i) {
            spark::VecType *vt = protoRowBatch->add_vectypes();
            InitVecType(vt, inputDataTypes_[i]);
        }

        int64_t offset = batchCount * options_.spill_batch_row_num;
        std::vector<int32_t> offset_vec(onceCopyRow + 1, 0);
        auto rowInfoPtr = partition_rows[partition_id].data() + offset;
        for (uint64_t i = 0; i < onceCopyRow; ++i) {
            RowInfo *rowInfo = rowInfoPtr[i].get();
            offset_vec[i + 1] = offset_vec[i] + rowInfo->length;
        }
        std::string rows;
        rows.reserve(offset_vec[onceCopyRow]);
        for (uint64_t i = 0; i < onceCopyRow; ++i) {
            RowInfo *rowInfo = rowInfoPtr[i].get();
            rows.append(reinterpret_cast<const char*>(rowInfo->row), rowInfo->length);
        }
        protoRowBatch->set_rows(std::move(rows));
        protoRowBatch->set_offsets(reinterpret_cast<char*>(offset_vec.data()), onceCopyRow * sizeof(int32_t));

        auto byteSizeLong = protoRowBatch->ByteSizeLong();
        if (byteSizeLong > UINT32_MAX) {
            throw std::runtime_error("Unsafe static_cast long to uint_32t.");
        }
        uint32_t protoRowBatchSize = reversebytes_uint32t(static_cast<uint32_t>(byteSizeLong));
        if (bufferStream->Next(&bufferOut, &sizeOut)) {
            memcpy(bufferOut, &protoRowBatchSize, sizeof(protoRowBatchSize));
            if (sizeof(protoRowBatchSize) < static_cast<uint32_t>(sizeOut)) {
                bufferStream->BackUp(sizeOut - sizeof(protoRowBatchSize));
            }
        }

        protoRowBatch->SerializeToZeroCopyStream(bufferStream.get());
        rowCount -= onceCopyRow;
        batchCount++;
        protoRowBatch->Clear();
    }
    partition_arena_[partition_id].Reset();
    uint64_t partitionBatchSize = bufferStream->flush();
    total_bytes_written_ += partitionBatchSize;
    partition_lengths_[partition_id] += partitionBatchSize;
    partition_rows[partition_id].clear();
    LogsDebug(" partitionBatch write length: %lu", partitionBatchSize);
    return 0;
}

int Splitter::protoSpillPartition(int32_t partition_id, std::unique_ptr<BufferedOutputStream> &bufferStream) {
    SplitRowInfo splitRowInfoTmp;
    splitRowInfoTmp.copyedRow = 0;
    splitRowInfoTmp.remainCopyRow = partition_id_cnt_cache_[partition_id];
    splitRowInfoTmp.cacheBatchIndex.resize(fixed_width_array_idx_.size());
    splitRowInfoTmp.cacheBatchCopyedLen.resize(fixed_width_array_idx_.size());
    LogsDebug(" Spill Pid %d , remainCopyRow %d , partition_cache_batch_num %lu .",
               partition_id,
               splitRowInfoTmp.remainCopyRow,
               partition_cached_vectorbatch_[partition_id].size());
    int curBatch = 0;
    total_spill_row_num_ += splitRowInfoTmp.remainCopyRow;
    while (0 < splitRowInfoTmp.remainCopyRow) {
        if (options_.spill_batch_row_num < splitRowInfoTmp.remainCopyRow) {
            splitRowInfoTmp.onceCopyRow = options_.spill_batch_row_num;
        } else {
            splitRowInfoTmp.onceCopyRow = splitRowInfoTmp.remainCopyRow;
        }

        vecBatchProto->set_rowcnt(splitRowInfoTmp.onceCopyRow);
        vecBatchProto->set_veccnt(column_type_id_.size());
        int fixColIndexTmp = 0;
        int complexColIndexTmp = 0;
        for (size_t indexSchema = 0; indexSchema < column_type_id_.size(); indexSchema++) {
            spark::Vec *vec = vecBatchProto->add_vecs();
            switch (column_type_id_[indexSchema]) {
                case ShuffleTypeId::SHUFFLE_1BYTE:
                case ShuffleTypeId::SHUFFLE_2BYTE:
                case ShuffleTypeId::SHUFFLE_4BYTE:
                case ShuffleTypeId::SHUFFLE_8BYTE:
                case ShuffleTypeId::SHUFFLE_DECIMAL128: {
                    SerializingFixedColumns(partition_id, *vec, fixColIndexTmp, &splitRowInfoTmp);
                    fixColIndexTmp++;
                    break;
                }
                case ShuffleTypeId::SHUFFLE_BINARY: {
                    SerializingBinaryColumns(partition_id, *vec, indexSchema, curBatch);
                    break;
                }
                case ShuffleTypeId::SHUFFLE_ARRAY:
                case ShuffleTypeId::SHUFFLE_MAP:
                case ShuffleTypeId::SHUFFLE_ROW: {
                    if (partition_complex_type_proto_vecs_[partition_id][complexColIndexTmp] != nullptr) {
                        SliceProtoVec(*partition_complex_type_proto_vecs_[partition_id][complexColIndexTmp],
                            splitRowInfoTmp.copyedRow, splitRowInfoTmp.onceCopyRow, *vec);
                    }
                    complexColIndexTmp++;
                    break;
                }
                default: {
                    throw std::runtime_error("protoSpillPartition # Unsupported ShuffleType: " + std::to_string(column_type_id_[indexSchema]));
                }
            }
            spark::VecType *vt = vec->mutable_vectype();
            vt->set_typeid_(proto_col_types_[indexSchema]);
            if(vt->typeid_() == spark::VecType::VEC_TYPE_DECIMAL128 || vt->typeid_() == spark::VecType::VEC_TYPE_DECIMAL64){
                vt->set_precision(input_col_types.inputDataPrecisions[indexSchema]);
                vt->set_scale(input_col_types.inputDataScales[indexSchema]);
                 LogsDebug("precision[indexSchema %d]: %d , scale[indexSchema %d]: %d ",
                          indexSchema, input_col_types.inputDataPrecisions[indexSchema],
                          indexSchema, input_col_types.inputDataScales[indexSchema]);
            }
        }
        curBatch++;

        if (vecBatchProto->ByteSizeLong() > UINT32_MAX) {
            throw std::runtime_error("Unsafe static_cast long to uint_32t.");
        }
        uint32_t vecBatchProtoSize = reversebytes_uint32t(static_cast<uint32_t>(vecBatchProto->ByteSizeLong()));
        void *buffer = nullptr;
        if (!bufferStream->NextNBytes(&buffer, sizeof(vecBatchProtoSize))) {
            LogsError("Allocate Memory Failed: Flush Spilled Data, Next failed.");
            throw std::runtime_error("Allocate Memory Failed: Flush Spilled Data, Next failed.");
        }
        // set serizalized bytes to stream
        memcpy(buffer, &vecBatchProtoSize, sizeof(vecBatchProtoSize));
        LogsDebug(" A Slice Of vecBatchProtoSize: %d ", reversebytes_uint32t(vecBatchProtoSize));

        vecBatchProto->SerializeToZeroCopyStream(bufferStream.get());

        splitRowInfoTmp.remainCopyRow -= splitRowInfoTmp.onceCopyRow;
        splitRowInfoTmp.copyedRow += splitRowInfoTmp.onceCopyRow;
        LogsTrace(" SerializeVecBatch:\n%s", vecBatchProto->DebugString().c_str());
        vecBatchProto->Clear();
    }

    uint64_t partitionBatchSize = bufferStream->flush();
    total_bytes_spilled_ += partitionBatchSize;
    partition_serialization_size_[partition_id] = partitionBatchSize;
    LogsDebug(" partitionBatch write length: %lu", partitionBatchSize);

    partition_cached_vectorbatch_[partition_id].clear();
    for (size_t col = 0; col < column_type_id_.size(); col++) {
        vc_partition_array_buffers_[partition_id][col].clear();
    }
    for (size_t complexIdx = 0; complexIdx < complex_type_array_idx_.size(); ++complexIdx) {
        delete partition_complex_type_proto_vecs_[partition_id][complexIdx];
        partition_complex_type_proto_vecs_[partition_id][complexIdx] = nullptr;
    }

    return 0;
}

int Splitter::protoSpillPartitionByRow(int32_t partition_id, std::unique_ptr<BufferedOutputStream> &bufferStream) {
    uint64_t rowCount = partition_rows[partition_id].size();
    total_spill_row_num_ += rowCount;

    uint64_t onceCopyRow = 0;
    uint32_t batchCount = 0;
    while (0 < rowCount) {
        if (options_.spill_batch_row_num < rowCount) {
            onceCopyRow = options_.spill_batch_row_num;
        } else {
            onceCopyRow = rowCount;
        }

        protoRowBatch->set_rowcnt(onceCopyRow);
        protoRowBatch->set_veccnt(proto_col_types_.size());
        for (uint32_t i = 0; i < proto_col_types_.size(); ++i) {
            spark::VecType *vt = protoRowBatch->add_vectypes();
            InitVecType(vt, inputDataTypes_[i]);
        }

        int64_t offset = batchCount * options_.spill_batch_row_num;
        std::vector<int32_t> offset_vec(onceCopyRow + 1, 0);
        auto rowInfoPtr = partition_rows[partition_id].data() + offset;
        for (uint64_t i = 0; i < onceCopyRow; ++i) {
            RowInfo *rowInfo = rowInfoPtr[i].get();
            offset_vec[i + 1] = offset_vec[i] + rowInfo->length;
        }
        std::string rows;
        rows.reserve(offset_vec[onceCopyRow]);
        for (uint64_t i = 0; i < onceCopyRow; ++i) {
            RowInfo *rowInfo = rowInfoPtr[i].get();
            rows.append(reinterpret_cast<const char*>(rowInfo->row), rowInfo->length);
        }
        protoRowBatch->set_rows(std::move(rows));
        protoRowBatch->set_offsets(reinterpret_cast<char*>(offset_vec.data()), onceCopyRow * sizeof(int32_t));

        auto byteSizeLong = protoRowBatch->ByteSizeLong();
        if (byteSizeLong > UINT32_MAX) {
            throw std::runtime_error("Unsafe static_cast long to uint_32t.");
        }
        uint32_t protoRowBatchSize = reversebytes_uint32t(static_cast<uint32_t>(byteSizeLong));
        void *buffer = nullptr;
        if (!bufferStream->NextNBytes(&buffer, sizeof(protoRowBatchSize))) {
            throw std::runtime_error("Allocate Memory Failed: Flush Spilled Data, Next failed.");
        }
        // set serizalized bytes to stream
        memcpy(buffer, &protoRowBatchSize, sizeof(protoRowBatchSize));
        LogsDebug(" A Slice Of vecBatchProtoSize: %d ", reversebytes_uint32t(protoRowBatchSize));

        protoRowBatch->SerializeToZeroCopyStream(bufferStream.get());
        rowCount -= onceCopyRow;
        batchCount++;
        protoRowBatch->Clear();
    }
    partition_arena_[partition_id].Reset();

    uint64_t partitionBatchSize = bufferStream->flush();
    total_bytes_spilled_ += partitionBatchSize;
    partition_serialization_size_[partition_id] = partitionBatchSize;
    partition_rows[partition_id].clear();
    LogsDebug(" partitionBatch write length: %lu", partitionBatchSize);
    return 0;
}

int Splitter::WriteDataFileProto() {
    LogsDebug(" spill DataFile: %s ", (options_.next_spilled_file_dir + ".data").c_str());
    std::unique_ptr<OutputStream> outStream = writeLocalFile(options_.next_spilled_file_dir + ".data");
    WriterOptions options;
    // tmp spilled file no need compression
    options.setCompression(CompressionKind_NONE);
    std::unique_ptr<StreamsFactory> streamsFactory = createStreamsFactory(options, outStream.get());
    std::unique_ptr<BufferedOutputStream> bufferStream = streamsFactory->createStream();
    // 顺序写入每个partition的offset
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        protoSpillPartition(pid, bufferStream);
    }
    memset(partition_id_cnt_cache_, 0, num_partitions_ * sizeof(uint64_t));
    outStream->close();
    return 0;
}

int Splitter::WriteDataFileProtoByRow() {
    LogsDebug(" spill DataFile: %s ", (options_.next_spilled_file_dir + ".data").c_str());
    std::unique_ptr<OutputStream> outStream = writeLocalFile(options_.next_spilled_file_dir + ".data");
    WriterOptions options;
    // tmp spilled file no need compression
    options.setCompression(CompressionKind_NONE);
    std::unique_ptr<StreamsFactory> streamsFactory = createStreamsFactory(options, outStream.get());
    std::unique_ptr<BufferedOutputStream> bufferStream = streamsFactory->createStream();
    // 顺序写入每个partition的offset
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        protoSpillPartitionByRow(pid, bufferStream);
    }
    outStream->close();
    return 0;
}

void Splitter::MergeSpilled() {
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        CacheVectorBatch(pid, true);
        partition_buffer_size_[pid] = 0; // 溢写之后将其清零，条件溢写需要重新分配内存
    }

    std::unique_ptr<OutputStream> outStream = writeLocalFile(options_.data_file);
    LogsDebug(" Merge Spilled Tmp File: %s ", options_.data_file.c_str());
    WriterOptions options;
    options.setCompression(options_.compression_type);
    options.setCompressionBlockSize(options_.compress_block_size);
    options.setCompressionStrategy(CompressionStrategy_COMPRESSION);
    std::unique_ptr<StreamsFactory> streamsFactory = createStreamsFactory(options, outStream.get());
    std::unique_ptr<BufferedOutputStream> bufferOutPutStream = streamsFactory->createStream();

    void* bufferOut = nullptr;
    int sizeOut = 0;
    for (int pid = 0; pid < num_partitions_; pid++) {
        ProtoWritePartition(pid, bufferOutPutStream, bufferOut, sizeOut);
        LogsDebug(" MergeSpilled traversal partition( %d ) ", pid);
        for (auto &pair : spilled_tmp_files_info_) {
            auto tmpDataFilePath = pair.first + ".data";
            auto tmpPartitionOffset = reinterpret_cast<uint64_t *>(pair.second->data_)[pid];
            auto tmpPartitionSize = reinterpret_cast<uint64_t *>(pair.second->data_)[pid + 1] - reinterpret_cast<uint64_t *>(pair.second->data_)[pid];
            LogsDebug(" get Partition Stream...tmpPartitionOffset %d tmpPartitionSize %d path %s",
                      tmpPartitionOffset, tmpPartitionSize, tmpDataFilePath.c_str());
            std::unique_ptr<InputStream> inputStream = readLocalFile(tmpDataFilePath);
            uint64_t targetLen = tmpPartitionSize;
            uint64_t seekPosit = tmpPartitionOffset;
            uint64_t onceReadLen = 0;
            while ((targetLen > 0) && bufferOutPutStream->Next(&bufferOut, &sizeOut)) {
                onceReadLen = targetLen > static_cast<uint64_t>(sizeOut) ? sizeOut : targetLen;
                inputStream->read(bufferOut, onceReadLen, seekPosit);
                targetLen -= onceReadLen;
                seekPosit += onceReadLen;
                if (onceReadLen < static_cast<uint64_t>(sizeOut)) {
                    // Reached END.
                    bufferOutPutStream->BackUp(sizeOut - onceReadLen);
                    break;
                }
            }

            uint64_t flushSize = bufferOutPutStream->flush();
            total_bytes_written_ += flushSize;
            LogsDebug(" Merge Flush Partition[%d] flushSize: %ld ", pid, flushSize);
            partition_lengths_[pid] += flushSize;
        }
    }

    memset(partition_id_cnt_cache_, 0, num_partitions_ * sizeof(uint64_t));
    ReleaseVarcharVector();
    num_row_splited_ = 0;
    cached_vectorbatch_size_ = 0;
    outStream->close();
}

void Splitter::MergeSpilledByRow() {
    std::unique_ptr<OutputStream> outStream = writeLocalFile(options_.data_file);
    LogsDebug(" Merge Spilled Tmp File: %s ", options_.data_file.c_str());
    WriterOptions options;
    options.setCompression(options_.compression_type);
    options.setCompressionBlockSize(options_.compress_block_size);
    options.setCompressionStrategy(CompressionStrategy_COMPRESSION);
    std::unique_ptr<StreamsFactory> streamsFactory = createStreamsFactory(options, outStream.get());
    std::unique_ptr<BufferedOutputStream> bufferOutPutStream = streamsFactory->createStream();

    void* bufferOut = nullptr;
    int sizeOut = 0;
    for (int pid = 0; pid < num_partitions_; pid++) {
        ProtoWritePartitionByRow(pid, bufferOutPutStream, bufferOut, sizeOut);
        LogsDebug(" MergeSpilled traversal partition( %d ) ", pid);
        for (auto &pair : spilled_tmp_files_info_) {
            auto tmpDataFilePath = pair.first + ".data";
            auto tmpPartitionOffset = reinterpret_cast<uint64_t *>(pair.second->data_)[pid];
            auto tmpPartitionSize = reinterpret_cast<uint64_t *>(pair.second->data_)[pid + 1] - reinterpret_cast<uint64_t *>(pair.second->data_)[pid];
            LogsDebug(" get Partition Stream...tmpPartitionOffset %d tmpPartitionSize %d path %s",
                      tmpPartitionOffset, tmpPartitionSize, tmpDataFilePath.c_str());
            std::unique_ptr<InputStream> inputStream = readLocalFile(tmpDataFilePath);
            uint64_t targetLen = tmpPartitionSize;
            uint64_t seekPosit = tmpPartitionOffset;
            uint64_t onceReadLen = 0;
            while ((targetLen > 0) && bufferOutPutStream->Next(&bufferOut, &sizeOut)) {
                onceReadLen = targetLen > static_cast<uint64_t>(sizeOut) ? sizeOut : targetLen;
                inputStream->read(bufferOut, onceReadLen, seekPosit);
                targetLen -= onceReadLen;
                seekPosit += onceReadLen;
                if (onceReadLen < static_cast<uint64_t>(sizeOut)) {
                    // Reached END.
                    bufferOutPutStream->BackUp(sizeOut - onceReadLen);
                    break;
                }
            }

            uint64_t flushSize = bufferOutPutStream->flush();
            total_bytes_written_ += flushSize;
            LogsDebug(" Merge Flush Partition[%d] flushSize: %ld ", pid, flushSize);
            partition_lengths_[pid] += flushSize;
        }
    }
    outStream->close();
}

void Splitter::WriteSplit() {
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        CacheVectorBatch(pid, true);
        partition_buffer_size_[pid] = 0; // 溢写之后将其清零，条件溢写需要重新分配内存
    }

    std::unique_ptr<OutputStream> outStream = writeLocalFile(options_.data_file);
    WriterOptions options;
    options.setCompression(options_.compression_type);
    options.setCompressionBlockSize(options_.compress_block_size);
    options.setCompressionStrategy(CompressionStrategy_COMPRESSION);
    std::unique_ptr<StreamsFactory> streamsFactory = createStreamsFactory(options, outStream.get());
    std::unique_ptr<BufferedOutputStream> bufferOutPutStream = streamsFactory->createStream();

    void* bufferOut = nullptr;
    int32_t sizeOut = 0;
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        ProtoWritePartition(pid, bufferOutPutStream, bufferOut, sizeOut);
    }

    memset(partition_id_cnt_cache_, 0, num_partitions_ * sizeof(uint64_t));
    ReleaseVarcharVector();
    num_row_splited_ = 0;
    cached_vectorbatch_size_ = 0;
    outStream->close();
}

void Splitter::WriteSplitByRow() {
    std::unique_ptr<OutputStream> outStream = writeLocalFile(options_.data_file);
    WriterOptions options;
    options.setCompression(options_.compression_type);
    options.setCompressionBlockSize(options_.compress_block_size);
    options.setCompressionStrategy(CompressionStrategy_COMPRESSION);
    std::unique_ptr<StreamsFactory> streamsFactory = createStreamsFactory(options, outStream.get());
    std::unique_ptr<BufferedOutputStream> bufferOutPutStream = streamsFactory->createStream();

    void* bufferOut = nullptr;
    int32_t sizeOut = 0;
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        ProtoWritePartitionByRow(pid, bufferOutPutStream, bufferOut, sizeOut);
    }
    outStream->close();
}

int Splitter::DeleteSpilledTmpFile() {
    for (auto &pair : spilled_tmp_files_info_) {
        auto tmpDataFilePath = pair.first + ".data";
        // 释放存储有各个临时文件的偏移数据内存
        options_.allocator->Free(pair.second->data_, pair.second->capacity_);
        pair.second->SetReleaseFlag();
        if (IsFileExist(tmpDataFilePath)) {
            remove(tmpDataFilePath.c_str());
        }
    }
    // 释放内存空间，Reset spilled_tmp_files_info_, 这个地方是否有内存泄漏的风险？？？
    spilled_tmp_files_info_.clear();
    return 0;
}

int Splitter::SpillToTmpFile() {
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        CacheVectorBatch(pid, true);
        partition_buffer_size_[pid] = 0; // 溢写之后将其清零，条件溢写需要重新分配内存
    }

    options_.next_spilled_file_dir = CreateTempShuffleFile(NextSpilledFileDir());
    WriteDataFileProto();
    std::shared_ptr<Buffer> ptrTmp = CaculateSpilledTmpFilePartitionOffsets();
    spilled_tmp_files_info_[options_.next_spilled_file_dir] = ptrTmp;
    ReleaseVarcharVector();
    num_row_splited_ = 0;
    cached_vectorbatch_size_ = 0;
    return 0;
}

int Splitter::SpillToTmpFileByRow() {
    options_.next_spilled_file_dir = CreateTempShuffleFile(NextSpilledFileDir());
    WriteDataFileProtoByRow();
    std::shared_ptr<Buffer> ptrTmp = CaculateSpilledTmpFilePartitionOffsets();
    spilled_tmp_files_info_[options_.next_spilled_file_dir] = ptrTmp;
    return 0;
}

Splitter::Splitter(InputDataTypes inputDataTypes, int32_t num_cols, int32_t num_partitions, SplitOptions options, bool flag)
        : rss_mode_(options.rss_mode),
          singlePartitionFlag(flag),
          num_partitions_(num_partitions),
          options_(std::move(options)),
          num_fields_(num_cols),
          input_col_types(inputDataTypes)
{
    LogsDebug("Input Schema colNum: %d", num_cols);
    ToSplitterTypeId(num_cols);
}

Splitter *Create(InputDataTypes inputDataTypes,
                                 int32_t num_cols,
                                 int32_t num_partitions,
                                 SplitOptions options,
                                 bool flag)
{
    auto res = new Splitter(inputDataTypes, num_cols, num_partitions, std::move(options), flag);
    res->Split_Init();
    return res;
}

Splitter *Splitter::Make(
         const std::string& short_name,
         InputDataTypes inputDataTypes,
         int32_t num_cols,
         int num_partitions,
         SplitOptions options) {
    if (short_name == "hash" || short_name == "rr" || short_name == "range") {
        return Create(inputDataTypes, num_cols, num_partitions, std::move(options), false);
    } else if (short_name == "single") {
        return Create(inputDataTypes, num_cols, num_partitions, std::move(options), true);
    } else {
        throw("ERROR: Unsupported Splitter Type.");
    }
}

std::string Splitter::NextSpilledFileDir() {
    auto spilled_file_dir = GetSpilledShuffleFileDir(configured_dirs_[dir_selection_],
                                                     sub_dir_selection_[dir_selection_]);
    LogsDebug(" spilled_file_dir %s ", spilled_file_dir.c_str());
    sub_dir_selection_[dir_selection_] =
            (sub_dir_selection_[dir_selection_] + 1) % options_.num_sub_dirs;
    dir_selection_ = (dir_selection_ + 1) % configured_dirs_.size();
    return spilled_file_dir;
}

int32_t Splitter::PushProtoPartitionToRss(int32_t pid)
{
    if (partition_id_cnt_cache_[pid] == 0) {
        return 0;
    }
    if (!rss_push_client_) {
        throw std::runtime_error("RSS push client is not set");
    }

    MemoryOutputStream memOut;
    WriterOptions writerOptions;
    writerOptions.setCompression(options_.compression_type);
    writerOptions.setCompressionBlockSize(options_.compress_block_size);
    writerOptions.setCompressionStrategy(CompressionStrategy_COMPRESSION);
    std::unique_ptr<StreamsFactory> streamsFactory = createStreamsFactory(writerOptions, &memOut);
    std::unique_ptr<BufferedOutputStream> bufferOutPutStream = streamsFactory->createStream();

    void* bufferOut = nullptr;
    int32_t sizeOut = 0;
    ProtoWritePartition(pid, bufferOutPutStream, bufferOut, sizeOut);

    const auto& data = memOut.data();
    if (!data.empty()) {
        rss_push_client_->pushPartitionData(
            pid, reinterpret_cast<const char*>(data.data()), static_cast<int64_t>(data.size()));
    }
    return static_cast<int32_t>(data.size());
}

int32_t Splitter::PushProtoPartitionByRowToRss(int32_t pid)
{
    if (partition_rows[pid].empty()) {
        return 0;
    }
    if (!rss_push_client_) {
        throw std::runtime_error("RSS push client is not set");
    }

    MemoryOutputStream memOut;
    WriterOptions writerOptions;
    writerOptions.setCompression(options_.compression_type);
    writerOptions.setCompressionBlockSize(options_.compress_block_size);
    writerOptions.setCompressionStrategy(CompressionStrategy_COMPRESSION);
    std::unique_ptr<StreamsFactory> streamsFactory = createStreamsFactory(writerOptions, &memOut);
    std::unique_ptr<BufferedOutputStream> bufferOutPutStream = streamsFactory->createStream();

    void* bufferOut = nullptr;
    int32_t sizeOut = 0;
    ProtoWritePartitionByRow(pid, bufferOutPutStream, bufferOut, sizeOut);

    const auto& data = memOut.data();
    if (!data.empty()) {
        rss_push_client_->pushPartitionData(
            pid, reinterpret_cast<const char*>(data.data()), static_cast<int64_t>(data.size()));
    }
    return static_cast<int32_t>(data.size());
}

int Splitter::SpillToRss()
{
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        CacheVectorBatch(pid, true);
        partition_buffer_size_[pid] = 0;
    }
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        PushProtoPartitionToRss(pid);
    }
    memset(partition_id_cnt_cache_, 0, num_partitions_ * sizeof(uint64_t));
    ReleaseVarcharVector();
    num_row_splited_ = 0;
    cached_vectorbatch_size_ = 0;
    return 0;
}

void Splitter::WriteSplitRss()
{
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        CacheVectorBatch(pid, true);
        partition_buffer_size_[pid] = 0;
    }
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        PushProtoPartitionToRss(pid);
    }
    memset(partition_id_cnt_cache_, 0, num_partitions_ * sizeof(uint64_t));
    ReleaseVarcharVector();
    num_row_splited_ = 0;
    cached_vectorbatch_size_ = 0;
}

int Splitter::SpillToRssByRow()
{
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        PushProtoPartitionByRowToRss(pid);
    }
    return 0;
}

void Splitter::WriteSplitRssByRow()
{
    for (auto pid = 0; pid < num_partitions_; ++pid) {
        PushProtoPartitionByRowToRss(pid);
    }
}

int Splitter::Stop() {
    if (rss_mode_) {
        TIME_NANO_OR_RAISE(total_write_time_, WriteSplitRss());
        return 0;
    }
    if (isSpill) {
        TIME_NANO_OR_RAISE(total_write_time_, MergeSpilled());
        TIME_NANO_OR_RAISE(total_write_time_, DeleteSpilledTmpFile());
        LogsDebug(" Spill For Splitter Stopped. total_spill_row_num_: %ld ", total_spill_row_num_);
    } else {
        TIME_NANO_OR_RAISE(total_write_time_, WriteSplit());
    }
    if (nullptr == vecBatchProto) {
        throw std::runtime_error("delete nullptr error for free protobuf vecBatch memory");
    }
    return 0;
}

int Splitter::StopByRow() {
    if (rss_mode_) {
        TIME_NANO_OR_RAISE(total_write_time_, WriteSplitRssByRow());
        return 0;
    }
    if (isSpill) {
        TIME_NANO_OR_RAISE(total_write_time_, MergeSpilledByRow());
        TIME_NANO_OR_RAISE(total_write_time_, DeleteSpilledTmpFile());
        LogsDebug(" Spill For Splitter Stopped. total_spill_row_num_: %ld ", total_spill_row_num_);
    } else {
        TIME_NANO_OR_RAISE(total_write_time_, WriteSplitByRow());
    }
    if (nullptr == protoRowBatch) {
        throw std::runtime_error("delete nullptr error for free protobuf rowBatch memory");
    }
    return 0;
}

void Splitter::DeserializeProtoVecToOmniVector(const spark::Vec& protoVec, omniruntime::vec::BaseVector* omniVec)
{
    auto values = protoVec.values().data();
    auto offsets = protoVec.offsets().data();
    auto nulls = protoVec.nulls().data();
    int rowCount = protoVec.size();

    auto dataTypeId = omniVec->GetTypeId();

    // set values and offsets
    if (dataTypeId == OMNI_CHAR || dataTypeId == OMNI_VARCHAR || dataTypeId == OMNI_VARBINARY) {
        auto charVec = reinterpret_cast<Vector<LargeStringContainer<std::string_view>> *>(omniVec);
        charVec->Expand(rowCount);
        char *valuesAddress =
            omniruntime::vec::unsafe::UnsafeStringVector::ExpandStringBuffer(charVec, protoVec.values().size());
        auto offsetsAddress = (uint8_t *)VectorHelper::UnsafeGetOffsetsAddr(omniVec);
        memcpy(valuesAddress, values, protoVec.values().size());
        memcpy(offsetsAddress, offsets, protoVec.offsets().size());
    } else if (dataTypeId == OMNI_ARRAY) {
        auto arrayVec =  reinterpret_cast<ArrayVector *>(omniVec);
        // for vectors with nested complex types,
        // when initializing, the inner vector does not have its size set, so expansion is required.
        arrayVec->Expand(rowCount);
        const int32_t* offsetsPtr = reinterpret_cast<const int32_t*>(protoVec.offsets().data());

        // TODO: be more elegant
        for (int j = 0; j <= rowCount; ++j) {
            arrayVec->SetOffset(j, offsetsPtr[j]);
        }

        if (!protoVec.subvectors().empty()) {
            omniruntime::vec::BaseVector* elementVec = arrayVec->GetElementVector().get();
            if (elementVec) {
                DeserializeProtoVecToOmniVector(protoVec.subvectors(0), elementVec);
            }
        }
    } else if (dataTypeId == OMNI_MAP) {
        auto mapVec = reinterpret_cast<MapVector *>(omniVec);
        mapVec->Expand(rowCount);
        const int32_t* offsetsPtr = reinterpret_cast<const int32_t*>(protoVec.offsets().data());

        // TODO: be more elegant
        for (int j = 0; j <= rowCount; ++j) {
            mapVec->SetOffset(j, offsetsPtr[j]);
        }

        if (protoVec.subvectors_size() >= 2) {
            omniruntime::vec::BaseVector* keyVec = mapVec->GetKeyVector().get();
            omniruntime::vec::BaseVector* valueVec = mapVec->GetValueVector().get();
            if (keyVec) {
                DeserializeProtoVecToOmniVector(protoVec.subvectors(0), keyVec);
            }
            if (valueVec) {
                DeserializeProtoVecToOmniVector(protoVec.subvectors(1), valueVec);
            }
        }
    } else if (dataTypeId == OMNI_ROW) {
        auto rowVec = reinterpret_cast<RowVector *>(omniVec);
        rowVec->Expand(rowCount);
        if (static_cast<int>(protoVec.subvectors_size()) != rowVec->ChildSize()) {
            throw std::runtime_error("DeserializeProtoVecToOmniVector: size of subvectors in protoVec "
                                     "is not equal to children size of RowVec");
        }

        int childCount = rowVec->ChildSize();

        for (int i = 0; i < childCount; ++i) {
            omniruntime::vec::BaseVector* fieldVec = rowVec->ChildAt(i).get();
            if (fieldVec) {
                DeserializeProtoVecToOmniVector(protoVec.subvectors(i), fieldVec);
            }
        }
    } else {
        omniVec->Expand(rowCount);
        auto *valuesAddress = (uint8_t *)VectorHelper::UnsafeGetValues(omniVec);
        memcpy(valuesAddress, values, protoVec.values().size());
    }

    // set nulls
    for (auto j = 0; j < protoVec.nulls().size(); ++j) {
        if (int(nulls[j])) {
            omniVec->SetNull(j);
        }
    }
}
