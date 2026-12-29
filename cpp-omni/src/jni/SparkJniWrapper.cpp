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

#include <fcntl.h>
#include <unistd.h>
#include <cstring>

#include "io/SparkFile.hh"
#include "io/ColumnWriter.hh"
#include "io/Decompression.hh"
#include "common/common.h"
#include "jni_common.h"
#include "ScopedJniResources.h"
#include "compute/OmniPlanConverter.h"
#include "substrait/SubstraitToOmniPlanValidator.h"
#include "compute/WholeStageResultIterator.h"
#include "compute/Runtime.h"
#include "compute/OmniRowToColumnarConverter.h"
#include "memory/allocator.h"
#include "memory/omni_task_memory_pool.h"
#include "config/OmniConfig.h"
#include "util/config/QueryConfig.h"
#include "compute/ProtobufUtils.h"
#include "substrait/SubstraitToOmniPlan.h"
#include "SparkJniWrapper.hh"
#include "compute/OmniBackend.h"
#include "operator/join/broadcast_hash_table_cache_control.h"
#include "JniUdf.h"
#include "shuffle/omni_rss_push_client.h"

// The JNI entry points that touch gluten/cpp/core types
// (jniCastOrThrow<gluten::MemoryManager>, gluten::MemoryManager::create, the
// OmniNativeMemoryManagerJniWrapper natives) live in a separate TU,
// SparkJniWrapperMemory.cpp, so the cpp/core include path can be applied
// per-file without shadowing OmniOperator's compute/Runtime.h and
// compute/ResultIterator.h here.
//
// We only need a forward decl to thread the JNI-decoded MemoryManager pointer
// from the boundary into `omniruntime::Runtime`'s ctor.
namespace gluten { class MemoryManager; }
// Decode helper defined out-of-line in SparkJniWrapperMemory.cpp.
gluten::MemoryManager *DecodeNmmHandleOrThrow(JNIEnv *env, jlong nmmHandle);

// Forward decl + downcast helper so
// nativeMake can extract the per-task OmniTaskMemoryPool* from the nmmHandle
// and pass it to Splitter::Make. Backend-kind validation lives in OmniMemoryManager.cc
// (which has cpp/core on its per-file include path); the helper is declared in
// memory/RuntimeMemoryHelper.h — a forward-decl-only header that does NOT
// transitively pull cpp/core / compute headers (avoids the shadow trap).
#include "memory/RuntimeMemoryHelper.h"

using namespace spark;
using namespace google::protobuf::io;
using namespace omniruntime::vec;

JNIEXPORT jlong JNICALL Java_com_huawei_boostkit_spark_jni_SparkJniWrapper_nativeMake(JNIEnv *env, jobject,
    jstring partitioning_name_jstr, jint num_partitions, jstring jInputType, jint jNumCols, jint buffer_size,
    jstring compression_type_jstr, jstring data_file_jstr, jint num_sub_dirs, jstring local_dirs_jstr,
    jlong compress_block_size, jint spill_batch_row, jlong task_spill_memory_threshold,
    jlong executor_spill_memory_threshold,
    // Per-task NMM handle from Scala caller
    // (OmniColumnarShuffleWriter via SparkJniWrapper.make). Decoded below into
    // gluten::MemoryManager* and threaded into the Splitter as the per-task pool
    // so partition arenas allocate against the same pool as compute (one pool
    // per task across compute + shuffle).
    jlong nmmHandle, jlong task_offheap_bytes)
{
    JNI_FUNC_START
        if (partitioning_name_jstr == nullptr) {
            env->ThrowNew(runtimeExceptionClass, std::string("Short partitioning name can't be null").c_str());
            return 0;
        }
        if (jInputType == nullptr) {
            env->ThrowNew(runtimeExceptionClass, std::string("input types can't be null").c_str());
            return 0;
        }

        const char *inputTypeCharPtr = env->GetStringUTFChars(jInputType, JNI_FALSE);
        DataTypes inputVecTypes = Deserialize(inputTypeCharPtr);
        //
        std::vector<DataTypePtr> inputDataTypes = inputVecTypes.Get();
        int32_t size = inputDataTypes.size();
        // inputVecTypes 是栈对象，nativeMake 返回后其内部 dataTypeIds 数组会被析构释放。
        // Splitter 在后续 split/stop JNI 调用中才读取 inputVecTypeIds（写 Arrow 文件头 schema），
        // 故必须在此深拷贝到独立堆数组，与 inputDataPrecisions/Scales 生命周期保持一致，
        // 否则 typeId 读取到已释放内存（常被清零 → OMNI_NONE → NumBuffers 返回 0）。
        int32_t *inputVecTypeIds = new int32_t[size];
        uint32_t *inputDataPrecisions = new uint32_t[size];
        uint32_t *inputDataScales = new uint32_t[size];
        const int32_t *inputVecTypeIdsSrc = inputVecTypes.GetIds();
        for (int i = 0; i < size; ++i) {
            inputVecTypeIds[i] = inputVecTypeIdsSrc[i];
            if (inputDataTypes[i]->GetId() == OMNI_DECIMAL64 || inputDataTypes[i]->GetId() == OMNI_DECIMAL128) {
                inputDataScales[i] = std::dynamic_pointer_cast<DecimalDataType>(inputDataTypes[i])->GetScale();
                inputDataPrecisions[i] = std::dynamic_pointer_cast<DecimalDataType>(inputDataTypes[i])->GetPrecision();
            }
        }

        InputDataTypes inputDataTypesTmp;
        inputDataTypesTmp.inputVecTypeIds = inputVecTypeIds;
        inputDataTypesTmp.inputDataPrecisions = inputDataPrecisions;
        inputDataTypesTmp.inputDataScales = inputDataScales;

        if (data_file_jstr == nullptr) {
            env->ThrowNew(runtimeExceptionClass, std::string("Shuffle DataFile can't be null").c_str());
            return 0;
        }
        if (local_dirs_jstr == nullptr) {
            env->ThrowNew(runtimeExceptionClass, std::string("Shuffle DataFile can't be null").c_str());
            return 0;
        }

        auto partitioning_name_c = env->GetStringUTFChars(partitioning_name_jstr, JNI_FALSE);
        auto partitioning_name = std::string(partitioning_name_c);
        env->ReleaseStringUTFChars(partitioning_name_jstr, partitioning_name_c);

        auto splitOptions = SplitOptions::Defaults();
        splitOptions.rss_mode = false;
        if (buffer_size > 0) {
            splitOptions.buffer_size = buffer_size;
        }
        splitOptions.task_offheap_bytes = task_offheap_bytes;
        if (num_sub_dirs > 0) {
            splitOptions.num_sub_dirs = num_sub_dirs;
        }
        if (compression_type_jstr != NULL) {
            auto compression_type_result = GetCompressionType(env, compression_type_jstr);
            splitOptions.compression_type = compression_type_result;
        }

        auto data_file_c = env->GetStringUTFChars(data_file_jstr, JNI_FALSE);
        splitOptions.data_file = std::string(data_file_c);
        env->ReleaseStringUTFChars(data_file_jstr, data_file_c);

        auto local_dirs = env->GetStringUTFChars(local_dirs_jstr, JNI_FALSE);
        setenv("NATIVESQL_SPARK_LOCAL_DIRS", local_dirs, 1);
        env->ReleaseStringUTFChars(local_dirs_jstr, local_dirs);

        if (spill_batch_row > 0) {
            splitOptions.spill_batch_row_num = spill_batch_row;
        }
        if (task_spill_memory_threshold > 0) {
            splitOptions.task_spill_mem_threshold = task_spill_memory_threshold;
        }
        // A positive fraction can round down to a valid zero-byte threshold.
        if (executor_spill_memory_threshold >= 0) {
            splitOptions.executor_spill_mem_threshold = executor_spill_memory_threshold;
        }
        if (compress_block_size > 0) {
            splitOptions.compress_block_size = compress_block_size;
        }

        jobject thread = env->CallStaticObjectMethod(threadClass, currentThread);
        if (thread == NULL) {
            std::cout << "Thread.currentThread() return NULL" << std::endl;
        } else {
            jlong sid = env->CallLongMethod(thread, threadGetId);
            splitOptions.thread_id = (int64_t)sid;
        }

        // Decode the nmmHandle into the
        // per-task gluten::MemoryManager*, then downcast to OmniTaskMemoryPool*
        // via the free-function bridge defined in OmniMemoryManager.cc
        // (omniruntime::ToOmniTaskPoolOrNull — RuntimeMemoryHelper.h forward
        // decl). Null pool path: ToOmniTaskPoolOrNull returns nullptr when the
        // MemoryManager isn't a gluten::OmniMemoryManager (test harness etc.);
        // Splitter then falls back to the bridge default-ctor allocator path.
        gluten::MemoryManager *mm = DecodeNmmHandleOrThrow(env, nmmHandle);
        omniruntime::mem::OmniTaskMemoryPool *taskPool = omniruntime::ToOmniTaskPoolOrNull(mm);

        auto splitter = Splitter::Make(partitioning_name, inputDataTypesTmp, jNumCols, num_partitions,
            std::move(splitOptions), taskPool);
        splitter->SetInputDataTypes(inputDataTypes);
        return reinterpret_cast<intptr_t>(static_cast<void*>(splitter));
    JNI_FUNC_END(runtimeExceptionClass)
}

JNIEXPORT jlong JNICALL Java_com_huawei_boostkit_spark_jni_SparkJniWrapper_nativeMakeForRSS(
    JNIEnv *env, jobject,
    jstring partitioning_name_jstr, jint num_partitions, jstring jInputType, jint jNumCols, jint buffer_size,
    jstring compression_type_jstr, jlong compress_block_size, jint spill_batch_row, jlong task_spill_memory_threshold,
    jlong executor_spill_memory_threshold, jobject partitionPusher, jlong nmmHandle)
{
    JNI_FUNC_START
        if (partitioning_name_jstr == nullptr) {
            env->ThrowNew(runtimeExceptionClass, std::string("Short partitioning name can't be null").c_str());
            return 0;
        }
        if (jInputType == nullptr) {
            env->ThrowNew(runtimeExceptionClass, std::string("input types can't be null").c_str());
            return 0;
        }
        if (partitionPusher == nullptr) {
            env->ThrowNew(runtimeExceptionClass, std::string("partitionPusher can't be null").c_str());
            return 0;
        }

        const char *inputTypeCharPtr = env->GetStringUTFChars(jInputType, JNI_FALSE);
        DataTypes inputVecTypes = Deserialize(inputTypeCharPtr);
        std::vector<DataTypePtr> inputDataTypes = inputVecTypes.Get();
        int32_t size = inputDataTypes.size();
        int32_t *inputVecTypeIds = new int32_t[size];
        uint32_t *inputDataPrecisions = new uint32_t[size];
        uint32_t *inputDataScales = new uint32_t[size];
        const int32_t *inputVecTypeIdsSrc = inputVecTypes.GetIds();
        for (int i = 0; i < size; ++i) {
            inputVecTypeIds[i] = inputVecTypeIdsSrc[i];
            if (inputDataTypes[i]->GetId() == OMNI_DECIMAL64 || inputDataTypes[i]->GetId() == OMNI_DECIMAL128) {
                inputDataScales[i] = std::dynamic_pointer_cast<DecimalDataType>(inputDataTypes[i])->GetScale();
                inputDataPrecisions[i] = std::dynamic_pointer_cast<DecimalDataType>(inputDataTypes[i])->GetPrecision();
            }
        }

        InputDataTypes inputDataTypesTmp;
        inputDataTypesTmp.inputVecTypeIds = inputVecTypeIds;
        inputDataTypesTmp.inputDataPrecisions = inputDataPrecisions;
        inputDataTypesTmp.inputDataScales = inputDataScales;

        auto partitioning_name_c = env->GetStringUTFChars(partitioning_name_jstr, JNI_FALSE);
        auto partitioning_name = std::string(partitioning_name_c);
        env->ReleaseStringUTFChars(partitioning_name_jstr, partitioning_name_c);

        auto splitOptions = SplitOptions::Defaults();
        splitOptions.rss_mode = true;
        if (buffer_size > 0) {
            splitOptions.buffer_size = buffer_size;
        }
        if (compression_type_jstr != NULL) {
            auto compression_type_result = GetCompressionType(env, compression_type_jstr);
            splitOptions.compression_type = compression_type_result;
        }
        if (spill_batch_row > 0) {
            splitOptions.spill_batch_row_num = spill_batch_row;
        }
        if (task_spill_memory_threshold > 0) {
            splitOptions.task_spill_mem_threshold = task_spill_memory_threshold;
        }
        // A positive fraction can round down to a valid zero-byte threshold.
        if (executor_spill_memory_threshold >= 0) {
            splitOptions.executor_spill_mem_threshold = executor_spill_memory_threshold;
        }
        if (compress_block_size > 0) {
            splitOptions.compress_block_size = compress_block_size;
        }

        jobject thread = env->CallStaticObjectMethod(threadClass, currentThread);
        if (thread != NULL) {
            jlong sid = env->CallLongMethod(thread, threadGetId);
            splitOptions.thread_id = (int64_t)sid;
        }

        JavaVM *vm;
        if (env->GetJavaVM(&vm) != JNI_OK) {
            throw std::runtime_error("Unable to get JavaVM instance");
        }
        jclass pusherClass = env->GetObjectClass(partitionPusher);
        jmethodID pushMethod = env->GetMethodID(
            pusherClass, "pushPartitionData", "(I[BI)I");
        if (pushMethod == nullptr) {
            env->ThrowNew(runtimeExceptionClass, "pushPartitionData method not found on partitionPusher");
            return 0;
        }

        auto *mm = DecodeNmmHandleOrThrow(env, nmmHandle);
        auto *taskPool = omniruntime::ToOmniTaskPoolOrNull(mm);
        if (taskPool == nullptr) {
            throw std::invalid_argument("RSS shuffle requires an Omni task memory pool");
        }
        auto splitter = Splitter::Make(partitioning_name, inputDataTypesTmp, jNumCols, num_partitions,
            std::move(splitOptions), taskPool);
        splitter->SetInputDataTypes(inputDataTypes);
        splitter->SetRssPushClient(
            std::make_shared<OmniRssPushClient>(vm, partitionPusher, pushMethod));
        return reinterpret_cast<intptr_t>(static_cast<void*>(splitter));
    JNI_FUNC_END(runtimeExceptionClass)
}

JNIEXPORT jlong JNICALL Java_com_huawei_boostkit_spark_jni_SparkJniWrapper_split(JNIEnv *env, jobject jObj,
    jlong splitter_addr, jlong jVecBatchAddress)
{
    auto splitter = reinterpret_cast<Splitter*>(splitter_addr);
    if (!splitter) {
        std::string error_message = "Invalid splitter id " + std::to_string(splitter_addr);
        env->ThrowNew(runtimeExceptionClass, error_message.c_str());
        return -1;
    }

    auto vecBatch = (VectorBatch*)jVecBatchAddress;
    splitter->SetInputVecBatch(vecBatch);
    JNI_FUNC_START
        splitter->Split(*vecBatch);
        return 0L;
    JNI_FUNC_END_WITH_VECBATCH(runtimeExceptionClass, splitter->GetInputVecBatch())
}

JNIEXPORT jlong JNICALL Java_com_huawei_boostkit_spark_jni_SparkJniWrapper_rowSplit(JNIEnv *env, jobject jObj,
    jlong splitter_addr, jlong jVecBatchAddress)
{
    auto splitter = reinterpret_cast<Splitter*>(splitter_addr);
    if (!splitter) {
        std::string error_message = "Invalid splitter id " + std::to_string(splitter_addr);
        env->ThrowNew(runtimeExceptionClass, error_message.c_str());
        return -1;
    }

    auto vecBatch = (VectorBatch*)jVecBatchAddress;
    splitter->SetInputVecBatch(vecBatch);
    JNI_FUNC_START
        splitter->SplitByRow(vecBatch);
        return 0L;
    JNI_FUNC_END_WITH_VECBATCH(runtimeExceptionClass, splitter->GetInputVecBatch())
}

JNIEXPORT jobject JNICALL Java_com_huawei_boostkit_spark_jni_SparkJniWrapper_stop(JNIEnv *env, jobject,
    jlong splitter_addr)
{
    JNI_FUNC_START
        auto splitter = reinterpret_cast<Splitter*>(splitter_addr);
        if (!splitter) {
            std::string error_message = "Invalid splitter id " + std::to_string(splitter_addr);
            env->ThrowNew(runtimeExceptionClass, error_message.c_str());
            return nullptr;
        }
        splitter->Stop();

        const auto &partition_length = splitter->PartitionLengths();
        auto partition_length_arr = env->NewLongArray(partition_length.size());
        auto src = reinterpret_cast<const jlong*>(partition_length.data());
        env->SetLongArrayRegion(partition_length_arr, 0, partition_length.size(), src);
        jobject split_result = env->NewObject(splitResultClass, splitResultConstructor, splitter->TotalComputePidTime(),
            splitter->TotalWriteTime(), splitter->TotalSpillTime(), splitter->TotalBytesWritten(),
            splitter->TotalBytesSpilled(), partition_length_arr);

        return split_result;
    JNI_FUNC_END(runtimeExceptionClass)
}

JNIEXPORT jobject JNICALL Java_com_huawei_boostkit_spark_jni_SparkJniWrapper_rowStop(JNIEnv *env, jobject,
    jlong splitter_addr)
{
    JNI_FUNC_START
        auto splitter = reinterpret_cast<Splitter*>(splitter_addr);
        if (!splitter) {
            std::string error_message = "Invalid splitter id " + std::to_string(splitter_addr);
            env->ThrowNew(runtimeExceptionClass, error_message.c_str());
            return nullptr;
        }
        splitter->StopByRow();

        const auto &partition_length = splitter->PartitionLengths();
        auto partition_length_arr = env->NewLongArray(partition_length.size());
        auto src = reinterpret_cast<const jlong*>(partition_length.data());
        env->SetLongArrayRegion(partition_length_arr, 0, partition_length.size(), src);
        jobject split_result = env->NewObject(splitResultClass, splitResultConstructor, splitter->TotalComputePidTime(),
            splitter->TotalWriteTime(), splitter->TotalSpillTime(), splitter->TotalBytesWritten(),
            splitter->TotalBytesSpilled(), partition_length_arr);

        return split_result;
    JNI_FUNC_END(runtimeExceptionClass)
}

JNIEXPORT void JNICALL Java_com_huawei_boostkit_spark_jni_SparkJniWrapper_close(JNIEnv *env, jobject,
    jlong splitter_addr)
{
    JNI_FUNC_START
        auto splitter = reinterpret_cast<Splitter*>(splitter_addr);
        if (!splitter) {
            std::string error_message = "Invalid splitter id " + std::to_string(splitter_addr);
            env->ThrowNew(runtimeExceptionClass, error_message.c_str());
        }
        delete splitter;
    JNI_FUNC_END_VOID(runtimeExceptionClass)
}

JNIEXPORT jobject JNICALL Java_org_apache_gluten_vectorized_OmniPlanEvaluatorJniWrapper_nativeValidateWithFailureReason(
    JNIEnv *env, jobject wrapper, jbyteArray planArray)
{
    JNI_FUNC_START
        gluten::ScopedByteArrayElements planData(env, planArray);
        auto planSize = env->GetArrayLength(planArray);

        CodedInputStream codedStream{planData.data(), planSize};
        codedStream.SetRecursionLimit(100000);
        ::substrait::Plan substraitPlan;
        substraitPlan.ParseFromCodedStream(&codedStream);

        auto pool = GetMemoryPool();
        omniruntime::SubstraitToOmniPlanValidator planValidator(pool);

        try {
            auto isSupported = planValidator.Validate(substraitPlan);
            auto logs = planValidator.GetValidateLog();
            std::string concatLog;
            for (int i = 0; i < logs.size(); i++) {
                concatLog += logs[i] + "@";
            }
            return env->NewObject(infoCls, method, isSupported, env->NewStringUTF(concatLog.c_str()));
        } catch (std::exception &e) {
            auto isSupported = false;
            return env->NewObject(infoCls, method, isSupported, env->NewStringUTF(e.what()));
        }
    JNI_FUNC_END(runtimeExceptionClass)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_OmniPlanEvaluatorJniWrapper_nativeCreateKernelWithIterator(
    JNIEnv *env, jobject wrapper, jbyteArray planArr, jobjectArray splitInfosArr, jobjectArray iterArr, jint stageId,
    jint partitionId, jlong taskId, jboolean saveInput, jstring spillDir)
{
    JNI_FUNC_START
        auto ctx = GetRuntime(env, wrapper);
        // Runtime configuration is shared by kernels created from the same native runtime.
        // Keep the Spark task partition id in a per-kernel copy to avoid leaking it across tasks.
        auto conf = ctx->GetConfMap();
        conf[omniruntime::config::QueryConfig::kSparkPartitionId] = std::to_string(partitionId);

        gluten::ScopedByteArrayElements buf(env, planArr);
        auto planSize = env->GetArrayLength(planArr);
        ctx->ParsePlan(buf.data(), planSize, std::nullopt);

        // Handle the Java iters
        jsize itersLen = env->GetArrayLength(iterArr);
        std::vector<std::shared_ptr<omniruntime::ResultIterator>> inputIters;
        for (int idx = 0; idx < itersLen; idx++) {
            gluten::ScopedLocalRef<jobject> iter(env, env->GetObjectArrayElement(iterArr, idx));
            if (env->ExceptionCheck()) return -1L;
            if (iter.get() == nullptr) throw std::invalid_argument("Null input iterator");
            auto arrayIter = std::make_unique<JniColumnarBatchIterator>(env, iter.get());
            auto resultIter = std::make_shared<omniruntime::ResultIterator>(std::move(arrayIter));
            inputIters.push_back(std::move(resultIter));
        }

        // splitInfosArr 添加到localFiles protobuf.cc
        std::vector<::substrait::ReadRel_LocalFiles> localFiles;
        for (jsize i = 0, splitInfoArraySize = env->GetArrayLength(splitInfosArr); i < splitInfoArraySize; i++) {
            gluten::ScopedLocalRef<jbyteArray> splitInfoArray(env,
                static_cast<jbyteArray>(env->GetObjectArrayElement(splitInfosArr, i)));
            if (env->ExceptionCheck()) return -1L;
            if (splitInfoArray.get() == nullptr) throw std::invalid_argument("Null split info");
            jsize splitInfoSize = env->GetArrayLength(splitInfoArray.get());
            gluten::ScopedByteArrayElements splitInfoData(env, splitInfoArray.get());
            ::substrait::ReadRel_LocalFiles localFile;
            ParseProtobuf(splitInfoData.data(), splitInfoSize, &localFile);
            localFiles.push_back(localFile);
        }
        ctx->setLocalFiles(localFiles);
        auto spillDirStr = JStringToCString(env, spillDir);
        auto resultIterator = ctx->CreateResultIterator(spillDirStr, inputIters, conf);
        return reinterpret_cast<long>(resultIterator.release());
    JNI_FUNC_END(runtimeExceptionClass)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_vectorized_OmniPlanEvaluatorJniWrapper_nativeDestroyNative(JNIEnv * env, jclass)
{
    gluten::finalizeOmniJniUDF(env);

    env->DeleteGlobalRef(runtimeExceptionClass);
    env->DeleteGlobalRef(splitResultClass);
    env->DeleteGlobalRef(jsonClass);
    env->DeleteGlobalRef(arrayListClass);
    env->DeleteGlobalRef(threadClass);
}

JNIEXPORT jboolean JNICALL Java_org_apache_gluten_vectorized_OmniColumnarBatchOutIterator_nativeHasNext(JNIEnv *env,
    jobject wrapper, jlong iterHandle)
{
    JNI_FUNC_START
        const auto iter = reinterpret_cast<omniruntime::ResultIterator*>(iterHandle);
        if (iter == nullptr) {
            const std::string errorMessage = "When HasNext() is called on a closed iterator,"
                " an exception is thrown. To prevent this, consider using the protectInvocationFlow() "
                "method when creating the iterator in scala side. "
                "This will allow the HasNext() method to be called multiple times without issue.";
            throw omniruntime::exception::OmniException(errorMessage);
        }
        return iter->HasNext();
    JNI_FUNC_END(runtimeExceptionClass)
}

static jobject Transform(JNIEnv *env, VectorBatch &result)
{
    int32_t vecCount = result.GetVectorCount();
    int64_t vecAddresses[vecCount];
    int32_t encodings[vecCount];
    int32_t dataTypeIds[vecCount];
    int64_t valueBufAddrs[vecCount];
    int64_t nullBufAddrs[vecCount];
    int64_t offsetsBufAddrs[vecCount];
    for (int32_t i = 0; i < vecCount; ++i) {
        BaseVector *vector = result.Get(i);
        vecAddresses[i] = reinterpret_cast<uintptr_t>(vector);
        dataTypeIds[i] = vector->GetTypeId();
        encodings[i] = vector->GetEncoding();

        if (vector->GetEncoding() == OMNI_ENCODING_CONST) {
            // ConstVector has no value/offset buffers; null buffer is still valid
            valueBufAddrs[i] = 0;
            nullBufAddrs[i] = reinterpret_cast<uintptr_t>(
                omniruntime::vec::unsafe::UnsafeBaseVector::GetNulls(vector));
            offsetsBufAddrs[i] = 0;
        } else {
            // By default, all 3 buf arrays will have a value,
            // if not, it will be 0, which means a null pointer.
            valueBufAddrs[i] = reinterpret_cast<uintptr_t>(VectorHelper::UnsafeGetValues(vector));
            nullBufAddrs[i] = reinterpret_cast<uintptr_t>(
                omniruntime::vec::unsafe::UnsafeBaseVector::GetNulls(vector));
            offsetsBufAddrs[i] = reinterpret_cast<uintptr_t>(VectorHelper::UnsafeGetOffsetsAddr(vector));
        }
    }

    // set vector addresses parameter to vector batch construct.
    jlongArray jVecAddresses = env->NewLongArray(vecCount);
    env->SetLongArrayRegion(jVecAddresses, 0, vecCount, vecAddresses);

    // set vector encoding
    jintArray jVecEncodingIds = env->NewIntArray(vecCount);
    env->SetIntArrayRegion(jVecEncodingIds, 0, vecCount, encodings);

    // set vector type ids parameter to vector batch construct.
    jintArray jDataTypeIds = env->NewIntArray(vecCount);
    env->SetIntArrayRegion(jDataTypeIds, 0, vecCount, dataTypeIds);

    // set vector value buf address
    jlongArray jVecValueBufAddrs = env->NewLongArray(vecCount);
    env->SetLongArrayRegion(jVecValueBufAddrs, 0, vecCount, valueBufAddrs);

    // set vec null buf address
    jlongArray jVecNullBufAddrs = env->NewLongArray(vecCount);
    env->SetLongArrayRegion(jVecNullBufAddrs, 0, vecCount, nullBufAddrs);

    // set vec offsets buf address
    jlongArray jVecOffsetsBufAddrs = env->NewLongArray(vecCount);
    env->SetLongArrayRegion(jVecOffsetsBufAddrs, 0, vecCount, offsetsBufAddrs);

    // create vector batch java object.
    jobject obj = env->NewObject(vecBatchCls, vecBatchInitMethodId, (jlong)((int64_t)(&result)), jVecAddresses,
        jVecValueBufAddrs, jVecNullBufAddrs, jVecOffsetsBufAddrs, jVecEncodingIds, jDataTypeIds, result.GetRowCount());
    return obj;
}

JNIEXPORT jobject JNICALL Java_org_apache_gluten_vectorized_OmniColumnarBatchOutIterator_nativeTransform(JNIEnv *env,
    jobject wrapper, jlong batchHandle)
{
    JNI_FUNC_START
        const auto batch = reinterpret_cast<VectorBatch*>(batchHandle);
        if (batch == nullptr) {
            const std::string errorMessage = "vec batch is nullptr";
            env->ThrowNew(runtimeExceptionClass, errorMessage.c_str());
        }
        jobject result = nullptr;
        result = Transform(env, *batch);
        return result;
    JNI_FUNC_END(runtimeExceptionClass)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_OmniRowToColumnarJniWrapper_init(JNIEnv *env,
    jobject wrapper, jstring schemaJson, jlong taskPoolAddress)
{
    JNI_FUNC_START
        if (schemaJson == nullptr) {
            env->ThrowNew(runtimeExceptionClass, "schemaJson is null");
            return 0;
        }
        const char *schemaChars = env->GetStringUTFChars(schemaJson, JNI_FALSE);
        std::string schema(schemaChars);
        env->ReleaseStringUTFChars(schemaJson, schemaChars);
        auto *taskPool = reinterpret_cast<omniruntime::mem::OmniTaskMemoryPool *>(taskPoolAddress);
        auto *converter = new gluten::OmniRowToColumnarConverter(schema, taskPool);
        return reinterpret_cast<jlong>(converter);
    JNI_FUNC_END(runtimeExceptionClass)
}

JNIEXPORT jobject JNICALL Java_org_apache_gluten_vectorized_OmniRowToColumnarJniWrapper_nativeConvertRowToColumnar(
    JNIEnv *env, jobject wrapper, jlong r2cHandle, jlongArray rowLength, jlong memoryAddress)
{
    JNI_FUNC_START
        if (rowLength == nullptr) {
            env->ThrowNew(runtimeExceptionClass, "rowLength is null");
            return nullptr;
        }
        auto *converter = reinterpret_cast<gluten::OmniRowToColumnarConverter *>(r2cHandle);
        if (converter == nullptr) {
            env->ThrowNew(runtimeExceptionClass, "row-to-columnar converter is null");
            return nullptr;
        }
        auto rowLengthPtr = env->GetLongArrayElements(rowLength, JNI_FALSE);
        auto *batch = converter->Convert(env->GetArrayLength(rowLength), rowLengthPtr,
            reinterpret_cast<uint8_t *>(memoryAddress));
        env->ReleaseLongArrayElements(rowLength, rowLengthPtr, JNI_ABORT);
        return Transform(env, *batch);
    JNI_FUNC_END(runtimeExceptionClass)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_vectorized_OmniRowToColumnarJniWrapper_close(JNIEnv *env,
    jobject wrapper, jlong r2cHandle)
{
    JNI_FUNC_START
        auto *converter = reinterpret_cast<gluten::OmniRowToColumnarConverter *>(r2cHandle);
        delete converter;
    JNI_FUNC_END_VOID(runtimeExceptionClass)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_OmniRowToColumnarJniWrapper_allocateRowBuffer(JNIEnv *env,
    jobject wrapper, jlong taskPoolAddress, jlong size)
{
    JNI_FUNC_START
        if (size <= 0) {
            env->ThrowNew(runtimeExceptionClass, "row buffer size must be positive");
            return 0;
        }
        auto *taskPool = reinterpret_cast<omniruntime::mem::OmniTaskMemoryPool *>(taskPoolAddress);
        // Standalone callers have no Spark task pool. Keep that compatibility
        // path explicit while production allocations use the same task-bound
        // allocator as the output vectors created by the converter.
        static omniruntime::mem::Allocator compatibilityAllocator{nullptr};
        auto *allocator = taskPool == nullptr
            ? &compatibilityAllocator
            : taskPool->getBoundAllocator();
        void *buffer = allocator->Alloc(size);
        if (buffer == nullptr) {
            env->ThrowNew(runtimeExceptionClass, "failed to allocate row buffer");
            return 0;
        }
        return reinterpret_cast<jlong>(buffer);
    JNI_FUNC_END(runtimeExceptionClass)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_vectorized_OmniRowToColumnarJniWrapper_freeRowBuffer(JNIEnv *env,
    jobject wrapper, jlong taskPoolAddress, jlong address, jlong size)
{
    JNI_FUNC_START
        if (address == 0) {
            return;
        }
        auto *taskPool = reinterpret_cast<omniruntime::mem::OmniTaskMemoryPool *>(taskPoolAddress);
        static omniruntime::mem::Allocator compatibilityAllocator{nullptr};
        auto *allocator = taskPool == nullptr
            ? &compatibilityAllocator
            : taskPool->getBoundAllocator();
        allocator->Free(reinterpret_cast<void *>(address), size);
    JNI_FUNC_END_VOID(runtimeExceptionClass)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_OmniColumnarBatchOutIterator_nativeNext(JNIEnv *env,
    jobject wrapper, jlong iterHandle)
{
    JNI_FUNC_START
        const auto iter = reinterpret_cast<omniruntime::ResultIterator*>(iterHandle);
        if (!iter->HasNext()) {
            return -1;
        }

        VectorBatch *batch = iter->Next();
        return reinterpret_cast<intptr_t>(batch);
    JNI_FUNC_END(runtimeExceptionClass)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_runtime_OmniRuntimeJniWrapper_createRuntime(JNIEnv *env, jclass,
    jstring jBackendType, jlong nmmHandle, jbyteArray sessionConf)
{
    JNI_FUNC_START
        gluten::ScopedByteArrayElements safeArray(env, sessionConf);
        auto length = env->GetArrayLength(sessionConf);
        auto sparkConf = omniruntime::ParseConfMap(safeArray.data(), length);

        // Decode the JVM-side opaque handle into the
        // per-task gluten::MemoryManager*. Helper is defined in
        // SparkJniWrapperMemory.cpp (separate TU with cpp/core include path)
        // and throws std::runtime_error on nullptr — caught by JNI_FUNC_END and
        // rethrown to the JVM.
        auto *memoryManager = DecodeNmmHandleOrThrow(env, nmmHandle);

        auto runtime = std::make_unique<omniruntime::Runtime>("omni", memoryManager, sparkConf);
        return reinterpret_cast<jlong>(runtime.release());
    JNI_FUNC_END(runtimeExceptionClass)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_runtime_OmniRuntimeJniWrapper_releaseRuntime(JNIEnv *env, jclass,
    jlong ctxHandle)
{
    JNI_FUNC_START
        delete reinterpret_cast<omniruntime::Runtime *>(ctxHandle);
    JNI_FUNC_END_VOID(runtimeExceptionClass)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_vectorized_OmniColumnarBatchOutIterator_nativeClose(
    JNIEnv *env,
    jobject wrapper,
    jlong iterHandle)
{
    JNI_FUNC_START
        const auto iter = reinterpret_cast<omniruntime::ResultIterator *>(iterHandle);
        if (iter == nullptr) {
            const std::string errorMessage = "ResultIterator is nullptr";
            env->ThrowNew(runtimeExceptionClass, errorMessage.c_str());
        }
        delete iter;
    JNI_FUNC_END_VOID(runtimeExceptionClass)
}

JNIEXPORT jobject JNICALL Java_org_apache_gluten_metrics_OmniIteratorMetricsJniWrapper_nativeFetchMetrics(
    JNIEnv* env,
    jobject wrapper,
    jlong iterHandle)
{
    JNI_FUNC_START
        const auto rawIter = reinterpret_cast<omniruntime::ResultIterator *>(iterHandle);
        auto  baseColumnIter = rawIter->GetInputIter();
        const auto iter = reinterpret_cast<omniruntime::WholeStageResultIterator *>(baseColumnIter);
        auto metrics = iter->getMetrics();
        unsigned int numMetrics = 0;
        if (metrics) {
            numMetrics = metrics->numMetrics;
        }

        using Metric = omniruntime::OmniMetrics;
        // Keep the original constructor and avoid extra JNI work for non-UB queries.
        const bool includeUb = metrics && iter->ubMetricsEnabled();
        const int baseEnd = static_cast<int>(Metric::kNumWrittenFiles) + 1;
        if (env->EnsureLocalCapacity(baseEnd + (includeUb ? 3 : 1)) < 0) return nullptr;
        auto makeColumn = [&](Metric::TYPE type) -> jlongArray {
            jlongArray col = env->NewLongArray(numMetrics);
            if (col == nullptr) return nullptr;
            if (numMetrics) {
                env->SetLongArrayRegion(col, 0, numMetrics, metrics->get(type));
                if (env->ExceptionCheck()) return nullptr;
            }
            return col;
        };
        jlongArray longArray[Metric::kNum];
        for (int i = Metric::kBegin; i < baseEnd; ++i) {
            longArray[i] = makeColumn(static_cast<Metric::TYPE>(i));
            if (longArray[i] == nullptr) return nullptr;
        }
        auto result = env->NewObject(
            metricsBuilderClass, metricsBuilderConstructor,
            longArray[omniruntime::OmniMetrics::kInputRows], longArray[omniruntime::OmniMetrics::kNumInputVecBatches],
            longArray[omniruntime::OmniMetrics::kInputBytes], longArray[omniruntime::OmniMetrics::kRawInputRows],
            longArray[omniruntime::OmniMetrics::kRawInputBytes], longArray[omniruntime::OmniMetrics::kOutputRows],
            longArray[omniruntime::OmniMetrics::kNumOutputVecBatches], longArray[omniruntime::OmniMetrics::kOutputBytes],
            longArray[omniruntime::OmniMetrics::kCpuCount], longArray[omniruntime::OmniMetrics::kWallNanos],
            longArray[omniruntime::OmniMetrics::kAddInputCpuCount],
            longArray[omniruntime::OmniMetrics::kGetOutputCpuCount],
            metrics ? metrics->omniToArrow : -1, longArray[omniruntime::OmniMetrics::kPeakMemoryBytes],
            longArray[omniruntime::OmniMetrics::kNumMemoryAllocations],
            longArray[omniruntime::OmniMetrics::kSpilledInputBytes], longArray[omniruntime::OmniMetrics::kSpilledBytes],
            longArray[omniruntime::OmniMetrics::kSpilledRows], longArray[omniruntime::OmniMetrics::kSpilledPartitions],
            longArray[omniruntime::OmniMetrics::kSpilledFiles],
            longArray[omniruntime::OmniMetrics::kNumDynamicFiltersProduced],
            longArray[omniruntime::OmniMetrics::kNumDynamicFiltersAccepted],
            longArray[omniruntime::OmniMetrics::kNumReplacedWithDynamicFilterRows],
            longArray[omniruntime::OmniMetrics::kFlushRowCount],
            longArray[omniruntime::OmniMetrics::kLoadedToValueHook], longArray[omniruntime::OmniMetrics::kScanTime],
            longArray[omniruntime::OmniMetrics::kSkippedSplits], longArray[omniruntime::OmniMetrics::kProcessedSplits],
            longArray[omniruntime::OmniMetrics::kSkippedStrides],
            longArray[omniruntime::OmniMetrics::kProcessedStrides],
            longArray[omniruntime::OmniMetrics::kRemainingFilterTime], longArray[omniruntime::OmniMetrics::kIoWaitTime],
            longArray[omniruntime::OmniMetrics::kStorageReadBytes],
            longArray[omniruntime::OmniMetrics::kLocalReadBytes], longArray[omniruntime::OmniMetrics::kRamReadBytes],
            longArray[omniruntime::OmniMetrics::kPreloadSplits],
            longArray[omniruntime::OmniMetrics::kPhysicalWrittenBytes],
            longArray[omniruntime::OmniMetrics::kWriteIOTime], longArray[omniruntime::OmniMetrics::kNumWrittenFiles],
            longArray[omniruntime::OmniMetrics::kAddInputTime], longArray[omniruntime::OmniMetrics::kGetOutputTime],
            longArray[omniruntime::OmniMetrics::kBuildInputRows], longArray[omniruntime::OmniMetrics::kBuildNumInputVecBatches],
            longArray[omniruntime::OmniMetrics::kBuildAddInputTime], longArray[omniruntime::OmniMetrics::kBuildGetOutputTime],
            longArray[omniruntime::OmniMetrics::kLookupInputRows], longArray[omniruntime::OmniMetrics::kLookupNumInputVecBatches],
            longArray[omniruntime::OmniMetrics::kLookupOutputRows], longArray[omniruntime::OmniMetrics::kLookupNumOutputVecBatches],
            longArray[omniruntime::OmniMetrics::kLookupAddInputTime], longArray[omniruntime::OmniMetrics::kLookupGetOutputTime]);
        if (!result || env->ExceptionCheck()) return nullptr;
        if (includeUb) {
            jlongArray ubBorrowed = makeColumn(Metric::kUbBorrowedBytes);
            jlongArray ubBeforeReclaim = ubBorrowed ? makeColumn(Metric::kUbBeforeReclaimBytes) : nullptr;
            const auto setUb = ubBeforeReclaim ? env->GetMethodID(metricsBuilderClass, "setUbMetrics", "([J[J)V") : nullptr;
            if (!setUb) return nullptr;
            env->CallVoidMethod(result, setUb, ubBorrowed, ubBeforeReclaim);
            if (env->ExceptionCheck()) return nullptr;
        }
        return result;
    JNI_FUNC_END(runtimeExceptionClass)
}

extern "C" JNIEXPORT jstring JNICALL Java_org_apache_gluten_metrics_OmniIteratorMetricsJniWrapper_nativeFetchStringViewAudit(
    JNIEnv *env, jobject, jlong handle)
{
    JNI_FUNC_START
        auto *raw = reinterpret_cast<omniruntime::ResultIterator *>(handle);
        OMNI_CHECK(raw != nullptr, "StringView audit requested for a closed iterator");
        auto *iter = dynamic_cast<omniruntime::WholeStageResultIterator *>(raw->GetInputIter());
        OMNI_CHECK(iter != nullptr, "StringView audit requires a native whole-stage iterator");
        auto evidence = iter->task()->GetStringViewAudit();
        if (evidence.is_null()) return nullptr;
        return env->NewStringUTF(evidence.dump().c_str());
    JNI_FUNC_END(runtimeExceptionClass)
}

extern "C" JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_StringViewBatchAuditJni_create(
    JNIEnv *env, jclass, jstring mode)
{
    JNI_FUNC_START
        return reinterpret_cast<jlong>(new omniruntime::vec::StringViewAudit(JStringToCString(env, mode)));
    JNI_FUNC_END(runtimeExceptionClass)
}

extern "C" JNIEXPORT void JNICALL Java_org_apache_gluten_vectorized_StringViewBatchAuditJni_check(
    JNIEnv *env, jclass, jlong handle, jlong batch, jstring edge)
{
    JNI_FUNC_START
        auto *audit = reinterpret_cast<omniruntime::vec::StringViewAudit *>(handle);
        OMNI_CHECK(audit != nullptr && batch != 0, "Missing StringView boundary audit handle/batch");
        audit->Check(JStringToCString(env, edge), reinterpret_cast<omniruntime::vec::VectorBatch *>(batch));
    JNI_FUNC_END_VOID(runtimeExceptionClass)
}

extern "C" JNIEXPORT jstring JNICALL Java_org_apache_gluten_vectorized_StringViewBatchAuditJni_snapshot(
    JNIEnv *env, jclass, jlong handle)
{
    JNI_FUNC_START
        auto *audit = reinterpret_cast<omniruntime::vec::StringViewAudit *>(handle);
        OMNI_CHECK(audit != nullptr, "Missing StringView boundary audit handle");
        return env->NewStringUTF(audit->Snapshot().dump().c_str());
    JNI_FUNC_END(runtimeExceptionClass)
}

extern "C" JNIEXPORT void JNICALL Java_org_apache_gluten_vectorized_StringViewBatchAuditJni_close(
    JNIEnv *env, jclass, jlong handle)
{
    JNI_FUNC_START
        delete reinterpret_cast<omniruntime::vec::StringViewAudit *>(handle);
    JNI_FUNC_END_VOID(runtimeExceptionClass)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_init_OmniNativeBackendInitializer_initialize(JNIEnv *env, jclass,
    jbyteArray conf)
{
    JNI_FUNC_START
        JavaVM *vm;
        if (env->GetJavaVM(&vm) != JNI_OK) {
            throw std::runtime_error("Unable to get JavaVM instance");
        }
        gluten::ScopedByteArrayElements safeArray(env, conf);
        auto length = env->GetArrayLength(conf);
        // Create a global allocation listener that reserves global off-heap memory from Java-side GlobalOffHeapMemory utility
        // class.
        auto sparkConf = ParseConfMap(safeArray.data(), length);
        gluten::OmniBackend::create(sparkConf);
    JNI_FUNC_END_VOID(runtimeExceptionClass)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_udf_UdfJniWrapper_registerFunctionSignatures(JNIEnv *env, jclass)
{
    JNI_FUNC_START
        gluten::jniRegisterFunctionSignatures(env);
    JNI_FUNC_END_VOID(runtimeExceptionClass)
}

std::unique_ptr<omniruntime::ColumnarBatchIterator> createDeserializer(JNIEnv *env, jobject jniIn, jstring codec_jstr,
    int64_t shuffleCompressBlockSize, jboolean isRowShuffle,
    omniruntime::mem::OmniTaskMemoryPool* taskPool)
{
    auto codec = GetCompressionType(env, codec_jstr);
    return std::make_unique<ShuffleReaderDeserializer>(env, jniIn, codec, shuffleCompressBlockSize, isRowShuffle, taskPool);
}

JNIEXPORT jlong JNICALL Java_com_huawei_boostkit_spark_jni_SparkJniWrapper_makeNativeDeserializer(JNIEnv *env, jobject obj,
    jobject jniIn, jstring codec_jstr, int64_t shuffleCompressBlockSize, jboolean isRowShuffle,
    // Raw OmniTaskMemoryPool address from getPoolAddress, not an NMM handle.
    // The owning task memory manager must outlive the deserializer.
    jlong taskPoolAddress)
{
    JNI_FUNC_START
    auto* taskPool = reinterpret_cast<omniruntime::mem::OmniTaskMemoryPool*>(taskPoolAddress);
    auto handler = std::make_unique<omniruntime::ResultIterator>(
        createDeserializer(env, jniIn, codec_jstr, shuffleCompressBlockSize, isRowShuffle, taskPool));
    return reinterpret_cast<long>(static_cast<void*>(handler.release()));
    JNI_FUNC_END(runtimeExceptionClass)
}

JNIEXPORT void JNICALL Java_com_huawei_boostkit_spark_jni_SparkJniWrapper_closeDeserializer(JNIEnv *env, jobject obj, jlong handler)
{
    JNI_FUNC_START
    auto iter = reinterpret_cast<omniruntime::ResultIterator*>(handler);
    delete iter;
    JNI_FUNC_END_VOID(runtimeExceptionClass)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_vectorized_OnHeapJniByteInputStream_memCopyFromHeap(
    JNIEnv *env, jobject, jbyteArray source, jlong destAddress, jint size)
{
    JNI_FUNC_START
    auto bytes = env->GetByteArrayElements(source, nullptr);
    std::memcpy(reinterpret_cast<void*>(destAddress), bytes, size);
    env->ReleaseByteArrayElements(source, bytes, JNI_ABORT);
    JNI_FUNC_END_VOID(runtimeExceptionClass)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_ShuffleColumnarBatchOutIterator_nativeNext(JNIEnv *env,
    jobject wrapper, jlong iterHandle)
{
    JNI_FUNC_START
    const auto iter = reinterpret_cast<omniruntime::ResultIterator*>(iterHandle);
    if (!iter->HasNext()) {
        return -1;
    }

    std::unique_ptr<VectorBatch> batch(iter->Next());
    if (batch == nullptr) {
        return -1;
    }
    return 1;
    JNI_FUNC_END(runtimeExceptionClass)
}

JNIEXPORT jobject JNICALL Java_org_apache_gluten_vectorized_ShuffleColumnarBatchOutIterator_nativeMetaInfo(JNIEnv *env,
    jobject wrapper, jlong iterHandle)
{
    JNI_FUNC_START
    auto* resultIter = reinterpret_cast<omniruntime::ResultIterator*>(iterHandle);
    auto* innerIter = *reinterpret_cast<ColumnarBatchIterator**>(resultIter);

    if (!innerIter) {
        env->ThrowNew(env->FindClass("java/lang/IllegalStateException"),
            "Inner iterator is null");
        return nullptr;
    }
    auto* shuffleIter = static_cast<spark::ShuffleReaderDeserializer*>(innerIter);
    return shuffleIter->getMetaInfo(env);
    JNI_FUNC_END(runtimeExceptionClass)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_vectorized_OmniPlanEvaluatorJniWrapper_nativeInvalidateBroadcastHashTable(
    JNIEnv *env, jclass, jstring buildHashTableId)
{
    JNI_FUNC_START
    std::string htId = JStringToCString(env, buildHashTableId);
    omniruntime::op::InvalidateBroadcastCachePrefix(htId);
    JNI_FUNC_END_VOID(runtimeExceptionClass)
}

JNIEXPORT jlongArray JNICALL Java_org_apache_gluten_vectorized_OmniPlanEvaluatorJniWrapper_nativeBroadcastCacheSnapshot(
    JNIEnv *env, jclass)
{
    JNI_FUNC_START
    const auto stats = omniruntime::op::GetBroadcastCacheStats();
    const jlong values[] = {
        static_cast<jlong>(stats.indexedEntries),
        static_cast<jlong>(stats.builds),
        static_cast<jlong>(stats.hits),
        static_cast<jlong>(stats.retirements),
        static_cast<jlong>(gluten::OmniBackend::broadcastCacheOutstandingBytes())
    };
    jlongArray result = env->NewLongArray(5);
    if (result == nullptr) {
        return nullptr;
    }
    env->SetLongArrayRegion(result, 0, 5, values);
    return result;
    JNI_FUNC_END(runtimeExceptionClass)
}

extern "C" JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_OmniPlanEvaluatorJniWrapper_nativeEvictIdleBroadcastHashTables(
    JNIEnv *env, jclass, jlong targetBytes)
{
    JNI_FUNC_START
    return static_cast<jlong>(omniruntime::op::EvictIdleBroadcastCacheEntries(static_cast<int64_t>(targetBytes)));
    JNI_FUNC_END(runtimeExceptionClass)
}

// Note: the 5 OmniNativeMemoryManagerJniWrapper_* JNI methods and
// DecodeNmmHandleOrThrow live in SparkJniWrapperMemory.cpp — a sibling .cpp
// that has gluten/cpp/core on its per-file INCLUDE_DIRECTORIES. They are
// linked into libspark_columnar_plugin.so via the same SOURCE_FILES GLOB at
// the top of cpp-omni/src/CMakeLists.txt.
