/**
 * Copyright (C) 2022-2022. Huawei Technologies Co., Ltd. All rights reserved.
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

#ifndef THESTRAL_PLUGIN_MASTER_JNI_COMMON_CPP
#define THESTRAL_PLUGIN_MASTER_JNI_COMMON_CPP

#include "jni_common.h"
#include "io/SparkFile.hh"
#include "SparkJniWrapper.hh"
#include "JniUdf.h"

jclass runtimeExceptionClass;
jclass splitResultClass;
jclass jsonClass;
jclass arrayListClass;
jclass threadClass;
jclass serializedColumnarBatchIteratorClass;
jclass vecBatchCls;
jclass infoCls;
jclass runtimeAwareClass;
jclass metricsBuilderClass;
jclass metaInfoClass;

jmethodID jsonMethodInt;
jmethodID jsonMethodLong;
jmethodID jsonMethodHas;
jmethodID jsonMethodString;
jmethodID jsonMethodJsonObj;
jmethodID arrayListGet;
jmethodID arrayListSize;
jmethodID jsonMethodObj;
jmethodID splitResultConstructor;
jmethodID currentThread;
jmethodID threadGetId;
jmethodID serializedColumnarBatchIteratorHasNext;
jmethodID serializedColumnarBatchIteratorNext;
jmethodID vecBatchInitMethodId;
jmethodID method;
jmethodID runtimeAwareCtxHandle;
jmethodID metricsBuilderConstructor;
jmethodID readByteMethod;

jmethodID ctor;
jfieldID fidTypeIds;
jfieldID fidPrec;
jfieldID fidScales;
jfieldID fidVecIds;
jfieldID fidRowCount;
jfieldID fidVecCount;
jfieldID fidBatchHandle;

static jint JNI_VERSION = JNI_VERSION_1_8;

JniColumnarBatchIterator::JniColumnarBatchIterator(JNIEnv *env, jobject jColumnarBatchItr)
{
    // IMPORTANT: DO NOT USE LOCAL REF IN DIFFERENT THREAD
    if (env->GetJavaVM(&vm_) != JNI_OK) {
        std::string errorMessage = "Unable to get JavaVM instance";
        throw std::runtime_error(errorMessage);
    }
    serializedColumnarBatchIteratorClass_ =
        createGlobalClassReferenceOrError(env, "Lorg/apache/gluten/vectorized/OmniColumnarBatchInIterator;");
    serializedColumnarBatchIteratorHasNext_ =
        getMethodIdOrError(env, serializedColumnarBatchIteratorClass_, "hasNext", "()Z");
    serializedColumnarBatchIteratorNext_ =
        getMethodIdOrError(env, serializedColumnarBatchIteratorClass_, "next", "()J");
    jColumnarBatchItr_ = env->NewGlobalRef(jColumnarBatchItr);
}

JniColumnarBatchIterator::~JniColumnarBatchIterator()
{
    JNIEnv *env = nullptr;
    AttachCurrentThreadAsDaemonOrThrow(vm_, &env);
    env->DeleteGlobalRef(jColumnarBatchItr_);
    env->DeleteGlobalRef(serializedColumnarBatchIteratorClass_);
    vm_->DetachCurrentThread();
}

VectorBatch *JniColumnarBatchIterator::Next()
{
    JNIEnv *env = nullptr;
    AttachCurrentThreadAsDaemonOrThrow(vm_, &env);
    if (!env->CallBooleanMethod(jColumnarBatchItr_, serializedColumnarBatchIteratorHasNext_)) {
        CheckException(env);
        return nullptr;
    }
    CheckException(env);
    jlong handle = env->CallLongMethod(jColumnarBatchItr_, serializedColumnarBatchIteratorNext_);
    CheckException(env);
    return reinterpret_cast<VectorBatch *>(handle);
}

spark::CompressionKind GetCompressionType(JNIEnv* env, jstring codec_jstr)
{
    auto codec_c = env->GetStringUTFChars(codec_jstr, JNI_FALSE);
    auto codec = std::string(codec_c);
    auto compression_type = GetCompressionType(codec);
    env->ReleaseStringUTFChars(codec_jstr, codec_c);
    return compression_type;
}

jint JNI_OnLoad(JavaVM* vm, void* reserved)
{
    JNIEnv* env;
    if (vm->GetEnv(reinterpret_cast<void**>(&env), JNI_VERSION) != JNI_OK) {
        return JNI_ERR;
    }

    jclass byteInputStreamClass = nullptr;
    try {
        gluten::initOmniJniUDF(env);
        runtimeExceptionClass = createGlobalClassReferenceOrError(env, "java/lang/RuntimeException");

        metricsBuilderClass = createGlobalClassReferenceOrError(env, "org/apache/gluten/metrics/Metrics");
        metricsBuilderConstructor = getMethodIdOrError(
            env,
            metricsBuilderClass,
            "<init>",
            "([J[J[J[J[J[J[J[J[J[J[J[JJ[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J[J)V");

        splitResultClass =
            createGlobalClassReferenceOrError(env, "com/huawei/boostkit/spark/vectorized/SplitResult");
        splitResultConstructor = getMethodIdOrError(env, splitResultClass, "<init>", "(JJJJJ[J)V");

        jsonClass = createGlobalClassReferenceOrError(env, "org/json/JSONObject");
        jsonMethodInt = getMethodIdOrError(env, jsonClass, "getInt", "(Ljava/lang/String;)I");
        jsonMethodLong = getMethodIdOrError(env, jsonClass, "getLong", "(Ljava/lang/String;)J");
        jsonMethodHas = getMethodIdOrError(env, jsonClass, "has", "(Ljava/lang/String;)Z");
        jsonMethodString = getMethodIdOrError(env, jsonClass, "getString", "(Ljava/lang/String;)Ljava/lang/String;");
        jsonMethodJsonObj = getMethodIdOrError(env, jsonClass, "getJSONObject", "(Ljava/lang/String;)Lorg/json/JSONObject;");
        jsonMethodObj = getMethodIdOrError(env, jsonClass, "get", "(Ljava/lang/String;)Ljava/lang/Object;");

        arrayListClass = createGlobalClassReferenceOrError(env, "java/util/ArrayList");
        arrayListGet = getMethodIdOrError(env, arrayListClass, "get", "(I)Ljava/lang/Object;");
        arrayListSize = getMethodIdOrError(env, arrayListClass, "size", "()I");

        threadClass = createGlobalClassReferenceOrError(env, "java/lang/Thread");
        currentThread = env->GetStaticMethodID(threadClass, "currentThread", "()Ljava/lang/Thread;");
        if (currentThread == nullptr) {
            throw std::runtime_error("Unable to find static JNI method java/lang/Thread.currentThread");
        }
        threadGetId = getMethodIdOrError(env, threadClass, "getId", "()J");

        vecBatchCls = createGlobalClassReferenceOrError(env, "nova/hetu/omniruntime/vector/VecBatch");
        vecBatchInitMethodId = getMethodIdOrError(env, vecBatchCls, "<init>", "(J[J[J[J[J[I[III)V");

        runtimeAwareClass = createGlobalClassReferenceOrError(env, "org/apache/gluten/runtime/RuntimeAware");
        runtimeAwareCtxHandle = getMethodIdOrError(env, runtimeAwareClass, "rtHandle", "()J");
        infoCls = createGlobalClassReferenceOrError(env, "org/apache/gluten/validate/NativePlanValidationInfo");
        method = getMethodIdOrError(env, infoCls, "<init>", "(ILjava/lang/String;)V");

        metaInfoClass = createGlobalClassReferenceOrError(env, "com/huawei/boostkit/spark/serialize/SerializerMeta");
        byteInputStreamClass = env->FindClass("org/apache/gluten/vectorized/JniByteInputStream");
        if (byteInputStreamClass == nullptr) {
            throw std::runtime_error("Unable to load JNI class org/apache/gluten/vectorized/JniByteInputStream");
        }
        readByteMethod = getMethodIdOrError(env, byteInputStreamClass, "read", "(JJ)J");
        env->DeleteLocalRef(byteInputStreamClass);
        byteInputStreamClass = nullptr;

        ctor = getMethodIdOrError(env, metaInfoClass, "<init>", "()V");
        auto getMetaField = [env](const char* name, const char* signature) {
            jfieldID field = env->GetFieldID(metaInfoClass, name, signature);
            if (field == nullptr) {
                throw std::runtime_error("Unable to find JNI field SerializerMeta." + std::string(name));
            }
            return field;
        };
        fidTypeIds = getMetaField("typeIdArray", "[I");
        fidPrec = getMetaField("precisionArray", "[I");
        fidScales = getMetaField("scaleArray", "[I");
        fidVecIds = getMetaField("vecNativeIdArray", "[J");
        fidRowCount = getMetaField("rowCount", "I");
        fidVecCount = getMetaField("vecCount", "I");
        fidBatchHandle = getMetaField("batchHandle", "J");
    } catch (const std::exception &e) {
        LogError("Failed to initialize Omni JNI: %s", e.what());
        if (env->ExceptionCheck()) {
            env->ExceptionDescribe();
            env->ExceptionClear();
        }
        env->DeleteLocalRef(byteInputStreamClass);
        gluten::finalizeOmniJniUDF(env);
        for (jclass* cls : {&runtimeExceptionClass, &metricsBuilderClass, &splitResultClass, &jsonClass,
                            &arrayListClass, &threadClass, &vecBatchCls, &runtimeAwareClass, &infoCls, &metaInfoClass}) {
            env->DeleteGlobalRef(*cls);
            *cls = nullptr;
        }
        return JNI_ERR;
    }

    return JNI_VERSION;
}

/**
 * manually destroy native in 'Java_org_apache_gluten_vectorized_OmniPlanEvaluatorJniWrapper_nativeDestroyNative' method,
 * since doesn't allow unload jni for built-in classloader.
 * jdk17 reference commit: https://github.com/openjdk/jdk17u-dev/commit/75a8b7fa831ec22a149f271c119a2496c1c5ee87
 */
void JNI_OnUnload(JavaVM* vm, void* reserved)
{
}

omniruntime::Runtime *GetRuntime(JNIEnv *env, jobject runtimeAware)
{
    int64_t ctxHandle = env->CallLongMethod(runtimeAware, runtimeAwareCtxHandle);
    CheckException(env);
    auto ctx = reinterpret_cast<omniruntime::Runtime*>(ctxHandle);
    OMNI_CHECK(ctx != nullptr, "FATAL: resource instance should not be null.");
    return ctx;
}

#endif //THESTRAL_PLUGIN_MASTER_JNI_COMMON_CPP
