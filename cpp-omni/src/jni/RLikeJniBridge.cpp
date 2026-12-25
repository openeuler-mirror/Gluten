/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <jni.h>

#if __has_include("vectorization/RLikeFallback.h")
#include "vectorization/RLikeFallback.h"
#ifdef __ELF__
// Allow a plugin built with the new headers to load alongside an older SDK.
#pragma weak OmniSetRLikeFallback
#endif

namespace {
JavaVM *vm = nullptr;
jclass matcher = nullptr;
jmethodID matchBatch = nullptr;

bool MatchRows(JNIEnv *env, const char *data, int32_t bytes, const int32_t *ends, int32_t rows, int8_t *results)
{
    auto payload = env->NewByteArray(bytes);
    if (!payload) {
        return false;
    }
    auto offsets = env->NewIntArray(2 * rows);
    if (!offsets) {
        return false;
    }
    env->SetByteArrayRegion(payload, 0, bytes, reinterpret_cast<const jbyte *>(data));
    if (env->ExceptionCheck()) {
        return false;
    }
    env->SetIntArrayRegion(offsets, 0, 2 * rows, ends);
    if (env->ExceptionCheck()) {
        return false;
    }
    auto values = static_cast<jbyteArray>(env->CallStaticObjectMethod(matcher, matchBatch, payload, offsets));
    if (env->ExceptionCheck() || !values || env->GetArrayLength(values) != rows) {
        return false;
    }
    env->GetByteArrayRegion(values, 0, rows, results);
    return !env->ExceptionCheck();
}

bool MatchBatch(const char *data, int32_t bytes, const int32_t *ends, int32_t rows, int8_t *results)
{
    JNIEnv *env = nullptr;
    auto status = vm->GetEnv(reinterpret_cast<void **>(&env), JNI_VERSION_1_8);
    const bool attach = status == JNI_EDETACHED;
    if (attach) {
        status = vm->AttachCurrentThreadAsDaemon(reinterpret_cast<void **>(&env), nullptr);
    }
    if (status != JNI_OK) {
        return false;
    }
    bool ok = false;
    if (env->PushLocalFrame(4) == JNI_OK) {
        ok = MatchRows(env, data, bytes, ends, rows, results);
        env->PopLocalFrame(nullptr);
    }
    // The native operator propagates failures through the existing Spark JNI exception path.
    if (env->ExceptionCheck()) {
        env->ExceptionClear();
        ok = false;
    }
    if (attach) {
        vm->DetachCurrentThread();
    }
    return ok;
}
} // namespace
#endif

extern "C" JNIEXPORT jboolean JNICALL Java_org_apache_gluten_vectorized_OmniRLikeMatcher_initialize(
    JNIEnv *env, jclass cls)
{
#if __has_include("vectorization/RLikeFallback.h")
#ifdef __ELF__
    if (!OmniSetRLikeFallback) {
        return JNI_FALSE;
    }
#endif
    if (matcher) {
        return JNI_TRUE;
    }
    if (env->GetJavaVM(&vm) != JNI_OK) {
        return JNI_FALSE;
    }
    matchBatch = env->GetStaticMethodID(cls, "matchBatch", "([B[I)[B");
    if (!matchBatch) {
        return JNI_FALSE;
    }
    matcher = static_cast<jclass>(env->NewGlobalRef(cls));
    if (!matcher) {
        return JNI_FALSE;
    }
    OmniSetRLikeFallback(MatchBatch);
    return JNI_TRUE;
#else
    return JNI_FALSE;
#endif
}

namespace gluten {
void finalizeRLikeFallback(JNIEnv *env)
{
#if __has_include("vectorization/RLikeFallback.h")
    if (matcher) {
        OmniSetRLikeFallback(nullptr);
        env->DeleteGlobalRef(matcher);
        matcher = nullptr;
    }
#endif
}
} // namespace gluten
