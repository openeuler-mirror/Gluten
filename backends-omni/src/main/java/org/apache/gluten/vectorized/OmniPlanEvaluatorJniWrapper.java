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
package org.apache.gluten.vectorized;

import org.apache.gluten.runtime.OmniRuntime;
import org.apache.gluten.runtime.RuntimeAware;
import org.apache.gluten.validate.NativePlanValidationInfo;

/**
 * This class is implemented in JNI. This provides the Java interface to invoke functions in JNI.
 * This file is used to generate the .h files required for jni. Avoid all external dependencies in
 * this file.
 */
public class OmniPlanEvaluatorJniWrapper implements RuntimeAware {
    private final OmniRuntime runtime;

    private OmniPlanEvaluatorJniWrapper(OmniRuntime runtime) {
        this.runtime = runtime;
    }

    public static OmniPlanEvaluatorJniWrapper create(OmniRuntime runtime) {
        return new OmniPlanEvaluatorJniWrapper(runtime);
    }

    @Override
    public long rtHandle() {
        return runtime.getHandle();
    }

    public static native void injectWriteFilesTempPath(byte[] path);

    /**
     * Validate the Substrait plan in native compute engine.
     *
     * @param subPlan the Substrait plan in binary format.
     * @return whether the computing of this plan is supported in native and related info.
     */
    native NativePlanValidationInfo nativeValidateWithFailureReason(byte[] subPlan);

    public native String nativePlanString(byte[] substraitPlan, Boolean details);

    /**
     * Create a native compute kernel and return a columnar result iterator.
     *
     * @return iterator instance id
     */
    public native long nativeCreateKernelWithIterator(
            byte[] wsPlan,
            byte[][] splitInfo,
            ColumnarBatchInIterator[] batchItr,
            int stageId,
            int partitionId,
            long taskId,
            boolean saveInputToFile,
            String spillDir)
            throws RuntimeException;

    static native void nativeDestroyNative();

    /**
     * Invalidate the executor-level BHJ hash table cache entry for the given id.
     * Must be called when the corresponding Spark broadcast relation is unpersisted,
     * so that the native cache frees the hash table memory.
     *
     * @param buildHashTableId the unique id of the built hash table (e.g. "BuiltHashTable-42").
     */
    public static native void nativeInvalidateBroadcastHashTable(String buildHashTableId);

    /**
     * Reads the counters of the executor-level broadcast hash table cache.
     *
     * @return indexed entries, builds, hits, retirements, outstanding Spark storage bytes
     */
    public static native long[] nativeBroadcastCacheSnapshot();

    /**
     * Releases executor-level cached broadcast hash tables that no task currently uses, giving
     * their Spark storage reservation back so execution memory can grow. Tables in use stay.
     *
     * @param targetBytes bytes the caller is short of
     * @return bytes released (estimate)
     */
    public static native long nativeEvictIdleBroadcastHashTables(long targetBytes);
}
