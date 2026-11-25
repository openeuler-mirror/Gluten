/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026-2026. All rights reserved.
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

package com.huawei.boostkit.write.jni;

import org.json.JSONObject;

/**
 * JNI bridge for the native Text columnar writer.
 *
 * @since 2026/08/28
 */
public class TextColumnarBatchJniWriter {
    /**
     * Initializes a native Text writer.
     *
     * @param options native writer options
     * @param schema Substrait schema of the output data columns
     * @return native writer handle
     */
    public native long initializeWriter(JSONObject options, byte[] schema);

    /**
     * Writes a row range from native vectors.
     *
     * @param writer native writer handle
     * @param vectorNativeIds native vector handles
     * @param startPos inclusive start row index
     * @param endPos exclusive end row index
     */
    public native void write(long writer, long[] vectorNativeIds, long startPos, long endPos);

    /**
     * Closes a native Text writer.
     *
     * @param writer native writer handle
     */
    public native void close(long writer);
}
