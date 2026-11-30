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

package org.apache.gluten.vectorized;

import nova.hetu.omniruntime.vector.BooleanVec;
import nova.hetu.omniruntime.vector.ByteVec;
import nova.hetu.omniruntime.vector.ComplexVec;
import nova.hetu.omniruntime.vector.Decimal128Vec;
import nova.hetu.omniruntime.vector.DoubleVec;
import nova.hetu.omniruntime.vector.FloatVec;
import nova.hetu.omniruntime.vector.IntVec;
import nova.hetu.omniruntime.vector.LongVec;
import nova.hetu.omniruntime.vector.ShortVec;
import nova.hetu.omniruntime.vector.VarcharVec;
import nova.hetu.omniruntime.vector.Vec;

/**
 * Serializes one Omni vector in native code. Statistics are filled by the same pass.
 * stats[0] is 1 when a numeric bound is present, stats[1] is the null count,
 * stats[2] is the row count, stats[3] and stats[4] are the min and max bit patterns.
 *
 * @since 2026-11-28
 */
public final class NativeColumnCache {
    private NativeColumnCache() {}

    /**
     * Serializes one native vector and fills column statistics.
     *
     * @param nativeVector address of the Omni vector
     * @param stats five-element buffer for bound flag, null count, row count, min bits and max bits
     * @return compressed column bytes
     */
    public static native byte[] serialize(long nativeVector, long[] stats);

    /**
     * Deserializes one native column into a new Omni vector.
     *
     * @param bytes compressed column bytes
     * @return address of the created vector
     */
    public static native long deserialize(byte[] bytes);

    /**
     * Returns the Omni type id of a native vector.
     *
     * @param nativeVector address of the Omni vector
     * @return Omni type id
     */
    public static native int typeId(long nativeVector);

    /**
     * Deserializes column bytes and wraps the native vector as a Java {@link Vec}.
     *
     * @param bytes compressed column bytes
     * @return Java vector owning the native address
     */
    public static Vec wrap(byte[] bytes) {
        long address = deserialize(bytes);
        switch (typeId(address)) {
            case 1:
            case 8:
                return new IntVec(address);
            case 2:
            case 6:
            case 9:
            case 12:
                return new LongVec(address);
            case 3:
                return new DoubleVec(address);
            case 4:
                return new BooleanVec(address);
            case 5:
                return new ShortVec(address);
            case 7:
                return new Decimal128Vec(address);
            case 15:
            case 16:
                return new VarcharVec(address);
            case 18:
                return new ByteVec(address);
            case 19:
                return new FloatVec(address);
            case 30:
            case 31:
            case 32:
                return ComplexVec.createVec(address, ComplexVec.getComplexDataType(address));
            default:
                throw new IllegalStateException("unsupported native cache type " + typeId(address));
        }
    }
}
