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

import org.apache.spark.sql.execution.vectorized.WritableColumnVector;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.BinaryType;
import org.apache.spark.sql.types.BooleanType;
import org.apache.spark.sql.types.ByteType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DateType;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.DoubleType;
import org.apache.spark.sql.types.FloatType;
import org.apache.spark.sql.types.IntegerType;
import org.apache.spark.sql.types.LongType;
import org.apache.spark.sql.types.NullType;
import org.apache.spark.sql.types.ShortType;
import org.apache.spark.sql.types.StringType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.types.TimestampType;
import org.apache.spark.sql.vectorized.ColumnVector;

/**
 * Shared plan-time capability check and scalar/STRUCT deep copy.
 *
 * @since 1.3.0
 */
public final class OmniPassthroughCopy {
    private OmniPassthroughCopy() {
    }

    /**
     * Checks whether the type is supported by scalar copy.
     *
     * @param type Spark column type
     * @return whether the scalar type is supported
     */
    public static boolean supportsScalar(DataType type) {
        return type instanceof BooleanType || type instanceof ByteType || type instanceof ShortType
                || type instanceof IntegerType || type instanceof LongType || type instanceof FloatType
                || type instanceof DoubleType || type instanceof StringType || type instanceof BinaryType
                || type instanceof DecimalType || type instanceof DateType || type instanceof TimestampType
                || type instanceof NullType;
    }

    private static boolean supportsStruct(DataType type) {
        if (type instanceof StructType) {
            for (StructField field : ((StructType) type).fields()) {
                if (!supportsStruct(field.dataType())) {
                    return false;
                }
            }
            return true;
        }
        return supportsScalar(type);
    }

    /**
     * Checks whether the passthrough path supports the column type.
     *
     * @param type Spark column type
     * @return whether the type is supported
     */
    public static boolean supports(DataType type) {
        if (type instanceof ArrayType) {
            return supportsScalar(((ArrayType) type).elementType());
        }
        return supportsStruct(type);
    }

    /**
     * Copies scalar or struct rows into a writable column.
     *
     * @param src source column
     * @param dst destination column
     * @param rows number of rows to copy
     */
    public static void copy(ColumnVector src, WritableColumnVector dst, int rows) {
        copy(src, dst, rows, new boolean[rows]);
    }

    private static void copy(
            ColumnVector src, WritableColumnVector dst, int rows, boolean[] parentNulls) {
        DataType type = src.dataType();
        if (!supportsStruct(type)) {
            throw new IllegalArgumentException("Unsupported scalar/STRUCT copy type: " + type);
        }
        if (type instanceof StructType) {
            boolean[] nulls = new boolean[rows];
            for (int row = 0; row < rows; row++) {
                nulls[row] = parentNulls[row] || src.isNullAt(row);
                if (nulls[row]) {
                    dst.putNull(row);
                }
            }
            StructField[] fields = ((StructType) type).fields();
            for (int field = 0; field < fields.length; field++) {
                copy(src.getChild(field), dst.getChild(field), rows, nulls);
            }
            return;
        }
        copyScalar(src, dst, 0, rows, parentNulls);
    }

    /** Copies a range of scalar values into an independent destination starting at row zero. */
    public static void copyScalar(ColumnVector src, WritableColumnVector dst, int start, int rows) {
        copyScalar(src, dst, start, rows, null);
    }

    private static void copyScalar(
            ColumnVector src, WritableColumnVector dst, int start, int rows, boolean[] parentNulls) {
        DataType type = src.dataType();
        for (int row = 0; row < rows; row++) {
            int inputRow = start + row;
            if ((parentNulls != null && parentNulls[row]) || src.isNullAt(inputRow) || type instanceof NullType) {
                dst.putNull(row);
            } else if (type instanceof BooleanType) {
                dst.putBoolean(row, src.getBoolean(inputRow));
            } else if (type instanceof ByteType) {
                dst.putByte(row, src.getByte(inputRow));
            } else if (type instanceof ShortType) {
                dst.putShort(row, src.getShort(inputRow));
            } else if (type instanceof IntegerType || type instanceof DateType) {
                dst.putInt(row, src.getInt(inputRow));
            } else if (type instanceof LongType || type instanceof TimestampType) {
                dst.putLong(row, src.getLong(inputRow));
            } else if (type instanceof FloatType) {
                dst.putFloat(row, src.getFloat(inputRow));
            } else if (type instanceof DoubleType) {
                dst.putDouble(row, src.getDouble(inputRow));
            } else if (type instanceof StringType || type instanceof BinaryType) {
                byte[] bytes = type instanceof StringType
                        ? src.getUTF8String(inputRow).getBytes() : src.getBinary(inputRow);
                dst.putByteArray(row, bytes);
            } else if (type instanceof DecimalType) {
                DecimalType decimal = (DecimalType) type;
                dst.putDecimal(row, src.getDecimal(inputRow, decimal.precision(), decimal.scale()),
                        decimal.precision());
            } else {
                throw new IllegalArgumentException("Unsupported scalar copy type: " + type);
            }
        }
    }
}
