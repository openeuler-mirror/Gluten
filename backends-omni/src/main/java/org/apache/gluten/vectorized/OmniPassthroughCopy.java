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

import org.apache.spark.sql.execution.vectorized.WritableColumnVector;
import org.apache.spark.sql.types.*;
import org.apache.spark.sql.vectorized.ColumnVector;

/** Shared plan-time capability check and scalar/STRUCT deep copy. */
public final class OmniPassthroughCopy {
  private OmniPassthroughCopy() {}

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
        if (!supportsStruct(field.dataType())) return false;
      }
      return true;
    }
    return supportsScalar(type);
  }

  public static boolean supports(DataType type) {
    if (type instanceof ArrayType) {
      return supportsScalar(((ArrayType) type).elementType());
    }
    return supportsStruct(type);
  }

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
        if (nulls[row]) dst.putNull(row);
      }
      StructField[] fields = ((StructType) type).fields();
      for (int field = 0; field < fields.length; field++) {
        copy(src.getChild(field), dst.getChild(field), rows, nulls);
      }
      return;
    }
    for (int row = 0; row < rows; row++) {
      if (parentNulls[row] || src.isNullAt(row) || type instanceof NullType) {
        dst.putNull(row);
      } else if (type instanceof BooleanType) {
        dst.putBoolean(row, src.getBoolean(row));
      } else if (type instanceof ByteType) {
        dst.putByte(row, src.getByte(row));
      } else if (type instanceof ShortType) {
        dst.putShort(row, src.getShort(row));
      } else if (type instanceof IntegerType || type instanceof DateType) {
        dst.putInt(row, src.getInt(row));
      } else if (type instanceof LongType || type instanceof TimestampType) {
        dst.putLong(row, src.getLong(row));
      } else if (type instanceof FloatType) {
        dst.putFloat(row, src.getFloat(row));
      } else if (type instanceof DoubleType) {
        dst.putDouble(row, src.getDouble(row));
      } else if (type instanceof StringType || type instanceof BinaryType) {
        byte[] bytes = type instanceof StringType
            ? src.getUTF8String(row).getBytes() : src.getBinary(row);
        dst.putByteArray(row, bytes);
      } else if (type instanceof DecimalType) {
        DecimalType decimal = (DecimalType) type;
        dst.putDecimal(row, src.getDecimal(row, decimal.precision(), decimal.scale()), decimal.precision());
      }
    }
  }
}
