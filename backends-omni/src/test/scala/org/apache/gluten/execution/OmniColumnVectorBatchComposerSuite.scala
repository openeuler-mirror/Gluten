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
package org.apache.gluten.execution

import org.apache.gluten.vectorized.{OmniColumnVector, OmniColumnVectorBatchComposer}

import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}

import org.scalatest.funsuite.AnyFunSuite

/** Requires the same Omni native libraries as the backend's other native tests. */
class OmniColumnVectorBatchComposerSuite extends AnyFunSuite {
  test("native composer deep-copies INT BIGINT and four-INT STRUCT including parent NULL") {
    val struct = StructType((0 until 4).map(i => StructField(s"field_$i", IntegerType, false)))
    val ints = new OnHeapColumnVector(2, IntegerType)
    val longs = new OnHeapColumnVector(2, LongType)
    val rows = new OnHeapColumnVector(2, struct)
    ints.putInt(0, -1)
    ints.putNull(1)
    longs.putLong(0, Long.MaxValue)
    longs.putLong(1, Long.MinValue)
    for (i <- 0 until 4) rows.getChild(i).putInt(0, i + 100)
    rows.putNull(1)
    val input = new ColumnarBatch(Array[ColumnVector](ints, longs, rows), 2)
    val output = try {
      OmniColumnVectorBatchComposer.compose(input, Array.empty[OmniColumnVector],
        Array(0, 1, 2), Array(-1, -1, -1))
    } finally input.close()
    try {
      assert(output.column(0).getInt(0) == -1)
      assert(output.column(0).isNullAt(1))
      assert(output.column(1).getLong(0) == Long.MaxValue)
      assert(output.column(1).getLong(1) == Long.MinValue)
      for (i <- 0 until 4) assert(output.column(2).getStruct(0).getInt(i) == i + 100)
      assert(output.column(2).isNullAt(1))
    } finally output.close()
  }
}
