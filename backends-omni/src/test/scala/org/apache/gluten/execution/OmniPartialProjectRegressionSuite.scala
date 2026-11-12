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

import org.apache.gluten.vectorized.OmniPassthroughCopy

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.execution.{LocalTableScanExec, ProjectExec}
import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector
import org.apache.spark.sql.types._

import org.scalatest.funsuite.AnyFunSuite

class OmniPartialProjectRegressionSuite extends AnyFunSuite {
  private val targetType = StructType((0 until 4).map(i =>
    StructField(s"field_$i", IntegerType, nullable = false)))
  private val cause = AttributeReference("Cause", IntegerType)()
  private val target = AttributeReference("NrTargetCellInfo", targetType)()
  private val extra = AttributeReference("unused", LongType)()
  private val function = ScalaUDF(
    (c: Int, t: Row) => if (t != null && (c == 0 || c == 1) &&
      (0 until 4).forall(t.getInt(_) >= 0) && t.getInt(2) <= 511) 1 else 0,
    IntegerType, Seq(cause, target), udfName = Some("getModifyMrCnt"))

  test("INT and BIGINT passthrough copy preserves values and NULLs") {
    for (dt <- Seq(IntegerType, LongType)) {
      val src = new OnHeapColumnVector(3, dt)
      val dst = new OnHeapColumnVector(3, dt)
      try {
        if (dt == IntegerType) { src.putInt(0, -7); src.putInt(2, Int.MaxValue) }
        else { src.putLong(0, Long.MinValue); src.putLong(2, Long.MaxValue) }
        src.putNull(1)
        OmniPassthroughCopy.copy(src, dst, 3)
        assert(dst.isNullAt(1))
        if (dt == IntegerType) assert(dst.getInt(0) == -7 && dst.getInt(2) == Int.MaxValue)
        else assert(dst.getLong(0) == Long.MinValue && dst.getLong(2) == Long.MaxValue)
      } finally { src.close(); dst.close() }
    }
  }

  test("four INT STRUCT passthrough is independent and reaches Scala UDF unchanged") {
    val src = new OnHeapColumnVector(3, targetType)
    val dst = new OnHeapColumnVector(3, targetType)
    try {
      for (i <- 0 until 4; row <- 0 until 3) src.getChild(i).putInt(row, i + row)
      src.putNull(1)
      OmniPassthroughCopy.copy(src, dst, 3)
      assert(dst.isNullAt(1))
      for (i <- 0 until 4) assert(dst.getStruct(0).getInt(i) == i)
      src.getChild(0).putInt(0, -1)
      assert(dst.getStruct(0).getInt(0) == 0)
      val bound = BindReferences.bindReference(function, AttributeSeq(Seq(cause, target)))
      assert(bound.eval(InternalRow(0, dst.getStruct(0))) == 1)
      assert(bound.eval(InternalRow(0, null)) == 0)
      assert(bound.eval(InternalRow(2, dst.getStruct(2))) == 0)
    } finally { src.close(); dst.close() }
  }

  test("nested STRUCT masks child values under NULL parents") {
    val dt = StructType(Seq(StructField("nested", targetType)))
    val src = new OnHeapColumnVector(2, dt)
    val dst = new OnHeapColumnVector(2, dt)
    try {
      src.putNull(0)
      for (i <- 0 until 4) src.getChild(0).getChild(i).putInt(1, i + 10)
      OmniPassthroughCopy.copy(src, dst, 2)
      assert(dst.isNullAt(0))
      assert(dst.getChild(0).isNullAt(0))
      assert(dst.getStruct(1).getStruct(0, 4).getInt(3) == 13)
    } finally { src.close(); dst.close() }
  }

  test("a NULL child field remains NULL under a non-NULL STRUCT") {
    val dt = StructType(targetType.fields.map(_.copy(nullable = true)))
    val src = new OnHeapColumnVector(1, dt)
    val dst = new OnHeapColumnVector(1, dt)
    try {
      for (i <- 0 until 4) src.getChild(i).putInt(0, i)
      src.getChild(2).putNull(0)
      OmniPassthroughCopy.copy(src, dst, 1)
      assert(!dst.isNullAt(0))
      assert(dst.getStruct(0).isNullAt(2))
      assert(dst.getStruct(0).getInt(3) == 3)
    } finally { src.close(); dst.close() }
  }

  test("STRUCT UDF inputs are permitted but all passthrough types are checked") {
    val child = LocalTableScanExec(Seq(cause, target, extra), Nil)
    val project = ProjectExec(Seq(Alias(function, "modified")(), target, extra), child)
    val split = OmniPartialProjectSplit.splitProjectList(project)
    assert(split.fallbackProjectList.size == 1)
    assert(OmniPartialProjectSplit.buildUdfInputMeta(child, split.fallbackProjectList, true)
      .unsupportedTypes.isEmpty)
    assert(OmniPartialProjectSplit.validatePassthrough(
      split.nativeProjectList.map(_.toAttribute), split.outputInputIndexes))
    val map = AttributeReference("unrelated_map", MapType(StringType, IntegerType))()
    assert(!OmniPartialProjectSplit.validatePassthrough(Seq(map), Seq(0)))
    assert(!OmniPartialProjectSplit.validatePassthrough(Seq(target), Seq(1)))
    assert(!OmniPassthroughCopy.supports(ArrayType(targetType)))
    assert(OmniPassthroughCopy.supports(ArrayType(IntegerType)))
  }

  test("unsupported complex inputs/returns stay on Spark, basic Scala UDF still evaluates") {
    val map = AttributeReference("map", MapType(StringType, IntegerType))()
    val mapUdf = ScalaUDF((x: Any) => 1, IntegerType, Seq(map), udfName = Some("mapUdf"))
    val child = LocalTableScanExec(Seq(map, extra), Nil)
    val fallback = Seq(Alias(mapUdf, "out")())
    assert(OmniPartialProjectSplit.buildUdfInputMeta(child, fallback, true).unsupportedTypes ==
      Seq(s"UDF input $map (map<string,int>) for Project output ${fallback.head.toAttribute}"))
    val basic = ScalaUDF((x: Int) => x + 1, IntegerType, Seq(Literal(2)),
      udfName = Some("extractGNodeBSigUTCTime_test"))
    assert(OmniPartialProjectSplit.containsUDF(basic))
    assert(basic.eval(InternalRow.empty) == 3)
    val arrayResult = Alias(ScalaUDF((x: Int) => Seq(x), ArrayType(IntegerType),
      Seq(cause), udfName = Some("arrayResult")), "array")()
    assert(OmniPartialProjectSplit.buildUdfInputMeta(
      LocalTableScanExec(Seq(cause), Nil), Seq(arrayResult), true).unsupportedTypes ==
      Seq(s"Project output ${arrayResult.toAttribute} (array<int>)"))
  }
}
