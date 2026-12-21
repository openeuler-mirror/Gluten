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

import org.apache.gluten.columnarbatch.OmniBatch
import org.apache.gluten.extension.{OmniOffloadGenerate, OmniPartialGenerateRule}
import org.apache.gluten.extension.columnar.FallbackTags
import org.apache.gluten.extension.columnar.transition.Convention

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Generator, LeafExpression, UnsafeProjection}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.execution.{GenerateExec, LeafExecNode, LocalTableScanExec, ProjectExec}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector
import org.apache.spark.sql.types.{IntegerType, StructType}
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}

import org.scalatest.funsuite.AnyFunSuite

class OmniPartialGenerateSuite extends AnyFunSuite {
  private case class CountingGenerator() extends LeafExpression with Generator with CodegenFallback {
    var evaluated = 0
    var terminated = 0
    override def elementSchema: StructType = new StructType().add("value", IntegerType)
    override def eval(row: InternalRow): Seq[InternalRow] = {
      evaluated += 1
      (0 until row.getInt(0)).map(i => InternalRow(i))
    }
    override def terminate(): Seq[InternalRow] = {
      terminated += 1
      Seq(InternalRow(-1))
    }
  }

  private case class OmniLeaf(output: Seq[Attribute]) extends GlutenPlan with LeafExecNode {
    override def batchType(): Convention.BatchType = OmniBatch
    override def rowType0(): Convention.RowType = Convention.RowType.None
    override protected def doExecute(): RDD[InternalRow] = throw new UnsupportedOperationException()
  }

  test("require an Omni input and consumer and respect fallback during replanning") {
    val conf = new SQLConf
    conf.setConfString(OmniOffloadGenerate.prefix + ".enabled", "true")
    SQLConf.withExistingConf(conf) {
      val attr = AttributeReference("n", IntegerType)()
      val result = AttributeReference("result", IntegerType)()
      val plan = OmniColumnarPartialGenerateExec(
        CountingGenerator(), Nil, false, Seq(result), OmniLeaf(Seq(attr)))
      val check = OmniPartialGenerateRule(outputsColumnar = true)
      assert(check(check(plan)) == plan)
      assert(OmniPartialGenerateRule(outputsColumnar = false)(plan).isInstanceOf[GenerateExec])
      assert(check(plan.copy(child = LocalTableScanExec(Seq(attr), Nil))).isInstanceOf[GenerateExec])
      assert(check(ProjectExec(Seq(result), plan)).children.head.isInstanceOf[GenerateExec])
      FallbackTags.add(plan, "forced")
      val restored = check(plan)
      assert(restored.isInstanceOf[GenerateExec] && FallbackTags.get(restored).reason().contains("forced"))
    }
  }

  private def batch(values: Int*): ColumnarBatch = {
    val col = new OnHeapColumnVector(math.max(1, values.size), IntegerType)
    values.indices.foreach(i => col.putInt(i, values(i)))
    new ColumnarBatch(Array[ColumnVector](col), values.size)
  }

  test("outer, repeated hasNext, retained column, tail empty batches and final output") {
    val g = CountingGenerator()
    val projection = UnsafeProjection.create(new StructType().add("left", IntegerType))
    val count = new SQLMetric("sum")
    val rows = new OmniGenerateRows(
      Iterator(batch(), batch(0, 3), batch(), batch(1), batch()), g, Some(projection), true, 1, count)
    assert(rows.hasNext && rows.hasNext)
    val actual = rows.map(r => (r.getInt(0), if (r.isNullAt(1)) None else Some(r.getInt(1)))).toList
    assert(actual == List((0, None), (3, Some(0)), (3, Some(1)), (3, Some(2)), (1, Some(0)), (1, Some(-1))))
    assert(!rows.hasNext && count.value == 3 && g.evaluated == 3 && g.terminated == 1)
    rows.close()
  }

  test("terminate once even for an empty partition or a generator that emits no rows") {
    Seq(Iterator.empty, Iterator(batch(), batch(0, 0))).foreach { input =>
      val g = CountingGenerator()
      val rows = new OmniGenerateRows(input, g, None, false, 1, new SQLMetric("sum"))
      assert(rows.map(_.getInt(0)).toList == List(-1))
      assert(!rows.hasNext && g.terminated == 1)
      intercept[NoSuchElementException](rows.next())
      rows.close()
    }
  }

  test("resume within a single input row and release on early termination") {
    val g = CountingGenerator()
    val rows = new OmniGenerateRows(
      Iterator(batch(4100, 1)), g, None, false, 1, new SQLMetric("sum"))
    assert(rows.take(4096).map(_.getInt(0)).toList == (0 until 4096).toList)
    assert(rows.next().getInt(0) == 4096)
    rows.close()
    rows.close()
    assert(!rows.hasNext && g.evaluated == 1 && g.terminated == 0)
  }
}
