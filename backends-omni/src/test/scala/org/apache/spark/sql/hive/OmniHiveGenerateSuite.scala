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
package org.apache.spark.sql.hive

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.extension.columnar.offload.OffloadOthers
import org.apache.gluten.extension.columnar.validator.{Validator, Validators}
import org.apache.gluten.execution.OmniColumnarPartialGenerateExec
import org.apache.gluten.extension.OmniOffloadGenerate
import org.apache.gluten.extension.columnar.FallbackTags

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.apache.spark.sql.execution.{GenerateExec, LocalTableScanExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, IntegerType}

import org.apache.hadoop.hive.ql.udf.generic.GenericUDTFPosExplode
import org.apache.hadoop.hive.serde2.objectinspector.{ConstantObjectInspector, ObjectInspector, StructObjectInspector}
import org.apache.hadoop.io.BooleanWritable
import org.scalatest.funsuite.AnyFunSuite

/** Exercise Hive's constant inspector with the two-argument shape used in Q29. */
class OmniPosExplodeWithFlag extends GenericUDTFPosExplode {
  override def initialize(args: Array[ObjectInspector]): StructObjectInspector = {
    require(args.length == 2)
    val flag = args(1).asInstanceOf[ConstantObjectInspector].getWritableConstantValue
    require(flag == new BooleanWritable(false))
    super.initialize(args.take(1))
  }
}

class OmniHiveGenerateSuite extends AnyFunSuite {
  test("select only Hive generators, preserve expression binding, hints and config") {
    val input = AttributeReference("items", ArrayType(IntegerType))()
    val pos = AttributeReference("pos", IntegerType)()
    val value = AttributeReference("item", IntegerType)()
    val hive = HiveGenericUDTF(
      "posexplode_udtf",
      HiveShim.HiveFunctionWrapper(classOf[OmniPosExplodeWithFlag].getName),
      Seq(SortArray(input, Literal(true)), Literal(false)))
    val plan = GenerateExec(hive, Nil, false, Seq(pos, value), LocalTableScanExec(Seq(input), Nil))
    val conf = new SQLConf
    SQLConf.withExistingConf(conf) {
      assert(OmniOffloadGenerate.offload(plan) eq plan)
      conf.setConfString(OmniOffloadGenerate.prefix + ".enabled", "true")
      val candidate = OmniOffloadGenerate.offload(plan).asInstanceOf[OmniColumnarPartialGenerateExec]
      val validator = Validators.newValidator(GlutenConfig.get, Seq(OmniOffloadGenerate, OffloadOthers()))
      assert(validator.validate(plan) == Validator.Passed)
      assert(!candidate.copy(requiredChildOutput = Seq(input)).doValidate().ok())
      assert(candidate.output == plan.output)
      val bound = BindReferences.bindReference(candidate.generator, candidate.child.output)
      val column = new OnHeapColumnVector(3, input.dataType)
      val batch = new ColumnarBatch(Array[ColumnVector](column), 1)
      try {
        column.putArray(0, 0, 3)
        column.getChild(0).putInts(0, 3, Array(5, 2, 4), 0)
        val results = bound.eval(batch.getRow(0))
        assert(results.toIterator.map(r => (r.getInt(0), r.getInt(1))).toList ==
          List((0, 2), (1, 4), (2, 5)))
        assert(bound.terminate().isEmpty)
      } finally {
        batch.close()
      }

      val builtin = plan.copy(generator = PosExplode(input))
      assert(OmniOffloadGenerate.offload(builtin) eq builtin)
      conf.setConfString("spark.gluten.sql.columnar.generate", "false")
      assert(OmniOffloadGenerate.offload(plan) eq plan)
      conf.setConfString("spark.gluten.sql.columnar.generate", "true")
      FallbackTags.add(plan, "forced fallback")
      assert(OmniOffloadGenerate.offload(plan) eq plan)
      assert(FallbackTags.get(plan).reason() == "forced fallback")
    }
  }
}
