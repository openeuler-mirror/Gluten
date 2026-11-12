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
import org.apache.gluten.exception.GlutenNotSupportException
import org.apache.gluten.execution.{
  FilterExecTransformer,
  OmniPartialProjectSplit,
  ProjectExecTransformer
}
import org.apache.gluten.expression.{ConverterUtils, UDFMappings}
import org.apache.gluten.substrait.SubstraitContext

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.execution.{LocalTableScanExec, ProjectExec}
import org.apache.spark.sql.expression.UDFResolver
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

import org.scalatest.funsuite.AnyFunSuite

class OmniScalaUdfBindingSuite extends AnyFunSuite {
  private val benchPackage = "com.huawei.mae.rdts.cbb.bench.hiveudf."
  private val timeName = "extractGNodeBSigUTCTime"
  private val tacName = "extractTacFromIMEISV"

  private def typeBytes(dataType: DataType): Array[Byte] =
    ConverterUtils.getTypeNode(dataType, nullable = true).toProtobuf.toByteArray

  private def register(
      name: String,
      result: DataType,
      args: Seq[DataType],
      allowConversion: Boolean = false): Unit = {
    val argStruct = StructType(args.zipWithIndex.map {
      case (arg, index) => StructField(s"arg$index", arg)
    })
    UDFResolver.registerUDF(
      name,
      typeBytes(result),
      typeBytes(argStruct),
      variableArity = false,
      allowTypeConversion = allowConversion)
  }

  test("MAE time UDF is emitted as a native scalar function in Project validation") {
    register(timeName, LongType, Seq(LongType, IntegerType, IntegerType))
    val time = AttributeReference("mrTime", LongType)()
    val zone = AttributeReference("timeZone", IntegerType)()
    val dst = AttributeReference("dst", IntegerType)()
    val input = Seq(time, zone, dst)
    val udf = ScalaUDF(
      (time: Long, zone: Int, dst: Int) => time + (zone + dst) * 60000L,
      LongType,
      input.map(KnownNotNull),
      udfName = Some("extractGNodeBSigUTCTime"))
    val output = Seq(Alias(udf, "time")())
    val plan = ProjectExecTransformer(output, LocalTableScanExec(input, Nil))
    val context = new SubstraitContext
    val rel = plan
      .getRelNode(context, output, input, context.nextOperatorId("Project"), null, validation = true)
      .toProtobuf
    val scalar = rel.getProject.getExpressions(0).getScalarFunction
    assert(context.registeredFunction.containsKey(
      ConverterUtils.makeFuncName(timeName, input.map(_.dataType))))
    assert(scalar.getOutputType.hasI64)
    assert(scalar.getArgumentsCount == 3)
    assert((0 until 3).forall(i => scalar.getArguments(i).getValue.hasSelection))
    assert(!OmniPartialProjectSplit.containsUDF(udf))
  }

  test("MAE TAC UDF is emitted in a Filter with the binary input and integer slice bounds") {
    register(tacName, IntegerType, Seq(BinaryType, IntegerType, IntegerType, IntegerType))
    val bytes = AttributeReference("maskedIMEISV", BinaryType)()
    val method = AttributeReference("imeisvType", IntegerType)()
    val input = Seq(bytes, method)
    val udf = ScalaUDF(
      (_: Array[Byte], _: Int, _: Int, _: Int) => -1,
      IntegerType,
      Seq(bytes, KnownNotNull(method), Literal(0), Literal(4)),
      udfName = Some("extractTacFromIMEISV"))
    val condition = EqualTo(udf, Literal(-1))
    val plan = FilterExecTransformer(condition, LocalTableScanExec(input, Nil))
    val context = new SubstraitContext
    val rel = plan
      .getRelNode(
        context,
        condition,
        input,
        context.nextOperatorId("Filter"),
        null,
        validation = true)
      .toProtobuf
    val tacSignature = ConverterUtils.makeFuncName(tacName, udf.children.map(_.dataType))
    val tacId = context.registeredFunction.get(tacSignature)
    val scalar = rel.getFilter.getCondition.getScalarFunction
      .getArguments(0).getValue.getScalarFunction
    assert(tacId != null && scalar.getFunctionReference == tacId.longValue())
    assert(scalar.getOutputType.hasI32 && scalar.getArgumentsCount == 4)
    assert(scalar.getArguments(0).getValue.hasSelection)
    assert(scalar.getArguments(1).getValue.hasSelection)
    assert(scalar.getArguments(2).getValue.getLiteral.getI32 == 0)
    assert(scalar.getArguments(3).getValue.getLiteral.getI32 == 4)

    val nullInput = udf.copy(children = Literal.create(null, BinaryType) +: udf.children.tail)
    val nullScalar = OmniScalaUDFTransformer
      .replaceWithExpressionTransformer(nullInput, input)
      .doTransform(context.registeredFunction)
      .toProtobuf
      .getScalarFunction
    assert(nullScalar.getArguments(0).getValue.getLiteral.hasNull)
  }

  test("configured Scala aliases ignore case and bind the exact native class name") {
    val target = "org.example.CaseSensitiveNativeUdf"
    register(target, IntegerType, Seq(IntegerType))
    UDFMappings.loadFromSparkConf(
      new SparkConf(false).set(GlutenConfig.GLUTEN_SUPPORTED_SCALA_UDFS, s"MaeCustomTest:$target"))
    try {
      val udf = ScalaUDF(
        (i: Int) => i,
        IntegerType,
        Seq(Literal(1)),
        udfName = Some("mAeCuStOmTeSt"))
      assert(OmniScalaUdfUtil.registeredNativeName(udf).contains(target))
      assert(OmniScalaUdfUtil.hasNativeBinding(udf))
      val mismatches = Seq(
        udf.copy(function = () => 1, children = Nil),
        udf.copy(function = (i: Long) => i.toInt, children = Seq(Literal(1L))),
        udf.copy(function = (i: Int) => i.toLong, dataType = LongType))
      mismatches.foreach {
        invalid =>
          assert(OmniPartialProjectSplit.containsUDF(invalid))
          val error = intercept[GlutenNotSupportException] {
            OmniScalaUDFTransformer.replaceWithExpressionTransformer(invalid, Nil)
          }
          assert(error.getMessage.contains(s"does not match a registered signature for $target"))
      }
    } finally {
      UDFMappings.scalaUDFMap.remove("maecustomtest")
    }
  }

  test("MAE IMEISV and change counts use the short name exported by the plugin") {
    val binary = AttributeReference("maskedIMEISV", BinaryType)()
    val cause = AttributeReference("Cause", IntegerType)()
    val result = AttributeReference("SgNBChangeRslt", IntegerType)()
    val inputs = Seq(binary, cause, result)
    val udfs = Seq(
      ScalaUDF((_: Array[Byte]) => 0, IntegerType, Seq(binary), udfName = Some("calcImeisvType")),
      ScalaUDF((_: Int) => 0, IntegerType, Seq(cause), udfName = Some("getChangeMrCnt")),
      ScalaUDF((_: Int, _: Int) => 0, IntegerType, Seq(cause, result),
        udfName = Some("getChangeAbnormalMrCnt")))
    val targets = Seq("UDFCalcImeisvType", "UDFGetChangeMrCnt", "UDFGetChangeAbnormalMrCnt")
    val context = new SubstraitContext
    udfs.zip(targets).foreach {
      case (udf, className) =>
        val types = udf.children.map(_.dataType)
        register(benchPackage + className, IntegerType, types)
        assert(!OmniScalaUdfUtil.hasNativeBinding(udf))
        val name = udf.name
        register(name, IntegerType, types)
        val scalar = OmniScalaUDFTransformer
          .replaceWithExpressionTransformer(udf, inputs)
          .doTransform(context.registeredFunction)
          .toProtobuf
          .getScalarFunction
        val functionId = context.registeredFunction.get(ConverterUtils.makeFuncName(name, types))
        assert(functionId != null && scalar.getFunctionReference == functionId.longValue())
        assert(scalar.getArgumentsCount == types.size && scalar.getOutputType.hasI32)
        assert(!OmniPartialProjectSplit.containsUDF(udf))
    }

    val imeisv = Alias(udfs.head, "imeisvType")()
    val tmsi = ScalaUDF((_: Array[Byte]) => 0L, LongType, Seq(binary),
      udfName = Some("calcSAFifthGTmsi"))
    val project = ProjectExec(
      Seq(imeisv, Alias(tmsi, "saTempId")(), Alias(Add(Cast(udfs.head, LongType), tmsi), "mixed")()),
      LocalTableScanExec(inputs, Nil))
    val split = OmniPartialProjectSplit.splitProjectList(project)
    assert(split.outputFallbackIndexes == Seq(-1, 0, 1))
    assert(split.nativeProjectList(split.outputInputIndexes.head) == imeisv)
  }

  test("the two-argument STRUCT does not bind to the five-argument native signature") {
    val nativeName = benchPackage + "UDFGetModifyMrCnt"
    register(
      nativeName,
      IntegerType,
      Seq(IntegerType, LongType, IntegerType, IntegerType, IntegerType))
    val fields = Seq("TargetgNodeBID", "TargetCellID", "TargetPCI", "TargetDLCarrierFreq")
    val target = StructType(fields.map(StructField(_, IntegerType)))
    val udf = ScalaUDF(
      (_: Int, _: Row) => 0,
      IntegerType,
      Seq(Literal(0), Literal.create(null, target)),
      udfName = Some(nativeName))
    assert(OmniPartialProjectSplit.containsUDF(udf))
    assert(OmniScalaUdfUtil.bindNativeUdf(udf, nativeName).isEmpty)
  }

  test("native resolver rejects wrong arity and type without conversion and keeps opt-in casts") {
    SQLConf.withExistingConf(new SQLConf) {
      val name = "org.example.OmniStrictUdfTest"
      register(name, LongType, Seq(LongType))
      val value = Literal(1L)
      assert(UDFResolver.getUdfExpression(name, name)(Seq(value)).children == Seq(value))
      intercept[GlutenNotSupportException] {
        UDFResolver.getUdfExpression(name, name)(Nil)
      }
      intercept[GlutenNotSupportException] {
        UDFResolver.getUdfExpression(name, name)(Seq(Literal(1)))
      }

      val castable = "org.example.OmniCastUdfTest"
      register(castable, LongType, Seq(LongType), allowConversion = true)
      val bound = UDFResolver.getUdfExpression(castable, castable)(Seq(Literal(1)))
      assert(bound.children.head.isInstanceOf[Cast])
      val udf = ScalaUDF((i: Int) => i.toLong, LongType, Seq(Literal(1)), udfName = Some(castable))
      assert(!OmniScalaUdfUtil.hasNativeBinding(udf))
    }
  }
}
