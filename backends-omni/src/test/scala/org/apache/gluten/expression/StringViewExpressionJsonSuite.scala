/*
 * Copyright (C) 2026-2026. Huawei Technologies Co., Ltd. All rights reserved.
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

package org.apache.gluten.expression

import org.apache.gluten.config.GlutenConfig

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{
  Add,
  Attribute,
  AttributeReference,
  CaseWhen,
  Coalesce,
  Concat,
  If,
  Lower,
  StringTrim,
  OmniVarcharToStringViewCast,
  EqualTo,
  Expression,
  ExtractANSIIntervalDays,
  In,
  InSet,
  Literal,
  StringViewLiteral,
  StringViewToOmniVarcharCast,
  Subtract,
  UnaryMinus,
  UnsafeProjection,
  Upper
}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{
  DataType,
  DateType,
  DayTimeIntervalType,
  IntegerType,
  Metadata,
  StringType
}
import org.apache.spark.unsafe.types.{CalendarInterval, UTF8String}

import com.google.gson.{JsonObject, JsonParser}
import nova.hetu.omniruntime.`type`.DataType.DataTypeId

/**
 * OmniExpressionAdaptor JSON for StringView inputs: which expressions keep type 26 (substr, upper,
 * In/InSet, Coalesce, CaseWhen over a physical StringView column or an SV-out expression fed from one)
 * and which stay VARCHAR, plus the DATE +/- day-interval rewrite to the native date_add/date_sub.
 */
class StringViewExpressionJsonSuite extends SparkFunSuite {

  private val stringView = DataTypeId.OMNI_STRING_VIEW.toValue
  private val varchar = DataTypeId.OMNI_VARCHAR.toValue

  private def svAttr(name: String): AttributeReference =
    AttributeReference(
      name,
      StringType,
      nullable = true,
      metadata = StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty))()

  private def toJson(expr: Expression, attrs: Attribute*): JsonObject =
    toJsonAs(expr, expr.dataType, attrs: _*)

  private def toJsonAs(expr: Expression, returnType: DataType, attrs: Attribute*): JsonObject = {
    val index = attrs.zipWithIndex.map { case (a, i) => a.exprId -> i }.toMap
    new JsonParser()
      .parse(OmniExpressionAdaptor.rewriteToOmniJsonExpressionLiteral(expr, index, returnType))
      .getAsJsonObject
  }

  private def argument(json: JsonObject, i: Int): JsonObject =
    json.getAsJsonArray("arguments").get(i).getAsJsonObject

  private def withStringView[T](extra: (String, String)*)(f: => T): T = {
    val conf = new SQLConf
    conf.setConfString(GlutenConfig.ENABLE_OMNI_STRING_VIEW.key, "true")
    extra.foreach { case (k, v) => conf.setConfString(k, v) }
    SQLConf.withExistingConf(conf)(f)
  }

  test("DATE plus or minus a whole-day interval becomes native date_add / date_sub") {
    withStringView() {
      val d = AttributeReference("d", DateType)()
      val fiveDays = Literal(new CalendarInterval(0, 5, 0L))
      val threeDaysMicros = 3L * 24 * 3600 * 1000000L
      val dayInterval = DayTimeIntervalType(DayTimeIntervalType.DAY, DayTimeIntervalType.DAY)

      val add = toJson(Add(d, fiveDays), d)
      assert(add.get("function_name").getAsString == "date_add")
      assert(argument(add, 1).get("value").getAsInt == 5)

      // Interval on the left: the rewrite also tries the swapped operands. Add takes its type from
      // the left operand, so the DATE result type is passed explicitly, as the planner does.
      val addSwapped = toJsonAs(Add(fiveDays, d), DateType, d)
      assert(addSwapped.get("function_name").getAsString == "date_add")

      val subNegated = toJson(Subtract(d, UnaryMinus(fiveDays)), d)
      assert(subNegated.get("function_name").getAsString == "date_sub")
      assert(argument(subNegated, 1).get("value").getAsInt == -5)

      val subDayTime = toJson(Subtract(d, Literal(threeDaysMicros, dayInterval)), d)
      assert(subDayTime.get("function_name").getAsString == "date_sub")
      assert(argument(subDayTime, 1).get("value").getAsInt == 3)

      val addExtracted =
        toJson(Add(d, ExtractANSIIntervalDays(Literal(threeDaysMicros, dayInterval))), d)
      assert(addExtracted.get("function_name").getAsString == "date_add")
      assert(argument(addExtracted, 1).get("value").getAsInt == 3)
    }
  }

  test("In and InSet over an SV-out expression emit type-26 constants") {
    withStringView() {
      val sv = svAttr("s")
      val vc = AttributeReference("v", StringType)()
      val n = AttributeReference("n", IntegerType)()

      val inUpper = toJson(In(Upper(sv), Seq(Literal("CA"), Literal("NY"))), sv)
      assert(argument(inUpper, 0).get("returnType").getAsInt == stringView)
      assert(argument(inUpper, 1).get("dataType").getAsInt == stringView)

      // A non-literal list member keeps the dynamic In on VARCHAR.
      val dynamic = toJson(In(sv, Seq(Literal("CA"), vc)), sv, vc)
      assert(argument(dynamic, 1).get("dataType").getAsInt == varchar)

      val names = Set[Any](UTF8String.fromString("CA"), UTF8String.fromString("a-non-inline-state-name"))
      val inSet = toJson(InSet(sv, names), sv)
      assert(inSet.get("exprType").getAsString == "IN")
      (1 to 2).foreach(i => assert(argument(inSet, i).get("dataType").getAsInt == stringView))

      val inSetUpper = toJson(InSet(Upper(sv), names), sv)
      assert(argument(inSetUpper, 1).get("dataType").getAsInt == stringView)

      val inSetVarchar = toJson(InSet(vc, names), vc)
      assert(argument(inSetVarchar, 1).get("dataType").getAsInt == varchar)

      val inSetInt = toJson(InSet(n, Set[Any](1, 2)), n)
      assert(argument(inSetInt, 0).get("dataType").getAsInt == DataTypeId.OMNI_INT.toValue)
    }
  }

  test("Coalesce and CaseWhen promote mixed values to native StringView") {
    withStringView() {
      val sv = svAttr("s")
      val vc = AttributeReference("v", StringType)()

      val coalesceSv = toJson(Coalesce(Seq(Upper(sv), sv, Literal("fallback-long-value"))), sv)
      assert(coalesceSv.get("returnType").getAsInt == stringView)
      val coalesceMixed = toJson(Coalesce(Seq(sv, vc)), sv, vc)
      assert(coalesceMixed.get("returnType").getAsInt == stringView)
      assert(coalesceMixed.getAsJsonObject("value2").get("function_name").getAsString == "CAST")

      val caseSv = CaseWhen(
        Seq(
          (EqualTo(sv, Literal("a")), StringViewLiteral(Literal("weekday-name-long"))),
          (EqualTo(sv, Literal("b")), Upper(sv))),
        Some(sv))
      assert(toJson(caseSv, sv).get("returnType").getAsInt == stringView)

      val caseMixed = CaseWhen(Seq((EqualTo(sv, Literal("a")), vc)), Some(StringViewLiteral(Literal("x"))))
      assert(toJson(caseMixed, sv, vc).get("returnType").getAsInt == stringView)
    }
  }

  test("the StringView cast and literal markers evaluate and generate code like their child") {
    val cast = StringViewToOmniVarcharCast(Literal("abc"))
    val literal = StringViewLiteral(Literal("lit"))
    assert(cast.eval(InternalRow.empty) == UTF8String.fromString("abc"))
    assert(literal.eval(InternalRow.empty) == UTF8String.fromString("lit"))
    val row = UnsafeProjection.create(Seq[Expression](cast, literal)).apply(InternalRow.empty)
    assert(row.getUTF8String(0).toString == "abc")
    assert(row.getUTF8String(1).toString == "lit")
  }
  test("If uses value layouts independently of its predicate") {
    withStringView() {
      val sv = svAttr("s")
      val condition = EqualTo(sv, StringViewLiteral(Literal("yes")))
      val native = toJson(If(condition, Upper(sv), Literal(null, StringType)), sv)
      assert(native.get("returnType").getAsInt == stringView)
      assert(native.getAsJsonObject("if_false").get("dataType").getAsInt == stringView)
      val plain = AttributeReference("v", StringType)()
      val varcharResult = toJson(If(condition, plain, plain), sv, plain)
      assert(varcharResult.get("returnType").getAsInt == varchar)
    }
  }

  test("nested Lower Trim and InSet share physical result inference") {
    withStringView() {
      val sv = svAttr("s")
      val value = Lower(StringTrim(sv))
      val json = toJson(value, sv)
      assert(json.get("returnType").getAsInt == stringView)
      assert(argument(json, 0).get("returnType").getAsInt == stringView)
      val in = toJson(InSet(value, Set[Any](UTF8String.fromString("x"), null)), sv)
      assert(argument(in, 0).get("returnType").getAsInt == stringView)
      (1 until in.getAsJsonArray("arguments").size()).foreach { i =>
        assert(argument(in, i).get("dataType").getAsInt == stringView)
      }
    }
  }

  test("nary Concat folds native binary producers and explicit promotion is type 26") {
    withStringView() {
      val sv = svAttr("s")
      val json = toJson(Concat(Seq(Literal("a"), Literal("b"), sv, Literal("c"))), sv)
      assert(json.get("returnType").getAsInt == stringView)
      assert(json.getAsJsonArray("arguments").size() == 2)
      assert(argument(json, 0).get("returnType").getAsInt == stringView)
      assert(argument(argument(json, 0), 0).get("returnType").getAsInt == varchar)
      val vc = AttributeReference("v", StringType)()
      val promoted = toJson(OmniVarcharToStringViewCast(vc), vc)
      assert(promoted.get("returnType").getAsInt == stringView)
      assert(argument(promoted, 0).get("dataType").getAsInt == varchar)
    }
  }

}
