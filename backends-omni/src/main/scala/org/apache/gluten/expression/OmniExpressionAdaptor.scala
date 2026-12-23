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
package org.apache.gluten.expression

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.utils.Constant._
import org.apache.gluten.expression.aggregate.{OmniCollectList, OmniCollectSet}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, _}
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide, NormalizeNaNAndZero}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.util.CharVarcharUtils.getRawTypeString
import org.apache.spark.sql.execution
import org.apache.spark.sql.types.{DataType, _}
import org.apache.spark.unsafe.types.CalendarInterval
import com.google.gson.{JsonArray, JsonElement, JsonObject, JsonParser}
import org.apache.gluten.sql.shims.SparkShimLoader
import nova.hetu.omniruntime.`type`._
import nova.hetu.omniruntime.constants.BuildSide._
import nova.hetu.omniruntime.constants.FunctionType
import nova.hetu.omniruntime.constants.FunctionType._
import nova.hetu.omniruntime.constants.JoinType._
import nova.hetu.omniruntime.operator.OmniExprVerify
import org.apache.gluten.expression.aggregate.OmniHLLAdapter

import scala.collection.mutable.ArrayBuffer

object OmniExpressionAdaptor extends Logging {

  def getRealExprId(expr: Expression): ExprId = {
    expr match {
      case alias: Alias => getRealExprId(alias.child)
      case subString: Substring => getRealExprId(subString.str)
      case attr: Attribute => attr.exprId
      case _ =>
        throw new UnsupportedOperationException(s"Unsupported expression: $expr")
    }
  }

  def getExprIdMap(inputAttrs: Seq[Attribute]): Map[ExprId, Int] = {
    inputAttrs.iterator.zipWithIndex.map { case (attr, idx) => attr.exprId -> idx }.toMap
  }

  def checkOmniJsonWhiteList(filterExpr: String, projections: Array[AnyRef]): Unit = {
    if (!IS_CHECK_OMNI_EXP) {
      return
    }
    // inputTypes will not be checked if parseFormat is json( == 1),
    // only if its parseFormat is String (== 0)
    val returnCode: Long = new OmniExprVerify().exprVerifyNative(
      DataTypeSerializer.serialize(new Array[nova.hetu.omniruntime.`type`.DataType](0)),
      0,
      filterExpr,
      projections,
      projections.length,
      1)
    if (returnCode == 0) {
      throw new UnsupportedOperationException(
        "Unsupported OmniJson " +
          s"Expression \nfilter:$filterExpr  \nproejcts:${projections.mkString("=")}")
    }
  }

  private val timeFormatSet: Set[String] = Set(
    "yyyy", "MM", "dd", "HH", "mm", "ss",
    "HH:mm", "HH:mm:ss", "HHmm", "HHmmss",
    "yyyy-MM", "yyyy-MM-dd", "yyyy-MM-dd HH", "yyyy-MM-dd HH:mm", "yyyy-MM-dd HH:mm:ss",
    "yyyyMM", "yyyyMMdd", "yyyyMMddHH", "yyyyMMddHHmm", "yyyyMMddHHmmss"
  )
  private val timeZoneSet: Set[String] = Set("GMT+08:00", "Asia/Beijing", "Asia/Shanghai")

  private def unsupportedUnixTimeFunction(timeFormat: String, timeZone: String): Unit = {
    if (!GlutenConfig.get.enableOmniUnixTimeFunc) {
      throw new UnsupportedOperationException(s"Not Enabled Omni UnixTime Function")
    }
    if (!timeZoneSet.contains(timeZone)) {
      throw new UnsupportedOperationException(s"Unsupported Time Zone: $timeZone")
    }
    if (!timeFormatSet.contains(timeFormat)) {
      throw new UnsupportedOperationException(s"Unsupported Time Format: $timeFormat")
    }
  }

  private def unsupportedFromUnixTimeFunction(timeZone: String): Unit = {
    if (!GlutenConfig.get.enableOmniUnixTimeFunc) {
      throw new UnsupportedOperationException(s"Not Enabled Omni UnixTime Function")
    }
    if (!timeZoneSet.contains(timeZone)) {
      throw new UnsupportedOperationException(s"Unsupported Time Zone: $timeZone")
    }
  }

  def toOmniTimeFormat(format: String): String = {
    format
      .replace("yyyy", "%Y")
      .replace("MM", "%m")
      .replace("dd", "%d")
      .replace("HH", "%H")
      .replace("mm", "%M")
      .replace("ss", "%S")
  }

  def rewriteToOmniJsonExpressionLiteral(
      expr: Expression,
      exprsIndexMap: Map[ExprId, Int]): String = {
    rewriteToOmniJsonExpressionLiteral(expr, exprsIndexMap, expr.dataType)
  }

  def rewriteToOmniJsonExpressionLiteral(
      expr: Expression,
      exprsIndexMap: Map[ExprId, Int],
      returnDatatype: DataType): String = {
    rewriteToOmniJsonExpressionLiteralJsonObject(expr, exprsIndexMap, returnDatatype).toString
  }

  private def rewriteToOmniJsonExpressionLiteralJsonObject(
      expr: Expression,
      exprsIndexMap: Map[ExprId, Int]): JsonObject = {
    rewriteToOmniJsonExpressionLiteralJsonObject(expr, exprsIndexMap, expr.dataType, Metadata.empty)
  }

  private def GenGetStructField(expr: Expression, exprsIndexMap: Map[ExprId, Int])
  : JsonObject = {
    expr match {
      case getStructField: GetStructField =>
        val json = GenGetStructField(getStructField.child, exprsIndexMap)
        new JsonObject().put("exprType", "FIELD_REFERENCE")
            .put("dataType", sparkTypeToOmniExpType(getStructField.dataType).toInt)
            .put("ordinal", getStructField.ordinal)
            .put("input", json)
      case attr: Attribute =>
        new JsonObject().put("exprType", "FIELD_REFERENCE")
            .put("dataType", sparkTypeToOmniExpType(attr.dataType).toInt)
            .put("colVal", exprsIndexMap(attr.exprId))
    }
  }

  private def rewriteToOmniJsonExpressionLiteralJsonObject(
      expr: Expression,
      exprsIndexMap: Map[ExprId, Int],
      returnDatatype: DataType,
      metadata: Metadata = Metadata.empty): JsonObject = {
    expr match {
      case subquery: execution.ScalarSubquery =>
        var result: Any = null
        try {
          result = subquery.eval(InternalRow.empty)
        } catch {
          case e: IllegalArgumentException => logDebug(e.getMessage)
        }
        if (result == null) {
          new JsonObject()
            .put("exprType", "LITERAL")
            .addOmniExpJsonType("dataType", subquery.dataType)
            .put("isNull", true)
            .put("value", result)
        } else {
          val literal = Literal(result, subquery.dataType)
          toOmniJsonLiteral(literal)
        }
      case unscaledValue: UnscaledValue =>
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", unscaledValue.dataType)
          .put("function_name", "UnscaledValue")
          .put(
            "arguments",
            new JsonArray().put(
              rewriteToOmniJsonExpressionLiteralJsonObject(unscaledValue.child, exprsIndexMap)))
      case checkOverflow: CheckOverflow =>
        rewriteToOmniJsonExpressionLiteralJsonObject(
          checkOverflow.child,
          exprsIndexMap,
          returnDatatype)

      case makeDecimal: MakeDecimal =>
        makeDecimal.child.dataType match {
          case decimalChild: DecimalType =>
            new JsonObject()
              .put("exprType", "FUNCTION")
              .addOmniExpJsonType("returnType", makeDecimal.dataType)
              .put("function_name", "MakeDecimal")
              .put(
                "arguments",
                new JsonArray().put(
                  rewriteToOmniJsonExpressionLiteralJsonObject(makeDecimal.child, exprsIndexMap)))
          case longChild: LongType =>
            new JsonObject()
              .put("exprType", "FUNCTION")
              .put("function_name", "MakeDecimal")
              .addOmniExpJsonType("returnType", makeDecimal.dataType)
              .put(
                "arguments",
                new JsonArray().put(
                  rewriteToOmniJsonExpressionLiteralJsonObject(makeDecimal.child, exprsIndexMap)))
          case _ =>
            throw new UnsupportedOperationException(
              s"Unsupported datatype for MakeDecimal: ${makeDecimal.child.dataType}")
        }

      case sub: Subtract =>
        tryRewriteDateIntervalArithmetic(sub.left, sub.right, subtract = true, returnDatatype, exprsIndexMap)
          .getOrElse {
            new JsonObject().put("exprType", "BINARY")
              .addOmniExpJsonType("returnType", returnDatatype)
              .put("operator", "SUBTRACT")
              .put("left", rewriteToOmniJsonExpressionLiteralJsonObject(sub.left, exprsIndexMap))
              .put("right", rewriteToOmniJsonExpressionLiteralJsonObject(sub.right, exprsIndexMap))
          }

      case add: Add =>
        tryRewriteDateIntervalArithmetic(add.left, add.right, subtract = false, returnDatatype, exprsIndexMap)
          .orElse(tryRewriteDateIntervalArithmetic(add.right, add.left, subtract = false, returnDatatype, exprsIndexMap))
          .getOrElse {
            new JsonObject().put("exprType", "BINARY")
              .addOmniExpJsonType("returnType", returnDatatype)
              .put("operator", "ADD")
              .put("left", rewriteToOmniJsonExpressionLiteralJsonObject(add.left, exprsIndexMap))
              .put("right", rewriteToOmniJsonExpressionLiteralJsonObject(add.right, exprsIndexMap))
          }

      case dateAdd: DateAdd =>
        dateArithmeticFunctionJson(
          "date_add",
          dateAdd.startDate,
          dateAdd.days,
          returnDatatype,
          exprsIndexMap)

      case mult: Multiply =>
        new JsonObject().put("exprType", "BINARY")
          .addOmniExpJsonType("returnType", returnDatatype)
          .put("operator", "MULTIPLY")
          .put("left", rewriteToOmniJsonExpressionLiteralJsonObject(mult.left, exprsIndexMap))
          .put("right", rewriteToOmniJsonExpressionLiteralJsonObject(mult.right, exprsIndexMap))

      case divide: Divide =>
        new JsonObject().put("exprType", "BINARY")
          .addOmniExpJsonType("returnType", returnDatatype)
          .put("operator", "DIVIDE")
          .put("left", rewriteToOmniJsonExpressionLiteralJsonObject(divide.left, exprsIndexMap))
          .put("right", rewriteToOmniJsonExpressionLiteralJsonObject(divide.right, exprsIndexMap))

      case mod: Remainder =>
        new JsonObject().put("exprType", "BINARY")
          .addOmniExpJsonType("returnType", returnDatatype)
          .put("operator", "MODULUS")
          .put("left", rewriteToOmniJsonExpressionLiteralJsonObject(mod.left, exprsIndexMap))
          .put("right", rewriteToOmniJsonExpressionLiteralJsonObject(mod.right, exprsIndexMap))

      case greaterThan: GreaterThan =>
        new JsonObject()
          .put("exprType", "BINARY")
          .addOmniExpJsonType("returnType", greaterThan.dataType)
          .put("operator", "GREATER_THAN")
          .put(
            "left",
            rewriteToOmniJsonExpressionLiteralJsonObject(greaterThan.left, exprsIndexMap))
          .put(
            "right",
            rewriteToOmniJsonExpressionLiteralJsonObject(greaterThan.right, exprsIndexMap))

      case greaterThanOrEq: GreaterThanOrEqual =>
        new JsonObject()
          .put("exprType", "BINARY")
          .addOmniExpJsonType("returnType", greaterThanOrEq.dataType)
          .put("operator", "GREATER_THAN_OR_EQUAL")
          .put(
            "left",
            rewriteToOmniJsonExpressionLiteralJsonObject(greaterThanOrEq.left, exprsIndexMap))
          .put(
            "right",
            rewriteToOmniJsonExpressionLiteralJsonObject(greaterThanOrEq.right, exprsIndexMap))

      case lessThan: LessThan =>
        new JsonObject()
          .put("exprType", "BINARY")
          .addOmniExpJsonType("returnType", lessThan.dataType)
          .put("operator", "LESS_THAN")
          .put("left", rewriteToOmniJsonExpressionLiteralJsonObject(lessThan.left, exprsIndexMap))
          .put("right", rewriteToOmniJsonExpressionLiteralJsonObject(lessThan.right, exprsIndexMap))

      case lessThanOrEq: LessThanOrEqual =>
        new JsonObject()
          .put("exprType", "BINARY")
          .addOmniExpJsonType("returnType", lessThanOrEq.dataType)
          .put("operator", "LESS_THAN_OR_EQUAL")
          .put(
            "left",
            rewriteToOmniJsonExpressionLiteralJsonObject(lessThanOrEq.left, exprsIndexMap))
          .put(
            "right",
            rewriteToOmniJsonExpressionLiteralJsonObject(lessThanOrEq.right, exprsIndexMap))

      case equal: EqualTo =>
        new JsonObject()
          .put("exprType", "BINARY")
          .addOmniExpJsonType("returnType", equal.dataType)
          .put("operator", "EQUAL")
          .put("left", rewriteToOmniJsonExpressionLiteralJsonObject(equal.left, exprsIndexMap))
          .put("right", rewriteToOmniJsonExpressionLiteralJsonObject(equal.right, exprsIndexMap))

      case or: Or =>
        new JsonObject()
          .put("exprType", "BINARY")
          .addOmniExpJsonType("returnType", or.dataType)
          .put("operator", "OR")
          .put("left", rewriteToOmniJsonExpressionLiteralJsonObject(or.left, exprsIndexMap))
          .put("right", rewriteToOmniJsonExpressionLiteralJsonObject(or.right, exprsIndexMap))

      case and: And =>
        new JsonObject()
          .put("exprType", "BINARY")
          .addOmniExpJsonType("returnType", and.dataType)
          .put("operator", "AND")
          .put("left", rewriteToOmniJsonExpressionLiteralJsonObject(and.left, exprsIndexMap))
          .put("right", rewriteToOmniJsonExpressionLiteralJsonObject(and.right, exprsIndexMap))

      case alias: Alias =>
        rewriteToOmniJsonExpressionLiteralJsonObject(
          alias.child,
          exprsIndexMap,
          alias.dataType,
          alias.metadata)
      case c: OmniVarcharToStringViewCast =>
        new JsonObject().put("exprType", "FUNCTION").put("function_name", "CAST")
          .addOmniExpJsonType("returnType", StringType,
            StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty))
          .put("arguments", new JsonArray().put(
            rewriteToOmniJsonExpressionLiteralJsonObject(c.child, exprsIndexMap)))
      case literal: Literal => toOmniJsonLiteral(literal)
      // The master gate enables explicit native StringView literals.
      case StringViewLiteral(literal) if GlutenConfig.get.enableOmniStringView =>
        toOmniJsonLiteral(literal, stringView = literal.dataType == StringType)

      case not: Not =>
        not.child match {
          case isnull: IsNull =>
            new JsonObject()
              .put("exprType", "UNARY")
              .addOmniExpJsonType("returnType", BooleanType)
              .put("operator", "not")
              .put("expr", rewriteToOmniJsonExpressionLiteralJsonObject(isnull, exprsIndexMap))

          case equal: EqualTo =>
            new JsonObject()
              .put("exprType", "BINARY")
              .addOmniExpJsonType("returnType", equal.dataType)
              .put("operator", "NOT_EQUAL")
              .put("left", rewriteToOmniJsonExpressionLiteralJsonObject(equal.left, exprsIndexMap))
              .put(
                "right",
                rewriteToOmniJsonExpressionLiteralJsonObject(equal.right, exprsIndexMap))

          case _ =>
            new JsonObject()
              .put("exprType", "UNARY")
              .addOmniExpJsonType("returnType", BooleanType)
              .put("operator", "not")
              .put("expr", rewriteToOmniJsonExpressionLiteralJsonObject(not.child, exprsIndexMap))
        }

      case isnotnull: IsNotNull =>
        new JsonObject()
          .put("exprType", "UNARY")
          .addOmniExpJsonType("returnType", BooleanType)
          .put("operator", "not")
          .put(
            "expr",
            new JsonObject()
              .put("exprType", "IS_NULL")
              .addOmniExpJsonType("returnType", BooleanType)
              .put(
                "arguments",
                new JsonArray().put(
                  rewriteToOmniJsonExpressionLiteralJsonObject(isnotnull.child, exprsIndexMap)))
          )

      case isNull: IsNull =>
        new JsonObject()
          .put("exprType", "IS_NULL")
          .put(
            "arguments",
            new JsonArray().put(
              rewriteToOmniJsonExpressionLiteralJsonObject(isNull.child, exprsIndexMap)))
          .addOmniExpJsonType("returnType", BooleanType)

      // Substring
      case subString: Substring =>
        // Select SubstrStringViewFunction only when its string input is physical StringView.
        // The return type must match that input: otherwise planner metadata says SV while the
        // native JSON picks the VARCHAR overload, or vice versa.
        val stringViewInput = hasPhysicalStringViewInput(subString.str)
        val childMetadata =
          if (stringViewInput) StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty)
          else Metadata.empty
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", subString.dataType, childMetadata)
          .put("function_name", "substr")
          .put(
            "arguments",
            new JsonArray()
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(
                subString.str, exprsIndexMap, subString.str.dataType, childMetadata))
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(subString.pos, exprsIndexMap))
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(subString.len, exprsIndexMap))
          )

//      // Cast
      case cast: Cast =>
        cast.child.dataType match {
          case NullType =>
            // cast(null as xx)的情况，转化为对应的类型的literal下推到omni进行运算
            new JsonObject().put("exprType", "LITERAL")
              .addOmniExpJsonType("dataType", cast.dataType)
              .put("isNull", true)
          case _ =>
            cast.dataType match {
              case StringType =>
                new JsonObject().put("exprType", "FUNCTION")
                  .addOmniExpJsonType("returnType", cast.dataType)
                  .put("width", 50)
                  .put("function_name", "CAST")
                  .put("arguments", new JsonArray().put(
                    rewriteToOmniJsonExpressionLiteralJsonObject(cast.child, exprsIndexMap)))

              case _ =>
                new JsonObject().put("exprType", "FUNCTION")
                  .addOmniExpJsonType("returnType", cast.dataType)
                  .put("function_name", "CAST")
                  .put("arguments", new JsonArray().put(
                    rewriteToOmniJsonExpressionLiteralJsonObject(cast.child, exprsIndexMap)))
            }
        }

      case promotePrecision: PromotePrecision =>
        rewriteToOmniJsonExpressionLiteralJsonObject(promotePrecision.child, exprsIndexMap, promotePrecision.child.dataType)

      // Abs
      case abs: Abs =>
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", abs.dataType)
          .put("function_name", "abs")
          .put(
            "arguments",
            new JsonArray().put(
              rewriteToOmniJsonExpressionLiteralJsonObject(abs.child, exprsIndexMap)))

      case lower: Lower =>
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", lower.dataType, physicalStringMetadata(lower))
          .put("function_name", "lower")
          .put(
            "arguments",
            new JsonArray().put(
              rewriteToOmniJsonExpressionLiteralJsonObject(lower.child, exprsIndexMap)))

      case upper: Upper =>
        val stringViewInput = hasPhysicalStringViewInput(upper.child)
        val childMetadata =
          if (stringViewInput) StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty)
          else Metadata.empty
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", upper.dataType, childMetadata)
          .put("function_name", "upper")
          .put(
            "arguments",
            new JsonArray().put(
              rewriteToOmniJsonExpressionLiteralJsonObject(
                upper.child, exprsIndexMap, upper.child.dataType, childMetadata)))

      case trim: StringTrim if trim.trimStr.isEmpty =>
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", trim.dataType, physicalStringMetadata(trim))
          .put("function_name", "Trim")
          .put(
            "arguments",
            new JsonArray().put(
              rewriteToOmniJsonExpressionLiteralJsonObject(trim.srcStr, exprsIndexMap)))

      case trim: StringTrimLeft if trim.trimStr.isEmpty =>
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", trim.dataType, physicalStringMetadata(trim))
          .put("function_name", "LTrim")
          .put(
            "arguments",
            new JsonArray().put(
              rewriteToOmniJsonExpressionLiteralJsonObject(trim.srcStr, exprsIndexMap)))

      case trim: StringTrimRight if trim.trimStr.isEmpty =>
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", trim.dataType, physicalStringMetadata(trim))
          .put("function_name", "RTrim")
          .put(
            "arguments",
            new JsonArray().put(
              rewriteToOmniJsonExpressionLiteralJsonObject(trim.srcStr, exprsIndexMap)))

      case length: Length =>
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", length.dataType)
          .put("function_name", "length")
          .put(
            "arguments",
            new JsonArray().put(
              rewriteToOmniJsonExpressionLiteralJsonObject(length.child, exprsIndexMap)))

      case replace: StringReplace =>
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", replace.dataType)
          .put("function_name", "replace")
          .put(
            "arguments",
            new JsonArray()
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(replace.srcExpr, exprsIndexMap))
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(replace.searchExpr, exprsIndexMap))
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(replace.replaceExpr, exprsIndexMap))
          )

      // In
      case in: In =>
        // Spark preserves small literal lists as In and only converts larger lists to InSet.  Keep
        // the same physical type contract for both representations: when the value is SV (or a
        // declared SV-out expression), encode every string literal as type 26. Dynamic In stays
        // VARCHAR because StringViewCapability deliberately does not whitelist it.
        val stringViewChild = in.list.forall(_.isInstanceOf[Literal]) &&
          hasPhysicalStringViewInput(in.value)
        val childMetadata =
          if (stringViewChild) StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty)
          else Metadata.empty
        val arguments = new JsonArray().put(
          rewriteToOmniJsonExpressionLiteralJsonObject(
            in.value, exprsIndexMap, in.value.dataType, childMetadata))
        in.list.foreach { value =>
          value match {
            case literal: Literal if stringViewChild && literal.dataType == StringType =>
              arguments.put(toOmniJsonLiteral(literal, stringView = true))
            case other => arguments.put(rewriteToOmniJsonExpressionLiteralJsonObject(other, exprsIndexMap))
          }
        }
        new JsonObject()
          .put("exprType", "IN")
          .addOmniExpJsonType("returnType", in.dataType)
          .put("arguments", arguments)

      // coming from In expression with optimizerInSetConversionThreshold
      case inSet: InSet =>
        // A direct SV attribute, or an SV-out expression fed from one, must make both the child
        // result and all StringType constants type 26.  InSet carries constants as raw Scala
        // values, so this cannot be delegated to StringViewLiteral rewriting.
        val stringViewChild = hasPhysicalStringViewInput(inSet.child)
        val childMetadata =
          if (stringViewChild) StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty)
          else Metadata.empty
        val jSONObject = new JsonObject()
          .put("exprType", "IN")
          .addOmniExpJsonType("returnType", inSet.dataType)
        val jsonArray = new JsonArray().put(
          rewriteToOmniJsonExpressionLiteralJsonObject(
            inSet.child, exprsIndexMap, inSet.child.dataType, childMetadata))
        inSet.set.foreach(
          child => jsonArray.put(toOmniJsonLiteral(
            Literal(child, inSet.child.dataType), stringViewChild)))
        jSONObject.put("arguments", jsonArray)
        jSONObject

      case ifExp: If =>
        val sv = StringViewToOmniVarcharCast.producesStringView(
          ifExp, a => StringViewToOmniVarcharCast.isPhysicalStringView(a))
        val outputMetadata = if (sv) StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty)
          else Metadata.empty
        new JsonObject().put("exprType", "IF")
          .addOmniExpJsonType("returnType", ifExp.dataType, outputMetadata)
          .put("condition", rewriteToOmniJsonExpressionLiteralJsonObject(ifExp.predicate, exprsIndexMap))
          .put("if_true", rewriteCaseWhenValue(ifExp.trueValue, exprsIndexMap, sv))
          .put("if_false", rewriteCaseWhenValue(ifExp.falseValue, exprsIndexMap, sv))

      case caseWhen: CaseWhen =>
        procCaseWhenExpression(caseWhen, exprsIndexMap)

      case coalesce: Coalesce =>
        val stringViewOutput = hasPhysicalStringViewInput(coalesce)
        val outputMetadata =
          if (stringViewOutput) StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty)
          else Metadata.empty
        def rewriteValue(value: Expression): JsonObject =
          rewriteCaseWhenValue(value, exprsIndexMap, stringViewOutput)
        def buildNestedCoalesce(exprs: List[Expression]): JsonObject = {
          exprs match {
            case Nil =>
              throw new IllegalArgumentException("COALESCE must have at least one argument")
            case head :: Nil =>
              rewriteValue(head)
            case head :: tail =>
              new JsonObject()
                .put("exprType", "COALESCE")
                .addOmniExpJsonType("returnType", coalesce.dataType, outputMetadata)
                .put("value1", rewriteValue(head))
                .put("value2", buildNestedCoalesce(tail))
          }
        }

        buildNestedCoalesce(coalesce.children.toList)

      case concat: Concat =>
        getConcatJsonStr(concat, exprsIndexMap, metadata)
      case greatest: Greatest =>
        getGreatestJsonStr(greatest, exprsIndexMap)

      case round: Round =>
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", round.dataType)
          .put("function_name", "round")
          .put(
            "arguments",
            new JsonArray()
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(round.child, exprsIndexMap))
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(round.scale, exprsIndexMap))
          )

      case attr: Attribute => toOmniJsonLeafExpression(attr, exprsIndexMap(attr.exprId))
      case boundReference: BoundReference =>
        toOmniJsonLeafExpression(boundReference, boundReference.ordinal)

      case hash: Murmur3Hash =>
        genMurMur3HashExpr(hash.children, hash.seed, exprsIndexMap)

      case xxHash: XxHash64 =>
        genXxHash64Expr(xxHash.children, xxHash.seed, exprsIndexMap)

      case inStr: StringInstr =>
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", inStr.dataType)
          .put("function_name", "instr")
          .put(
            "arguments",
            new JsonArray()
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(inStr.str, exprsIndexMap))
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(inStr.substr, exprsIndexMap))
          )

      case rlike: RLike =>
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", rlike.dataType)
          .put("function_name", "RLike")
          .put(
            "arguments",
            new JsonArray()
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(rlike.left, exprsIndexMap))
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(rlike.right, exprsIndexMap))
          )

      // for floating numbers normalize
      case normalizeNaNAndZero: NormalizeNaNAndZero =>
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", normalizeNaNAndZero.dataType)
          .put("function_name", "NormalizeNaNAndZero")
          .put(
            "arguments",
            new JsonArray().put(
              rewriteToOmniJsonExpressionLiteralJsonObject(
                normalizeNaNAndZero.child,
                exprsIndexMap)))

      case knownFloatingPointNormalized: KnownFloatingPointNormalized =>
        rewriteToOmniJsonExpressionLiteralJsonObject(
          knownFloatingPointNormalized.child,
          exprsIndexMap)

      // for date time functions
      case unixTimestamp: UnixTimestamp =>
        val timeZone = unixTimestamp.timeZoneId.getOrElse("")
        unsupportedUnixTimeFunction(unixTimestamp.format.toString, timeZone)
        val policy = GlutenConfig.get.timeParserPolicy
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", unixTimestamp.dataType)
          .put("function_name", "unix_timestamp")
          .put(
            "arguments",
            new JsonArray()
              .put(
                rewriteToOmniJsonExpressionLiteralJsonObject(unixTimestamp.timeExp, exprsIndexMap))
              .put(new JsonParser().parse(toOmniTimeFormat(
                rewriteToOmniJsonExpressionLiteral(unixTimestamp.format, exprsIndexMap))))
              .put(
                new JsonObject()
                  .put("exprType", "LITERAL")
                  .put("dataType", 15)
                  .put("isNull", timeZone.isEmpty())
                  .put("value", timeZone)
                  .put("width", timeZone.length))
              .put(
                new JsonObject()
                  .put("exprType", "LITERAL")
                  .put("dataType", 15)
                  .put("isNull", policy.isEmpty())
                  .put("value", policy)
                  .put("width", policy.length))
          )

      case fromUnixTime: FromUnixTime =>
        val timeZone = fromUnixTime.timeZoneId.getOrElse("")
        unsupportedFromUnixTimeFunction(timeZone)
        val policy = GlutenConfig.get.timeParserPolicy
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", fromUnixTime.dataType)
          .put("function_name", "from_unixtime")
          .put(
            "arguments",
            new JsonArray()
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(fromUnixTime.sec, exprsIndexMap))
              .put(new JsonParser().parse(
                rewriteToOmniJsonExpressionLiteral(fromUnixTime.format, exprsIndexMap)))
              .put(
                new JsonObject()
                  .put("exprType", "LITERAL")
                  .put("dataType", 15)
                  .put("isNull", timeZone.isEmpty())
                  .put("value", timeZone)
                  .put("width", timeZone.length))
              .put(
                new JsonObject()
                  .put("exprType", "LITERAL")
                  .put("dataType", 15)
                  .put("isNull", policy.isEmpty())
                  .put("value", policy)
                  .put("width", policy.length))
          )

      // for like
      case startsWith: StartsWith =>
        startsWith.right match {
          case literal: Literal =>
            new JsonObject()
              .put("exprType", "FUNCTION")
              .addOmniExpJsonType("returnType", startsWith.dataType)
              .put("function_name", "StartsWith")
              .put(
                "arguments",
                new JsonArray()
                  .put(rewriteToOmniJsonExpressionLiteralJsonObject(startsWith.left, exprsIndexMap))
                  .put(
                    rewriteToOmniJsonExpressionLiteralJsonObject(startsWith.right, exprsIndexMap))
              )

          case _ =>
            throw new UnsupportedOperationException(
              s"Unsupported right expression in like expression: $startsWith")
        }
      case endsWith: EndsWith =>
        endsWith.right match {
          case literal: Literal =>
            new JsonObject()
              .put("exprType", "FUNCTION")
              .addOmniExpJsonType("returnType", endsWith.dataType)
              .put("function_name", "EndsWith")
              .put(
                "arguments",
                new JsonArray()
                  .put(rewriteToOmniJsonExpressionLiteralJsonObject(endsWith.left, exprsIndexMap))
                  .put(rewriteToOmniJsonExpressionLiteralJsonObject(endsWith.right, exprsIndexMap))
              )

          case _ =>
            throw new UnsupportedOperationException(
              s"Unsupported right expression in like expression: $endsWith")
        }
      case contains: Contains =>
        contains.children.map(_.dataType).foreach {
          case _: StringType =>
          case dataType =>
            throw new UnsupportedOperationException(
              s"Invalid input dataType:$dataType for contains")
        }
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", contains.dataType)
          .put("function_name", "Contains")
          .put(
            "arguments",
            new JsonArray()
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(contains.left, exprsIndexMap))
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(contains.right, exprsIndexMap))
          )

      case truncDate: TruncDate =>
        new JsonObject()
          .put("exprType", "FUNCTION")
          .addOmniExpJsonType("returnType", truncDate.dataType)
          .put("function_name", "trunc_date")
          .put(
            "arguments",
            new JsonArray()
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(truncDate.left, exprsIndexMap))
              .put(rewriteToOmniJsonExpressionLiteralJsonObject(truncDate.right, exprsIndexMap))
          )

      case md5: Md5 =>
        md5.child match {
          case Cast(inputExpression, outputType, _, _) if outputType == BinaryType =>
            inputExpression match {
              case AttributeReference(_, dataType, _, _) if dataType == StringType =>
                new JsonObject()
                  .put("exprType", "FUNCTION")
                  .addOmniExpJsonType("returnType", md5.dataType)
                  .put("function_name", "Md5")
                  .put(
                    "arguments",
                    new JsonArray().put(
                      rewriteToOmniJsonExpressionLiteralJsonObject(inputExpression, exprsIndexMap)))
            }
        }
        // TODO: review
      case dateDiff: DateDiff =>
        new JsonObject().put("exprType", "FUNCTION")
            .addOmniExpJsonType("returnType", dateDiff.dataType)
            .put("function_name", "date_diff")
            .put("arguments", new JsonArray().put(rewriteToOmniJsonExpressionLiteralJsonObject(dateDiff.children(0), exprsIndexMap))
                .put(rewriteToOmniJsonExpressionLiteralJsonObject(dateDiff.children(1), exprsIndexMap)))

      case getStructField: GetStructField =>
        GenGetStructField(getStructField, exprsIndexMap)

      case _ =>
        // TODO: Handle udf
//        val jsonObj = ModifyUtilAdaptor.rewriteToOmniJsonExpression(
//          expr, exprsIndexMap, returnDatatype, rewriteToOmniJsonExpressionLiteralJsonObject)
//        if (jsonObj != null) {
//          return jsonObj
//        }
//        if (HiveUdfAdaptorUtil.isHiveUdf(expr) &&
//          ColumnarPluginConfig.getSessionConf.enableColumnarUdf) {
//          val hiveUdf = HiveUdfAdaptorUtil.asHiveSimpleUDF(expr)
//          val udfName = ShimUtil.parseUdfName(hiveUdf.name)
//          return new JsonObject().put("exprType", "FUNCTION")
//            .addOmniExpJsonType("returnType", hiveUdf.dataType)
//            .put("function_name", udfName)
//            .put("arguments", g
//              etJsonExprArgumentsByChildren(hiveUdf.children, exprsIndexMap))
//        }
        throw new UnsupportedOperationException(s"Unsupported expression: $expr")
    }
  }

  /** Native vectorization registers date_add/date_sub, not binary ADD on DATE + INTERVAL. */
  private def dateArithmeticFunctionJson(
      functionName: String,
      dateExpr: Expression,
      daysExpr: Expression,
      returnType: DataType,
      exprsIndexMap: Map[ExprId, Int]): JsonObject = {
    new JsonObject()
      .put("exprType", "FUNCTION")
      .addOmniExpJsonType("returnType", returnType)
      .put("function_name", functionName)
      .put(
        "arguments",
        new JsonArray()
          .put(rewriteToOmniJsonExpressionLiteralJsonObject(dateExpr, exprsIndexMap))
          .put(rewriteToOmniJsonExpressionLiteralJsonObject(daysExpr, exprsIndexMap)))
  }

  private def extractDayIntervalLiteral(expr: Expression): Option[Literal] = {
    def fromDays(days: Int): Literal = Literal(days, IntegerType)

    def unwrapIntervalDays(intervalExpr: Expression): Option[Int] = intervalExpr match {
      case Literal(interval: CalendarInterval, CalendarIntervalType) =>
        if (interval.months == 0 && interval.microseconds == 0L) Some(interval.days) else None
      case Literal(micros: Long, dt: DayTimeIntervalType) =>
        (dt.startField, dt.endField) match {
          case (0, 0) => Some((micros / 1000000L / 3600L / 24L).toInt)
          case _ => None
        }
      case ExtractANSIIntervalDays(child) => unwrapIntervalDays(child)
      case _ => None
    }

    expr match {
      case UnaryMinus(child, _) => unwrapIntervalDays(child).map(d => fromDays(-d))
      case other => unwrapIntervalDays(other).map(fromDays)
    }
  }

  private def tryRewriteDateIntervalArithmetic(
      dateExpr: Expression,
      intervalExpr: Expression,
      subtract: Boolean,
      returnType: DataType,
      exprsIndexMap: Map[ExprId, Int]): Option[JsonObject] = {
    if (!dateExpr.dataType.isInstanceOf[DateType]) {
      return None
    }
    extractDayIntervalLiteral(intervalExpr).map {
      daysLit =>
        val functionName = if (subtract) "date_sub" else "date_add"
        dateArithmeticFunctionJson(functionName, dateExpr, daysLit, returnType, exprsIndexMap)
    }
  }

  private def getJsonExprArgumentsByChildren(
      children: Seq[Expression],
      exprsIndexMap: Map[ExprId, Int]): JsonArray = {
    val size = children.size
    val jsonArray = new JsonArray()
    if (size == 0) {
      return jsonArray
    }
    for (i <- 0 until size) {
      jsonArray.put(rewriteToOmniJsonExpressionLiteralJsonObject(children(i), exprsIndexMap))
    }
    jsonArray
  }

  private def checkInputDataTypes(children: Seq[Expression]): Unit = {
    val childTypes = children.map(_.dataType)
    for (dataType <- childTypes) {
      if (!dataType.isInstanceOf[StringType]) {
        throw new UnsupportedOperationException(s"Invalid input dataType:$dataType for concat")
      }
    }
  }

  private def getConcatJsonStr(
      concat: Concat,
      exprsIndexMap: Map[ExprId, Int],
      metadata: Metadata): JsonObject = {
    val children = concat.children
    checkInputDataTypes(children)
    if (children.isEmpty) return toOmniJsonLiteral(Literal(""))
    if (children.size == 1) return rewriteToOmniJsonExpressionLiteralJsonObject(children.head, exprsIndexMap)
    // Select each binary prefix's actual result type. A VARCHAR/VARCHAR prefix before a later
    // SV argument must not claim SV until that argument participates in the concat.
    val folded = children.reduceLeft((left, right) => Concat(Seq(left, right)))
    if (children.size > 2) return rewriteToOmniJsonExpressionLiteralJsonObject(folded, exprsIndexMap)
    val outputMetadata = if (hasPhysicalStringViewInput(concat))
      StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty) else Metadata.empty
    new JsonObject().put("exprType", "FUNCTION")
      .addOmniExpJsonType("returnType", concat.dataType, outputMetadata)
      .put("function_name", "concat")
      .put("arguments", new JsonArray()
        .put(rewriteToOmniJsonExpressionLiteralJsonObject(children.head, exprsIndexMap))
        .put(rewriteToOmniJsonExpressionLiteralJsonObject(children(1), exprsIndexMap)))
  }

  private def getGreatestJsonStr(
      greatest: Greatest,
      exprsIndexMap: Map[ExprId, Int]): JsonObject = {
    if (greatest.children.length != 2) {
      throw new UnsupportedOperationException(
        s"Number of parameters is ${greatest.children.length}. " +
          "Greatest only supports up to 2 parameters")
    }

    val children: Seq[Expression] = greatest.children
    children.map(_.dataType).foreach {
      case _: StringType =>
      case _: ShortType =>
      case _: IntegerType =>
      case _: DoubleType =>
      case _: LongType =>
      case _: BooleanType =>
      case _: DecimalType =>
      case _: NullType =>
      case dataType =>
        throw new UnsupportedOperationException(s"Invalid input dataType:$dataType for greatest")
    }
//    children.head.dataType match {
//      case _: NullType =>
//        rewriteToOmniJsonExpressionLiteralJsonObject(children(1), exprsIndexMap)
//      case _ => if (children(1).dataType.isInstanceOf[NullType]) {
//        rewriteToOmniJsonExpressionLiteralJsonObject(children.head, exprsIndexMap)
//      } else {
//        children.head match {
//          case CastTypeShim(base) if base.child.dataType.isInstanceOf[NullType] =>
//            rewriteToOmniJsonExpressionLiteralJsonObject(children(1), exprsIndexMap)
//          case _ => children(1) match {
//            case CastTypeShim(base) if base.child.dataType.isInstanceOf[NullType] =>
//              rewriteToOmniJsonExpressionLiteralJsonObject(children.head, exprsIndexMap)
//            case _ =>
//              new JsonObject().put("exprType", "FUNCTION")
//                .addOmniExpJsonType("returnType", greatest.dataType)
//                .put("function_name", "Greatest")
//                .put("arguments", new JsonArray().put(
//                  rewriteToOmniJsonExpressionLiteralJsonObject(children.head, exprsIndexMap))
//                  .put(rewriteToOmniJsonExpressionLiteralJsonObject(children(1), exprsIndexMap)))
//          }
//        }
//      }
//    }
    new JsonObject()
  }

  // gen murmur3hash partition expression
  private def genMurMur3HashExpr(
      expressions: Seq[Expression],
      seed: Int,
      exprsIndexMap: Map[ExprId, Int]): JsonObject = {
    var jsonObject: JsonObject = new JsonObject()
    expressions.foreach {
      expr =>
        val colExprJsonObject = rewriteToOmniJsonExpressionLiteralJsonObject(expr, exprsIndexMap)
        if (jsonObject.entrySet().isEmpty) {
          jsonObject = new JsonObject()
            .put("exprType", "FUNCTION")
            .put("returnType", 1)
            .put("function_name", "mm3hash")
            .put(
              "arguments",
              new JsonArray()
                .put(colExprJsonObject)
                .put(
                  new JsonObject()
                    .put("exprType", "LITERAL")
                    .put("dataType", 1)
                    .put("isNull", false)
                    .put("value", seed))
            )
        } else {
          jsonObject = new JsonObject()
            .put("exprType", "FUNCTION")
            .put("returnType", 1)
            .put("function_name", "mm3hash")
            .put("arguments", new JsonArray().put(colExprJsonObject).put(jsonObject))
        }
    }
    jsonObject
  }

  // gen XxHash64 partition expression
  private def genXxHash64Expr(
      expressions: Seq[Expression],
      seed: Long,
      exprsIndexMap: Map[ExprId, Int]): JsonObject = {
    var jsonObject: JsonObject = new JsonObject()
    expressions.foreach {
      expr =>
        val colExprJsonObject = rewriteToOmniJsonExpressionLiteralJsonObject(expr, exprsIndexMap)
        if (jsonObject.entrySet().isEmpty) {
          jsonObject = new JsonObject()
            .put("exprType", "FUNCTION")
            .put("returnType", 2)
            .put("function_name", "xxhash64")
            .put(
              "arguments",
              new JsonArray()
                .put(colExprJsonObject)
                .put(
                  new JsonObject()
                    .put("exprType", "LITERAL")
                    .put("dataType", 2)
                    .put("isNull", false)
                    .put("value", seed))
            )
        } else {
          jsonObject = new JsonObject()
            .put("exprType", "FUNCTION")
            .put("returnType", 2)
            .put("function_name", "xxhash64")
            .put("arguments", new JsonArray().put(colExprJsonObject).put(jsonObject))
        }
    }
    jsonObject
  }

  def toOmniJsonLeafExpression(attr: LeafExpression, colVal: Int): JsonObject = {
    val metadata = attr match {
      case attribute: Attribute => attribute.metadata
      case _ => Metadata.empty
    }
    val omniDataType = attr.dataType match {
      case StringType if StringViewToOmniVarcharCast.isPhysicalStringView(metadata) =>
        OMNI_STRING_VIEW_TYPE
      case other => sparkTypeToOmniExpType(other)
    }
    attr.dataType match {
      case StringType =>
        new JsonObject()
          .put("exprType", "FIELD_REFERENCE")
          .put("dataType", omniDataType.toInt)
          .put("colVal", colVal)
          .put(
            "width",
            attr match {
              case attribute: Attribute => getStringLength(attribute.metadata)
              case _ => DEFAULT_STRING_TYPE_LENGTH
            })
      case dt: DecimalType =>
        new JsonObject()
          .put("exprType", "FIELD_REFERENCE")
          .put("colVal", colVal)
          .put("dataType", omniDataType.toInt)
          .put("precision", dt.precision)
          .put("scale", dt.scale)
      case _ =>
        new JsonObject()
          .put("exprType", "FIELD_REFERENCE")
          .put("dataType", omniDataType.toInt)
          .put("colVal", colVal)
    }
  }

  def toOmniJsonLiteral(literal: Literal): JsonObject = toOmniJsonLiteral(literal, stringView = false)

  private def physicalStringMetadata(e: Expression): Metadata =
    if (hasPhysicalStringViewInput(e)) StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty)
    else Metadata.empty

  private def hasPhysicalStringViewInput(e: Expression): Boolean =
    StringViewToOmniVarcharCast.producesStringView(e,
      a => StringViewToOmniVarcharCast.isPhysicalStringView(a))

  // CaseWhen is serialized as nested IF expressions.  It is a physical StringView producer only
  // when every value branch can enter the IF overload as type 26: literals are encoded as type 26,
  // and VARCHAR value branches are explicitly promoted by a native batch producer.
  private def caseWhenProducesStringView(caseWhen: CaseWhen): Boolean =
    hasPhysicalStringViewInput(caseWhen)

  private def rewriteCaseWhenValue(
      value: Expression,
      exprsIndexMap: Map[ExprId, Int],
      stringViewOutput: Boolean): JsonObject = value match {
    case literal: Literal if stringViewOutput && literal.dataType == StringType =>
      toOmniJsonLiteral(literal, stringView = true)
    case StringViewLiteral(literal) => toOmniJsonLiteral(literal, stringView = stringViewOutput)
    case other if stringViewOutput && other.dataType == StringType && !hasPhysicalStringViewInput(other) =>
      rewriteToOmniJsonExpressionLiteralJsonObject(OmniVarcharToStringViewCast(other), exprsIndexMap)
    case other => rewriteToOmniJsonExpressionLiteralJsonObject(other, exprsIndexMap)
  }

  // InSet stores its constants as Scala values rather than child Expressions, so StringViewLiteral
  // cannot wrap them. Emit type 26 directly when its Attribute child is physically StringView.
  private def toOmniJsonLiteral(literal: Literal, stringView: Boolean): JsonObject = {
    val omniType = sparkTypeToOmniExpType(literal.dataType)
    val value = literal.value
    if (value == null) {
      val nullLiteral = new JsonObject().put("exprType", "LITERAL")
      // Native InExpr dispatches from the literal vector type. Keep a StringView
      // InSet homogeneous even when the set contains a NULL member.
      if (literal.dataType == StringType && stringView) {
        nullLiteral.put("dataType", OMNI_STRING_VIEW_TYPE.toInt)
      } else {
        nullLiteral.addOmniExpJsonType("dataType", literal.dataType)
      }
      return nullLiteral.put("isNull", true)
    }
    literal.dataType match {
      case StringType =>
        new JsonObject()
          .put("exprType", "LITERAL")
          .put("dataType", if (stringView) OMNI_STRING_VIEW_TYPE.toInt else omniType.toInt)
          .put("isNull", false)
          .put("value", value.toString)
          .put("width", value.toString.length)
      case dt: DecimalType =>
        if (DecimalType.is64BitDecimalType(dt)) {
          new JsonObject()
            .put("exprType", "LITERAL")
            .put("dataType", omniType.toInt)
            .put("isNull", false)
            .put("value", value.asInstanceOf[Decimal].toUnscaledLong)
            .put("precision", dt.precision)
            .put("scale", dt.scale)
        } else {
          // NOTES: decimal128 literal value need use string format
          new JsonObject()
            .put("exprType", "LITERAL")
            .put("dataType", omniType.toInt)
            .put("isNull", false)
            .put("value", value.asInstanceOf[Decimal].toJavaBigDecimal.unscaledValue().toString())
            .put("precision", dt.precision)
            .put("scale", dt.scale)
        }
      case _ =>
        new JsonObject()
          .put("exprType", "LITERAL")
          .put("dataType", omniType.toInt)
          .put("isNull", false)
          .put("value", value)
    }
  }

  def checkFirstParamType(agg: AggregateExpression): Unit = {
    agg.aggregateFunction.children.map(
      exp => {
        val exprDataType = exp.dataType
        exprDataType match {
          case ByteType =>
          case ShortType =>
          case IntegerType =>
          case LongType =>
          case TimestampType =>
          case FloatType =>
          case DoubleType =>
          case BooleanType =>
          case DateType =>
          case dt: DecimalType =>
          case StringType =>
          case BinaryType =>
          case _: ArrayType =>
          case _: MapType =>
          case _: StructType =>
          case _ =>
            throw new UnsupportedOperationException(
              s"First_value does not support datatype: $exprDataType")
        }
      })
  }

  def checkLastParamType(agg: AggregateExpression): Unit = {
    agg.aggregateFunction.children.map(
      exp => {
        val exprDataType = exp.dataType
        exprDataType match {
          case ByteType =>
          case ShortType =>
          case IntegerType =>
          case LongType =>
          case TimestampType =>
          case FloatType =>
          case DoubleType =>
          case BooleanType =>
          case DateType =>
          case dt: DecimalType =>
          case StringType =>
          case BinaryType =>
          case _: ArrayType =>
          case _: MapType =>
          case _: StructType =>
          case _ =>
            throw new UnsupportedOperationException(
              s"Last_value does not support datatype: $exprDataType")
        }
      })
  }

  /** Class names for regr aggregates resolved by name (version / shim differences). */
  private val REGR_AGG_CLASS_NAMES = Set(
    "org.apache.spark.sql.catalyst.expressions.aggregate.RegrSXX",
    "org.apache.spark.sql.catalyst.expressions.aggregate.RegrSYY",
    "org.apache.spark.sql.catalyst.expressions.aggregate.RegrAvgX",
    "org.apache.spark.sql.catalyst.expressions.aggregate.RegrAvgY"
  )

  def isRegrAggregateByClassName(aggregateFunction: AggregateFunction): Boolean =
    REGR_AGG_CLASS_NAMES.contains(aggregateFunction.getClass.getName)

  /**
   * Omni native `approx_percentile` only supports BYTE/SHORT/INT/LONG/FLOAT/DOUBLE as the value column
   * (see `ApproxPercentileAggregatorFactory` in OmniOperator). For TIMESTAMP, DECIMAL, STRING, etc.,
   * Gluten validation should fail so the plan falls back to vanilla Spark.
   */
  def isApproxPercentileValueTypeSupportedByOmni(valueExpr: Expression): Boolean =
    valueExpr.dataType match {
      case ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType => true
      case _ => false
    }

  def getRegrAggFunTypeByClassName(aggregateFunction: AggregateFunction): Option[FunctionType] =
    aggregateFunction.getClass.getName match {
      case "org.apache.spark.sql.catalyst.expressions.aggregate.RegrSXX" =>
        Some(OMNI_AGGREGATION_TYPE_REGR_SXX)
      case "org.apache.spark.sql.catalyst.expressions.aggregate.RegrSYY" =>
        Some(OMNI_AGGREGATION_TYPE_REGR_SYY)
      case "org.apache.spark.sql.catalyst.expressions.aggregate.RegrAvgX" =>
        Some(OMNI_AGGREGATION_TYPE_REGR_AVGX)
      case "org.apache.spark.sql.catalyst.expressions.aggregate.RegrAvgY" =>
        Some(OMNI_AGGREGATION_TYPE_REGR_AVGY)
      case _ => None
    }

  def toOmniAggFunType(
      agg: AggregateExpression,
      isHashAgg: Boolean = false,
      isMergeCount: Boolean = false): FunctionType = {
    agg.aggregateFunction match {
      case sum: Sum =>
        if (SparkShimLoader.getSparkShims.isTrySum(sum)) {
          OMNI_AGGREGATION_TYPE_TRY_SUM
        } else {
          OMNI_AGGREGATION_TYPE_SUM
        }
      case Max(_) => OMNI_AGGREGATION_TYPE_MAX
      case avg: Average =>
        OMNI_AGGREGATION_TYPE_AVG
      case Min(_) => OMNI_AGGREGATION_TYPE_MIN
      case StddevSamp(_, _) => OMNI_AGGREGATION_TYPE_SAMP
      case StddevPop(_, _) => OMNI_AGGREGATION_TYPE_STD_POP
      case VarianceSamp(_, _) => OMNI_AGGREGATION_TYPE_VAR_POP
      case VariancePop(_, _) => OMNI_AGGREGATION_TYPE_VAR_SAMP
      case Count(Literal(1, IntegerType) :: Nil) | Count(ArrayBuffer(Literal(1, IntegerType))) =>
        if (isMergeCount) {
          OMNI_AGGREGATION_TYPE_COUNT_COLUMN
        } else {
          OMNI_AGGREGATION_TYPE_COUNT_ALL
        }
      case Count(_) =>
        OMNI_AGGREGATION_TYPE_COUNT_COLUMN
      case First(_, true) =>
        checkFirstParamType(agg)
        OMNI_AGGREGATION_TYPE_FIRST_IGNORENULL
      case First(_, false) =>
        checkFirstParamType(agg)
        OMNI_AGGREGATION_TYPE_FIRST_INCLUDENULL
      case Last(_, true) =>
        checkLastParamType(agg)
        OMNI_AGGREGATION_TYPE_LAST_IGNORENULL
      case Last(_, false) =>
        checkLastParamType(agg)
        OMNI_AGGREGATION_TYPE_LAST_INCLUDENULL
      case _: BloomFilterAggregate => OMNI_AGGREGATION_TYPE_BLOOM_FILTER
      case _: BitAndAgg => OMNI_AGGREGATION_TYPE_BIT_AND
      case _: BitOrAgg => OMNI_AGGREGATION_TYPE_BIT_OR
      case _: BitXorAgg => OMNI_AGGREGATION_TYPE_BIT_XOR
      case _: Corr => OMNI_AGGREGATION_TYPE_CORR
      case _: CovPopulation => OMNI_AGGREGATION_TYPE_COVAR_POP
      case _: CovSample => OMNI_AGGREGATION_TYPE_COVAR_SAMP
      case _: MinBy => OMNI_AGGREGATION_TYPE_MIN_BY
      case _: MaxBy => OMNI_AGGREGATION_TYPE_MAX_BY
      case _: OmniHLLAdapter => OMNI_AGGREGATION_TYPE_APPROX_COUNT_DISTINCT
      case _: CollectSet => OMNI_AGGREGATION_TYPE_COLLECT_SET
      case _: OmniCollectSet => OMNI_AGGREGATION_TYPE_COLLECT_SET
      case _: CollectList => OMNI_AGGREGATION_TYPE_COLLECT_LIST
      case _: OmniCollectList => OMNI_AGGREGATION_TYPE_COLLECT_LIST
      case _: Skewness => OMNI_AGGREGATION_TYPE_SKEWNESS
      case _: Kurtosis => OMNI_AGGREGATION_TYPE_KURTOSIS
      case _: ApproximatePercentile => OMNI_AGGREGATION_TYPE_APPROX_PERCENTILE
      case _: RegrReplacement => OMNI_AGGREGATION_TYPE_REGR_REPLACEMENT
      case _: RegrCount => OMNI_AGGREGATION_TYPE_REGR_COUNT
      case _: RegrSlope => OMNI_AGGREGATION_TYPE_REGR_SLOPE
      case _: RegrIntercept => OMNI_AGGREGATION_TYPE_REGR_INTERCEPT
      case _: RegrR2 => OMNI_AGGREGATION_TYPE_REGR_R2
      case _: RegrSXY => OMNI_AGGREGATION_TYPE_REGR_SXY
      case _ =>
        // Only try class-name resolution for regr aggregates (RegrSXX/RegrSYY may be absent in Spark 3.5).
        // Other aggregates are unchanged: they either match above or throw here.
        if (isRegrAggregateByClassName(agg.aggregateFunction)) {
          getRegrAggFunTypeByClassName(agg.aggregateFunction).get
        } else {
          throw new UnsupportedOperationException(s"Unsupported aggregate function: $agg")
        }
    }
  }

  def toOmniWindowFunType(window: Expression): FunctionType = {
    window match {
      case Rank(_) => OMNI_WINDOW_TYPE_RANK
      case RowNumber() => OMNI_WINDOW_TYPE_ROW_NUMBER
      case PercentRank(_) => OMNI_WINDOW_TYPE_PERCENT_RANK
      case DenseRank(_) => OMNI_WINDOW_TYPE_DENSE_RANK
      case CumeDist() => OMNI_WINDOW_TYPE_CUME_DIST
      case _ => throw new UnsupportedOperationException(s"Unsupported window function: $window")
    }
  }

  def toOmniAggInOutJSonExp(
      attribute: Seq[Expression],
      exprsIndexMap: Map[ExprId, Int]): Array[String] = {
    attribute.map(attr => rewriteToOmniJsonExpressionLiteral(attr, exprsIndexMap)).toArray
  }

  def toOmniAggInOutType(
      attribute: Seq[AttributeReference]): Array[nova.hetu.omniruntime.`type`.DataType] = {
    attribute.map(attr => sparkTypeToOmniType(attr.dataType, attr.metadata)).toArray
  }

  def toOmniAggInOutType(
      dataType: DataType,
      metadata: Metadata = Metadata.empty): Array[nova.hetu.omniruntime.`type`.DataType] = {
    Array[nova.hetu.omniruntime.`type`.DataType](sparkTypeToOmniType(dataType, metadata))
  }

  def sparkTypeToOmniExpType(datatype: DataType): String = {
    datatype match {
      case ByteType => OMNI_BYTE_TYPE
      case ShortType => OMNI_SHOR_TYPE
      case IntegerType => OMNI_INTEGER_TYPE
      case LongType => OMNI_LONG_TYPE
      case DoubleType => OMNI_DOUBLE_TYPE
      case FloatType => OMNI_FLOAT_TYPE
      case BooleanType => OMNI_BOOLEAN_TYPE
      case StringType =>
        // Expression-JSON leaf/return types are VARCHAR by default (closed default). Per-column
        // StringView for leaf references is threaded via metadata in a later step; this bare-type
        // form has no metadata, so it must not emit StringView here.
        OMNI_VARCHAR_TYPE
      case BinaryType => OMNI_BINARY_TYPE
      case DateType => OMNI_DATE_TYPE
      case TimestampType => OMNI_TIMESTAMP_TYPE
      case dt: DecimalType =>
        if (DecimalType.is64BitDecimalType(dt)) {
          OMNI_DECIMAL64_TYPE
        } else {
          OMNI_DECIMAL128_TYPE
        }
      case f: StructType => OMNI_ROW_TYPE
      case m: MapType => OMNI_MAP_TYPE
      case a: ArrayType => OMNI_ARRAY_TYPE
      case NullType => OMNI_BOOLEAN_TYPE
      case _ =>
        throw new UnsupportedOperationException(s"Unsupported datatype: $datatype")
    }
  }

  implicit class JsonObjectExtension(val jsonObject: JsonObject) {
    def addOmniExpJsonType(
        jsonAttributeKey: String,
        datatype: DataType,
        metadata: Metadata = Metadata.empty): JsonObject = {
      val omniTypeIdStr = datatype match {
        case StringType if StringViewToOmniVarcharCast.isPhysicalStringView(metadata) =>
          OMNI_STRING_VIEW_TYPE
        case other => sparkTypeToOmniExpType(other)
      }
      datatype match {
        case StringType =>
          jsonObject
            .put(jsonAttributeKey, omniTypeIdStr.toInt)
            .put("width", DEFAULT_STRING_TYPE_LENGTH)
        case dt: DecimalType =>
          jsonObject
            .put(jsonAttributeKey, omniTypeIdStr.toInt)
            .put("precision", dt.precision)
            .put("scale", dt.scale)
        case a: ArrayType =>
          jsonObject.put(jsonAttributeKey, omniTypeIdStr.toInt)
          a.elementType match {
            case _: ArrayType | _: MapType | _: StructType =>
            case StringType =>
              jsonObject
                .put("elementType", sparkTypeToOmniExpType(StringType).toInt)
                .put("width", DEFAULT_STRING_TYPE_LENGTH)
            case _ =>
              jsonObject.put("elementType", sparkTypeToOmniExpType(a.elementType).toInt)
          }
        case _ =>
          jsonObject.put(jsonAttributeKey, omniTypeIdStr.toInt)
      }
      jsonObject
    }

    def addAll(value: JsonObject): JsonObject = {
      value
        .entrySet()
        .forEach(
          e => {
            jsonObject.put(e.getKey, e.getValue)
          })
      jsonObject
    }

    def put(jsonAttributeKey: String, value: Any): JsonObject = {
      value match {
        case _: String =>
          jsonObject.addProperty(jsonAttributeKey, value.asInstanceOf[String])
        case _: Number =>
          val d = value.asInstanceOf[Number].doubleValue()
          if (java.lang.Double.isInfinite(d) || java.lang.Double.isNaN(d)) {
            throw new UnsupportedOperationException("Forbidden numeric value: " + d)
          }
          jsonObject.addProperty(jsonAttributeKey, value.asInstanceOf[Number])
        case _: Character =>
          jsonObject.addProperty(jsonAttributeKey, value.asInstanceOf[Character])
        case _: Boolean =>
          jsonObject.addProperty(jsonAttributeKey, value.asInstanceOf[Boolean])
        case _: JsonElement =>
          jsonObject.add(jsonAttributeKey, value.asInstanceOf[JsonElement])
        case _ =>
          // subquery存在value为null的场景，保持原有逻辑，value为null不放入
          if (value != null) {
            throw new UnsupportedOperationException("unsupported value type to be json ")
          }
          jsonObject.remove(jsonAttributeKey)
      }
      jsonObject
    }
  }

  implicit class JsonArrayExtension(val jsonArray: JsonArray) {

    def put(value: JsonElement): JsonArray = {
      jsonArray.add(value)
      jsonArray
    }

    def addFromArray(values: Array[JsonElement]): JsonArray = {
      values.foreach(jsonArray.add)
      jsonArray
    }

  }

  def sparkTypeToOmniType(dataType: DataType): Int = {
    sparkTypeToOmniType(dataType, Metadata.empty).getId.ordinal()
  }

  def sparkTypeToOmniType(
      dataType: DataType,
      metadata: Metadata = Metadata.empty): nova.hetu.omniruntime.`type`.DataType = {
    dataType match {
      case ByteType =>
        ByteDataType.BYTE
      case ShortType =>
        ShortDataType.SHORT
      case IntegerType =>
        IntDataType.INTEGER
      case LongType =>
        LongDataType.LONG
      case TimestampType =>
        TimestampDataType.TIMESTAMP
      case DoubleType =>
        DoubleDataType.DOUBLE
      case FloatType =>
        FloatDataType.FLOAT
      case BooleanType =>
        BooleanDataType.BOOLEAN
      case StringType =>
        // Closed default: StringView only when the column's metadata explicitly marks it (set by a
        // data source under the switch, or a whitelisted expression). Unmarked StringType -> VARCHAR.
        if (StringViewToOmniVarcharCast.isPhysicalStringView(metadata)) new StringViewDataType()
        else new VarcharDataType(getStringLength(metadata))
      case BinaryType =>
        new VarBinaryDataType(getStringLength(metadata))
      case DateType =>
        Date32DataType.DATE32
      case dt: DecimalType =>
        if (DecimalType.is64BitDecimalType(dt)) {
          new Decimal64DataType(dt.precision, dt.scale)
        } else {
          new Decimal128DataType(dt.precision, dt.scale)
        }
      case a: ArrayType =>
        new ArrayDataType(sparkTypeToOmniTypeWithComplex(a.elementType))
      case map: MapType =>
        new MapDataType(sparkTypeToOmniTypeWithComplex(map.keyType), sparkTypeToOmniTypeWithComplex(map.valueType))
      case s: StructType =>
        val children = s.fields.map(f => sparkTypeToOmniTypeWithComplex(f.dataType, f.metadata))
        new StructDataType(children)
      case NullType => BooleanDataType.BOOLEAN
      case _ =>
        throw new UnsupportedOperationException(s"Unsupported datatype: $dataType")
    }
  }

  def sparkTypeToOmniTypeWithComplex(dataType: DataType, metadata: Metadata = Metadata.empty):
  nova.hetu.omniruntime.`type`.DataType = {
    dataType match {
      case ByteType =>
        ByteDataType.BYTE
      case ShortType =>
        ShortDataType.SHORT
      case IntegerType =>
        IntDataType.INTEGER
      case LongType =>
        LongDataType.LONG
      case TimestampType =>
        TimestampDataType.TIMESTAMP
      case DoubleType =>
        DoubleDataType.DOUBLE
      case FloatType =>
        FloatDataType.FLOAT
      case BooleanType =>
        BooleanDataType.BOOLEAN
      case StringType =>
        // Closed default: StringView only when the column's metadata explicitly marks it (set by a
        // data source under the switch, or a whitelisted expression). Unmarked StringType -> VARCHAR.
        if (StringViewToOmniVarcharCast.isPhysicalStringView(metadata)) new StringViewDataType()
        else new VarcharDataType(getStringLength(metadata))
      case BinaryType =>
        new VarBinaryDataType(getStringLength(metadata))
      case DateType =>
        Date32DataType.DATE32
      case dt: DecimalType =>
        if (DecimalType.is64BitDecimalType(dt)) {
          new Decimal64DataType(dt.precision, dt.scale)
        } else {
          new Decimal128DataType(dt.precision, dt.scale)
        }
      case a: ArrayType =>
        new ArrayDataType(sparkTypeToOmniTypeWithComplex(a.elementType))
      case m: MapType =>
        new MapDataType(sparkTypeToOmniTypeWithComplex(m.keyType), sparkTypeToOmniTypeWithComplex(m.valueType))
      case s: StructType =>
        val children = s.fields.map(f => sparkTypeToOmniTypeWithComplex(f.dataType, f.metadata))
        val names = s.fields.map(_.name)
        new StructDataType(children, names)
      case NullType =>
        BooleanDataType.BOOLEAN
      case _ =>
        throw new UnsupportedOperationException(s"Unsupported datatype: $dataType")
    }
  }

  /**
   * Omni `DataTypeId` values for JNI/native Parquet and ORC writers: one entry per columnar batch column,
   * same order as `ColumnarBatch` column indices.
   *
   * Invariant (enforced in `com.huawei.boostkit.spark.jni.ParquetColumnarBatchWriter`): `result.length`
   * must equal `batch.numCols()`, and `dataColumnsIds.length` must match when passed to write/splitWrite.
   *
   * Iceberg / Hudi (DSv2): the batch columns are exactly the file write schema; partition keys are derived from
   * those same vectors. Use `perBatchColumnOmniTypeIds(writeSchema)` and set every `dataColumnsIds` entry to true
   * (see `org.apache.gluten.execution.IcebergWriteJniWrapper`).
   *
   * Spark FileFormat (Hive, etc.) with dynamic partitions: the batch includes partition columns plus data
   * columns. Build ids from `allColumns.toStructType` and pass `dataColumnsIds` to skip non-file columns.
   * Delta transactional native Parquet sets the job conf handled by
   * [[org.apache.gluten.execution.DeltaNativeParquetWrite]] so [[org.apache.gluten.datasources.parquet.OmniParquetOutputWriter]]
   * projects to data columns and calls JNI like [[org.apache.gluten.execution.IcebergWriteJniWrapper]] (all-true
   * `dataColumnsIds`).
   */
  def perBatchColumnOmniTypeIds(struct: StructType): Array[Int] =
    struct.fields.map(f => sparkTypeToOmniTypeWithComplex(f.dataType, f.metadata).getId.toValue()).toArray

  def sparkProjectionToOmniJsonProjection(attr: Attribute, colVal: Int): String = {
    val dataType: DataType = attr.dataType
    val metadata = attr.metadata
    val omniDataType: String = sparkTypeToOmniExpType(dataType)
    dataType match {
      case ByteType | ShortType | IntegerType | LongType | DoubleType | FloatType | BooleanType |
          DateType | TimestampType | StructType(_) | MapType(_, _, _) | ArrayType(_, _) =>
        new JsonObject()
          .put("exprType", "FIELD_REFERENCE")
          .put("dataType", omniDataType.toInt)
          .put("colVal", colVal)
          .toString
      case StringType =>
        new JsonObject()
          .put("exprType", "FIELD_REFERENCE")
          .put("dataType", omniDataType.toInt)
          .put("colVal", colVal)
          .put("width", getStringLength(metadata))
          .toString
      case dt: DecimalType =>
        var omniDataType = OMNI_DECIMAL128_TYPE
        if (DecimalType.is64BitDecimalType(dt)) {
          omniDataType = OMNI_DECIMAL64_TYPE
        }
        new JsonObject()
          .put("exprType", "FIELD_REFERENCE")
          .put("dataType", omniDataType.toInt)
          .put("colVal", colVal)
          .put("precision", dt.precision)
          .put("scale", dt.scale)
          .toString
      case _ =>
        throw new UnsupportedOperationException(s"Unsupported datatype: $dataType")
    }
  }

  private def getStringLength(metadata: Metadata): Int = {
    var width = DEFAULT_STRING_TYPE_LENGTH
    if (getRawTypeString(metadata).isDefined) {
      val CHAR_TYPE = """char\(\s*(\d+)\s*\)""".r
      val VARCHAR_TYPE = """varchar\(\s*(\d+)\s*\)""".r
      val stringOrigDefine = getRawTypeString(metadata).get
      stringOrigDefine match {
        case CHAR_TYPE(length) => width = length.toInt
        case VARCHAR_TYPE(length) => width = length.toInt
        case _ =>
      }
    }
    width
  }

  def procCaseWhenExpression(caseWhen: CaseWhen, exprsIndexMap: Map[ExprId, Int]): JsonObject = {
    // Emit SWITCH_GENERAL (the omni SwitchExpr) instead of a nested-IF chain so
    // the native side evaluates CASE lazily with its optimized switch evaluator
    // (shrinking row sets, null propagation, EQ(field, const) fast path).
    // Format consumed by JSONParser::ParseJSONSwitchGeneral:
    //   {"exprType":"SWITCH_GENERAL","returnType":R,"numOfCases":N,
    //    "Case1":{"when":<cond>,"result":<res>},...,"else":<else>}
    // A StringView CASE declares a type-26 result and emits every result and the else as
    // StringView, so the native merge sees one physical type.
    val stringViewOutput = caseWhenProducesStringView(caseWhen)
    val outputMetadata =
      if (stringViewOutput) StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty)
      else Metadata.empty
    val jsonObject = new JsonObject()
      .put("exprType", "SWITCH_GENERAL")
      .addOmniExpJsonType("returnType", caseWhen.dataType, outputMetadata)
      .put("numOfCases", caseWhen.branches.length)
    var elseValue = caseWhen.elseValue
    if (elseValue.isEmpty) {
      elseValue = Some(Literal(null, caseWhen.dataType))
    }
    for (i <- caseWhen.branches.indices) {
      val caseJson = new JsonObject()
        .put(
          "when",
          rewriteToOmniJsonExpressionLiteralJsonObject(caseWhen.branches(i)._1, exprsIndexMap))
        .put(
          "result",
          rewriteCaseWhenValue(caseWhen.branches(i)._2, exprsIndexMap, stringViewOutput))
      jsonObject.put("Case" + (i + 1), caseJson)
    }
    jsonObject.put("else", rewriteCaseWhenValue(elseValue.get, exprsIndexMap, stringViewOutput))
    jsonObject
  }

  def toOmniJoinType(joinType: JoinType): nova.hetu.omniruntime.constants.JoinType = {
    joinType match {
      case FullOuter =>
        OMNI_JOIN_TYPE_FULL
      case Inner =>
        OMNI_JOIN_TYPE_INNER
      case LeftOuter =>
        OMNI_JOIN_TYPE_LEFT
      case RightOuter =>
        OMNI_JOIN_TYPE_RIGHT
      case LeftSemi =>
        OMNI_JOIN_TYPE_LEFT_SEMI
      case LeftAnti =>
        OMNI_JOIN_TYPE_LEFT_ANTI
      case ExistenceJoin(_) =>
        OMNI_JOIN_TYPE_EXISTENCE
      case _ =>
        throw new UnsupportedOperationException(s"Join-type[$joinType] is not supported.")
    }
  }

  def toOmniBuildSide(buildSide: BuildSide): nova.hetu.omniruntime.constants.BuildSide = {
    buildSide match {
      case BuildLeft =>
        BUILD_LEFT
      case BuildRight =>
        BUILD_RIGHT
      case _ =>
        throw new UnsupportedOperationException(s"Build-Side[$buildSide] is not supported.")
    }
  }

  def isSimpleColumn(expr: String): Boolean = {
    val indexOfExprType = expr.indexOf("exprType")
    val lastIndexOfExprType = expr.lastIndexOf("exprType")
    if (
      indexOfExprType != -1 && indexOfExprType == lastIndexOfExprType
      && (expr.contains("FIELD_REFERENCE") || expr.contains("LITERAL"))
    ) {
      return true
    }
    false
  }

  def isSimpleColumnForAll(exprArr: Array[String]): Boolean = {
    for (expr <- exprArr) {
      if (!isSimpleColumn(expr)) {
        return false
      }
    }
    true
  }

  def isSimpleProjectForAll(project: NamedExpression): Boolean = {
    project match {
      case attribute: AttributeReference =>
        true
      case alias: Alias =>
        alias.child.isInstanceOf[AttributeReference]
      case _ =>
        false
    }
  }

  def isSimpleExpression(expr: Expression): Boolean = {
    expr match {
      case attribute: AttributeReference =>
        true
      case alias: Alias =>
        alias.child.isInstanceOf[AttributeReference]
      case _ =>
        false
    }
  }

  def isAllSimpleExpression(exprs: Seq[Expression]): Boolean = {
    for (expr <- exprs) {
      if (!isSimpleExpression(expr)) {
        return false
      }
    }
    true
  }

  def getExprIdFromExpressions(exprs: Seq[Expression]): ArrayBuffer[ExprId] = {
    var ret = ArrayBuffer[ExprId]()
    for (expr <- exprs) {
      expr match {
        case attributeReference: AttributeReference =>
          ret += attributeReference.exprId
        case alias: Alias =>
          alias.child match {
            case attr: AttributeReference => ret += attr.exprId
            case _ =>
              throw new UnsupportedOperationException(s"Unsupported Expression")
          }
        case _ =>
          throw new UnsupportedOperationException(s"Unsupported Expression")
      }
    }
    ret
  }
}
