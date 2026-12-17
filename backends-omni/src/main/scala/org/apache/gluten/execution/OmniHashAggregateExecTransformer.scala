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

import com.google.protobuf.StringValue
import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.expression.{OmniExpressionAdaptor, OmniRegrMeasureBuilder}
import org.apache.gluten.expression.OmniExpressionAdaptor.{sparkTypeToOmniTypeWithComplex, toOmniAggFunType}
import org.apache.gluten.expression.aggregate.{OmniHLLAdapter,OmniCollectSet, OmniCollectList}
import org.apache.gluten.expression.{AggregateFunctionsBuilder, ConverterUtils, ExpressionConverter}
import org.apache.gluten.extension.{HashAggEligibility, ValidationResult}
import org.apache.gluten.substrait.`type`.{TypeBuilder, TypeNode}
import org.apache.gluten.substrait.expression.{AggregateFunctionNode, ExpressionBuilder, ExpressionNode}
import org.apache.gluten.substrait.extensions.{AdvancedExtensionNode, ExtensionBuilder}
import org.apache.gluten.substrait.rel.{RelBuilder, RelNode}
import org.apache.gluten.substrait.{AggregationParams, SubstraitContext}
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.spark.sql.catalyst.expressions.aggregate._

import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, NamedExpression}

import org.apache.spark.internal.Logging

import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.expression.UDFResolver
import org.apache.spark.sql.hive.HiveUDAFInspector
import org.apache.spark.sql.types._

import java.util.{ArrayList => JArrayList, List => JList}
import scala.collection.JavaConverters._

abstract class HashAggregateExecTransformer(
    requiredChildDistributionExpressions: Option[Seq[Expression]],
    groupingExpressions: Seq[NamedExpression],
    aggregateExpressions: Seq[AggregateExpression],
    aggregateAttributes: Seq[Attribute],
    initialInputBufferOffset: Int,
    resultExpressions: Seq[NamedExpression],
    child: SparkPlan)
  extends HashAggregateExecBaseTransformer(
    requiredChildDistributionExpressions,
    groupingExpressions,
    aggregateExpressions,
    aggregateAttributes,
    initialInputBufferOffset,
    resultExpressions,
    child) {

  override def output: Seq[Attribute] = {
    // TODO: We should have a check to make sure the returned schema actually matches the output
    //  data. Since "resultExpressions" is not actually in used by Velox.
    super.output
  }

  override protected def doTransform(context: SubstraitContext): TransformContext = {
    val childCtx = child.asInstanceOf[TransformSupport].transform(context)

    val aggParams = new AggregationParams
    val operatorId = context.nextOperatorId(this.nodeName)
    val relNode = getAggRel(context, operatorId, aggParams, childCtx.root)
    TransformContext(output, relNode)
  }

  // Create aggregate function node and add to list.
  private def addFunctionNode(
      args: java.lang.Object,
      aggregateFunction: AggregateFunction,
      childrenNodeList: JList[ExpressionNode],
      aggregateMode: AggregateMode,
      aggregateNodeList: JList[AggregateFunctionNode],
      regrOverrideName: Option[String] = None): Unit = {
    def addFunctionNodeWithAggFunctionInputAggBuf(): Unit = {
      val aggFunctionInputAggBufferAttributeFTuple = aggregateFunction.inputAggBufferAttributes
        .map {
          expr =>
            validDataType(expr.dataType)
            (ConverterUtils.getTypeNode(expr.dataType, expr.nullable), expr.name)
        }
        .foldLeft((new JArrayList[TypeNode](), new JArrayList[String]()))(
          (left, right) => {
            left._1.add(right._1)
            left._2.add(right._2)
            left
          })
      val functionId = regrOverrideName match {
        case Some(name) =>
          val inputTypes = aggregateMode match {
            case Partial | Complete => OmniRegrMeasureBuilder.regrSxxSyyPartialInputTypes
            case _ => aggregateFunction.inputAggBufferAttributes.map(_.dataType)
          }
          AggregateFunctionsBuilder.createWithName(args, name, inputTypes)
        case None =>
          OmniAggregateFunctionsBuilder.create(args, aggregateFunction, aggregateMode)
      }
      aggregateNodeList.add(
        ExpressionBuilder.makeAggregateFunction(
          functionId,
          childrenNodeList,
          modeToKeyWord(aggregateMode),
          TypeBuilder.makeStruct(
            false,
            aggFunctionInputAggBufferAttributeFTuple._1,
            aggFunctionInputAggBufferAttributeFTuple._2)
        ))
    }

    aggregateMode match {
      case Partial | PartialMerge =>
        addFunctionNodeWithAggFunctionInputAggBuf()
      case Final | Complete =>
        validDataType(aggregateFunction.dataType)
        val functionId = regrOverrideName match {
          case Some(name) =>
            val inputTypes = if (aggregateMode == Complete) OmniRegrMeasureBuilder.regrSxxSyyPartialInputTypes
            else aggregateFunction.inputAggBufferAttributes.map(_.dataType)
            AggregateFunctionsBuilder.createWithName(args, name, inputTypes)
          case None =>
            OmniAggregateFunctionsBuilder.create(args, aggregateFunction, aggregateMode)
        }
        aggregateNodeList.add(
          ExpressionBuilder.makeAggregateFunction(
            functionId,
            childrenNodeList,
            modeToKeyWord(aggregateMode),
            ConverterUtils.getTypeNode(aggregateFunction.dataType, aggregateFunction.nullable)
          )
        )
      case other =>
        throw new UnsupportedOperationException(s"$other mode is not supported in Omni backend")
    }
  }

  protected def checkAggFuncSupport(agg: AggregateExpression,
                                             mode: AggregateMode): Boolean = {
    val alwaysSupported = Set(
      classOf[Sum], classOf[Min], classOf[Max], classOf[Count], classOf[MinBy], classOf[MaxBy],
      classOf[Average], classOf[First], classOf[Last], classOf[StddevSamp], classOf[StddevPop],
      classOf[VarianceSamp], classOf[VariancePop], classOf[BloomFilterAggregate],
      classOf[BitAndAgg], classOf[BitOrAgg], classOf[BitXorAgg], classOf[OmniHLLAdapter],
      classOf[Corr], classOf[CovPopulation], classOf[CovSample], classOf[CollectSet], classOf[OmniCollectSet],
      classOf[CollectList], classOf[OmniCollectList], classOf[Skewness], classOf[Kurtosis], classOf[ApproximatePercentile],
      classOf[RegrReplacement],
      classOf[RegrCount], classOf[RegrSlope], classOf[RegrIntercept], classOf[RegrR2],
      classOf[RegrSXY],
    )

    var completeOnlySupported = Set(
      classOf[Sum], classOf[Min], classOf[Max], classOf[Count],
      classOf[Average], classOf[First], classOf[Last], classOf[ApproximatePercentile],
      classOf[CollectList], classOf[OmniCollectList],
      classOf[CollectSet], classOf[OmniCollectSet],
    )

    val supported = mode match {
      case Final | PartialMerge | Partial => alwaysSupported
      case Complete => completeOnlySupported
      case other => Set.empty[Class[_]]
    }

    // The native collect buffer does not keep the NULL elements of a nested complex value
    // (array<array<..>>, array<map<..>>, array<struct<..>>); they come back as the element type
    // default value instead of NULL. Fall back to Spark for such collect aggregates.
    def isNestedComplexType(dataType: DataType): Boolean = dataType match {
      case _: ArrayType | _: MapType | _: StructType => true
      case _ => false
    }

    agg.aggregateFunction match {
      case func @ (_: CollectList | _: OmniCollectList | _: CollectSet | _: OmniCollectSet)
        if func.children.exists(child => isNestedComplexType(child.dataType)) =>
        return false
      case _ =>
    }

    child.output.zipWithIndex.foreach {
      case (attr, _) =>
        sparkTypeToOmniTypeWithComplex(attr.dataType, attr.metadata)
    }

    def isRegisteredHiveUdaf: Boolean = {
      HiveUDAFInspector.getUDAFClassName(agg.aggregateFunction) match {
        case Some(udafClass) => UDFResolver.UDAFNames.contains(udafClass)
        case None => false
      }
    }

    if (supported.exists(_.isInstance(agg.aggregateFunction)) ||
      SparkShimLoader.getSparkShims.isTrySum(agg.aggregateFunction)) {
      agg.aggregateFunction match {
        case ap: ApproximatePercentile =>
          if (!OmniExpressionAdaptor.isApproxPercentileValueTypeSupportedByOmni(ap.children.head)) {
            false
          } else {
            toOmniAggFunType(agg)
            true
          }
        case _ =>
          toOmniAggFunType(agg)
          true
      }
    } else if (OmniExpressionAdaptor.isRegrAggregateByClassName(agg.aggregateFunction)) {
      toOmniAggFunType(agg)
      true
    } else if (isRegisteredHiveUdaf) {
      // Dynamic UDAFs are resolved by OmniAggregateFunctionsBuilder while building Substrait.
      // They are not part of the static OmniExpressionAdaptor.toOmniAggFunType table.
      true
    } else {
      false
    }
  }

  override protected def doValidateInternal(): ValidationResult = {
    val substraitContext = new SubstraitContext
    val operatorId = substraitContext.nextOperatorId(this.nodeName)
    val aggParams = new AggregationParams
    val relNode = getAggRel(substraitContext, operatorId, aggParams, null, validation = true)

    def doValidateInput(input: Seq[Attribute]): ValidationResult = {
      var info = ""
      input.map(_.dataType).foreach {
        dataType =>
          if (BackendsApiManager.getValidatorApiInstance.doSchemaValidate(dataType).isDefined) {
            info += s"Unsupported expr source datatype: $dataType \n"
          }
      }
      if (info.nonEmpty) {
        ValidationResult.failed(info)
      } else {
        ValidationResult.succeeded
      }
    }

    val inputValidateResult = doValidateInput(child.output)
    if (!inputValidateResult.ok()) {
      return inputValidateResult
    }

    val unsupportedAggExprs = aggregateAttributes.filterNot(attr => checkType(attr.dataType))
    if (unsupportedAggExprs.nonEmpty) {
      return ValidationResult.failed(
        "Found unsupported data type in aggregation expression: " +
          unsupportedAggExprs
            .map(attr => s"${attr.name}#${attr.exprId.id}:${attr.dataType}")
            .mkString(", "))
    }
    // The native aggregation rebuilds the group key vectors, which does not keep the NULL
    // elements of a nested array group key (e.g. array<array<int>>); they come back as the
    // element type default value. Fall back to Spark for such group keys.
    val nestedArrayGroupKeys = groupingExpressions.filter(e => hasNestedArrayType(e.dataType))
    if (nestedArrayGroupKeys.nonEmpty) {
      return ValidationResult.failed(
        "Omni hash aggregation does not keep the NULL elements of nested array group keys: " +
          nestedArrayGroupKeys.map(e => s"${e.name}#${e.exprId.id}:${e.dataType}").mkString(", "))
    }
    val unsupportedGroupExprs = groupingExpressions.filterNot(attr => checkType(attr.dataType))
    if (unsupportedGroupExprs.nonEmpty) {
      return ValidationResult.failed(
        "Found unsupported data type in grouping expression: " +
          unsupportedGroupExprs
            .map(attr => s"${attr.name}#${attr.exprId.id}:${attr.dataType}")
            .mkString(", "))
    }
    aggregateExpressions.foreach {
      expr =>
        if (!checkAggFuncModeSupport(expr.aggregateFunction, expr.mode)) {
          return ValidationResult.failed(
            s"Unsupported aggregate mode: ${expr.mode} for ${expr.aggregateFunction.prettyName}")
        }
    }

    aggregateExpressions.foreach {
      expr =>
        if (!checkAggFuncSupport(expr, expr.mode)) {
          val vt = expr.aggregateFunction.children.headOption.map(_.dataType.toString).getOrElse("?")
          return ValidationResult.failed(
            s"Unsupported aggregate for Omni: ${expr.mode} ${expr.aggregateFunction.prettyName} (value type $vt)")
        }
    }

    doNativeValidation(substraitContext, relNode)
  }

  private def hasNestedArrayType(dataType: DataType): Boolean = dataType match {
    case ArrayType(elementType, _) =>
      elementType match {
        case _: ArrayType | _: MapType | _: StructType => true
        case other => hasNestedArrayType(other)
      }
    case MapType(keyType, valueType, _) =>
      hasNestedArrayType(keyType) || hasNestedArrayType(valueType)
    case StructType(fields) => fields.exists(field => hasNestedArrayType(field.dataType))
    case _ => false
  }

  protected override def checkType(dataType: DataType): Boolean = {
    dataType match {
      case ByteType | ShortType | IntegerType | LongType | TimestampType | DoubleType | BooleanType |
           StringType | DateType | NullType | FloatType | BinaryType => true
      case _: DecimalType => true
      case _: ArrayType => true
      case _: MapType => true
      case _: StructType => true
      case _ => false
    }
  }

  private def validDataType(dataType: DataType): Unit = {
    if (BackendsApiManager.getValidatorApiInstance.doSchemaValidate(dataType).isDefined) {
      throw new UnsupportedOperationException(
        s"Unsupported agg function output datatype: $dataType")
    }
  }

  /**
   * Create and return the Rel for the this aggregation.
   *
   * @param context
   * the Substrait context
   * @param operatorId
   * the operator id
   * @param aggParams
   * the params for aggregation mainly used for metrics updating
   * @param input
   * tht input rel node
   * @param validation
   * whether this is for native validation
   * @return
   * the rel node for this aggregation
   */
  override protected def getAggRel(
      context: SubstraitContext,
      operatorId: Long,
      aggParams: AggregationParams,
      input: RelNode = null,
      validation: Boolean = false): RelNode = {
    val originalInputAttributes = child.output
    val aggRel = getAggRelInternal(context, originalInputAttributes, operatorId, input, validation)
    context.registerAggregationParam(operatorId, aggParams)
    aggRel
  }

  protected def allowFlush: Boolean = false

  def mixedInputExpected: Boolean = false

  def mixedOutputEnabled: Boolean = false

  private def getAggRelInternal(
      context: SubstraitContext,
      originalInputAttributes: Seq[Attribute],
      operatorId: Long,
      input: RelNode = null,
      validation: Boolean): RelNode = {
    val args = context.registeredFunction
    // Get the grouping nodes.
    // Use 'child.output' as based Seq[Attribute], the originalInputAttributes
    // may be different for each backend.
    val groupingList = groupingExpressions
      .map(
        ExpressionConverter
          .replaceWithExpressionTransformer(_, child.output)
          .doTransform(args))
      .asJava
    // Get the aggregate function nodes.
    val aggFilterList = new JArrayList[ExpressionNode]()
    val aggregateFunctionList = new JArrayList[AggregateFunctionNode]()
    aggregateExpressions.foreach(
      aggExpr => {
        if (aggExpr.filter.isDefined) {
          val exprNode = ExpressionConverter
            .replaceWithExpressionTransformer(aggExpr.filter.get, child.output)
            .doTransform(args)
          aggFilterList.add(exprNode)
        } else {
          // The number of filters should be aligned with that of aggregate functions.
          aggFilterList.add(null)
        }
        val aggregateFunc = aggExpr.aggregateFunction
        val regrOverride = OmniRegrMeasureBuilder.getRegrReplacementOverride(aggregateFunc)
        val childrenNodes = aggExpr.mode match {
          case Partial | Complete =>
            regrOverride match {
              case Some((_, Some(partialExprs))) =>
                partialExprs.toList.map(
                  expr =>
                    ExpressionConverter
                      .replaceWithExpressionTransformer(expr, originalInputAttributes)
                      .doTransform(args))
              case _ =>
                if (aggregateFunc.isInstanceOf[RegrReplacement]) {
                  val valueExpr =
                    OmniRegrMeasureBuilder.extractRegrReplacementPartialValueExpr(
                      aggregateFunc.children.head)
                  List(
                    ExpressionConverter
                      .replaceWithExpressionTransformer(valueExpr, originalInputAttributes)
                      .doTransform(args))
                } else {
                  aggregateFunc.children.toList.map(
                    expr =>
                      ExpressionConverter
                        .replaceWithExpressionTransformer(expr, originalInputAttributes)
                        .doTransform(args))
                }
            }
          case PartialMerge | Final =>
            aggregateFunc.inputAggBufferAttributes.toList.map(
              attr => {
                ExpressionConverter
                  .replaceWithExpressionTransformer(attr, originalInputAttributes)
                  .doTransform(args)
              })
          case other =>
            throw new UnsupportedOperationException(s"$other not supported.")
        }
        addFunctionNode(
          args,
          aggregateFunc,
          childrenNodes.asJava,
          aggExpr.mode,
          aggregateFunctionList,
          regrOverride.map { case (name, _) => name })
      })

    val extensionNode = getAdvancedExtension(validation, originalInputAttributes)
    RelBuilder.makeAggregateRel(
      input,
      groupingList,
      aggregateFunctionList,
      aggFilterList,
      extensionNode,
      context,
      operatorId)
  }

  private def getAdvancedExtension(
      validation: Boolean = false,
      originalInputAttributes: Seq[Attribute] = Seq.empty): AdvancedExtensionNode = {
    val enhancement = if (validation) {
      // Use a extension node to send the input types through Substrait plan for validation.
      val inputTypeNodeList = originalInputAttributes
        .map(attr => ConverterUtils.getTypeNode(attr.dataType, attr.nullable))
        .asJava
      BackendsApiManager.getTransformerApiInstance.packPBMessage(
        TypeBuilder.makeStruct(false, inputTypeNodeList).toProtobuf)
    } else {
      null
    }

    val allowFlushStr = if (allowFlush) "1" else "0"
    val mixedInputStr = if (mixedInputExpected) "1" else "0"
    val mixedOutputStr = if (mixedOutputEnabled) "1" else "0"
    val sortedAggStr = if (isSortAggregation) "1" else "0"
    val str = s"allowFlush=$allowFlushStr\nmixedInput=$mixedInputStr\nmixedOutput=$mixedOutputStr\nisSorted=$sortedAggStr\n"
    val optimization =
      BackendsApiManager.getTransformerApiInstance.packPBMessage(
        StringValue.newBuilder.setValue(str).build)
    ExtensionBuilder.makeAdvancedExtension(optimization, enhancement)
  }

  def isStreaming: Boolean = false

  def numShufflePartitions: Option[Int] = Some(0)
}

case class OmniAdaptiveHashAggregateExecTransformer(
  requiredChildDistributionExpressions: Option[Seq[Expression]],
  groupingExpressions: Seq[NamedExpression],
  aggregateExpressions: Seq[AggregateExpression],
  aggregateAttributes: Seq[Attribute],
  initialInputBufferOffset: Int,
  resultExpressions: Seq[NamedExpression],
  child: SparkPlan,
  override val mixedInputExpected: Boolean = false,
  override val mixedOutputEnabled: Boolean = false)
  extends HashAggregateExecTransformer(
    requiredChildDistributionExpressions,
    groupingExpressions,
    aggregateExpressions,
    aggregateAttributes,
    initialInputBufferOffset,
    resultExpressions,
    child)
  with Logging {

  override protected def allowFlush: Boolean = true

  override def withMixedOutputEnabled(enabled: Boolean): HashAggregateExecBaseTransformer = {
    if (!enabled) { return this }
    val shouldEnable = HashAggEligibility.isMixedStorageEnabled &&
      aggregateExpressions.forall(p => p.mode == Partial || p.mode == PartialMerge) &&
      !groupingExpressions.exists(_.dataType.isInstanceOf[MapType]) &&
      !HashAggEligibility.isAggInputAlreadyDistributedWithAggKeys(this)
    if (!shouldEnable) {
      logWarning(s"Mixed storage not enabled for ${nodeName}: conditions not met in withMixedOutputEnabled")
    }
    if (shouldEnable != mixedOutputEnabled) {
      copy(mixedOutputEnabled = shouldEnable)
    } else {
      this
    }
  }

  override def simpleString(maxFields: Int): String =
    s"OmniAdaptive${super.simpleString(maxFields)}"

  override def verboseString(maxFields: Int): String =
    s"OmniAdaptive${super.verboseString(maxFields)}"

  override protected def withNewChildInternal(newChild: SparkPlan): HashAggregateExecTransformer = {
    val newAggregate = copy(child = newChild)
    newAggregate.setSortAggregation(isSortAggregation)
    newAggregate
  }
}

case class OmniHashAggregateExecTransformer(
  requiredChildDistributionExpressions: Option[Seq[Expression]],
  groupingExpressions: Seq[NamedExpression],
  aggregateExpressions: Seq[AggregateExpression],
  aggregateAttributes: Seq[Attribute],
  initialInputBufferOffset: Int,
  resultExpressions: Seq[NamedExpression],
  child: SparkPlan,
  override val mixedInputExpected: Boolean = false,
  override val mixedOutputEnabled: Boolean = false)
  extends HashAggregateExecTransformer(
    requiredChildDistributionExpressions,
    groupingExpressions,
    aggregateExpressions,
    aggregateAttributes,
    initialInputBufferOffset,
    resultExpressions,
    child)
  with Logging {

  override protected def allowFlush: Boolean = false

  override def withMixedOutputEnabled(enabled: Boolean): HashAggregateExecBaseTransformer = {
    if (!enabled) { return this }
    val shouldEnable = HashAggEligibility.isMixedStorageEnabled &&
      aggregateExpressions.forall(p => p.mode == Partial || p.mode == PartialMerge) &&
      !groupingExpressions.exists(_.dataType.isInstanceOf[MapType]) &&
      !HashAggEligibility.isAggInputAlreadyDistributedWithAggKeys(this)
    if (!shouldEnable) {
      logWarning(s"Mixed storage not enabled for ${nodeName}: conditions not met in withMixedOutputEnabled")
    }
    if (shouldEnable != mixedOutputEnabled) {
      copy(mixedOutputEnabled = shouldEnable)
    } else {
      this
    }
  }

  override def simpleString(maxFields: Int): String =
    s"Omni${super.simpleString(maxFields)}"

  override def verboseString(maxFields: Int): String =
    s"Omni${super.verboseString(maxFields)}"

  override protected def withNewChildInternal(newChild: SparkPlan): HashAggregateExecTransformer = {
    val newAggregate = copy(child = newChild)
    newAggregate.setSortAggregation(isSortAggregation)
    newAggregate
  }
}
