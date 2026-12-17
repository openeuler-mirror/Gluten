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
package org.apache.gluten.backendsapi.omni

import org.apache.gluten.backendsapi.SparkPlanExecApi
import org.apache.commons.lang3.ClassUtils
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution._
import org.apache.gluten.expression.{
  ExpressionConverter,
  ExpressionMappings,
  ExpressionNames,
  ExpressionTransformer,
  GenericExpressionTransformer,
  LiteralTransformer,
  OmniAliasTransformer,
  OmniFromUnixTimeTransformer,
  OmniGetStructFieldTransformer,
  OmniHashExpressionTransformer,
  OmniRLikePattern,
  OmniUnixTimestampTransformer,
  Sig}
import org.apache.gluten.expression.aggregate.OmniHLLAdapter
import org.apache.gluten.extension.columnar.FallbackTags
import org.apache.spark.{ShuffleDependency, SparkException}
import org.apache.spark.rdd.RDD
import org.apache.spark.serializer.Serializer
import org.apache.spark.shuffle.{GenShuffleWriterParameters, GlutenShuffleWriterWrapper, OmniColumnarBatchSerializer, OmniColumnarShuffleWriter, OmniShuffleUtil}
import org.apache.spark.sql.catalyst.catalog.BucketSpec
import org.apache.spark.sql.catalyst.catalog.CatalogTypes.TablePartitionSpec
import org.apache.spark.sql.catalyst.expressions.{ArrayExists, ArrayFilter, ArrayForAll, ArrayTransform, Attribute, BloomFilterMightContain, Cast, DateDiff, ElementAt, Expression, FromUnixTime, Generator, GetMapValue, GetStructField, HashExpression, IsNotNull, LambdaFunction, Like, MapFilter, Md5, NamedExpression, PosExplode, PythonUDF, SortOrder, UnixTimestamp, Uuid}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, ApproximatePercentile, CollectList, CollectSet, BloomFilterAggregate, MaxBy, MinBy, BitAndAgg, BitOrAgg, BitXorAgg, Skewness, Kurtosis, RegrCount, RegrSlope, RegrIntercept, RegrR2, RegrSXY, RegrReplacement}
import org.apache.spark.sql.catalyst.optimizer.BuildSide
import org.apache.spark.sql.catalyst.plans.JoinType
import org.apache.spark.sql.catalyst.plans.physical.{AllTuples, BroadcastMode, Partitioning}
import org.apache.spark.sql.execution.{ColumnarWriteFilesExec, FileSourceScanExec, GenerateExec, OmniColumnarShuffleExchangeExec, OmniColumnarWriteFilesExec, OmniExecUtil, SparkPlan}
import org.apache.spark.sql.execution.datasources.{FileFormat, HadoopFsRelation}
import org.apache.spark.sql.execution.python.OmniEvalPythonExecTransformer
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.execution.joins.BuildSideRelation
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.window.WindowGroupLimitMode
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.gluten.datasources.orc.OmniOrcFileFormat
import org.apache.gluten.datasources.parquet.OmniParquetFileFormat
import org.apache.gluten.datasources.text.OmniTextFileFormat
import org.apache.gluten.datasources.text.OmniCsvFileFormat
import org.apache.spark.sql.execution.datasources.csv.CSVFileFormat
import org.apache.gluten.exception.GlutenNotSupportException
import org.apache.gluten.expression.ExpressionConverter.replaceWithExpressionTransformer
import org.apache.gluten.expression.aggregate.{OmniCollectList, OmniCollectSet}
import org.apache.gluten.extension.PushDownFilterToOmniScan
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.spark.sql.hive.OmniHiveTableScanExecTransformer
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.datasources.orc.OrcFileFormat
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.hive.{OmniHiveUDFTransformer, OmniScalaUDFTransformer}
import org.apache.spark.sql.execution.datasources.text.TextFileFormat
import org.apache.spark.sql.types._
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.expression.UserDefinedAggregateFunction
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.unsafe.types.CalendarInterval

import java.time.ZoneOffset

class OmniSparkPlanExecApi extends SparkPlanExecApi {

  override def castThrowsOnFailure(cast: Cast): Boolean = {
    if (OmniSparkPlanExecApi.isStringToTimestampCast(cast)) {
      if (!cast.timeZoneId.contains(SQLConf.get.sessionLocalTimeZone)) {
        throw new GlutenNotSupportException("Timestamp cast uses a different timezone from the session")
      }
      cast.ansiEnabled && !cast.isTryCast
    } else {
      super.castThrowsOnFailure(cast)
    }
  }

  override def customExpressionConverterClasses: Set[Class[_]] =
    OmniSparkPlanExecApi.customExpressionConverterClasses + classOf[RLike]

  override def extraExpressionMappings: Seq[Sig] = {
    Seq(
      Sig[BloomFilterMightContain](ExpressionNames.MIGHT_CONTAIN),
      Sig[BloomFilterAggregate](ExpressionNames.BLOOM_FILTER_AGG),
      Sig[BitAndAgg](ExpressionNames.BIT_AND_AGG),
      Sig[BitOrAgg](ExpressionNames.BIT_OR_AGG),
      Sig[BitXorAgg](ExpressionNames.BIT_XOR_AGG),
      Sig[MinBy](ExpressionNames.MIN_BY),
      Sig[MaxBy](ExpressionNames.MAX_BY),
      Sig[OmniHLLAdapter](ExpressionNames.APPROX_DISTINCT),
      Sig[CollectSet](ExpressionNames.COLLECT_SET),
      Sig[OmniCollectSet](ExpressionNames.COLLECT_SET),
      Sig[CollectList](ExpressionNames.COLLECT_LIST),
      Sig[OmniCollectList](ExpressionNames.COLLECT_LIST),
      Sig[Skewness](ExpressionNames.SKEWNESS),
      Sig[Kurtosis](ExpressionNames.KURTOSIS),
      Sig[ApproximatePercentile](ExpressionNames.APPROX_PERCENTILE),
      Sig[RegrCount](ExpressionNames.REGR_COUNT),
      Sig[RegrSlope](ExpressionNames.REGR_SLOPE),
      Sig[RegrIntercept](ExpressionNames.REGR_INTERCEPT),
      Sig[RegrR2](ExpressionNames.REGR_R2),
      Sig[RegrSXY](ExpressionNames.REGR_SXY),
      Sig[RegrReplacement](ExpressionNames.REGR_REPLACEMENT),
      Sig[UserDefinedAggregateFunction](ExpressionNames.UDAF_PLACEHOLDER),
    )
  }

  /**
   * Generate FilterExecTransformer.
   *
   * @param condition
   *   : the filter condition
   * @param child
   *   : the child of FilterExec
   * @return
   *   the transformer of FilterExec
   */
  override def genFilterExecTransformer(
      condition: Expression,
      child: SparkPlan): FilterExecTransformerBase = {
    FilterExecTransformer(condition, child)
  }

  override def genMapFilterTransformer(
      substraitExprName: String,
      argument: ExpressionTransformer,
      function: ExpressionTransformer,
      expr: MapFilter): ExpressionTransformer =
    GenericExpressionTransformer(substraitExprName, Seq(argument, function), expr)

  override def genStringToMapTransformer(
      substraitExprName: String,
      children: Seq[ExpressionTransformer],
      expr: Expression): ExpressionTransformer = {
    val mapKeyDedupPolicy = SQLConf.get.getConf(SQLConf.MAP_KEY_DEDUP_POLICY).toString
    val isLastWin =
      if (mapKeyDedupPolicy == SQLConf.MapKeyDedupPolicy.LAST_WIN.toString) {
        true
      } else if (mapKeyDedupPolicy == SQLConf.MapKeyDedupPolicy.EXCEPTION.toString) {
        false
      } else {
        throw new GlutenNotSupportException(
          s"Unsupported ${SQLConf.MAP_KEY_DEDUP_POLICY.key}: $mapKeyDedupPolicy")
      }
    GenericExpressionTransformer(
      substraitExprName,
      if (isLastWin) children :+ LiteralTransformer(true) else children,
      expr)
  }

  override def genProjectExecTransformer(
      projectList: Seq[NamedExpression],
      child: SparkPlan): ProjectExecTransformer = {
    val rewritten = projectList.map(_.transformDown {
      // TypeOf reads the resolved input type without evaluating the input value.
      case typeOf: TypeOf => Literal(typeOf.child.dataType.catalogString)
    }.asInstanceOf[NamedExpression])
    super.genProjectExecTransformer(rewritten, child)
  }

  /**
   * Generate Alias transformer
   *
   * @return
   *   a transformer for alias
   */
  override def genAliasTransformer(
      substraitExprName: String,
      child: ExpressionTransformer,
      original: Expression): ExpressionTransformer =
    OmniAliasTransformer(substraitExprName, child, original)

  /**
   * Generate FromUnixTime transformer
   *
   * @return
   *   a transformer for fromUnixTime
   */
  override def genFromUnixTimeTransformer(
      substraitExprName: String,
      children: Seq[ExpressionTransformer],
      original: FromUnixTime): ExpressionTransformer =
    OmniFromUnixTimeTransformer(substraitExprName, children, original)

  override def genUnixTimestampTransformer(
      substraitExprName: String,
      children: Seq[ExpressionTransformer],
      original: UnixTimestamp): ExpressionTransformer =
    OmniUnixTimestampTransformer(substraitExprName, children, original)

  override def genTryArithmeticTransformer(
      tryArithmeticExprName: String,
      left: ExpressionTransformer,
      right: ExpressionTransformer,
      original: Expression,
      checkArithmeticExprName: String): ExpressionTransformer = {
    // ExpressionConverter calls this entry only after resolving an effective TRY
    // context. An ANSI child introduced by Spark's implicit cast is the checked
    // computation protected by TRY, not an unprotected ANSI expression.

    def isPrimitiveNumeric(dataType: DataType): Boolean = dataType match {
      case ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType => true
      case _ => false
    }

    val inputTypes = Seq(left.dataType, right.dataType)
    val allDecimal = inputTypes.forall(_.isInstanceOf[DecimalType]) &&
      original.dataType.isInstanceOf[DecimalType]
    val samePrimitive = inputTypes.forall(isPrimitiveNumeric) &&
      inputTypes.distinct.size == 1 && original.dataType == inputTypes.head
    if (!allDecimal && !samePrimitive) {
      throw new GlutenNotSupportException(
        s"$tryArithmeticExprName does not support (${left.dataType}, ${right.dataType}) " +
          s"to ${original.dataType}")
    }
    GenericExpressionTransformer(
      tryArithmeticExprName,
      Seq(left, right),
      original,
      Some(Seq(left.dataType, right.dataType)))
  }

  override def genArithmeticTransformer(
      substraitExprName: String,
      left: ExpressionTransformer,
      right: ExpressionTransformer,
      original: Expression,
      checkArithmeticExprName: String): ExpressionTransformer = {
    if (SparkShimLoader.getSparkShims.withAnsiEvalMode(original)) {
      throw new GlutenNotSupportException(
        s"${original.prettyName} with ansi mode is not supported")
    }
    GenericExpressionTransformer(substraitExprName, Seq(left, right), original)
  }

  /** Generate HashAggregateExecTransformer. */
  override def genHashAggregateExecTransformer(
      requiredChildDistributionExpressions: Option[Seq[Expression]],
      groupingExpressions: Seq[NamedExpression],
      aggregateExpressions: Seq[AggregateExpression],
      aggregateAttributes: Seq[Attribute],
      initialInputBufferOffset: Int,
      resultExpressions: Seq[NamedExpression],
      child: SparkPlan): HashAggregateExecBaseTransformer = {
    OmniHashAggregateExecTransformer(
      requiredChildDistributionExpressions,
      groupingExpressions,
      aggregateExpressions,
      aggregateAttributes,
      initialInputBufferOffset,
      resultExpressions,
      child)
  }

  private def convertSplitPart(
      elementAt: ElementAt,
      attributeSeq: Seq[Attribute]): Option[ExpressionTransformer] =
    OmniSparkPlanExecApi.splitPartArguments(elementAt).map { arguments =>
      GenericExpressionTransformer(
        ExpressionNames.SPLIT_PART,
        arguments.map(replaceWithExpressionTransformer(_, attributeSeq)),
        elementAt,
        Some(arguments.map(_.dataType)))
    }

  override def extraExpressionConverter(
      substraitExprName: String,
      expr: Expression,
      attributeSeq: Seq[Attribute]): Option[ExpressionTransformer] = expr match {
    case elementAt: ElementAt => convertSplitPart(elementAt, attributeSeq)
    case rlike: RLike =>
      val pattern = OmniRLikePattern.foldAndValidate(rlike.right)
      Some(GenericExpressionTransformer(
        substraitExprName,
        Seq(replaceWithExpressionTransformer(rlike.left, attributeSeq), LiteralTransformer(pattern)),
        rlike))
    case temporal: TimeZoneAwareExpression if OmniSparkPlanExecApi.hasCustomConverter(temporal) =>
      Some(
        OmniSparkPlanExecApi.convertTemporalOverload(
          substraitExprName,
          temporal,
          replaceWithExpressionTransformer(_, attributeSeq)))
    case md5: Md5 =>
      Some(GenericExpressionTransformer(
        substraitExprName,
        md5.children.map(ExpressionConverter.replaceWithExpressionTransformer(_, attributeSeq)),
        md5
      ))
    case _ => None
  }

  /** Generate an ExpressionTransformer to transform GetStructFiled expression. */
  override def genGetStructFieldTransformer(
                                             substraitExprName: String,
                                             childTransformer: ExpressionTransformer,
                                             ordinal: Int,
                                             original: GetStructField): ExpressionTransformer = {
    OmniGetStructFieldTransformer(substraitExprName, childTransformer, ordinal, original)
  }

  /** Generate HashAggregateExecPullOutHelper */
  override def genHashAggregateExecPullOutHelper(
      aggregateExpressions: Seq[AggregateExpression],
      aggregateAttributes: Seq[Attribute]): HashAggregateExecPullOutBaseHelper =
      OmniHashAggregateExecPullOutBaseHelper(aggregateExpressions, aggregateAttributes)

  override def genColumnarShuffleExchange(shuffle: ShuffleExchangeExec): SparkPlan = {

    def maybeAddAppendBatchesExec(plan: SparkPlan): SparkPlan = {
      plan match {
        case shuffle: OmniColumnarShuffleExchangeExec
          if !shuffle.useSortBasedShuffle &&
            GlutenConfig.get.omniResizeBatchesShuffleInput =>
          val appendBatches =
              OmniResizeBatchesExec(shuffle.child)
          shuffle.withNewChildren(Seq(appendBatches))
        case _ => plan
      }
    }

    val child = shuffle.child
    val columnarConf = GlutenConfig.get
    val isRowShuffle = columnarConf.enableOmniRowShuffle &&
      shuffle.output.length > columnarConf.omniRowShuffleColumnsThreshold
    val newShuffle = OmniColumnarShuffleExchangeExec(shuffle, child, shuffle.output, isRowShuffle)
    val validationResult = newShuffle.doValidate()
    if (validationResult.ok()) {
      newShuffle
    } else {
      FallbackTags.add(shuffle, validationResult)
      shuffle.withNewChildren(child :: Nil)
    }
    maybeAddAppendBatchesExec(newShuffle)
  }

  /** Generate ShuffledHashJoinExecTransformer. */
  override def genShuffledHashJoinExecTransformer(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      joinType: JoinType,
      buildSide: BuildSide,
      condition: Option[Expression],
      left: SparkPlan,
      right: SparkPlan,
      isSkewJoin: Boolean): ShuffledHashJoinExecTransformerBase = {
    OmniShuffledHashJoinExecTransformer(
      leftKeys, 
      rightKeys, 
      joinType, 
      buildSide, 
      condition, 
      left, 
      right, 
      isSkewJoin,
      null
    )
  }

  /** Generate BroadcastHashJoinExecTransformer. */
  override def genBroadcastHashJoinExecTransformer(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      joinType: JoinType,
      buildSide: BuildSide,
      condition: Option[Expression],
      left: SparkPlan,
      right: SparkPlan,
      isNullAwareAntiJoin: Boolean): BroadcastHashJoinExecTransformerBase = {
    OmniBroadcastHashJoinExecTransformer(
      leftKeys, 
      rightKeys,
      joinType,
      buildSide, 
      condition,
      left,
      right,
      isNullAwareAntiJoin,
      null
    )
  }

  override def genSampleExecTransformer(
      lowerBound: Double,
      upperBound: Double,
      withReplacement: Boolean,
      seed: Long,
      child: SparkPlan): SampleExecTransformer = null

  /** Generate ShuffledHashJoinExecTransformer. */
  override def genSortMergeJoinExecTransformer(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      joinType: JoinType,
      condition: Option[Expression],
      left: SparkPlan,
      right: SparkPlan,
      isSkewJoin: Boolean,
      projectList: Seq[NamedExpression]): SortMergeJoinExecTransformerBase = {
    OmniSortMergeJoinExecTransformer(
      leftKeys,
      rightKeys,
      joinType,
      condition,
      left,
      right,
      isSkewJoin,
      projectList
    )
  }

  /** Generate CartesianProductExecTransformer. */
  override def genCartesianProductExecTransformer(
      left: SparkPlan,
      right: SparkPlan,
      condition: Option[Expression]): CartesianProductExecTransformer = {
    CartesianProductExecTransformer(
      ColumnarCartesianProductBridge(left),
      ColumnarCartesianProductBridge(right),
      condition)
  }

  override def genBroadcastNestedLoopJoinExecTransformer(
      left: SparkPlan,
      right: SparkPlan,
      buildSide: BuildSide,
      joinType: JoinType,
      condition: Option[Expression]): BroadcastNestedLoopJoinExecTransformer = {
    OmniBroadcastNestedLoopJoinExecTransformer(
      left,
      right,
      buildSide,
      joinType,
      condition
    )
  }

  /** Generate an expression transformer to transform GetMapValue to Substrait. */
  override def genGetMapValueTransformer(
      substraitExprName: String,
      left: ExpressionTransformer,
      right: ExpressionTransformer,
      original: GetMapValue): ExpressionTransformer = GenericExpressionTransformer(
    ExpressionMappings.expressionsMap(classOf[ElementAt]),
    Seq(left, right),
    original)

  /** Transform map_entries to Substrait. */
  override def genMapEntriesTransformer(
      substraitExprName: String,
      child: ExpressionTransformer,
      expr: Expression): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(child), expr)
  }

  override def genHashExpressionTransformer(
      substraitExprName: String,
      exprs: Seq[ExpressionTransformer],
      original: HashExpression[_]): ExpressionTransformer = {
    OmniHashExpressionTransformer(substraitExprName, exprs, original)
  }

  /** Transform GetArrayItem to Substrait. */
  override def genGetArrayItemTransformer(
      substraitExprName: String,
      left: ExpressionTransformer,
      right: ExpressionTransformer,
      original: Expression): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(left, right), original)
  }

  /** Transform array filter to Substrait. */
  override def genArrayFilterTransformer(
      substraitExprName: String,
      argument: ExpressionTransformer,
      function: ExpressionTransformer,
      expr: ArrayFilter): ExpressionTransformer = {
    expr.function match {
      case LambdaFunction(IsNotNull(_), arguments, _) if arguments.size == 1 =>
        GenericExpressionTransformer("array_compact", Seq(argument), expr)
      case _ =>
        GenericExpressionTransformer(substraitExprName, Seq(argument, function), expr)
    }
  }

  /** Transform array transform to Substrait. */
  override def genArrayTransformTransformer(
      substraitExprName: String,
      argument: ExpressionTransformer,
      function: ExpressionTransformer,
      expr: ArrayTransform): ExpressionTransformer = {
    expr.function match {
      case LambdaFunction(_, arguments, _) if arguments.size == 2 =>
        throw new GlutenNotSupportException(
          "transform on array with lambda using index argument is not supported yet")
      case _ => GenericExpressionTransformer(substraitExprName, Seq(argument, function), expr)
    }
  }

  override def genArraySortTransformer(
      substraitExprName: String,
      argument: ExpressionTransformer,
      function: ExpressionTransformer,
      expr: ArraySort): ExpressionTransformer = {
    val elementType = expr.dataType.elementType
    if (!isArraySortScalarType(elementType)) {
      throw new GlutenNotSupportException(s"Unsupported array_sort element type: $elementType")
    }
    expr.function match {
      case lambda @ LambdaFunction(
            body,
            Seq(left: NamedLambdaVariable, right: NamedLambdaVariable),
            false)
          if left.exprId != right.exprId && left.name != right.name &&
            left.dataType == elementType && right.dataType == elementType &&
            body.dataType == IntegerType =>
        if (body == ArraySort.comparator(left, right)) {
          GenericExpressionTransformer(substraitExprName, Seq(argument), expr)
        } else {
          if (expr.allowNullComparisonResult ||
              !isArraySortComparatorSupported(body, Set(left.exprId, right.exprId))) {
            throw new GlutenNotSupportException("Unsupported array_sort comparator")
          }
          // Compare through Spark-compatible equality, including NaN == NaN.
          val comparator = if (body.exists(_.isInstanceOf[EqualNullSafe])) {
            val normalized = body.transformUp {
              case EqualNullSafe(l, r) =>
                If(IsNull(l), IsNull(r), If(IsNull(r), Literal.FalseLiteral, EqualTo(l, r)))
            }
            replaceWithExpressionTransformer(lambda.copy(function = normalized), Seq.empty)
          } else {
            function
          }
          GenericExpressionTransformer(substraitExprName, Seq(argument, comparator), expr)
        }
      case _ => throw new GlutenNotSupportException("Invalid array_sort comparator signature")
    }
  }

  private def isArraySortScalarType(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
        StringType | BinaryType | DateType | TimestampType | _: DecimalType => true
    case _ => false
  }

  private def isArraySortComparatorSupported(expr: Expression, parameters: Set[ExprId]): Boolean = {
    isArraySortScalarType(expr.dataType) && (expr match {
      case variable: NamedLambdaVariable => parameters.contains(variable.exprId)
      case _: Literal => true
      case _: EqualTo | _: EqualNullSafe | _: LessThan | _: LessThanOrEqual | _: GreaterThan |
          _: GreaterThanOrEqual | _: IsNull | _: IsNotNull | _: And | _: Or | _: Not | _: If |
          _: CaseWhen =>
        expr.children.forall(isArraySortComparatorSupported(_, parameters))
      case _ => false
    })
  }

  override def genArrayExistsTransformer(
      substraitExprName: String,
      argument: ExpressionTransformer,
      function: ExpressionTransformer,
      expr: ArrayExists): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(argument, function), expr)
  }

  override def genArrayForAllTransformer(
      substraitExprName: String,
      argument: ExpressionTransformer,
      function: ExpressionTransformer,
      expr: ArrayForAll): ExpressionTransformer = {
    expr.function match {
      case LambdaFunction(_, arguments, _) if arguments.size == 2 =>
        throw new GlutenNotSupportException(
          "forall on array with lambda using index argument is not supported yet")
      case _ => GenericExpressionTransformer(substraitExprName, Seq(argument, function), expr)
    }
  }

  /** Transform posexplode to Substrait. */
  override def genPosExplodeTransformer(
      substraitExprName: String,
      child: ExpressionTransformer,
      original: PosExplode,
      attributeSeq: Seq[Attribute]): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(child), attributeSeq.head)
  }

  /** Transform inline to Substrait. */
  override def genInlineTransformer(
      substraitExprName: String,
      child: ExpressionTransformer,
      expr: Expression): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(child), expr)
  }

  /**
   * Generate ShuffleDependency for ColumnarShuffleExchangeExec.
   *
   * childOutputAttributes may be different from outputAttributes, for example, the
   * childOutputAttributes include additional shuffle key columns
   *
   * @return
   */
  override def genShuffleDependency(
      rdd: RDD[ColumnarBatch],
      childOutputAttributes: Seq[Attribute],
      outputAttributes: Seq[Attribute],
      newPartitioning: Partitioning,
      serializer: Serializer,
      writeMetrics: Map[String, SQLMetric],
      metrics: Map[String, SQLMetric],
      isSort: Boolean): ShuffleDependency[Int, ColumnarBatch, ColumnarBatch] = {

    // scalastyle:on argcount
    OmniShuffleUtil.genShuffleDependency(
      rdd,
      childOutputAttributes,
      newPartitioning,
      serializer,
      writeMetrics,
      metrics,
      isSort)
  }

  /** Determine whether to use sort-based shuffle based on shuffle partitioning and output. */
  override def useSortBasedShuffle(partitioning: Partitioning, output: Seq[Attribute]): Boolean =
    false

  /**
   * Generate ColumnarShuffleWriter for ColumnarShuffleManager.
   *
   * @return
   */
  override def genColumnarShuffleWriter[K, V](
      parameters: GenShuffleWriterParameters[K, V]): GlutenShuffleWriterWrapper[K, V] = {

    GlutenShuffleWriterWrapper(
      new OmniColumnarShuffleWriter[K, V](
        parameters.shuffleBlockResolver,
        parameters.columnarShuffleHandle,
        parameters.mapId,
        parameters.metrics))
  }

  /**
   * Generate ColumnarBatchSerializer for ColumnarShuffleExchangeExec.
   *
   * @return
   */
  override def createColumnarBatchSerializer(
      schema: StructType,
      metrics: Map[String, SQLMetric],
      isSort: Boolean): Serializer = {
    val readBatchNumRows = metrics("avgReadBatchNumRows")
    val numOutputRows = metrics("numOutputRows")
    if (GlutenConfig.get.isUseCelebornShuffleManager) {
      val columnarConf = GlutenConfig.get
      val isRowShuffle = columnarConf.enableOmniRowShuffle &&
        schema.length > columnarConf.omniRowShuffleColumnsThreshold
      val clazz = ClassUtils.getClass("org.apache.spark.shuffle.OmniCelebornColumnarBatchSerializer")
      val constructor =
        clazz.getConstructor(classOf[SQLMetric], classOf[SQLMetric], classOf[Boolean])
      constructor
        .newInstance(readBatchNumRows, numOutputRows, Boolean.box(isRowShuffle))
        .asInstanceOf[Serializer]
    } else {
      val columnarConf = GlutenConfig.get
      val isRowShuffle = columnarConf.enableOmniRowShuffle &&
        schema.length > columnarConf.omniRowShuffleColumnsThreshold
      new OmniColumnarBatchSerializer(readBatchNumRows, numOutputRows, isRowShuffle)
    }
  }

  /** Create broadcast relation for BroadcastExchangeExec */
 override def createBroadcastRelation(
      mode: BroadcastMode,
      child: SparkPlan,
      numOutputRows: SQLMetric,
      dataSize: SQLMetric): BuildSideRelation = {

    val input = OmniExecUtil.buildSideRDD(mode, child)
      .collect()
    val relation = OmniColumnarBuildSideRelation(mode, child.output, input.map(_.getBatches))
    dataSize.add(input.map(_.getBatches.length).sum)
    numOutputRows.add(input.map(_.getRowNum).sum)
    if (dataSize.value >= BroadcastExchangeExec.MAX_BROADCAST_TABLE_BYTES) {
      throw new SparkException(
        s"Cannot broadcast the table that is larger than 8GB: ${dataSize.value >> 30} GB")
    }
    // todo: add EmptyHashedRelation & HashedRelationWithAllNullKeys
    relation
  }

  /** Create ColumnarWriteFilesExec */
  override def createColumnarWriteFilesExec(
      child: WriteFilesExecTransformer,
      noop: SparkPlan,
      fileFormat: FileFormat,
      partitionColumns: Seq[Attribute],
      bucketSpec: Option[BucketSpec],
      options: Map[String, String],
      staticPartitions: TablePartitionSpec): ColumnarWriteFilesExec =
    {
      val nativeFormat = SparkSession.active.sparkContext.getLocalProperty("nativeFormat")
      val effectiveFileFormat = (nativeFormat, fileFormat) match {
        case ("orc", _: OrcFileFormat) => new OmniOrcFileFormat()
        case ("parquet", _: ParquetFileFormat) => new OmniParquetFileFormat()
        case ("text", _: TextFileFormat) => new OmniTextFileFormat()
        case ("csv", _: CSVFileFormat) => new OmniCsvFileFormat()
        case _ => fileFormat
      }
      OmniColumnarWriteFilesExec(
        child.child,
        noop,
        child,
        effectiveFileFormat,
        partitionColumns,
        bucketSpec,
        options,
        staticPartitions)
    }

  /** Create ColumnarArrowEvalPythonExec, for omni backend */
  override def createColumnarArrowEvalPythonExec(
      udfs: Seq[PythonUDF],
      resultAttrs: Seq[Attribute],
      child: SparkPlan,
      evalType: Int): SparkPlan = null

  override def genLikeTransformer(
      substraitExprName: String,
      left: ExpressionTransformer,
      right: ExpressionTransformer,
      original: Like): ExpressionTransformer = {
    // Align with VeloxSparkPlanExecApi: third arg is escape literal. Spark Like.escapeChar type
    // varies by version (Option[Char], Char, etc.); LiteralTransformer(original.escapeChar) matches Velox.
    GenericExpressionTransformer(
      substraitExprName,
      Seq(left, right, LiteralTransformer(original.escapeChar)),
      original)
  }

  /** Transform Uuid to Substrait. Pass the random seed as an argument. */
  override def genUuidTransformer(
      substraitExprName: String,
      original: Uuid): ExpressionTransformer = {
    GenericExpressionTransformer(
      substraitExprName,
      Seq(LiteralTransformer(original.randomSeed.get)),
      original)
  }

  override def genDateDiffTransformer(
       substraitExprName: String,
       endDate: ExpressionTransformer,
       startDate: ExpressionTransformer,
       original: DateDiff): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(endDate, startDate), original)
  }

  /** Transform make_timestamp to Substrait (Omni backend supports it). */
  override def genMakeTimestampTransformer(
      substraitExprName: String,
      children: Seq[ExpressionTransformer],
      expr: Expression): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, children, expr)
  }

  override def genGenerateTransformer(
      generator: Generator,
      requiredChildOutput: Seq[Attribute],
      outer: Boolean,
      generatorOutput: Seq[Attribute],
      child: SparkPlan): GenerateExecTransformerBase = {
    OmniGenerateExecTransformer(generator, requiredChildOutput, outer, generatorOutput, child)
  }

  override def genPreProjectForGenerate(generate: GenerateExec): SparkPlan = {
    OmniPullOutGenerateProjectHelper.pullOutPreProject(generate)
  }

  override def genPostProjectForGenerate(generate: GenerateExec): SparkPlan = {
    OmniPullOutGenerateProjectHelper.pullOutPostProject(generate)
  }

  override def maybeCollapseTakeOrderedAndProject(plan: SparkPlan): SparkPlan = {
    // This to-top-n optimization assumes exchange operators were already placed in input plan.
    plan.transformUp {
      case p @ LimitExecTransformer(SortExecTransformer(sortOrder, _, child, _), offset, count)
          if offset == 0 || (offset > 0 && offset <= Int.MaxValue - count) =>
        val global = child.outputPartitioning.satisfies(AllTuples)
        val topN = OmniTopNTransformer(count + offset, sortOrder, global, child)
        if (topN.doValidate().ok()) {
          // TopN retains the candidates, and FetchRel applies the offset.
          if (offset == 0) topN else p.copy(child = topN)
        } else {
          p
        }
      case other => other
    }
  }

  override def genFileSourceScanExecTransformer(
    scanExec: FileSourceScanExec): FileSourceScanExecTransformerBase = {
    val hadoopFsRelation = scanExec.relation
    val fileFormat: FileFormat = hadoopFsRelation.fileFormat match {
        case orcFormat: OrcFileFormat =>
            new OmniOrcFileFormat()
        case parquetFormat: ParquetFileFormat =>
            new OmniParquetFileFormat()
        case _ =>
            hadoopFsRelation.fileFormat
      }
    val newRelation = HadoopFsRelation(
      hadoopFsRelation.location,
      hadoopFsRelation.partitionSchema,
      hadoopFsRelation.dataSchema,
      hadoopFsRelation.bucketSpec,
      fileFormat = fileFormat,
      hadoopFsRelation.options)(SparkSession.active)

    // Avoid pushing down datFilters that OmniScan does not support.
    OmniFileSourceScanExecTransformer(
      newRelation,
      scanExec.output,
      scanExec.requiredSchema,
      scanExec.partitionFilters,
      scanExec.optionalBucketSet,
      scanExec.optionalNumCoalescedBuckets,
      PushDownFilterToOmniScan.getPushedFilter(scanExec.dataFilters),
      scanExec.tableIdentifier,
      scanExec.disableBucketedScan
    )
  }

  override def genPromotePrecisionTransformer(
                                      cast: Cast,
                                      attributeSeq: Seq[Attribute]): ExpressionTransformer = {
    replaceWithExpressionTransformer(cast, attributeSeq)
  }

  override def genWindowGroupLimitTransformer(
                                               partitionSpec: Seq[Expression],
                                               orderSpec: Seq[SortOrder],
                                               rankLikeFunction: Expression,
                                               limit: Int,
                                               mode: WindowGroupLimitMode,
                                               child: SparkPlan): SparkPlan =
    OmniWindowGroupLimitExecTransformer(partitionSpec, orderSpec, rankLikeFunction, limit, mode, child)

  override def genHiveUDFTransformer(
                                      expr: Expression,
                                      attributeSeq: Seq[Attribute]): ExpressionTransformer = {
    OmniHiveUDFTransformer.replaceWithExpressionTransformer(expr, attributeSeq)
  }

  override def genScalaUDFTransformer(
                                      expr: Expression,
                                      attributeSeq: Seq[Attribute]): ExpressionTransformer = {
    OmniScalaUDFTransformer.replaceWithExpressionTransformer(expr, attributeSeq)
  }

  override def genHiveTableScanExecTransformer(
                                       scanExec: SparkPlan): BasicScanExecTransformer = {
    OmniHiveTableScanExecTransformer(scanExec)
  }

  override def genEvalPythonExecTransformer(
                                      udfs: Seq[PythonUDF],
                                      resultAttrs: Seq[Attribute],
                                      child: SparkPlan): SparkPlan = {
    OmniEvalPythonExecTransformer(udfs, resultAttrs, child)
  }
}

object OmniSparkPlanExecApi {
  private[omni] def isStringToTimestampCast(cast: Cast): Boolean =
    cast.child.dataType == StringType && cast.dataType == TimestampType

  private[omni] val customExpressionConverterClasses: Set[Class[_]] =
    Set(classOf[ElementAt], classOf[Sequence])

  private[omni] def hasCustomConverter(expr: Expression): Boolean = expr match {
    case elementAt: ElementAt => splitPartArguments(elementAt).isDefined
    case _ => customExpressionConverterClasses.contains(expr.getClass)
  }

  private def splitPartArguments(elementAt: ElementAt): Option[Seq[Expression]] = {
    val shim = SparkShimLoader.getSparkShims
    // Constant folding can replace the literal-delimiter split with an array literal.
    if (!elementAt.failOnError && shim.elementAtDefault(elementAt).contains(Literal("")) &&
        !GlutenConfig.get.expressionBlacklist.contains(ExpressionNames.SPLIT_PART)) {
      shim.stringSplitSQLChildren(elementAt.left).map(_ :+ elementAt.right)
    } else {
      None
    }
  }

  private def safeAfterNullableInput(child: Expression): Boolean = child match {
    case _: Literal | _: AttributeReference | _: BoundReference => true
    case c: Cast =>
      Cast.canUpCast(c.child.dataType, c.dataType) && safeAfterNullableInput(c.child)
    case _ => false
  }

  private def convertTemporalOverload(
      name: String,
      expr: TimeZoneAwareExpression,
      transform: Expression => ExpressionTransformer): ExpressionTransformer = {
    // ExprEval visits every operand over the batch. Spark can skip the remaining operands
    // of this row after the first NULL, including an ANSI expression that would throw.
    val firstNullable = expr.children.indexWhere(_.nullable)
    if (firstNullable >= 0 && !expr.children.drop(firstNullable + 1).forall(safeAfterNullableInput)) {
      throw new GlutenNotSupportException(
        s"${expr.prettyName} requires short-circuit evaluation of its operands")
    }
    val children = expr.children.map {
      case lit: Literal if lit.dataType == CalendarIntervalType =>
        val row = Option(lit.value.asInstanceOf[CalendarInterval])
          .map(i => InternalRow(i.months, i.days, i.microseconds)).orNull
        LiteralTransformer(Literal.create(row, OmniStorageTypes.calendar))
      case child => transform(child)
    }
    val temporalType = expr.children.iterator.map(_.dataType).collectFirst {
      case dataType @ (DateType | TimestampType | TimestampNTZType) => dataType
    }
    temporalType match {
      case None => GenericExpressionTransformer(name, children, expr)
      case Some(dataType) =>
        val zoned = expr.timeZoneId.fold(expr.withTimeZone(SQLConf.get.sessionLocalTimeZone))(_ => expr)
        val zoneId = zoned.zoneIdForType(dataType).normalized() match {
          case offset: ZoneOffset if offset.getTotalSeconds != 0 => s"offset:${offset.getTotalSeconds}"
          case zone => zone.getId
        }
        val signatureTypes = expr.children.map(_.dataType).map {
          case _: YearMonthIntervalType => IntegerType
          case _: DayTimeIntervalType => LongType
          case dataType => OmniStorageTypes.physical(dataType)
        }
        GenericExpressionTransformer(
          name,
          children :+ LiteralTransformer(Literal(zoneId)),
          expr,
          Some(signatureTypes :+ StringType))
    }
  }
}
