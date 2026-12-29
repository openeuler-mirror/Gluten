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
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution._
import org.apache.gluten.runtime.OmniUbConfig
import org.apache.gluten.expression.{ExpressionConverter, ExpressionMappings, ExpressionNames, ExpressionTransformer, GenericExpressionTransformer, LiteralTransformer, OmniAliasTransformer, OmniFromUnixTimeTransformer, OmniGetStructFieldTransformer, OmniHashExpressionTransformer, OmniUnixTimestampTransformer, Sig}
import org.apache.gluten.expression.aggregate.OmniHLLAdapter
import org.apache.gluten.extension.columnar.FallbackTags
import org.apache.spark.{ShuffleDependency, SparkException}
import org.apache.spark.rdd.RDD
import org.apache.spark.serializer.Serializer
import org.apache.spark.shuffle.{GenShuffleWriterParameters, GlutenShuffleWriterWrapper, OmniColumnarBatchSerializer, OmniColumnarShuffleWriter, OmniShuffleUtil}
import org.apache.commons.lang3.ClassUtils
import org.apache.spark.sql.catalyst.catalog.BucketSpec
import org.apache.spark.sql.catalyst.catalog.CatalogTypes.TablePartitionSpec
import org.apache.spark.sql.catalyst.expressions.{ArrayExists, ArrayFilter, ArrayForAll, ArrayTransform, Attribute, AttributeReference, BloomFilterMightContain, Cast, DateDiff, ElementAt, Expression, FromUnixTime, Generator, GetMapValue, GetStructField, HashExpression, IsNotNull, LambdaFunction, Like, MapFilter, Md5, NamedExpression, PosExplode, PythonUDF, SortOrder, UnixTimestamp, Uuid}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, ApproximatePercentile, CollectList, CollectSet, BloomFilterAggregate, MaxBy, MinBy, BitAndAgg, BitOrAgg, BitXorAgg, Skewness, Kurtosis, RegrCount, RegrSlope, RegrIntercept, RegrR2, RegrSXY, RegrReplacement}
import org.apache.spark.sql.catalyst.optimizer.BuildSide
import org.apache.spark.sql.catalyst.plans.JoinType
import org.apache.spark.sql.catalyst.plans.physical.{AllTuples, BroadcastMode, Partitioning}
import org.apache.spark.sql.execution.{ColumnarWriteFilesExec, FileSourceScanExec, GenerateExec, OmniColumnarShuffleExchangeExec, OmniColumnarWriteFilesExec, OmniExecUtil, SparkPlan}
import org.apache.spark.sql.execution.datasources.{FileFormat, HadoopFsRelation}
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.execution.OmniSharedBroadcastManager
import org.apache.spark.sql.execution.joins.BuildSideRelation
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.window.WindowGroupLimitMode
import org.apache.spark.sql.types.{BinaryType, StringType, StructType}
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
import org.apache.spark.sql.hive.OmniHiveTableScanExecTransformer
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.datasources.orc.OrcFileFormat
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.datasources.text.TextFileFormat
import org.apache.spark.sql.hive.{OmniHiveUDFTransformer, OmniScalaUDFTransformer}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.expression.UserDefinedAggregateFunction

class OmniSparkPlanExecApi extends SparkPlanExecApi {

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

  private def isIntLiteral(e: Expression, v: Int): Boolean =
    e match {
      case Literal(i: Int, IntegerType) => i == v
      case _ => false
    }

  /**
   * Check whether the array_sort lambda is Spark's default comparator:
   * (x, y) -> if (x is null and y is null) 0 else if (x is null) 1
   *           else if (y is null) -1 else if (x < y) -1
   *           else if (x > y) 1 else 0
   */
  private def isDefaultArraySortComparator(expr: ArraySort): Boolean = {
    expr.function match {
      case LambdaFunction(
            If(
              And(IsNull(bx), IsNull(by)),
              l0,
              If(
                IsNull(ix),
                l1,
                If(
                  IsNull(iy),
                  l2,
                  If(
                    LessThan(lx, ly),
                    l3,
                    If(GreaterThan(gx, gy), l4, l5)
                  )
                )
              )
            ),
            Seq(nx, ny),
            _
          ) =>
        (bx == nx && by == ny) &&
        (ix == nx && iy == ny) &&
        (lx == nx && ly == ny) &&
        (gx == nx && gy == ny) &&
        isIntLiteral(l0, 0) && isIntLiteral(l1, 1) && isIntLiteral(l2, -1) &&
        isIntLiteral(l3, -1) && isIntLiteral(l4, 1) && isIntLiteral(l5, 0)
      case _ => false
    }
  }

  /**
   * Transform array_sort to Substrait. With Spark's default comparator the
   * sort is executed natively by OmniOperator as scalar function "array_sort"
   * (ascending order, nulls last). Custom comparators fall back to Spark.
   */
  override def genArraySortTransformer(
      substraitExprName: String,
      argument: ExpressionTransformer,
      function: ExpressionTransformer,
      expr: ArraySort): ExpressionTransformer = {
    if (isDefaultArraySortComparator(expr)) {
      GenericExpressionTransformer(substraitExprName, Seq(argument), expr)
    } else {
      throw new GlutenNotSupportException(
        "array_sort with custom comparator is not supported: " + expr.function.toString)
    }
  }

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
      substraitExprName: String,
      left: ExpressionTransformer,
      right: ExpressionTransformer,
      original: TryEval,
      checkArithmeticExprName: String): ExpressionTransformer = {
    // TRY already guards the ANSI cast Spark inserts under try_add. checkArithmeticExprName
    // stays in the signature for the shared ExpressionConverter call.

    def isPrimitiveNumeric(dataType: DataType): Boolean = dataType match {
      case ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType => true
      case _ => false
    }

    val inputTypes = Seq(left.dataType, right.dataType)
    val allDecimal = inputTypes.forall(_.isInstanceOf[DecimalType]) &&
      original.dataType.isInstanceOf[DecimalType]
    val bothPrimitive = inputTypes.forall(isPrimitiveNumeric) &&
      isPrimitiveNumeric(original.dataType)
    if (!allDecimal && !bothPrimitive) {
      throw new GlutenNotSupportException(
        s"$substraitExprName/$checkArithmeticExprName does not support (${left.dataType}, ${right.dataType}) " +
          s"to ${original.dataType}")
    }
    // omni_commercial_1230 passes try_add / try_subtract / try_multiply / try_divide
    // from ExpressionConverter. Older call sites still pass the substrait name "try".
    val omniName = substraitExprName match {
      case "try_add" | "try_subtract" | "try_multiply" | "try_divide" => substraitExprName
      case _ =>
        checkArithmeticExprName match {
          case ExpressionNames.CHECKED_ADD => "try_add"
          case ExpressionNames.CHECKED_SUBTRACT => "try_subtract"
          case ExpressionNames.CHECKED_MULTIPLY => "try_multiply"
          case ExpressionNames.CHECKED_DIVIDE => "try_divide"
          case other =>
            throw new GlutenNotSupportException(s"$other is not a try arithmetic expression")
        }
    }
    // long+int and float+double stay mixed in Add(evalMode=TRY). Native try_* wants
    // one numeric type, so cast both sides to the Spark result type.
    def align(child: ExpressionTransformer): ExpressionTransformer = {
      if (!bothPrimitive || child.dataType == original.dataType) {
        child
      } else {
        GenericExpressionTransformer(
          "cast",
          Seq(child),
          Cast(
            org.apache.spark.sql.catalyst.expressions.Literal(null, child.dataType),
            original.dataType))
      }
    }
    GenericExpressionTransformer(omniName, Seq(align(left), align(right)), original)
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

  override def extraExpressionConverter(
      substraitExprName: String,
      expr: Expression,
      attributeSeq: Seq[Attribute]): Option[ExpressionTransformer] = expr match {
    case md5: Md5 =>
      md5.child match {
        case Cast(inputExpression, outputType, _, _) if outputType == BinaryType =>
          inputExpression match {
            case AttributeReference(_, dataType, _, _) if dataType == StringType =>
              val newCast = Cast(inputExpression, md5.dataType)
              Some(GenericExpressionTransformer(
                substraitExprName,
                newCast.children.map(ExpressionConverter.replaceWithExpressionTransformer(_, attributeSeq)),
                newCast
              ))
            case _ =>
              throw new GlutenNotSupportException(s"Not supported: $expr.")
          }
        case AttributeReference(_, dataType, _, _) if dataType == BinaryType =>
          Some(GenericExpressionTransformer(
            substraitExprName,
            md5.children.map(ExpressionConverter.replaceWithExpressionTransformer(_, attributeSeq)),
            md5
          ))
        case _ =>
          throw new GlutenNotSupportException(s"Not supported: $expr.")
      }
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
    createBroadcastRelation(mode, child, numOutputRows, dataSize, "")
  }

  override def createBroadcastRelation(
      mode: BroadcastMode,
      child: SparkPlan,
      numOutputRows: SQLMetric,
      dataSize: SQLMetric,
      broadcastCacheKey: String): BuildSideRelation = {

    val ub = OmniUbConfig.current
    val build = OmniExecUtil.buildSideRDD(mode, child)
    val input = if (ub.sharedBhj && OmniSharedBroadcastBuildSideRelation.eligible(
        mode, child.output)) {
      // Use the existing collect job. Probe-only and late executors check before Acquire.
      val domain = OmniSharedBroadcastManager.publisherDomain(child.session.sparkContext)
      build.mapPartitions { batches =>
        if (batches.hasNext) OmniSharedBroadcastManager.requireLocalDomain(domain)
        batches
      }.collect()
    } else build.collect()
    // Accumulate in Long to avoid Int overflow before checking Spark's 8 GiB limit.
    val bytes = input.foldLeft(0L)(_ + _.getBatches.length)
    val rows = input.foldLeft(0L)(_ + _.getRowNum)
    dataSize.add(bytes)
    numOutputRows.add(rows)
    if (dataSize.value >= BroadcastExchangeExec.MAX_BROADCAST_TABLE_BYTES) {
      throw new SparkException(
        s"Cannot broadcast the table that is larger than 8GB: ${dataSize.value >> 30} GB")
    }

    if (ub.sharedBhj) {
      OmniSharedBroadcastBuildSideRelation.tryCreate(
        mode, child.output, input, rows, child.session.sparkContext, ub) match {
        case Some(shared) => return shared
        case None => // The original serialized input is still intact for ordinary broadcast.
      }
    }
    // todo: add EmptyHashedRelation & HashedRelationWithAllNullKeys
    OmniColumnarBuildSideRelation(
      mode, child.output, input.map(_.getBatches), broadcastCacheKey = broadcastCacheKey)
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
      case p @ LimitExecTransformer(SortExecTransformer(sortOrder, _, child, _), 0, count) =>
        val global = child.outputPartitioning.satisfies(AllTuples)
        val topN = OmniTopNTransformer(count, sortOrder, global, child)
        if (topN.doValidate().ok()) {
          topN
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
}
