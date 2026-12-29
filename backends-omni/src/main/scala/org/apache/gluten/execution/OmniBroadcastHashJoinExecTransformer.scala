package org.apache.gluten.execution

import com.google.protobuf.{Any, StringValue}
import io.substrait.proto.JoinRel
import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.backendsapi.omni.OmniMetricsApi
import org.apache.gluten.extension.ValidationResult
import org.apache.gluten.runtime.OmniUbConfig
import org.apache.gluten.substrait.{JoinParams, SubstraitContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, NamedExpression}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.execution.{ColumnarBroadcastExchangeExec, ColumnarInputAdapter, InputIteratorTransformer, SparkPlan}
import org.apache.spark.sql.execution.adaptive.BroadcastQueryStageExec
import org.apache.spark.sql.execution.omni.OmniBroadcastCacheRpc
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.execution.joins.BuildSideRelation
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.vectorized.ColumnarBatch

import scala.collection.Seq
import java.nio.charset.StandardCharsets
import java.security.MessageDigest

case class OmniBroadcastHashJoinExecTransformer(
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    joinType: JoinType,
    buildSide: BuildSide,
    condition: Option[Expression],
    left: SparkPlan,
    right: SparkPlan,
    isNullAwareAntiJoin: Boolean,
    projectList: Seq[NamedExpression]              )
  extends BroadcastHashJoinExecTransformerBase(
    leftKeys,
    rightKeys,
    joinType,
    buildSide,
    condition,
    left,
    right,
    isNullAwareAntiJoin) {

  // BHJ does not use SHJ UB borrow/spill lists; omit inapplicable UB metrics on the plan node.
  @transient override lazy val metrics: Map[String, SQLMetric] =
    OmniMetricsApi.withoutUbMetrics(
      BackendsApiManager.getMetricsApiInstance.genHashJoinTransformerMetrics(sparkContext))

  private def materializedExchange(plan: SparkPlan): Option[ColumnarBroadcastExchangeExec] = {
    plan match {
      case exchange: ColumnarBroadcastExchangeExec => Some(exchange)
      case stage: BroadcastQueryStageExec => materializedExchange(stage.plan)
      case reused: ReusedExchangeExec => materializedExchange(reused.child)
      case adapter: ColumnarInputAdapter => materializedExchange(adapter.child)
      case input: InputIteratorTransformer => materializedExchange(input.child)
      case _ => None
    }
  }

  // Build and cleanup derive their identity from the same materialized exchange.
  // The signature avoids sharing a table between joins that reuse broadcast
  // batches with different key or join layouts.
  private def currentBuildHashTableId: String = materializedExchange(buildPlan)
    .map(_.broadcastCacheKey)
    .filter(_.nonEmpty)
    .map { exchangeKey =>
      OmniBroadcastCacheRpc.openExecution(exchangeKey.split(":", 4)(2))
      val sharedKeys = if (OmniUbConfig.current.sharedBhj) {
        Seq(OmniSharedBroadcastKey.signature(buildKeyExprs, buildPlan.output),
          OmniSharedBroadcastKey.signature(streamedKeyExprs, streamedPlan.output))
      } else Seq.empty
      val signature = (Seq(
        joinType.toString,
        buildSide.toString,
        isNullAwareAntiJoin.toString,
        buildKeyExprs.map(_.canonicalized.sql).mkString("[", ",", "]"),
        condition.map(_.canonicalized.sql).getOrElse("")) ++ sharedKeys)
        .map(value => value.length + ":" + value)
        .mkString
      val digest = MessageDigest.getInstance("SHA-256")
        .digest(signature.getBytes(StandardCharsets.UTF_8))
        .map(byte => f"${byte & 0xff}%02x")
        .mkString
      exchangeKey + "#" + digest
    }
    .getOrElse("")

  // The base API retains a lazy value for compatibility, while native plan
  // generation asks for the current SQL execution. A reused SparkPlan may run
  // under a later execution ID with the same broadcast materialization.
  override lazy val buildHashTableId: String = currentBuildHashTableId

  override protected lazy val substraitJoinType: JoinRel.JoinType = joinType match {
    case _: InnerLike =>
      JoinRel.JoinType.JOIN_TYPE_INNER
    case FullOuter =>
      JoinRel.JoinType.JOIN_TYPE_OUTER
    case LeftOuter =>
      JoinRel.JoinType.JOIN_TYPE_LEFT
    case RightOuter =>
      JoinRel.JoinType.JOIN_TYPE_RIGHT
    case LeftSemi | ExistenceJoin(_) =>
      JoinRel.JoinType.JOIN_TYPE_LEFT_SEMI
    case LeftAnti =>
      JoinRel.JoinType.JOIN_TYPE_LEFT_ANTI
    case _ =>
      JoinRel.JoinType.UNRECOGNIZED
  }

  private lazy val isBuildLeft: Int = buildSide match {
    case BuildLeft => 1
    case BuildRight => 0
  }

  override protected def doValidateInternal(): ValidationResult = {
    if (isNullAwareAntiJoin) {
      return ValidationResult.failed(s"isNullAwareAntiJoin is not supported in OmniBroadcastHashJoinExecTransformer")
    }

    super.doValidateInternal();
  }

  override protected def doTransform(context: SubstraitContext): TransformContext = {
    val streamedPlanContext = streamedPlan.asInstanceOf[TransformSupport].transform(context)
    val (inputStreamedRelNode, inputStreamedOutput) =
      (streamedPlanContext.root, streamedPlanContext.outputAttributes)

    val buildPlanContext = buildPlan.asInstanceOf[TransformSupport].transform(context)
    val (inputBuildRelNode, inputBuildOutput) =
      (buildPlanContext.root, buildPlanContext.outputAttributes)

    // Get the operator id of this Join.
    val operatorId = context.nextOperatorId(this.nodeName)

    val joinParams = new JoinParams
    joinParams.streamPreProjectionNeeded = false
    joinParams.buildPreProjectionNeeded = false
    joinParams.isBHJ = true

    if (condition.isDefined) {
      joinParams.isWithCondition = true
    }

    val joinRel = OmniJoinUtils.createJoinRel(
      streamedKeyExprs,
      buildKeyExprs,
      condition,
      substraitJoinType,
      needSwitchChildren,
      joinType,
      genJoinParameters(),
      inputStreamedRelNode,
      inputBuildRelNode,
      inputStreamedOutput,
      inputBuildOutput,
      context,
      operatorId,
      projectList
    )

    context.registerJoinParam(operatorId, joinParams)

    JoinUtils.createTransformContext(
      needSwitchChildren,
      output,
      joinRel,
      inputStreamedOutput,
      inputBuildOutput
    )
  }

  override def output: Seq[Attribute] = {
    if (projectList == null) {
      super.output
    } else {
      projectList.map(f => f.toAttribute)
    }
  }

  override def genJoinParameters(): Any = {
    val (isBHJ, isNullAwareAntiJoin, buildHashTableId) = genJoinParametersInternal()
    val isExistenceJoin = if (joinType.isInstanceOf[ExistenceJoin]) 1 else 0
    // isBHJ: 0 for SHJ, 1 for BHJ; isBuildLeft: 1 for BuildLeft, 0 for BuildRight
    val params =
      s"JoinParameters:isBHJ=$isBHJ\n" +
        s"isNullAwareAntiJoin=$isNullAwareAntiJoin\n" +
        s"buildHashTableId=$buildHashTableId\n" +
        s"isBuildLeft=$isBuildLeft\n" +
        s"isExistenceJoin=$isExistenceJoin\n"
    BackendsApiManager.getTransformerApiInstance.packPBMessage(
      StringValue.newBuilder().setValue(params).build())
  }

  override def genJoinParametersInternal(): (Int, Int, String) = {
    (1, if (isNullAwareAntiJoin) 1 else 0, currentBuildHashTableId)
  }

  override protected def withNewChildrenInternal(newLeft: SparkPlan, newRight: SparkPlan): SparkPlan =
    copy(left = newLeft, right = newRight)

  /**
   * Returns all the RDDs of ColumnarBatch which generates the input rows.
   *
   * @note
   * Right row we support up to two RDDs
   */
  override def columnarInputRDDs: Seq[RDD[ColumnarBatch]] = {
    val streamedRDD = getColumnarInputRDDs(streamedPlan)
    val broadcast = buildPlan.executeBroadcast[BuildSideRelation]()
    // A broadcast can outlive its first SQL execution. Pass the same current exchange
    // prefix as the native plan, not the execution id at initial publication.
    val cachePrefix = if (OmniUbConfig.current.sharedBhj) {
      materializedExchange(buildPlan).map(_.broadcastCacheKey).getOrElse("")
    } else ""
    val broadcastRDD = OmniBroadcastBuildSideRDD(sparkContext, broadcast, cachePrefix)
    streamedRDD :+ broadcastRDD
  }
}
