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
package org.apache.gluten.extension

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{ProjectExecTransformer, WholeStageTransformer}
import org.apache.gluten.extension.columnar.transition.Transitions

import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  Expression,
  NamedExpression,
  StringViewToOmniVarcharCast
}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{
  ColumnarBroadcastExchangeExec,
  ColumnarInputAdapter,
  InputIteratorTransformer,
  ProjectExec,
  SparkPlan
}
import org.apache.spark.sql.execution.adaptive.{
  BroadcastQueryStageExec,
  QueryStageExec,
  ShuffleQueryStageExec
}
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, ReusedExchangeExec}

/**
 * Relocate StringView fallback cast projects off the broadcast build-side consumer edge.
 *
 * StringViewFallbackRule inserts a boundary ProjectExec with StringViewToOmniVarcharCast before a
 * rejecting operator (e.g. BHJ join condition using InSet). Under AQE the broadcast build side is
 * materialized as:
 *
 * {{{
 *   ProjectExecTransformer(cast)          <- stranded consumer-side cast
 *     +- InputIteratorTransformer
 *          +- BroadcastQueryStage
 *               +- ColumnarBroadcastExchange
 *                    +- FileScanTransformer
 * }}}
 *
 * ProjectExecTransformer above InputIteratorTransformer triggers Spark's "column support mismatch"
 * (TPC-DS q15/q19/q24). Push the cast into the broadcast query stage so the build side is:
 *
 * {{{
 *   InputIteratorTransformer
 *     +- BroadcastQueryStage
 *          +- ColumnarBroadcastExchange
 *               +- ProjectExecTransformer(cast)
 *                    +- FileScanTransformer
 * }}}
 *
 * ColumnarBroadcastExchangeExec calls executeColumnar on its child directly. A standalone
 * ProjectExecTransformer (outside WholeStageTransformer) does not implement doExecuteColumnar and
 * crashes with the same error even when it sits directly under the exchange
 * (Exchange > Project(cast) > WholeStage(scan), TPC-DS q15). Fold the cast into the whole stage,
 * or materialize it as C2R -> vanilla Project -> R2C when no whole stage is present.
 */
case class StringViewBroadcastCastPushdownRule() extends Rule[SparkPlan] {
  import StringViewBroadcastCastPushdownRule._

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!GlutenConfig.get.enableOmniStringView) {
      return plan
    }
    rewrite(plan)
  }

  /** transformUp does not descend into QueryStageExec.plan; rewrite it explicitly. */
  private def rewrite(plan: SparkPlan): SparkPlan = {
    val stageRewritten = plan.transformUp {
      case stage: QueryStageExec =>
        val rewrittenInner = rewriteExchangeSubtree(stage.plan)
        if (rewrittenInner.fastEquals(stage.plan)) {
          stage
        } else {
          updateStagePlan(stage, rewrittenInner)
        }
      case project @ ProjectExecTransformer(castList, child)
          if isStringViewCastBoundaryProject(castList) =>
        pushCastIntoBroadcastInput(child, castList).getOrElse(project)
    }
    rewriteExchangeSubtree(stageRewritten)
  }

  /** Fix every broadcast exchange subtree (also used for QueryStageExec.plan). */
  private def rewriteExchangeSubtree(plan: SparkPlan): SparkPlan = {
    plan.transformUp {
      case exchange: ColumnarBroadcastExchangeExec =>
        rewriteExchangeBuildSide(exchange)
      case exchange: BroadcastExchangeExec =>
        rewriteVanillaExchangeBuildSide(exchange)
    }
  }

  private def updateStagePlan(stage: QueryStageExec, newPlan: SparkPlan): QueryStageExec = {
    stage match {
      case bqs: BroadcastQueryStageExec => bqs.copy(plan = newPlan)
      case sqs: ShuffleQueryStageExec => sqs.copy(plan = newPlan)
      case other => other.withNewChildren(Seq(newPlan)).asInstanceOf[QueryStageExec]
    }
  }

  private def rewriteExchangeBuildSide(exchange: ColumnarBroadcastExchangeExec): SparkPlan = {
    rewriteExchangeChild(exchange, exchange.child)
  }

  private def rewriteVanillaExchangeBuildSide(exchange: BroadcastExchangeExec): SparkPlan = {
    rewriteExchangeChild(exchange, exchange.child)
  }

  private def rewriteExchangeChild(exchange: SparkPlan, child: SparkPlan): SparkPlan = {
    child match {
      // AQE broadcast build sides often materialize as Exchange > Project > WholeStage(scan).
      // Exchange calls executeColumnar on the direct child; fold the project into the stage.
      case project: ProjectExecTransformer if project.child.isInstanceOf[WholeStageTransformer] =>
        val wholeStage = project.child.asInstanceOf[WholeStageTransformer]
        exchange.withNewChildren(Seq(mergeCastIntoWholeStage(wholeStage, project.projectList)))
      case project: ProjectExec if project.child.isInstanceOf[WholeStageTransformer] =>
        val wholeStage = project.child.asInstanceOf[WholeStageTransformer]
        exchange.withNewChildren(Seq(mergeCastIntoWholeStage(wholeStage, project.projectList)))
      case project @ ProjectExecTransformer(castList, grandChild)
          if isStringViewCastBoundaryProject(castList) =>
        exchange.withNewChildren(Seq(attachCastToExchangeChild(castList, grandChild)))
      case project @ ProjectExec(castList, grandChild)
          if isStringViewCastBoundaryProject(castList) =>
        exchange.withNewChildren(Seq(attachCastToExchangeChild(castList, grandChild)))
      case _ =>
        exchange
    }
  }

  private def replaceStagePlan(stage: QueryStageExec, castList: Seq[NamedExpression]): QueryStageExec = {
    updateStagePlan(stage, insertCastBeforeBroadcastExchange(stage.plan, castList))
  }

  private def pushCastIntoBroadcastInput(
      child: SparkPlan,
      castList: Seq[NamedExpression]): Option[SparkPlan] = child match {
    case InputIteratorTransformer(ColumnarInputAdapter(stage: QueryStageExec))
        if hasBroadcastExchange(stage.plan) =>
      Some(InputIteratorTransformer(ColumnarInputAdapter(replaceStagePlan(stage, castList))))
    case ColumnarInputAdapter(stage: QueryStageExec) if hasBroadcastExchange(stage.plan) =>
      Some(ColumnarInputAdapter(replaceStagePlan(stage, castList)))
    case stage: QueryStageExec if hasBroadcastExchange(stage.plan) =>
      Some(replaceStagePlan(stage, castList))
    case InputIteratorTransformer(ColumnarInputAdapter(exchange)) if hasBroadcastExchange(exchange) =>
      Some(InputIteratorTransformer(ColumnarInputAdapter(insertCastBeforeBroadcastExchange(exchange, castList))))
    case ColumnarInputAdapter(exchange) if hasBroadcastExchange(exchange) =>
      Some(ColumnarInputAdapter(insertCastBeforeBroadcastExchange(exchange, castList)))
    case exchange if hasBroadcastExchange(exchange) =>
      Some(insertCastBeforeBroadcastExchange(exchange, castList))
    case _ => None
  }

  private def hasBroadcastExchange(plan: SparkPlan): Boolean = {
    plan.exists {
      case _: ColumnarBroadcastExchangeExec => true
      case _: BroadcastExchangeExec => true
      case _ => false
    }
  }

  private def insertCastBeforeBroadcastExchange(
      plan: SparkPlan,
      castList: Seq[NamedExpression]): SparkPlan = {
    plan match {
      case ex: ColumnarBroadcastExchangeExec =>
        ex.withNewChildren(Seq(attachCastToExchangeChild(castList, ex.child)))
      case ex: BroadcastExchangeExec =>
        ex.withNewChildren(Seq(ProjectExec(castList, ex.child)))
      case reused @ ReusedExchangeExec(_, child) =>
        reused.withNewChildren(Seq(insertCastBeforeBroadcastExchange(child, castList)))
      case other =>
        other.withNewChildren(other.children.map(insertCastBeforeBroadcastExchange(_, castList)))
    }
  }
}

object StringViewBroadcastCastPushdownRule {
  private def exprContainsStringViewCast(e: Expression): Boolean = e match {
    case _: StringViewToOmniVarcharCast => true
    case other =>
      other.getClass.getSimpleName.contains("StringViewToOmniVarcharCast") ||
        other.prettyName.contains("string_view_to_omni_varchar_cast") ||
        other.children.exists(exprContainsStringViewCast)
  }

  def isStringViewCastBoundaryProject(list: Seq[NamedExpression]): Boolean = {
    list.nonEmpty && list.exists(exprContainsStringViewCast) && list.forall {
      case Alias(StringViewToOmniVarcharCast(_: Attribute), _) => true
      case Alias(e, _) if exprContainsStringViewCast(e) => true
      case _: Attribute => true
      case other if !exprContainsStringViewCast(other) => true
      case _ => false
    }
  }

  /** Attach a cast boundary directly under a broadcast exchange without stranding Project outside WST. */
  private[StringViewBroadcastCastPushdownRule] def attachCastToExchangeChild(
      castList: Seq[NamedExpression],
      child: SparkPlan): SparkPlan = {
    child match {
      case wst: WholeStageTransformer =>
        mergeCastIntoWholeStage(wst, castList)
      case other =>
        materializeCastAtRowBoundary(castList, other)
    }
  }

  private[StringViewBroadcastCastPushdownRule] def mergeCastIntoWholeStage(
      wholeStage: WholeStageTransformer,
      castList: Seq[NamedExpression]): WholeStageTransformer = {
    wholeStage
      .withNewChildren(Seq(ProjectExecTransformer(castList, wholeStage.child)))
      .asInstanceOf[WholeStageTransformer]
  }

  private def materializeCastAtRowBoundary(
      castList: Seq[NamedExpression],
      child: SparkPlan): SparkPlan = {
    val rowProject = ProjectExec(castList, Transitions.toRowPlan(child))
    Transitions.toBatchPlan(rowProject, BackendsApiManager.getSettings.primaryBatchType)
  }
}
