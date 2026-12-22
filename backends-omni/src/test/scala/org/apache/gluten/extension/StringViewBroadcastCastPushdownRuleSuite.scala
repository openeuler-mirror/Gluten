/*
 * Copyright (C) 2026-2026. Huawei Technologies Co., Ltd. All rights reserved.
 */
package org.apache.gluten.extension

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{ProjectExecTransformer, WholeStageTransformer}

import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  AttributeReference,
  IsNotNull,
  NamedExpression,
  StringViewToOmniVarcharCast
}
import org.apache.spark.sql.catalyst.plans.physical.IdentityBroadcastMode
import org.apache.spark.sql.execution.{
  ColumnarInputAdapter,
  FilterExec,
  InputIteratorTransformer,
  LocalTableScanExec,
  ProjectExec,
  SparkPlan
}
import org.apache.spark.sql.execution.exchange.BroadcastExchangeExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{Metadata, StringType}

// WholeStageTransformer reads sparkContext when it is built, so the hand-built plans need a session.
class StringViewBroadcastCastPushdownRuleSuite extends SharedSparkSession {

  private def svAttr(name: String): AttributeReference =
    AttributeReference(
      name,
      StringType,
      nullable = true,
      metadata = StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty))()

  private def castList(s: AttributeReference): Seq[NamedExpression] =
    Seq(Alias(StringViewToOmniVarcharCast(s), s.name)(s.exprId))

  // A broadcast build side whose scan already sits in a whole stage, so the pushed cast folds into it.
  private def broadcastOfWholeStage(s: AttributeReference): BroadcastExchangeExec =
    BroadcastExchangeExec(IdentityBroadcastMode, WholeStageTransformer(LocalTableScanExec(Seq(s), Nil))(1))

  private def withStringView[T](f: => T): T = {
    val conf = new SQLConf
    conf.setConfString(GlutenConfig.ENABLE_OMNI_STRING_VIEW.key, "true")
    SQLConf.withExistingConf(conf)(f)
  }

  // The cast ends up as a ProjectExecTransformer inside the whole stage under the broadcast exchange.
  private def assertCastFoldedUnderExchange(plan: SparkPlan): Unit = {
    val exchange = plan.collectFirst { case e: BroadcastExchangeExec => e }
    assert(exchange.isDefined, plan.treeString)
    exchange.get.child match {
      case wst: WholeStageTransformer =>
        assert(wst.child.isInstanceOf[ProjectExecTransformer], plan.treeString)
      case other => fail(s"expected the cast folded into a whole stage, got\n${other.treeString}")
    }
    assert(!plan.exists {
      case p: ProjectExecTransformer => p.child.exists(_.isInstanceOf[BroadcastExchangeExec])
      case _ => false
    }, plan.treeString)
  }

  test("a cast project above a broadcast input is pushed into the broadcast build side") {
    withStringView {
      val s = svAttr("s")
      val inputs: Seq[SparkPlan => SparkPlan] = Seq(
        exchange => exchange,
        exchange => ColumnarInputAdapter(exchange),
        exchange => InputIteratorTransformer(ColumnarInputAdapter(exchange)),
        exchange => FilterExec(IsNotNull(s), exchange))
      inputs.foreach { wrap =>
        val plan = ProjectExecTransformer(castList(s), wrap(broadcastOfWholeStage(s)))
        assertCastFoldedUnderExchange(StringViewBroadcastCastPushdownRule().apply(plan))
      }
    }
  }

  test("without a whole stage the cast is materialized at a row boundary under the exchange") {
    withStringView {
      val s = svAttr("s")
      val scan = LocalTableScanExec(Seq(s), Nil)
      Seq[SparkPlan](ProjectExecTransformer(castList(s), scan), ProjectExec(castList(s), scan)).foreach { project =>
        val rewritten = StringViewBroadcastCastPushdownRule().apply(BroadcastExchangeExec(IdentityBroadcastMode, project))
        assert(rewritten.exists {
          case p: ProjectExec => !p.child.isInstanceOf[WholeStageTransformer]
          case _ => false
        }, rewritten.treeString)
      }
    }
  }

  test("a standalone project cannot execute a broadcast without broadcast partitioning") {
    val s = svAttr("s")
    val project = ProjectExecTransformer(Seq(s), LocalTableScanExec(Seq(s), Nil))
    intercept[UnsupportedOperationException](project.doExecuteBroadcast[Any]())
  }
}
