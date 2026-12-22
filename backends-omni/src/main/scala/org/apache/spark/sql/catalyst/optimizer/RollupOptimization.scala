package org.apache.spark.sql.catalyst.optimizer

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{ExpandExecTransformer, OmniHashAggregateExecTransformer, OmniRollUpOptimizeTransformer, OmniAdaptiveHashAggregateExecTransformer, HashAggregateExecTransformer}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Literal, StringViewToOmniVarcharCast}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.types.StringType

import scala.math.pow

case class RollupOptimization(session: SparkSession) extends Rule[SparkPlan] {
  def matchRollupOptimization(expandExec: ExpandExecTransformer): Boolean = {
    // Expand operator contains "count(distinct)", "rollup", "cube", "grouping sets",
    // it checks whether match "rollup" operations and part "grouping sets" operation.
    // For example, grouping columns a and b, such as rollup(a, b), grouping sets((a, b), (a)).
    if (expandExec.projections.length == 1) {
      return false
    }
    var step = 0
    expandExec.projections.foreach(
      projection => {
        projection.last match {
          case literal: Literal =>
            if (literal.value != (pow(2, step) - 1)) {
              return false
            }
          case _ =>
            return false
        }
        step += 1
      })
    true
  }

  def replaceWithColumnarPlan(plan: SparkPlan): SparkPlan = {
    plan.transformUp {
      case p @ (OmniHashAggregateExecTransformer(_, _, _, _, _, _, ExpandExecTransformer(_, _, _))
           | OmniAdaptiveHashAggregateExecTransformer(_, _, _, _, _, _, ExpandExecTransformer(_, _, _))) =>
        transformer(p.asInstanceOf[HashAggregateExecTransformer])
    }
  }

  def transformer(p: HashAggregateExecTransformer): SparkPlan = {
    val expand = p.child.asInstanceOf[ExpandExecTransformer]
    // The native GroupingOperator aggregates the finest grouping set once and rolls the coarser sets
    // up from that result; StringView grouping keys flow through it (vectorized projections, SV
    // HashAgg keys). Only a string-valued aggregate over a StringView input (MIN/MAX/FIRST/LAST) has
    // an intermediate buffer type this transformer does not declare as StringView, so keep the
    // plain Expand + HashAgg path for that shape.
    val stringViewStringAggregate = p.aggregateExpressions.exists { ae =>
      ae.aggregateFunction.dataType == StringType &&
        ae.aggregateFunction.references.exists(a => StringViewToOmniVarcharCast.isPhysicalStringView(a))
    }
    val isMatchRollupOptimization = !stringViewStringAggregate && matchRollupOptimization(expand)
    if (isMatchRollupOptimization) {
      // The sparkPlan: ColumnarExpandExec -> ColumnarHashAggExec => ColumnarExpandExec -> ColumnarHashAggExec -> ColumnarOptRollupExec.
      // ColumnarHashAggExec handles the first combination by Partial mode, i.e. projections[0].
      // ColumnarOptRollupExec handles the residual combinations by PartialMerge mode, i.e. projections[1]~projections[n].
      OmniRollUpOptimizeTransformer(
        p.requiredChildDistributionExpressions,
        p.groupingExpressions,
        p.aggregateExpressions,
        p.aggregateAttributes,
        p.initialInputBufferOffset,
        p.resultExpressions,
        expand,
        expand.child
      )
    } else {
      p
    }
  }

  override def apply(plan: SparkPlan): SparkPlan = {
    if (GlutenConfig.get.enableRollupOptimization) {
      replaceWithColumnarPlan(plan)
    } else {
      plan
    }
  }
}
