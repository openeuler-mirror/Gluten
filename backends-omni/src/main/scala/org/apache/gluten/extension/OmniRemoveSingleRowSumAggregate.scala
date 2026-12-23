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
package org.apache.gluten.extension

import org.apache.gluten.config.GlutenConfig

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Sum}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.types.{DoubleType, LongType}

/** Replaces a second grouping by the same keys with a projection over the first aggregate. */
object OmniRemoveSingleRowSumAggregate extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    val config = GlutenConfig.get
    if (!plan.resolved || !config.enableGluten || !config.removeSingleRowSumAggregate) {
      return plan
    }

    plan.transformUp {
      case aggregate: Aggregate if aggregate.groupingExpressions.nonEmpty =>
        rewrite(aggregate)
    }
  }

  private def rewrite(outer: Aggregate): LogicalPlan = {
    val sums = outer.aggregateExpressions.flatMap(_.collect {
      case aggregate: AggregateExpression => aggregate
    })
    if (sums.isEmpty || !outer.aggregateExpressions.forall(_.deterministic)) {
      return outer
    }

    aggregateOutputs(outer.child) match {
      case Some((inner, outputs))
          if ExpressionSet(outer.groupingExpressions.map(expand(_, outputs))) ==
            ExpressionSet(inner.groupingExpressions) &&
            inner.groupingExpressions.forall(_.deterministic) &&
            sums.forall(isSingleRowSum(_, outputs)) =>
        val projectList = outer.aggregateExpressions.map { expression =>
          expression.transformUp {
            case aggregate: AggregateExpression => aggregate.aggregateFunction.asInstanceOf[Sum].child
          }.asInstanceOf[NamedExpression]
        }
        Project(projectList, outer.child)
      case _ => outer
    }
  }

  // Follow aliases to recover the expressions that produced the inner aggregate's output.
  private def aggregateOutputs(
      plan: LogicalPlan): Option[(Aggregate, AttributeMap[Expression])] = plan match {
    case aggregate: Aggregate =>
      Some((aggregate, AttributeMap(aggregate.aggregateExpressions.map { expression =>
        expression.toAttribute -> withoutAlias(expression)
      })))
    case Project(projectList, child) =>
      aggregateOutputs(child).map {
        case (aggregate, outputs) =>
          val projected = projectList.map { expression =>
            expression.toAttribute -> expand(withoutAlias(expression), outputs)
          }
          (aggregate, AttributeMap(projected))
      }
    case _ => None
  }

  private def withoutAlias(expression: NamedExpression): Expression = expression match {
    case alias: Alias => alias.child
    case other => other
  }

  private def expand(
      expression: Expression,
      outputs: AttributeMap[Expression]): Expression = {
    expression.transformUp {
      case attribute: Attribute if outputs.contains(attribute) => outputs(attribute)
    }
  }

  private def isSingleRowSum(
      aggregate: AggregateExpression,
      outputs: AttributeMap[Expression]): Boolean = aggregate match {
    case AggregateExpression(sum: Sum, Complete, false, None, _)
        if sum.child.isInstanceOf[Attribute] =>
      sum.child.dataType match {
        case LongType => true
        case DoubleType =>
          // SUM can normalize negative zero. A BIGINT divided by a positive finite double
          // cannot produce negative zero, so this shape preserves the original result.
          expand(sum.child, outputs) match {
            case divide: Divide =>
              (divide.left, divide.right) match {
                case (cast: Cast, Literal(divisor: Double, DoubleType)) =>
                  cast.child.dataType == LongType && cast.dataType == DoubleType &&
                  divisor > 0.0 && divisor <= Double.MaxValue
                case _ => false
              }
            case _ => false
          }
        case _ => false
      }
    case _ => false
  }
}
