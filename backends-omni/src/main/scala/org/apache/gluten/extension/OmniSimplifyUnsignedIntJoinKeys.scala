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

import org.apache.spark.sql.catalyst.expressions.{And, Attribute, BitwiseAnd, Cast, EqualTo, Expression, Literal}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Join, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.types.{IntegerType, LongType}

/** Uses the original INT columns for equality between unsigned views of INT join keys. */
object OmniSimplifyUnsignedIntJoinKeys extends Rule[LogicalPlan] {
  private val UnsignedIntMask = 0xffffffffL

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val config = GlutenConfig.get
    if (!plan.resolved || !config.enableGluten || !config.simplifyUnsignedIntJoinKeys) {
      return plan
    }

    plan.transformUp {
      case join: Join if join.joinType == Inner && join.condition.isDefined =>
        val condition = join.condition.map(rewriteConjuncts(_, join))
        if (condition == join.condition) join else join.copy(condition = condition)
    }
  }

  private def rewriteConjuncts(condition: Expression, join: Join): Expression = condition match {
    case And(left, right) =>
      val newLeft = rewriteConjuncts(left, join)
      val newRight = rewriteConjuncts(right, join)
      if (newLeft == left && newRight == right) condition else And(newLeft, newRight)
    case EqualTo(left, right) =>
      (unsignedIntInput(left), unsignedIntInput(right)) match {
        case (Some(leftKey), Some(rightKey))
            if (join.left.outputSet.contains(leftKey) && join.right.outputSet.contains(rightKey)) ||
              (join.right.outputSet.contains(leftKey) && join.left.outputSet.contains(rightKey)) =>
          // The full 32-bit mask is injective over INT and preserves NULL.
          EqualTo(leftKey, rightKey)
        case _ => condition
      }
    case _ => condition
  }

  private def unsignedIntInput(expression: Expression): Option[Attribute] = {
    val cast = expression match {
      case BitwiseAnd(cast: Cast, Literal(UnsignedIntMask, LongType)) => cast
      case BitwiseAnd(Literal(UnsignedIntMask, LongType), cast: Cast) => cast
      case _ => return None
    }

    cast.child match {
      case attribute: Attribute if attribute.dataType == IntegerType && cast.dataType == LongType =>
        Some(attribute)
      case _ => None
    }
  }
}
