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

import org.apache.spark.sql.catalyst.expressions.{CaseWhen, Expression, Literal, Size}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.types.ArrayType

/** Avoid building constant arrays just to check their lengths before explode. */
object OmniSimplifyConstantArraySize extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = plan.transformUp {
    case node =>
      node.transformExpressionsUp { case size: Size => simplify(size) }
  }

  private def arrayLength(expression: Expression): Option[Literal] = expression match {
    case Literal(value: ArrayData, _: ArrayType) => Some(Literal(value.numElements()))
    case _ => None
  }

  private def simplify(size: Size): Expression = size.child match {
    case CaseWhen(branches, Some(otherwise)) =>
      val lengths = branches.map { case (_, value) => arrayLength(value) }
      val elseLength = arrayLength(otherwise)
      if (lengths.forall(_.isDefined) && elseLength.isDefined) {
        // Preserve branch order and NULL-condition semantics. Only non-null array
        // literals are eligible, so legacy size(NULL) behavior is unaffected.
        CaseWhen(
          branches.zip(lengths).map { case ((condition, _), length) => (condition, length.get) },
          elseLength)
      } else {
        size
      }
    case _ => size
  }
}
