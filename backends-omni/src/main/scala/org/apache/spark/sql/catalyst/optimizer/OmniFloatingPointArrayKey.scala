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
package org.apache.spark.sql.catalyst.optimizer

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.types.ArrayType

object OmniFloatingPointArrayKey {

  // Omni sorts and groups floating point values with Spark semantics, including inside arrays.
  def rewrite(key: Expression, input: Seq[Attribute]): Expression = key match {
    case KnownFloatingPointNormalized(ArrayTransform(attribute: Attribute, _))
        if attribute.dataType.isInstanceOf[ArrayType] &&
          RowOrdering.isOrderable(attribute.dataType) &&
          input.exists(a => a.exprId == attribute.exprId && a.dataType == attribute.dataType) &&
          matches(key, NormalizeFloatingNumbers.normalize(attribute), Map.empty) =>
      attribute
    case _ => key
  }

  // Recognize Spark's entire normalization tree, allowing only new lambda binding identities.
  private def matches(
      actual: Expression,
      expected: Expression,
      bindings: Map[ExprId, ExprId]): Boolean = (actual, expected) match {
    case (
          LambdaFunction(body, Seq(a: NamedLambdaVariable), false),
          LambdaFunction(expectedBody, Seq(e: NamedLambdaVariable), false)) =>
      a.dataType == e.dataType && a.nullable == e.nullable && !bindings.contains(a.exprId) &&
        matches(body, expectedBody, bindings.updated(a.exprId, e.exprId))
    case (a: NamedLambdaVariable, e: NamedLambdaVariable) =>
      a.dataType == e.dataType && a.nullable == e.nullable &&
        bindings.get(a.exprId).contains(e.exprId)
    case _ =>
      actual.getClass == expected.getClass && actual.children.size == expected.children.size &&
        actual.children.zip(expected.children).forall { case (a, e) => matches(a, e, bindings) } &&
        actual.withNewChildren(expected.children) == expected
  }
}
