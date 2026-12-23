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

import org.apache.gluten.expression.GenericExpressionTransformer
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite

class OmniArrayFilterTransformerSuite extends AnyFunSuite {
  private val rowType = StructType(Seq(StructField("v", IntegerType)))
  private val input = AttributeReference("a", ArrayType(rowType))()
  private val variable = NamedLambdaVariable("x", rowType, nullable = true)

  private def transform(value: Expression): GenericExpressionTransformer = {
    val lambda = LambdaFunction(IsNotNull(value), Seq(variable))
    val expr = ArrayFilter(input, lambda)
    new OmniSparkPlanExecApi().genArrayFilterTransformer(
      "filter",
      GenericExpressionTransformer("input", Nil, input),
      GenericExpressionTransformer("lambda", Nil, lambda),
      expr).asInstanceOf[GenericExpressionTransformer]
  }

  test("compact only when checking the lambda variable itself") {
    val result = transform(variable)
    assert(result.substraitExprName == "array_compact")
    assert(result.children.size == 1)
  }

  test("retain the predicate when checking a struct field") {
    val result = transform(GetStructField(variable, 0))
    assert(result.substraitExprName == "filter")
    assert(result.children.size == 2)
  }

  test("retain the predicate when checking another variable") {
    val result = transform(NamedLambdaVariable("y", rowType, nullable = true))
    assert(result.substraitExprName == "filter")
    assert(result.children.size == 2)
  }
}
