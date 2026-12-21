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
package org.apache.gluten.expression

import org.apache.spark.sql.catalyst.expressions.{Add, AttributeReference, Expression, Subtract}
import org.apache.spark.sql.types.DecimalType

import com.google.gson.JsonParser
import org.scalatest.funsuite.AnyFunSuite

class OmniDecimalShuffleSuite extends AnyFunSuite {
  test("SubqueryBroadcast_008 aligns mixed decimals without rounding shuffle keys") {
    val wide = AttributeReference("a", DecimalType(20, 0))()
    val small = AttributeReference("b", DecimalType(16, 6))()
    val result = DecimalType(27, 6)
    def json(expr: Expression, out: DecimalType) = JsonParser.parseString(
      OmniExpressionAdaptor.rewriteToOmniJsonExpressionLiteral(
        expr, Map(wide.exprId -> 0, small.exprId -> 1), out)).getAsJsonObject

    for ((expr, op) <- Seq(Add(wide, small) -> "ADD", Subtract(small, wide) -> "SUBTRACT")) {
      val binary = json(expr, result)
      assert(binary.get("operator").getAsString == op)
      for (side <- Seq("left", "right")) {
        val cast = binary.getAsJsonObject(side)
        assert(cast.get("function_name").getAsString == "CAST")
        assert(cast.get("precision").getAsInt == 27 && cast.get("scale").getAsInt == 6)
      }
    }
    assert(!json(Add(wide, wide), DecimalType(21, 0)).getAsJsonObject("left").has("function_name"))
    intercept[UnsupportedOperationException](json(Add(wide, small), DecimalType(25, 5)))
    intercept[UnsupportedOperationException](json(Add(wide, small), DecimalType(25, 6)))
  }
}
