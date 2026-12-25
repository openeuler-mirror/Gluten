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

import org.apache.gluten.exception.GlutenNotSupportException
import org.apache.gluten.vectorized.OmniPlanEvaluatorJniWrapper

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, Literal}
import org.apache.spark.sql.types.StringType
import org.apache.spark.unsafe.types.UTF8String

import java.nio.charset.StandardCharsets.UTF_8
import java.util.regex.{Pattern, PatternSyntaxException}

import scala.util.control.NonFatal

private[gluten] object OmniRLikePattern {
  def prepare(expr: Expression): Expression = {
    if (expr.dataType != StringType) {
      throw new GlutenNotSupportException("Omni RLIKE requires a string pattern")
    }
    // Only constants can be compiled at planning time. Preserve casts on per-row patterns.
    if (!expr.foldable) {
      return expr
    }
    val pattern = try {
      expr.eval(InternalRow.empty)
    } catch {
      case NonFatal(_) =>
        throw new GlutenNotSupportException("Omni RLIKE could not evaluate the pattern")
    }
    val regex = pattern match {
      case value: UTF8String => value.toString
      case _ =>
        throw new GlutenNotSupportException("Omni RLIKE requires a non-null pattern")
    }
    try {
      Pattern.compile(regex)
    } catch {
      case _: PatternSyntaxException =>
        throw new GlutenNotSupportException("RLIKE pattern is invalid in Spark's Java regex engine")
    }
    // Validate the UTF-8 bytes that will be sent to the native expression.
    if (!OmniPlanEvaluatorJniWrapper.nativeIsRLikePatternSupported(regex.getBytes(UTF_8))) {
      throw new GlutenNotSupportException("RLIKE pattern is incompatible with Omni's RE2 engine")
    }
    Literal.create(regex, StringType)
  }
}
