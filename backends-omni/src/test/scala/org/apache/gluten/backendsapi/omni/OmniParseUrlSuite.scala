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

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Literal, ParseUrl}
import org.apache.spark.sql.types.StringType

import org.scalatest.funsuite.AnyFunSuite

class OmniParseUrlSuite extends AnyFunSuite {
  test("parse_url preserves Spark error mode and blocks Java regex keys outside the native subset") {
    val validator = new OmniValidatorApi
    val url = AttributeReference("url", StringType)()
    val host = Seq(url, Literal("HOST"))
    val query = Seq(url, Literal("QUERY"))
    def supported(expr: ParseUrl): Boolean = validator.doExprValidate("parse_url", expr)

    assert(supported(ParseUrl(host, failOnError = false)))
    assert(!supported(ParseUrl(host, failOnError = true)))
    assert(supported(ParseUrl(query :+ Literal("user_id"), failOnError = false)))
    assert(!supported(ParseUrl(query :+ Literal("user.id"), failOnError = false)))
    assert(!supported(ParseUrl(query :+ AttributeReference("key", StringType)(), failOnError = false)))
  }
}
