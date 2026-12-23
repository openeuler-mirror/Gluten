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
package org.apache.gluten.extension.columnar

import org.apache.spark.sql.execution.LocalTableScanExec

import org.scalatest.funsuite.AnyFunSuite

class FallbackTagsSuite extends AnyFunSuite {
  test("identical fallback reasons are not appended twice") {
    val plan = LocalTableScanExec(Nil, Nil)
    val reason = "Native validation failed: codegen blocked; vectorization blocked"
    FallbackTags.add(plan, reason)
    FallbackTags.add(plan, reason)
    assert(FallbackTags.get(plan).reason() == reason)
  }

  test("different reasons and exclusive tags retain their semantics") {
    val plan = LocalTableScanExec(Nil, Nil)
    FallbackTags.add(plan, "first")
    FallbackTags.add(plan, "second")
    assert(FallbackTags.get(plan).reason() == "first; second")
    FallbackTags.add(plan, FallbackTag.Exclusive("exclusive"))
    FallbackTags.add(plan, "third")
    assert(FallbackTags.get(plan).reason() == "exclusive")
  }
}
