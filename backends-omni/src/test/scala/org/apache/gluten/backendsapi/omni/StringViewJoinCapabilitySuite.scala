/*
 * Copyright (C) 2026-2026. Huawei Technologies Co., Ltd. All rights reserved.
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

import org.apache.gluten.config.GlutenConfig

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.expressions.{
  AttributeReference,
  StringViewToOmniVarcharCast
}
import org.apache.spark.sql.catalyst.optimizer.BuildRight
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter}
import org.apache.spark.sql.execution.LocalTableScanExec
import org.apache.spark.sql.execution.joins.{
  ShuffledHashJoinExec,
  SortMergeJoinExec
}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{Metadata, StringType}

/** Which join surfaces accept StringView inputs under each operator gate. */
class StringViewJoinCapabilitySuite extends SparkFunSuite {

  private def svAttr(name: String): AttributeReference =
    AttributeReference(
      name,
      StringType,
      nullable = true,
      metadata = StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty))()

  private def withStringView[T](extra: (String, String)*)(f: => T): T = {
    val conf = new SQLConf
    conf.setConfString(GlutenConfig.ENABLE_OMNI_STRING_VIEW.key, "true")
    extra.foreach { case (k, v) => conf.setConfString(k, v) }
    SQLConf.withExistingConf(conf)(f)
  }

  test("SortMergeJoin and non-inner ShuffledHashJoin follow stringview.enabled unless set") {
    val l = svAttr("l")
    val r = svAttr("r")
    val smj = SortMergeJoinExec(Seq(l), Seq(r), Inner, None,
      LocalTableScanExec(Seq(l), Nil), LocalTableScanExec(Seq(r), Nil))
    val shj = ShuffledHashJoinExec(Seq(l), Seq(r), LeftOuter, BuildRight, None,
      LocalTableScanExec(Seq(l), Nil), LocalTableScanExec(Seq(r), Nil))
    // Unset gates follow stringview.enabled=true.
    withStringView() {
      assert(!StringViewCapability.operatorRejectsStringView(smj))
      assert(!StringViewCapability.operatorRejectsStringView(shj))
    }
    // An explicit false still turns a gate off.
    withStringView(
      "spark.omni.stringview.sortMergeJoin.enabled" -> "false",
      "spark.omni.stringview.shuffledHashJoin.nonInner.enabled" -> "false") {
      assert(StringViewCapability.operatorRejectsStringView(smj))
      assert(StringViewCapability.operatorRejectsStringView(shj))
    }
    // A gate set true does nothing while StringView itself is off.
    withStringView(
      GlutenConfig.ENABLE_OMNI_STRING_VIEW.key -> "false",
      "spark.omni.stringview.sortMergeJoin.enabled" -> "true",
      "spark.omni.stringview.shuffledHashJoin.nonInner.enabled" -> "true") {
      assert(StringViewCapability.operatorRejectsStringView(smj))
      assert(StringViewCapability.operatorRejectsStringView(shj))
    }
  }
}
