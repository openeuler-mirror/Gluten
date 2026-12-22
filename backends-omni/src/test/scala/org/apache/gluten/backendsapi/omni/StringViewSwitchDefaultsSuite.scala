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
import org.apache.spark.sql.internal.SQLConf

/**
 * spark.omni.stringview.enabled alone turns the full StringView path on: the operator gates,
 * nativeRowToColumnar and BHJ hash-table reuse follow it when unset, and an explicit value of any
 * of them always wins.
 */
class StringViewSwitchDefaultsSuite extends SparkFunSuite {

  private val Sv = GlutenConfig.OMNI_STRING_VIEW_ENABLED_KEY
  private val Bhj = GlutenConfig.OMNI_BUILD_HASH_TABLE_ONCE_PER_EXECUTOR_KEY
  private val R2c = GlutenConfig.OMNI_NATIVE_ROW_TO_COLUMNAR_KEY
  private val Gates = Seq(
    "spark.omni.stringview.broadcastKey.enabled",
    "spark.omni.stringview.sortMergeJoin.enabled",
    "spark.omni.stringview.shuffledHashJoin.nonInner.enabled",
    "spark.omni.stringview.expand.enabled")

  private def withConf[T](kv: (String, String)*)(f: GlutenConfig => T): T = {
    val conf = new SQLConf
    kv.foreach { case (k, v) => conf.setConfString(k, v) }
    SQLConf.withExistingConf(conf)(f(GlutenConfig.get))
  }

  private def gates(c: GlutenConfig): Seq[Boolean] = Seq(
    c.enableOmniStringViewBroadcastKey,
    c.enableOmniStringViewSortMergeJoin,
    c.enableOmniStringViewShuffledHashJoinNonInner,
    c.enableOmniStringViewExpand)

  test("followsOmniStringView: explicit value wins, unset follows stringview.enabled") {
    def resolve(kv: (String, String)*): Boolean =
      GlutenConfig.followsOmniStringView(kv.toMap.get, Bhj)
    assert(!resolve())
    assert(resolve(Sv -> "true"))
    assert(!resolve(Sv -> "false"))
    assert(!resolve(Sv -> "true", Bhj -> "false"))
    assert(resolve(Sv -> "false", Bhj -> "true"))
    assert(resolve(Bhj -> "true"))
  }

  test("operator gates and nativeRowToColumnar follow stringview.enabled when unset") {
    withConf() { c =>
      assert(!c.enableOmniStringView)
      assert(gates(c).forall(!_))
      assert(!c.enableOmniNativeRowToColumnar)
    }
    withConf(Sv -> "true") { c =>
      assert(gates(c).forall(identity))
      assert(c.enableOmniNativeRowToColumnar)
    }
    withConf(Seq(Sv -> "true", R2c -> "false") ++ Gates.map(_ -> "false"): _*) { c =>
      assert(gates(c).forall(!_))
      assert(!c.enableOmniNativeRowToColumnar)
    }
    withConf(Seq(R2c -> "true") ++ Gates.map(_ -> "true"): _*) { c =>
      assert(gates(c).forall(identity))
      assert(c.enableOmniNativeRowToColumnar)
    }
  }

  test("native runtime conf carries the resolved BHJ reuse value") {
    def native(kv: (String, String)*): String =
      GlutenConfig.getOmniConf(OmniBackend.BACKEND_NAME, kv.toMap).get(Bhj)
    assert(native() == "false")
    assert(native(Sv -> "true") == "true")
    assert(native(Sv -> "true", Bhj -> "false") == "false")
    assert(native(Sv -> "false", Bhj -> "true") == "true")
  }
}
