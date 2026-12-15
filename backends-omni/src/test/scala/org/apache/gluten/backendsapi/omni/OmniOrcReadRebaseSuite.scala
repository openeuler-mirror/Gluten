/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"). You may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.gluten.backendsapi.omni

import com.huawei.boostkit.spark.timestamp.TimestampUtil
import org.scalatest.funsuite.AnyFunSuite

class OmniOrcReadRebaseSuite extends AnyFunSuite {
  test("ORC scan keeps fixed UTC+08:00 distinct from Asia/Shanghai") {
    val timestamps = TimestampUtil.getInstance()
    val shanghai = timestamps.getOrcReadRebase("Asia/Shanghai")
    assert(shanghai.getTz == "Asia/Shanghai")
    assert(shanghai.getDiffs.contains(-343000000L))

    Seq("Etc/GMT-8", "GMT+08:00", "GMT+8").foreach {
      zone =>
        val fixed = timestamps.getOrcReadRebase(zone)
        assert(fixed.getTz == "Etc/GMT-8")
        assert(fixed.getDiffs.forall(_ % 86400000000L == 0L))
    }
  }
}
