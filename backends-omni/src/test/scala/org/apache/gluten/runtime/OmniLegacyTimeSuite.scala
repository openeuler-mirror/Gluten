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

package org.apache.gluten.runtime

import org.apache.spark.sql.internal.SQLConf

import org.scalatest.funsuite.AnyFunSuite

import java.util.{HashMap, TimeZone}

class OmniLegacyTimeSuite extends AnyFunSuite {
  test("UnixTime_170 uses the session zone for LEGACY rebasing starting in Spark 3.5.2") {
    val sql = new SQLConf
    sql.setConfString("spark.sql.session.timeZone", "Asia/Shanghai")
    sql.setConfString("spark.sql.legacy.timeParserPolicy", "LEGACY")
    def zone(version: String): (String, String) = {
      val conf = new HashMap[String, String]()
      OmniRuntime.putLegacyTimeConf(conf, sql, version, TimeZone.getTimeZone("UTC"))
      assert(conf.get("spark.sql.legacy.timeParserPolicy") == sql.legacyTimeParserPolicy.toString)
      (conf.get("spark.gluten.sql.omni.jvmTimeZone"), conf.get("spark.gluten.sql.omni.jvmRawOffsetSeconds"))
    }

    assert(zone("3.2.0") == ("UTC", "0"))
    assert(zone("3.5.1") == ("UTC", "0"))
    assert(zone("3.5.2") == ("Asia/Shanghai", "28800"))
    sql.setConfString("spark.sql.session.timeZone", "GMT+08:00")
    assert(zone("3.5.10") == ("GMT+08:00", "28800"))
    sql.setConfString("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    assert(zone("3.5.2") == ("UTC", "0"))
  }
}
