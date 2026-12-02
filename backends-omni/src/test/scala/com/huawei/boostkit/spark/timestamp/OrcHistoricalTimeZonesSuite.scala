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

package com.huawei.boostkit.spark.timestamp

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ArrayNode
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant
import java.util.TimeZone
import scala.collection.JavaConverters._

class OrcHistoricalTimeZonesSuite extends AnyFunSuite {
  private def offsetAt(table: ArrayNode, instant: Instant): Long = {
    val values = table.elements().asScala.map(_.asLong()).toVector
    values.drop(2).grouped(2).takeWhile(_.head <= instant.getEpochSecond)
      .foldLeft(values(1))((_, pair) => pair(1))
  }

  test("historical ORC offset intervals match legacy JVM offsets") {
    val times = Seq(
      "1017-02-17T16:00:00Z",
      "1899-12-31T23:59:59Z",
      "1900-01-01T00:00:00Z",
      "1900-01-15T00:00:00Z",
      "1900-12-31T15:54:16Z",
      "1900-12-31T15:54:17Z",
      "1911-03-10T23:50:38Z",
      "1911-03-10T23:50:39Z",
      "1969-12-31T23:59:59Z").map(Instant.parse)
    for (name <- Seq("Asia/Shanghai", "Europe/Paris", "Asia/Kathmandu", "GMT", "Etc/GMT-8")) {
      val zone = TimeZone.getTimeZone(name)
      val table = OrcHistoricalTimeZones.buildTable(zone)
      for (instant <- times) {
        assert(offsetAt(table, instant) == zone.getOffset(instant.toEpochMilli) / 1000,
          s"$name at $instant")
      }
    }
  }

  test("initialize serializes the executor default and JVM zone IDs") {
    val registry = new ObjectMapper().readTree(OrcHistoricalTimeZones.serialize())
    assert(registry.path("reader").asText() == TimeZone.getDefault.getID)
    assert(registry.path("zones").has(registry.path("reader").asText()))
    assert(TimeZone.getAvailableIDs.forall(registry.path("zones").has(_)))
  }

  test("serialized offsets match JVM at historical transitions across all region IDs") {
    val start = Instant.parse("1900-01-01T00:00:00Z")
    val end = Instant.EPOCH
    for (name <- TimeZone.getAvailableIDs) {
      val zone = TimeZone.getTimeZone(name)
      val table = OrcHistoricalTimeZones.buildTable(zone)
      val yearly = (1900 until 1970).iterator.map { year =>
        Instant.parse(s"$year-07-01T00:00:00Z")
      }
      val transitions = zone.toZoneId.getRules.getTransitions.iterator().asScala
        .map(_.getInstant)
        .filter(instant => !instant.isBefore(start) && instant.isBefore(end))
        .flatMap(instant => Iterator(instant.minusSeconds(1), instant))
      for (instant <- Iterator(start.minusSeconds(1), start) ++ yearly ++ transitions) {
        assert(
          offsetAt(table, instant) == zone.getOffset(instant.toEpochMilli) / 1000,
          s"$name at $instant")
      }
    }
  }
}
