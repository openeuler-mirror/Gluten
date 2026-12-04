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
package org.apache.gluten.execution

import org.apache.spark.SparkConf
import org.apache.spark.sql.{Encoder, Encoders, QueryTest}
import org.apache.spark.sql.execution.{CoGroupExec, OmniCoGroupExec}
import org.apache.spark.sql.test.SharedSparkSession

class OmniCoGroupSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
    .set("spark.memory.offHeap.enabled", "true")
    .set("spark.memory.offHeap.size", "512m")
    .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
    .set("spark.gluten.ui.enabled", "false")

  for (enabled <- Seq(false, true)) {
    test(s"sorted cogroup streams a composite key across batches (Gluten enabled=$enabled)") {
      withSQLConf(
        "spark.gluten.enabled" -> enabled.toString,
        "spark.gluten.sql.columnar.maxBatchSize" -> "512",
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.shuffle.partitions" -> "1") {
        val values = 0 until 12000
        val left = (values.map(value => (1, "a", value)) ++ Seq((1, "b", 0), (1, "b", 1))).toDS()
        val right = (values.reverse.map(value => (1, "a", value)) :+ ((2, "c", 0))).toDS()
        val groupedLeft = left.groupBy($"_1", $"_2").as[(Int, String), (Int, String, Int)]
        val groupedRight = right.groupBy($"_1", $"_2").as[(Int, String), (Int, String, Int)]
        val result = groupedLeft.cogroupSorted(groupedRight)($"_3".desc)($"_3".asc) {
          case ((id, tag), l, r) =>
            val leftValues = if (tag == "b") l.take(1) else l
            (leftValues.map(row => ("left", row._3)) ++ r.map(row => ("right", row._3)))
              .zipWithIndex
              .map { case ((side, value), index) => (id, tag, index, side, value) }
        }
        val expected = values.reverse.zipWithIndex.map {
          case (value, index) => (1, "a", index, "left", value)
        } ++ values.map(value => (1, "a", values.size + value, "right", value)) ++
          Seq((1, "b", 0, "left", 1), (2, "c", 0, "right", 0))
        assert(result.collect().toList.sorted == expected.toList)

        val plan = result.queryExecution.executedPlan
        if (enabled) {
          val nodes = plan.collect { case node: OmniCoGroupExec => node }
          assert(nodes.size == 1, plan.toString)
          assert(nodes.head.metrics("leftNativeBatches").value > 1L, plan.toString)
          assert(nodes.head.metrics("rightNativeBatches").value > 1L, plan.toString)
        } else {
          assert(plan.exists(_.isInstanceOf[CoGroupExec]), plan.toString)
        }
      }
    }

    test(s"cogroup groups decimal and array keys with map payloads (Gluten enabled=$enabled)") {
      withSQLConf(
        "spark.gluten.enabled" -> enabled.toString,
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.shuffle.partitions" -> "1") {
        def check[K: Encoder](shared: K, leftOnly: K, rightOnly: K): Unit = {
          implicit val leftEncoder: Encoder[(K, Map[String, Int])] =
            Encoders.tuple(implicitly[Encoder[K]], implicitly[Encoder[Map[String, Int]]])
          implicit val rightEncoder: Encoder[(K, Int)] =
            Encoders.tuple(implicitly[Encoder[K]], Encoders.scalaInt)
          val left = spark.createDataset(
            Seq(shared -> Map("v" -> 2), leftOnly -> Map("v" -> 5), shared -> Map("v" -> 3)))
          val right = spark.createDataset(Seq(rightOnly -> 11, shared -> 13))
          val grouped = left.groupBy($"_1").as[K, (K, Map[String, Int])]
          val result = grouped.cogroup(right.groupBy($"_1").as[K, (K, Int)]) {
            (key, l, r) => Iterator((key == shared, l.map(_._2("v")).sum, r.map(_._2).sum))
          }
          assert(result.collect().toList.sorted == List((false, 0, 11), (false, 5, 0), (true, 5, 13)))

          val plan = result.queryExecution.executedPlan
          if (enabled) {
            val nodes = plan.collect { case node: OmniCoGroupExec => node }
            assert(nodes.size == 1, plan.toString)
            assert(nodes.head.metrics("rightNativeBatches").value > 0L, plan.toString)
          } else {
            assert(plan.exists(_.isInstanceOf[CoGroupExec]), plan.toString)
          }
        }

        check(BigDecimal("1.25"), BigDecimal("2.50"), BigDecimal("3.75"))
        check(Seq(1, 2), Seq(1), Seq(1, 3))
      }
    }
  }
}
