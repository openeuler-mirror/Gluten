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
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.catalyst.expressions.DenseRank
import org.apache.spark.sql.execution.window.{Final, Partial, WindowGroupLimitExec}
import org.apache.spark.sql.test.SharedSparkSession

class OmniWindowGroupLimitSuite extends QueryTest with SharedSparkSession {
  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
    .set("spark.memory.offHeap.enabled", "true")
    .set("spark.memory.offHeap.size", "512m")
    .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
    .set("spark.gluten.ui.enabled", "false")
    .set("spark.sql.adaptive.enabled", "false")

  test("dense_rank window group limit offloads partial and final and retains ties") {
    withSQLConf("spark.sql.shuffle.partitions" -> "2") {
      val query =
        """
          |SELECT id, g, score, r
          |FROM (
          |  SELECT *, dense_rank() OVER (PARTITION BY g ORDER BY score DESC NULLS FIRST) AS r
          |  FROM (
          |    SELECT id, id % 2 AS g, IF(id < 4, NULL, (id DIV 4) % 3) AS score
          |    FROM range(0, 24, 1, 4)
          |  )
          |)
          |WHERE r <= 2
          |""".stripMargin
      withSQLConf("spark.gluten.enabled" -> "false") {
        val expected = sql(query).collect().toSeq
        withSQLConf("spark.gluten.enabled" -> "true") {
          val omni = sql(query)
          val plan = omni.queryExecution.executedPlan
          val modes = plan.collect {
            case node: OmniWindowGroupLimitExecTransformer
                if node.rankLikeFunction.isInstanceOf[DenseRank] =>
              node.mode
          }
          assert(modes.toSet == Set(Partial, Final), plan.toString)
          checkAnswer(omni, expected)
        }
      }
    }
  }

  test("dense_rank window group limit falls back for floating-point array sort keys") {
    val query = sql("""
      |SELECT * FROM (
      |  SELECT id, dense_rank() OVER (ORDER BY array(CAST(id AS DOUBLE))) AS r
      |  FROM range(10)
      |) WHERE r <= 2
      |""".stripMargin)
    val plan = query.queryExecution.executedPlan
    assert(plan.exists(_.isInstanceOf[WindowGroupLimitExec]), plan.toString)
    assert(!plan.exists(_.isInstanceOf[OmniWindowGroupLimitExecTransformer]), plan.toString)
  }
}
