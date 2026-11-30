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

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.utils.PlanUtil

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.{ColumnarToRowExec, SparkPlan}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.storage.StorageLevel

class OmniColumnarCacheSuite extends WholeStageTransformerSuite {
  override protected val resourcePath: String = "/unused"
  override protected val fileFormat: String = "parquet"

  disableFallbackCheck

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.sql.shuffle.partitions", "1")
      .set(GlutenConfig.COLUMNAR_TABLE_CACHE_ENABLED.key, "true")
  }

  private def hasInMemoryScan(plan: SparkPlan): Boolean = {
    find(plan) {
      case _: InMemoryTableScanExec => true
      case _ => false
    }.isDefined
  }

  test("columnar cache is read as OmniBatch without a row round trip") {
    withTable("cache_t") {
      sql("CREATE TABLE cache_t USING parquet AS SELECT id, id * 2 AS v FROM range(0, 20)")
      val cached = spark.table("cache_t").cache()
      try {
        val expected = sql("SELECT v, id FROM cache_t WHERE id > 5").collect()
        val df = cached.select("v", "id").where("id > 5")
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        assert(hasInMemoryScan(plan), plan)
        assert(find(plan) { case _: RowToOmniColumnarExec => true; case _ => false }.isEmpty, plan)
        assert(
          find(plan) {
            case ColumnarToRowExec(child) if PlanUtil.isGlutenTableCache(child) => true
            case _ => false
          }.isEmpty,
          plan)
      } finally {
        cached.unpersist()
      }
    }
  }

  test("duplicate selected column and count star") {
    withTable("cache_dup") {
      sql("CREATE TABLE cache_dup USING parquet AS SELECT id FROM range(0, 8)")
      val cached = spark.table("cache_dup").cache()
      try {
        val duplicated = cached.selectExpr("id", "id")
        checkAnswer(
          duplicated,
          (0 until 8).map(id => Row(id, id)))
        assert(hasInMemoryScan(duplicated.queryExecution.executedPlan))

        val counted = spark.sql("SELECT count(*) FROM cache_dup")
        checkAnswer(counted, Row(8))
        assert(hasInMemoryScan(counted.queryExecution.executedPlan))
        assert(
          find(counted.queryExecution.executedPlan) {
            case _: RowToOmniColumnarExec => true
            case _ => false
          }.isEmpty)
      } finally {
        cached.unpersist()
      }
    }
  }

  test("disk storage round trips OmniCachedBatch") {
    withTable("cache_disk") {
      sql("CREATE TABLE cache_disk USING parquet AS SELECT id, cast(id as string) AS s FROM range(0, 5)")
      val cached = spark.table("cache_disk").persist(StorageLevel.DISK_ONLY)
      try {
        checkAnswer(cached.select("s", "id"), (0 until 5).map(id => Row(id.toString, id)))
        assert(hasInMemoryScan(cached.queryExecution.executedPlan))
      } finally {
        cached.unpersist()
      }
    }
  }

  test("vanilla columnar scan is copied into Omni cache") {
    withTable("cache_vanilla") {
      sql("CREATE TABLE cache_vanilla USING parquet AS SELECT id FROM range(0, 4)")
      withSQLConf(GlutenConfig.COLUMNAR_FILESCAN_ENABLED.key -> "false") {
        val df = spark.table("cache_vanilla")
        val expected = df.collect()
        val cached = df.cache()
        try {
          checkAnswer(cached, expected)
        } finally {
          cached.unpersist()
        }
      }
    }
  }
}
