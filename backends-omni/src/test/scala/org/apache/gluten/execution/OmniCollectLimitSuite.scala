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
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.CollectLimitExec
import org.apache.spark.sql.test.SharedSparkSession

class OmniCollectLimitSuite extends SharedSparkSession {
  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
      .set(
        "spark.gluten.sql.columnar.libpath",
        sys.env.getOrElse("OMNI_HOME", "/opt/Adaptor") + "/lib/libspark_columnar_plugin.so")
      .set("spark.memory.offHeap.enabled", "true")
      .set("spark.memory.offHeap.size", "256m")
      .set("spark.sql.adaptive.enabled", "false")
  }

  private def collectLimit(df: DataFrame): OmniCollectLimitExec = {
    val plan = df.queryExecution.executedPlan
    plan.collectFirst { case limit: OmniCollectLimitExec => limit }
      .getOrElse(fail(s"Expected OmniCollectLimit in the execution plan:\n$plan"))
  }

  private def requireOffsetSupport(): Unit = {
    assume(spark.version.startsWith("3.4.") || spark.version.startsWith("3.5."))
  }

  test("bounded collect uses the native local cap and applies the global offset once") {
    requireOffsetSupport()
    val df = spark.sql(
      """SELECT id FROM (
        |  SELECT id FROM range(0, 50, 1, 2)
        |  UNION ALL SELECT id FROM range(50, 100, 1, 2)
        |) LIMIT 17 OFFSET 24""".stripMargin)
    val limit = collectLimit(df)
    assert(limit.child.exists(_.isInstanceOf[LimitExecTransformer]))
    assert(df.collect().map(_.getLong(0)).toSeq == 24L.until(41L))
  }

  test("offset-only skips native batches and keeps one partition on the RDD path") {
    requireOffsetSupport()
    val single = spark.sql("SELECT id FROM range(0, 48, 1, 1) OFFSET 33")
    assert(collectLimit(single).executeColumnar().getNumPartitions == 1)
    assert(single.collect().map(_.getLong(0)).toSeq == 33L.until(48L))

    val multi = spark.sql(
      """SELECT v FROM (
        |  SELECT 7 AS v FROM range(0, 20, 1, 2)
        |  UNION ALL SELECT 7 AS v FROM range(20, 40, 1, 2)
        |) OFFSET 27""".stripMargin)
    assert(collectLimit(multi).child.executeColumnar().getNumPartitions > 1)
    assert(multi.rdd.getNumPartitions == 1)
    assert(multi.rdd.collect().map(_.getInt(0)).toSeq == Seq.fill(13)(7))
  }

  test("bounded collect keeps Spark ordering for multiple partitions") {
    requireOffsetSupport()
    withSQLConf("spark.sql.execution.topKSortFallbackThreshold" -> "1") {
      val df = spark.sql(
        "SELECT id FROM range(0, 100, 1, 4) ORDER BY id DESC LIMIT 11 OFFSET 34")
      val plan = df.queryExecution.executedPlan
      assert(plan.exists(_.isInstanceOf[CollectLimitExec]), plan)
      assert(!plan.exists(_.isInstanceOf[OmniCollectLimitExec]), plan)
      assert(df.collect().map(_.getLong(0)).toSeq == (65L to 55L by -1L))
    }
  }

  test("zero count returns an empty result with one output partition") {
    val plan = OmniCollectLimitExec(2, 2, spark.range(0, 8).queryExecution.executedPlan)
    assert(plan.executeCollect().isEmpty)
    val batches = plan.executeColumnar()
    assert(batches.getNumPartitions == 1)
    assert(batches.isEmpty())
  }

  test("collect limit preserves null leaves, null arrays and empty arrays in a row input") {
    withSQLConf("spark.gluten.sql.columnar.project" -> "false") {
      val df = spark.sql(
        """SELECT array(array(CAST(id AS INT), CAST(NULL AS INT)),
          |             CAST(NULL AS ARRAY<INT>), CAST(array() AS ARRAY<INT>)) AS nested
          |FROM range(0, 8, 1, 1) LIMIT 2""".stripMargin)
      assert(collectLimit(df).child.exists(_.isInstanceOf[RowToOmniColumnarExec]))
      val nested = df.collect().map(_.getSeq[Seq[Integer]](0)).toSeq
      assert(nested == Seq(0, 1).map(i => Seq(Seq(Integer.valueOf(i), null), null, Seq.empty)))
    }
  }
}
