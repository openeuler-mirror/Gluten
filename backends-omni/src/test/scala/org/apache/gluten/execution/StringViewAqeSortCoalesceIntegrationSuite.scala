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

package org.apache.gluten.execution

import org.apache.spark.SparkConf
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Expression, SortOrder}
import org.apache.spark.sql.catalyst.plans.physical.{OrderedDistribution, RangePartitioning}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AdaptiveSparkPlanHelper, ShuffleQueryStageExec}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.Metadata

/**
 * TPC-DS q24b with StringView on reads its final ORDER BY shuffle uncoalesced (600 tasks instead of
 * 1): AQE's final-stage replanning decides the materialized range-partitioned shuffle stage does
 * not satisfy the Sort's OrderedDistribution, so EnsureRequirements wants another exchange and
 * CoalesceShufflePartitions is reverted by ValidateRequirements. With StringView off the same plan
 * coalesces. This suite reproduces that on a small ORC table (ORC string columns are what the
 * StringView planning marks) and prints, for the final Sort, its sort keys next to the range
 * partitioning of the shuffle stage below it, with the canonical form of every key, so a mismatch
 * is visible directly.
 */
class StringViewAqeSortCoalesceIntegrationSuite extends SharedSparkSession with AdaptiveSparkPlanHelper {

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
      .set("spark.gluten.sql.columnar.libpath", "/opt/Adaptor/lib/libspark_columnar_plugin.so")
      .set("spark.memory.offHeap.enabled", "true")
      .set("spark.memory.offHeap.size", "256m")
      .set("spark.sql.session.timeZone", "UTC")
      .set("spark.sql.adaptive.enabled", "true")
      .set("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .set("spark.sql.shuffle.partitions", "20")
      .set("spark.sql.autoBroadcastJoinThreshold", "-1")
  }

  // The StringView switch set of the TPC-DS SF1000 runs (sv-v4.props), so the rule sees the same
  // Aggregate/Join/Filter paths as q24b.
  private val common: Seq[(String, String)] = Seq(
    "spark.gluten.sql.columnar.backend.omni.nativeRowToColumnar.enabled" -> "true",
    "spark.gluten.sql.columnar.backend.omni.preferVectorizationExpression" -> "true",
    "spark.omni.stringview.fallback.enabled" -> "true",
    "spark.omni.stringview.filter.enabled" -> "true",
    "spark.omni.stringview.filter.nullCheck.enabled" -> "true",
    "spark.omni.stringview.hashAggregate.enabled" -> "true",
    "spark.omni.stringview.broadcastKey.enabled" -> "true",
    "spark.omni.stringview.shuffledHashJoin.nonInner.enabled" -> "true",
    "spark.omni.stringview.sortMergeJoin.enabled" -> "true",
    "spark.omni.stringview.expand.enabled" -> "true",
    "spark.omni.stringview.union.enabled" -> "true",
    "spark.omni.stringview.window.enabled" -> "true",
    "spark.omni.stringview.svOutExpr.enabled" -> "true")
  private val svOn: Seq[(String, String)] = common :+ ("spark.omni.stringview.enabled" -> "true")
  private val svOff: Seq[(String, String)] = common :+ ("spark.omni.stringview.enabled" -> "false")

  /** Every node of the final adaptive plan, descending into query stages. */
  private def finalNodes(df: DataFrame): Seq[SparkPlan] = {
    val adaptive = df.queryExecution.executedPlan match {
      case a: AdaptiveSparkPlanExec => a
      case other => fail(s"expected an AdaptiveSparkPlanExec, got ${other.getClass.getSimpleName}")
    }
    collect(adaptive.executedPlan) { case p => p }
  }

  private def describe(e: Expression): String = {
    val attr = e.collectFirst { case a: Attribute => a }
    s"$e class=${e.getClass.getSimpleName} dataType=${e.dataType} " +
      s"metadata=${attr.map(_.metadata.json).getOrElse("-")} canonical=${e.canonicalized}"
  }

  /** The sort keys as AQE re-plans them from the logical plan: plain attributes, no metadata. */
  private def logicalOrder(order: Seq[SortOrder]): Seq[SortOrder] = order.map { o =>
    o.transform { case a: AttributeReference => a.withMetadata(Metadata.empty) }.asInstanceOf[SortOrder]
  }

  /**
   * Prints the final Sort's keys and the range partitioning of the first shuffle stage under it,
   * and returns whether that partitioning satisfies the ordered distribution AQE derives for the
   * Sort when it re-plans the final stage (the check behind EnsureRequirements and the
   * ValidateRequirements guard on CoalesceShufflePartitions).
   */
  private def diagnose(label: String, df: DataFrame): Boolean = {
    val nodes = finalNodes(df)
    println(s"===FINAL-PLAN-$label===\n${df.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec].executedPlan.treeString}")
    val sortOrder: Seq[SortOrder] = nodes.collectFirst {
      case s: SortExecTransformer if s.global => s.sortOrder
      case s: org.apache.spark.sql.execution.SortExec if s.global => s.sortOrder
    }.getOrElse(fail(s"$label: no global sort in the final plan"))
    val partitioning = nodes.collectFirst {
      case stage: ShuffleQueryStageExec if stage.outputPartitioning.isInstanceOf[RangePartitioning] =>
        stage.outputPartitioning.asInstanceOf[RangePartitioning]
    }.getOrElse(fail(s"$label: no range-partitioned shuffle stage in the final plan"))
    sortOrder.foreach(o => println(s"===SORT-KEY-$label=== ${describe(o.child)}"))
    partitioning.ordering.foreach(o => println(s"===RANGE-KEY-$label=== ${describe(o.child)}"))
    // AQE checks both: the re-planned Sort (logical keys, EnsureRequirements) and the current
    // offloaded Sort of the final plan (ValidateRequirements around CoalesceShufflePartitions).
    val satisfiesLogical = partitioning.satisfies(OrderedDistribution(logicalOrder(sortOrder)))
    val satisfiesCurrent = partitioning.satisfies(OrderedDistribution(sortOrder))
    println(s"===SATISFIES-$label=== logical=$satisfiesLogical current=$satisfiesCurrent")
    satisfiesLogical && satisfiesCurrent
  }

  /** Whether the range-partitioned shuffle stage feeding the final sort is read via AQEShuffleRead. */
  private def hasAqeShuffleRead(df: DataFrame): Boolean =
    finalNodes(df).exists { node =>
      node.getClass.getSimpleName.contains("AQEShuffleRead") && node.children.exists {
        case stage: ShuffleQueryStageExec => stage.outputPartitioning.isInstanceOf[RangePartitioning]
        case _ => false
      }
    }

  private def writeTable(path: String): Unit = {
    import testImplicits._
    val rows = (0 until 4000).map { i =>
      (s"last_${i % 37}", s"first name ${i % 11}", s"store-${i % 5}", (i % 97).toLong)
    }
    rows.toDF("last_name", "first_name", "store_name", "paid").repartition(4).write.orc(path)
  }

  private def check(query: String, path: String): Unit = {
    spark.read.orc(path).createOrReplaceTempView("t")
    def run(label: String, conf: Seq[(String, String)]): (Seq[org.apache.spark.sql.Row], Boolean, Boolean) = {
      var result: (Seq[org.apache.spark.sql.Row], Boolean, Boolean) = null
      withSQLConf(conf: _*) {
        val df = spark.sql(query)
        val rows = df.collect().toSeq
        result = (rows, hasAqeShuffleRead(df), diagnose(label, df))
      }
      result
    }
    val (offRows, offRead, offSatisfies) = run("SV-OFF", svOff)
    val (onRows, onRead, onSatisfies) = run("SV-ON", svOn)
    println(s"===AQE-SHUFFLE-READ=== off=$offRead on=$onRead")
    assert(onRows == offRows, "StringView changed the query result")
    assert(offRead, "SV off: expected the range shuffle under the sort to be read through AQEShuffleRead")
    assert(offSatisfies, "SV off: range partitioning should satisfy the sort")
    assert(onSatisfies,
      "SV on: range partitioning of the final shuffle stage does not satisfy the re-planned sort")
    assert(onRead, "SV on: the range shuffle under the sort is not read through AQEShuffleRead")
  }

  test("aqe-sort-coalesce-1: group by strings, order by strings") {
    withTempPath { dir =>
      writeTable(dir.getAbsolutePath)
      check(
        """SELECT last_name, first_name, store_name, sum(paid) AS paid
          |FROM t GROUP BY last_name, first_name, store_name
          |ORDER BY last_name, first_name, store_name""".stripMargin,
        dir.getAbsolutePath)
    }
  }

  test("aqe-sort-coalesce-2: q24b shape, HAVING scalar subquery then order by strings") {
    withTempPath { dir =>
      writeTable(dir.getAbsolutePath)
      check(
        """WITH s AS (
          |  SELECT last_name, first_name, store_name, sum(paid) AS paid
          |  FROM t GROUP BY last_name, first_name, store_name)
          |SELECT last_name, first_name, store_name, paid FROM s
          |WHERE paid > (SELECT 0.05 * avg(paid) FROM s)
          |ORDER BY last_name, first_name, store_name""".stripMargin,
        dir.getAbsolutePath)
    }
  }
}
