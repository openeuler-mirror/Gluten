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
package org.apache.gluten.metrics

import org.apache.gluten.backendsapi.omni.OmniMetricsApiImpl
import org.apache.gluten.execution.{OmniAdaptiveHashAggregateExecTransformer, OmniBroadcastHashJoinExecTransformer, OmniHashAggregateExecTransformer, OmniShuffledHashJoinExecTransformer}
import org.apache.gluten.runtime.OmniUbConfig
import org.apache.gluten.substrait.{AggregationParams, JoinParams, SubstraitContext}

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.optimizer.BuildRight
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.execution.LocalTableScanExec
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.sql.utils.SparkMetricsUtil
import org.apache.spark.task.TaskResources

import org.scalatest.funsuite.AnyFunSuite

class OmniSpillMetricsSuite extends AnyFunSuite {
  // Native suites in order: Window, Sort, HashBuilder, LookUpJoin, HashAggregate.
  private val logical = Array(101L, 102L, 103L, 104L, 105L)
  private val input = Array(201L, 202L, 203L, 204L, 205L)

  private def nativeMetrics(): Metrics = {
    val z = Array.fill(logical.length)(0L)
    val rows = Array.fill(logical.length)(3L)
    val files = Array.fill(logical.length)(1L)
    val written = Array.fill(logical.length)(987L)
    val buildRows = Array(0L, 0L, 41L, 0L, 0L)
    val lookupRows = Array(0L, 0L, 0L, 52L, 0L)
    new Metrics(
      z, z, z, z, z, z, z, z, z, z, z, z, 42L,
      z, z, input, logical, rows, z, files,
      z, z, z, z, z, z, z, z, z, z, z, z, z, z, z, z,
      written, z, z, z, z, buildRows, z, z, z, lookupRows, z, z, z, z, z)
  }

  private def sqlMetrics(): Map[String, SQLMetric] =
    Map(
      "numSpilledBytes" -> new SQLMetric("sum"),
      "numSpilledRows" -> new SQLMetric("sum"),
      "numSpilledFiles" -> new SQLMetric("sum")
    ).withDefault(_ => new SQLMetric("sum"))

  private val ubKeys = Seq("ubBorrowedBytes", "ubBeforeReclaimBytes")

  // Different values make swapped JNI columns and double-counting Build/Probe visible.
  private def withUb(metrics: Metrics): Metrics = {
    def column(weight: Long): Array[Long] = Array(1L, 2L, 3L, 4L, 5L).map(_ * weight)
    metrics.setUbMetrics(column(10L), column(6L))
    metrics
  }

  private def checkTask(apiMetrics: Seq[Map[String, SQLMetric]] = Nil): Unit = {
    val metrics = nativeMetrics()
    assert(metrics.getSingleMetric.getOmniToArrow == 42L)
    assert(metrics.genOperatorMetrics(4).getPhysicalWrittenBytes == 987L)

    val context = new SubstraitContext
    Seq("Window", "Sort", "HashJoin", "HashAggregate").foreach { name =>
      context.registerRelToOperator(context.nextOperatorId(name))
    }
    context.registerJoinParam(2L, JoinParams())
    context.registerAggregationParam(3L, AggregationParams())
    if (apiMetrics.nonEmpty) withUb(metrics)
    def forNode(i: Int) = if (apiMetrics.isEmpty) sqlMetrics() else apiMetrics(i)
    val window = new OmniWindowMetricsUpdater(forNode(0))
    val sort = new OmniSortMetricsUpdater(forNode(1))
    val join = new HashJoinMetricsUpdater(forNode(2))
    val agg = new OmniHashAggregateMetricsUpdaterImpl(forNode(3))
    val children = Seq(MetricsUpdaterTree(sort, Nil), MetricsUpdaterTree(window, Nil))
    val tree = MetricsUpdaterTree(agg, Seq(MetricsUpdaterTree(join, children)))

    TaskResources.runUnsafe {
      val task = TaskResources.getLocalTaskContext().taskMetrics()
      SparkMetricsUtil.incDiskBytesSpilled(task, 7L)
      val remaining = OmniMetricsUtil.updateTransformerMetricsInternal(
        tree,
        context.registeredRelMap,
        3L,
        metrics,
        logical.length - 1,
        context.registeredJoinParams,
        context.registeredAggregationParams)
      assert(remaining._2 == -1)
      // Only HashAggregate and both HashJoin suites contribute to task spill metrics.
      assert(task.diskBytesSpilled == 7L + 103L + 104L + 105L)
      assert(task.memoryBytesSpilled == 203L + 204L + 205L)
      assert(agg.numSpilledBytes.value == 105L)
      assert(join.numSpilledBytes.value == 103L + 104L)
      assert(join.hashBuildInputRows.value == 41L && join.lookUpJoinInputRows.value == 52L)
      assert(join.numSpilledRows.value == 6L && join.numSpilledFiles.value == 2L)
      assert(sort.metrics("numSpilledBytes").value == 102L)
      assert(window.metrics("numSpilledBytes").value == 101L)
      if (apiMetrics.nonEmpty) {
        assert(ubKeys.forall(k => !apiMetrics(0).contains(k) && !apiMetrics(1).contains(k)))
        Seq(apiMetrics(2) -> 7L, apiMetrics(3) -> 5L).foreach { case (values, factor) =>
          assert(ubKeys.map(k => values(k).value) == Seq(10L, 6L).map(_ * factor))
        }
      }
    }
  }

  test("pure disk spills report directly to Spark task metrics") {
    checkTask()
    val op = new OperatorMetrics(
      0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 33, 22, 11, 0, 0, 0,
      0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
      0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
    assert(op.getSpilledBytes == 22L)
  }

  test("SQL metrics use the borrow list, include both SHJ sides and leave Spark task totals alone") {
    val conf = new SparkConf(false).setMaster("local[1]").setAppName("omni-ub-metrics")
      .set("spark.ui.enabled", "false").set("spark.driver.host", "127.0.0.1")
      .set("spark.driver.bindAddress", "127.0.0.1").set(OmniUbConfig.PoolSize, "6g")
    val sc = new SparkContext(conf)
    val sql = new SQLConf()
    try {
      SQLConf.withExistingConf(sql) {
        val api = new OmniMetricsApiImpl
        def registered() = Seq(api.genWindowTransformerMetrics(sc), api.genSortTransformerMetrics(sc),
          api.genHashJoinTransformerMetrics(sc), api.genHashAggregateTransformerMetrics(sc))
        // A pool size alone does not add UB counters to an unconfigured query.
        assert(registered().forall(m => ubKeys.forall(k => !m.contains(k))))
        sql.setConfString(OmniUbConfig.Borrow, "hashagg,hashjoin")
        val enabled = registered()
        assert(enabled.take(2).forall(m => ubKeys.forall(k => !m.contains(k))))
        assert(enabled.drop(2).forall(m => ubKeys.forall(m.contains)))
        checkTask(enabled)
        sql.setConfString(OmniUbConfig.Borrow, "hashagg")
        assert(registered().map(_.contains("ubBorrowedBytes")) == Seq(false, false, false, true))
      }
    } finally sc.stop()
  }

  test("legacy input has zero UB counters and mismatched column lengths fail atomically") {
    val native = nativeMetrics()
    assert(native.genOperatorMetrics(2).getUbBorrowedBytes == 0)
    val valid = Array.fill(5)(19L)
    intercept[IllegalArgumentException] {
      native.setUbMetrics(valid, Array(1L))
    }
    assert(native.genOperatorMetrics(2).getUbBeforeReclaimBytes == 0)
  }

  test("merging native suites preserves independent spilled and UB borrow totals") {
    val context = new SubstraitContext
    context.registerRelToOperator(0L)
    context.registerRelToOperator(0L)
    var merged: OperatorMetrics = null
    val capture = new MetricsUpdater {
      override def updateNativeMetrics(m: IOperatorMetrics): Unit = {
        merged = m.asInstanceOf[OperatorMetrics]
      }
    }
    OmniMetricsUtil.updateTransformerMetricsInternal(
      MetricsUpdaterTree(capture, Nil),
      context.registeredRelMap,
      0L,
      withUb(nativeMetrics()),
      1,
      context.registeredJoinParams,
      context.registeredAggregationParams)
    assert(merged.getSpilledBytes == 203L)
    assert(merged.getUbBorrowedBytes == 30L)
    assert(merged.getUbBeforeReclaimBytes == 18L)
    assert(merged.getSpilledInputBytes == 403L)
    assert(merged.getPhysicalWrittenBytes == 987L)
  }

  test("BHJ and ungrouped HashAggregate omit inapplicable UB metrics while updater stays safe") {
    val spark = SparkSession.builder()
      .master("local[1]")
      .appName("omni-ub-plan-metrics")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config(OmniUbConfig.PoolSize, "6g")
      .getOrCreate()
    try {
      val sql = spark.sessionState.conf
      SQLConf.withExistingConf(sql) {
        sql.setConfString(OmniUbConfig.Borrow, "hashjoin,hashagg")
        val k1 = AttributeReference("k1", IntegerType)()
        val k2 = AttributeReference("k2", IntegerType)()
        val left = LocalTableScanExec(Seq(k1), Nil)
        val right = LocalTableScanExec(Seq(k2), Nil)

        val bhj = OmniBroadcastHashJoinExecTransformer(
          Seq(k1), Seq(k2), Inner, BuildRight, None, left, right,
          isNullAwareAntiJoin = false, null)
        val shj = OmniShuffledHashJoinExecTransformer(
          Seq(k1), Seq(k2), Inner, BuildRight, None, left, right,
          isSkewJoin = false, null)
        val ungroupedAgg = OmniHashAggregateExecTransformer(None, Nil, Nil, Nil, 0, Nil, left)
        val adaptiveUngroupedAgg =
          OmniAdaptiveHashAggregateExecTransformer(None, Nil, Nil, Nil, 0, Nil, left)
        val groupedAgg = OmniHashAggregateExecTransformer(
          None, Seq(k1), Nil, Nil, 0, Seq(k1), left)

        assert(ubKeys.forall(k => !bhj.metrics.contains(k)))
        assert(ubKeys.forall(shj.metrics.contains))
        assert(ubKeys.forall(k => !ungroupedAgg.metrics.contains(k)))
        assert(ubKeys.forall(k => !adaptiveUngroupedAgg.metrics.contains(k)))
        assert(ubKeys.forall(groupedAgg.metrics.contains))

        // Updaters remain safe when UB keys are omitted on BHJ / ungrouped HashAgg.
        val m = withUb(nativeMetrics())
        val bhjList = new java.util.ArrayList[OperatorMetrics]()
        bhjList.add(m.genOperatorMetrics(2))
        bhjList.add(m.genOperatorMetrics(3))
        bhj.metricsUpdater().asInstanceOf[HashJoinMetricsUpdater]
          .updateJoinMetrics(bhjList, m.getSingleMetrics, JoinParams())
        assert(bhj.metrics("numSpilledBytes").value == 207L)

        val aggList = new java.util.ArrayList[OperatorMetrics]()
        aggList.add(m.genOperatorMetrics(4))
        ungroupedAgg.metricsUpdater().asInstanceOf[OmniHashAggregateMetricsUpdater]
          .updateAggregationMetrics(aggList, AggregationParams())
        assert(ungroupedAgg.metrics("numSpilledBytes").value == 105L)
      }
    } finally {
      spark.stop()
    }
  }

  test("HashAggregateMetricsUpdater sums spill and task metrics across multiple native suites") {
    val m = withUb(nativeMetrics())
    val suites = new java.util.ArrayList[OperatorMetrics]()
    // Suite 0 has 0 spill, Suite 1 has independent spill; boundary I/O follows Suite 0.
    val zero = new OperatorMetrics(
      17, 2, 100, 0, 0, 9, 1, 50, 0, 0, 4, 3, 0, 0, 0, 0, 0, 0, 0, 0,
      0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
      0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
    suites.add(zero)
    suites.add(m.genOperatorMetrics(1))

    val metricsMap = Map(
      "numOutputRows" -> new SQLMetric("sum"),
      "numOutputVecBatches" -> new SQLMetric("sum"),
      "numOutputBytes" -> new SQLMetric("sum"),
      "numInputRows" -> new SQLMetric("sum"),
      "numInputVecBatches" -> new SQLMetric("sum"),
      "numInputBytes" -> new SQLMetric("sum"),
      "addInputCount" -> new SQLMetric("sum"),
      "addInputTime" -> new SQLMetric("sum"),
      "getOutputCount" -> new SQLMetric("sum"),
      "getOutputTime" -> new SQLMetric("sum"),
      "numSpilledBytes" -> new SQLMetric("sum"),
      "numSpilledRows" -> new SQLMetric("sum"),
      "numSpilledFiles" -> new SQLMetric("sum")
    ) ++ ubKeys.map(_ -> new SQLMetric("sum")).toMap

    val updater = new OmniHashAggregateMetricsUpdaterImpl(metricsMap)
    TaskResources.runUnsafe {
      val task = TaskResources.getLocalTaskContext().taskMetrics()
      updater.updateAggregationMetrics(suites, AggregationParams())
      assert(updater.numInputRows.value == 17L && updater.numOutputRows.value == 9L)
      assert(updater.numSpilledBytes.value == 102L)
      assert(updater.numSpilledRows.value == 3L)
      assert(updater.numSpilledFiles.value == 1L)
      assert(task.memoryBytesSpilled == 202L)
      assert(task.diskBytesSpilled == 102L)
      assert(metricsMap("ubBorrowedBytes").value == 20L)
      assert(metricsMap("ubBeforeReclaimBytes").value == 12L)
    }
  }
}
