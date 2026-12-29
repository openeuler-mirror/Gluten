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
package org.apache.gluten.backendsapi.omni

import org.apache.gluten.backendsapi.MetricsApi
import org.apache.gluten.execution.TransformSupport
import org.apache.gluten.metrics.{NestedLoopJoinMetricsUpdater, _}
import org.apache.gluten.substrait.{AggregationParams, JoinParams}

import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging
import org.apache.spark.sql.execution.adaptive.QueryStageExec
import org.apache.spark.sql.execution.{ColumnarInputAdapter, SparkPlan}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.utils.SparkInputMetricsUtil.InputMetricsWrapper

import java.lang.{Long => JLong}
import java.util.{List => JList, Map => JMap}

class MockMetricsUpdater(@transient val metrics: Map[String, SQLMetric] = Map.empty)
  extends MetricsUpdater {

  override def updateInputMetrics(inputMetrics: InputMetricsWrapper): Unit = {}

  override def updateNativeMetrics(opMetrics: IOperatorMetrics): Unit = {}
}

object MockMetricsUpdater {}

object OmniMetricsApiImpl {
  private[omni] def kernelNodeIds(node: SparkPlan): Seq[Int] = node match {
    case t: TransformSupport => t.id +: t.children.flatMap(kernelNodeIds)
    case _ => Nil
  }
}

private[gluten] object OmniMetricsApi {
  def withoutUbMetrics(metrics: Map[String, SQLMetric]): Map[String, SQLMetric] =
    metrics -- OmniUbMetrics.Keys
}

class OmniMetricsApiImpl extends MetricsApi with Logging {
  override def metricsUpdatingFunction(
      child: SparkPlan,
      relMap: JMap[JLong, JList[JLong]],
      joinParamsMap: JMap[JLong, JoinParams],
      aggParamsMap: JMap[JLong, AggregationParams]): IMetrics => Unit = {
    val update = OmniMetricsUtil.genMetricsUpdatingFunction(child, relMap, joinParamsMap, aggParamsMap)
    val audit = if (StringViewAudit.mode == "off") None
      else StringViewAudit.collector(org.apache.spark.sql.SparkSession.active.sparkContext)
    val mapping = relMap.toString
    // Serialize the driver-created accumulator with the updater, just like SQLMetrics.
    // Do not look up a driver singleton from an executor.
    // TopN executes a new WholeStage containing the original child plus local sort/limit.
    // Capture the nodes of THIS transformed kernel, not the whole Spark subtree: adapters,
    // exchanges and independently executed stages must not acquire each other's evidence.
    val kernelNodes = OmniMetricsApiImpl.kernelNodeIds(child).mkString("[", ",", "]")
    val jsonMapping = "{\"spark_root_id\":" + child.id +
      ",\"spark_kernel_node_ids\":" + kernelNodes + ",\"rel_map\":\"" +
      mapping.replace("\\", "\\\\").replace("\"", "\\\"") + "\"}"
    (metrics: IMetrics) => {
      audit.foreach(acc => StringViewAudit.publish(acc, metrics, jsonMapping))
      update(metrics)
    }
  }

  override def genBatchScanTransformerMetrics(sparkContext: SparkContext): Map[String, SQLMetric] =
    Map.empty

  // Reuse OmniFileSourceScanMetricsUpdater for BatchScanTransformer
  override def genBatchScanTransformerMetricsUpdater(
      metrics: Map[String, SQLMetric]): MetricsUpdater = new MockMetricsUpdater()

  override def genHiveTableScanTransformerMetrics(
      sparkContext: SparkContext): Map[String, SQLMetric] =
    Map(
      "outputVectors" -> SQLMetrics.createMetric(sparkContext, "number of output vectors"),
      "outputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of output bytes"),
      "scanTime" -> SQLMetrics.createNanoTimingMetric(sparkContext, "time of scan"),
      "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
      "numInputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "inputBytes"),
      "totalScanTime" -> SQLMetrics.createNanoTimingMetric(sparkContext, "total scan time")
    )

  // Reuse OmniFileSourceScanMetricsUpdater for HiveTableScanTransformer
  override def genHiveTableScanTransformerMetricsUpdater(
      metrics: Map[String, SQLMetric]): MetricsUpdater = new OmniHiveTableScanMetricsUpdater(metrics);

  override def genFileSourceScanTransformerMetrics(
      sparkContext: SparkContext): Map[String, SQLMetric] =
    Map(
      "rawInputRows" -> SQLMetrics.createMetric(sparkContext, "number of raw input rows"),
      "rawInputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of raw input bytes"),
      "outputVectors" -> SQLMetrics.createMetric(sparkContext, "number of output vecBatches"),
      "outputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of output bytes"),
      "scanTime" -> SQLMetrics.createTimingMetric(sparkContext, "time of scan"),
      "wallNanos" -> SQLMetrics.createNanoTimingMetric(sparkContext, "time of scan and filter"),
      "cpuCount" -> SQLMetrics.createMetric(sparkContext, "cpu wall time count"),
      "peakMemoryBytes" -> SQLMetrics.createSizeMetric(sparkContext, "peak memory bytes"),
      "numFiles" -> SQLMetrics.createMetric(sparkContext, "number of files read"),
      "metadataTime" -> SQLMetrics.createTimingMetric(sparkContext, "metadata time"),
      "filesSize" -> SQLMetrics.createSizeMetric(sparkContext, "size of files read"),
      "numPartitions" -> SQLMetrics.createMetric(sparkContext, "number of partitions read"),
      "pruningTime" ->
        SQLMetrics.createTimingMetric(sparkContext, "dynamic partition pruning time"),
      "numMemoryAllocations" -> SQLMetrics.createMetric(
        sparkContext,
        "number of memory allocations"),
      "numDynamicFiltersAccepted" -> SQLMetrics.createMetric(
        sparkContext,
        "number of dynamic filters accepted"),
      "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
      "skippedSplits" -> SQLMetrics.createMetric(sparkContext, "number of skipped splits"),
      "processedSplits" -> SQLMetrics.createMetric(sparkContext, "number of processed splits"),
      "preloadSplits" -> SQLMetrics.createMetric(sparkContext, "number of preloaded splits"),
      "skippedStrides" -> SQLMetrics.createMetric(sparkContext, "number of skipped row groups"),
      "processedStrides" -> SQLMetrics.createMetric(sparkContext, "number of processed row groups"),
      "remainingFilterTime" -> SQLMetrics.createNanoTimingMetric(
        sparkContext,
        "remaining filter time"),
      "ioWaitTime" -> SQLMetrics.createNanoTimingMetric(sparkContext, "io wait time"),
      "storageReadBytes" -> SQLMetrics.createSizeMetric(sparkContext, "storage read bytes"),
      "localReadBytes" -> SQLMetrics.createSizeMetric(sparkContext, "local ssd read bytes"),
      "ramReadBytes" -> SQLMetrics.createSizeMetric(sparkContext, "ram read bytes"),
      "numInputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "inputBytes"),
      "totalScanTime" -> SQLMetrics.createNanoTimingMetric(sparkContext, "total scan time")
    )


  override def genFileSourceScanTransformerMetricsUpdater(
      metrics: Map[String, SQLMetric]): MetricsUpdater =
    new OmniFileSourceScanMetricsUpdater(metrics)

  override def genFilterTransformerMetrics(sparkContext: SparkContext): Map[String, SQLMetric] =
    Map(
      "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
      "numOutputVecBatches" -> SQLMetrics.createMetric(sparkContext, "number of output vecBatches"),
      "numOutputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of output bytes"),
      "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
      "numInputVecBatches" -> SQLMetrics.createMetric(sparkContext, "number of input vecBatches"),
      "numInputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of input bytes"),
      "addInputTime" -> SQLMetrics.createTimingMetric(sparkContext, "input time of filter"),
      "getOutputTime" -> SQLMetrics.createTimingMetric(sparkContext, "output time of filter"),
      "addInputCount" -> SQLMetrics.createMetric(sparkContext, "input calls count"),
      "getOutputCount" -> SQLMetrics.createMetric(sparkContext, "output calls count")
    )

  override def genFilterTransformerMetricsUpdater(
      metrics: Map[String, SQLMetric],
      extraMetrics: Seq[(String, SQLMetric)] = Seq.empty): MetricsUpdater =
    new OmniFilterMetricsUpdater(metrics, extraMetrics)

  override def genProjectTransformerMetrics(sparkContext: SparkContext): Map[String, SQLMetric] =
    Map(
      "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
      "numOutputVecBatches" -> SQLMetrics.createMetric(sparkContext, "number of output vecBatches"),
      "numOutputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of output bytes"),
      "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
      "numInputVecBatches" -> SQLMetrics.createMetric(sparkContext, "number of input vecBatches"),
      "numInputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of input bytes"),
      "addInputTime" -> SQLMetrics.createTimingMetric(sparkContext, "input time of project"),
      "getOutputTime" -> SQLMetrics.createTimingMetric(sparkContext, "output time of project"),
      "addInputCount" -> SQLMetrics.createMetric(sparkContext, "input calls count"),
      "getOutputCount" -> SQLMetrics.createMetric(sparkContext, "output calls count")
    )

  override def genProjectTransformerMetricsUpdater(
      metrics: Map[String, SQLMetric],
      extraMetrics: Seq[(String, SQLMetric)] = Seq.empty): MetricsUpdater = new OmniProjectMetricsUpdater(metrics, extraMetrics)

  override def genHashAggregateTransformerMetrics(
      sparkContext: SparkContext): Map[String, SQLMetric] = Map(
    "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
    "numInputVecBatches" -> SQLMetrics.createMetric(sparkContext, "number of input vecBatches"),
    "numInputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of input bytes"),
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "numOutputVecBatches" -> SQLMetrics.createMetric(sparkContext, "number of output vecBatches"),
    "numOutputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of output bytes"),
    "addInputCount" -> SQLMetrics.createMetric(sparkContext, "input calls count"),
    "addInputTime" -> SQLMetrics.createTimingMetric(sparkContext, "input time of aggregation"),
    "getOutputCount" -> SQLMetrics.createMetric(sparkContext, "output calls count"),
    "getOutputTime" -> SQLMetrics.createTimingMetric(sparkContext, "output time of aggregation"),
    "numSpilledBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of spilled bytes"),
    "numSpilledRows" -> SQLMetrics.createMetric(sparkContext, "number of spilled rows"),
    "numSpilledFiles" -> SQLMetrics.createMetric(sparkContext, "number of native spill files"),
  ) ++ OmniUbMetrics.create(sparkContext, "hashagg")

  override def genHashAggregateTransformerMetricsUpdater(
      metrics: Map[String, SQLMetric]): MetricsUpdater = new OmniHashAggregateMetricsUpdaterImpl(metrics)

  override def genExpandTransformerMetrics(sparkContext: SparkContext): Map[String, SQLMetric] =
    Map(
      "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
      "numOutputVectorBatches" -> SQLMetrics.createMetric(sparkContext, "number of output vecBatches"),
      "numOutputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of output bytes"),
      "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
      "numInputVectorBatches" -> SQLMetrics.createMetric(sparkContext, "number of input vecBatches"),
      "numInputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of input bytes"),

      "addInputTime" -> SQLMetrics.createTimingMetric(sparkContext, "input time of expand"),
      "addInputCount" -> SQLMetrics.createMetric(sparkContext, "input calls count"),
      "getOutputTime" -> SQLMetrics.createTimingMetric(sparkContext, "output time of expand"),
      "getOutputCount" -> SQLMetrics.createMetric(sparkContext, "output calls count"),
    )

  override def genExpandTransformerMetricsUpdater(metrics: Map[String, SQLMetric]): MetricsUpdater =
    new OmniExpandMetricsUpdater(metrics)

  override def genCustomExpandMetrics(sparkContext: SparkContext): Map[String, SQLMetric] =
    Map.empty[String, SQLMetric]

  override def genColumnarShuffleExchangeMetrics(
      sparkContext: SparkContext,
      isSort: Boolean): Map[String, SQLMetric] = {

    Map(
      "dataSize" -> SQLMetrics.createSizeMetric(sparkContext, "data size"),
      "bytesSpilled" -> SQLMetrics.createSizeMetric(sparkContext, "shuffle bytes spilled"),
      "splitTime" -> SQLMetrics.createNanoTimingMetric(sparkContext, "totaltime_split"),
      "spillTime" -> SQLMetrics.createNanoTimingMetric(sparkContext, "shuffle spill time"),
      "compressTime" -> SQLMetrics.createNanoTimingMetric(sparkContext, "totaltime_compress"),
      "avgReadBatchNumRows" -> SQLMetrics
        .createAverageMetric(sparkContext, "avg read batch num rows"),
      "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
      "numMergedVecBatches" -> SQLMetrics.createMetric(sparkContext, "number of merged vecBatches"),
      "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
      "numPartitions" -> SQLMetrics.createMetric(sparkContext, "number of partitions")
    )
  }

  override def genWindowTransformerMetrics(sparkContext: SparkContext): Map[String, SQLMetric] =
    Map(
      "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
      "numInputVectorBatches" -> SQLMetrics.createMetric(sparkContext, "number of input vecBatches"),
      "numInputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of input bytes"),
      "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
      "numOutputVectorBatches" -> SQLMetrics.createMetric(sparkContext, "number of output vecBatches"),
      "numOutputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of output bytes"),

      "addInputTime" -> SQLMetrics.createTimingMetric(sparkContext, "input time of window"),
      "getOutputTime" -> SQLMetrics.createTimingMetric(sparkContext, "output time of window"),
      "addInputCount" -> SQLMetrics.createMetric(sparkContext, "input calls count"),
      "getOutputCount" -> SQLMetrics.createMetric(sparkContext, "output calls count"),
      "numSpilledBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of spilled bytes"),
      "numSpilledRows" -> SQLMetrics.createMetric(sparkContext, "number of spilled rows"),
      "numSpilledFiles" -> SQLMetrics.createMetric(sparkContext, "number of native spill files"),
    )

  override def genWindowTransformerMetricsUpdater(metrics: Map[String, SQLMetric]): MetricsUpdater =
    new OmniWindowMetricsUpdater(metrics)

  override def genColumnarToRowMetrics(sparkContext: SparkContext): Map[String, SQLMetric] = {
    Map(
      "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
      "numInputBatches" -> SQLMetrics.createMetric(sparkContext, "number of input batches"),
      "omniColumnarToRowTime" -> SQLMetrics.createTimingMetric(sparkContext, "time in omniColumnar to row")
    )
  }

  override def genRowToColumnarMetrics(sparkContext: SparkContext): Map[String, SQLMetric] = {
    Map(
      "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
      "numOutputBatches" -> SQLMetrics.createMetric(sparkContext, "number of output batches"),
      "rowToOmniColumnarTime" -> SQLMetrics.createTimingMetric(sparkContext, "time in row to OmniColumnar")
    )
  }


  override def genLimitTransformerMetrics(sparkContext: SparkContext): Map[String, SQLMetric] =
    Map(
      "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
      "numOutputVectorBatches" -> SQLMetrics.createMetric(sparkContext, "number of output vecBatches"),
      "numOutputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of output bytes"),
      "getOutputTime" -> SQLMetrics.createTimingMetric(sparkContext, "output time of limit"),
      "getOutputCpuCount" -> SQLMetrics.createMetric(sparkContext, "output calls count"),

      "addInputTime" -> SQLMetrics.createTimingMetric(sparkContext, "input time of limit"),
      "addInputCount" -> SQLMetrics.createMetric(sparkContext, "input calls count"),
      "numInputVectorBatches" -> SQLMetrics.createMetric(sparkContext, "number of input vecBatches"),
      "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
      "numInputBytes"-> SQLMetrics.createSizeMetric(sparkContext, "number of input bytes")

    )

  override def genLimitTransformerMetricsUpdater(metrics: Map[String, SQLMetric]): MetricsUpdater =
    new OmniLimitMetricsUpdater(metrics)

  override def genSortTransformerMetrics(sparkContext: SparkContext): Map[String, SQLMetric] = {
    Map(
      "addInputTime" -> SQLMetrics.createTimingMetric(sparkContext, "input time of sort"),
      "numInputVectorBatches" -> SQLMetrics.createMetric(sparkContext, "number of input vecBatches"),
      "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
      "numInputBytes"-> SQLMetrics.createSizeMetric(sparkContext, "number of input bytes"),
      "addInputCpuCount" -> SQLMetrics.createMetric(sparkContext, "input calls count"),

      "getOutputTime" -> SQLMetrics.createTimingMetric(sparkContext, "output time of sort"),
      "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
      "numOutputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of output bytes"),
      "numOutputVectorBatches" -> SQLMetrics.createMetric(sparkContext, "number of output vecBatches"),
      "getOutputCpuCount" -> SQLMetrics.createMetric(sparkContext, "output calls count"),
      "numSpilledBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of spilled bytes"),
      "numSpilledRows" -> SQLMetrics.createMetric(sparkContext, "number of spilled rows"),
      "numSpilledFiles" -> SQLMetrics.createMetric(sparkContext, "number of native spill files"),
    )
  }

  override def genSortTransformerMetricsUpdater(metrics: Map[String, SQLMetric]): MetricsUpdater =
    new OmniSortMetricsUpdater(metrics)

  override def genSortMergeJoinTransformerMetrics(
      sparkContext: SparkContext): Map[String, SQLMetric] = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "numOutputVectorBatches" -> SQLMetrics.createMetric(sparkContext, "number of output vecBatches"),
    "numOutputBytes" -> SQLMetrics.createMetric(sparkContext, "number of output bytes"),
    "getOutputCpuCount" -> SQLMetrics.createMetric(sparkContext, "output calls count"),
    "getOutputTime" -> SQLMetrics.createTimingMetric(sparkContext, "output time of sortMergeJoin"),

    "addInputTime" -> SQLMetrics.createTimingMetric(sparkContext, "input time of sortMergeJoin"),
    "addInputCpuCount" -> SQLMetrics.createMetric(sparkContext, "input calls count"),
    "numInputVectorBatches" -> SQLMetrics.createMetric(sparkContext, "number of input vecBatches"),
    "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
    "numInputBytes"-> SQLMetrics.createSizeMetric(sparkContext, "number of input bytes")
  )

  override def genSortMergeJoinTransformerMetricsUpdater(
      metrics: Map[String, SQLMetric]): MetricsUpdater = new SortMergeJoinMetricsUpdater(metrics)

  override def genColumnarBroadcastExchangeMetrics(
      sparkContext: SparkContext): Map[String, SQLMetric] =
    Map(
      "dataSize" -> SQLMetrics.createSizeMetric(sparkContext, "data size"),
      "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
      "collectTime" -> SQLMetrics.createTimingMetric(sparkContext, "time to collect"),
      "broadcastTime" -> SQLMetrics.createTimingMetric(sparkContext, "time to broadcast")
    )

  override def genColumnarSubqueryBroadcastMetrics(
      sparkContext: SparkContext): Map[String, SQLMetric] = Map(
    "dataSize" -> SQLMetrics.createMetric(sparkContext, "data size (bytes)"),
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "collectTime" -> SQLMetrics.createMetric(sparkContext, "time to collect (ms)")
  )

  override def genHashJoinTransformerMetrics(sparkContext: SparkContext): Map[String, SQLMetric] =
    Map(
      "hashBuildInputRows" -> SQLMetrics.createMetric(sparkContext, "number of hashBuild input rows"),
      "hashBuildOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of hashBuild output rows"),
      "hashBuildNumInputVecBatches" -> SQLMetrics.createMetric(sparkContext, "number of hashBuild input vector batches"),
      "hashBuildAddInputTime" -> SQLMetrics.createTimingMetric(sparkContext, "time of hashBuild input"),
      "hashBuildGetOutputTime" -> SQLMetrics.createTimingMetric(sparkContext, "time of hashBuild output"),

      "lookUpJoinInputRows" -> SQLMetrics.createMetric(sparkContext, "number of lookUpJoin input rows"),
      "lookUpJoinOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of lookUpJoin output rows"),
      "lookUpJoinNumInputVecBatches" -> SQLMetrics.createMetric(sparkContext, "number of lookUpJoin input vector batches"),
      "lookUpJoinNumOutputVecBatches" -> SQLMetrics.createMetric(sparkContext, "number of lookUpJoin output vector batches"),
      "lookUpJoinAddInputTime" -> SQLMetrics.createTimingMetric(sparkContext, "time of lookUpJoin input"),
      "lookUpJoinGetOutputTime" -> SQLMetrics.createTimingMetric(sparkContext, "time of lookUpJoin output"),

      "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
      "numOutputVectorBatches" -> SQLMetrics.createMetric(sparkContext, "number of output vecBatches"),
      "numOutputBytes" -> SQLMetrics.createMetric(sparkContext, "number of output bytes"),

      "numSpilledBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of spilled bytes"),
      "numSpilledRows" -> SQLMetrics.createMetric(sparkContext, "number of spilled rows"),
      "numSpilledFiles" -> SQLMetrics.createMetric(sparkContext, "number of native spill files")
    ) ++ OmniUbMetrics.create(sparkContext, "hashjoin")

  override def genHashJoinTransformerMetricsUpdater(
      metrics: Map[String, SQLMetric]): MetricsUpdater = new HashJoinMetricsUpdater(metrics)

  override def genNestedLoopJoinTransformerMetrics(
      sparkContext: SparkContext): Map[String, SQLMetric] =
    Map(
      "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
      "numOutputVectorBatches" -> SQLMetrics.createMetric(sparkContext, "number of output vecBatches"),
      "numOutputBytes" -> SQLMetrics.createMetric(sparkContext, "number of output bytes"),
      "getOutputCpuCount" -> SQLMetrics.createMetric(sparkContext, "output calls count"),
      "getOutputTime" -> SQLMetrics.createTimingMetric(sparkContext, "output time of NestedLoopJoin"),

      "addInputTime" -> SQLMetrics.createTimingMetric(sparkContext, "input time of NestedLoopJoin"),
      "numInputVectorBatches" -> SQLMetrics.createMetric(sparkContext, "number of input vecBatches"),
      "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
      "numInputBytes"-> SQLMetrics.createSizeMetric(sparkContext, "number of input bytes"),
      "addInputCpuCount" -> SQLMetrics.createMetric(sparkContext, "input calls count")
    )

  override def genNestedLoopJoinTransformerMetricsUpdater(
      metrics: Map[String, SQLMetric]): MetricsUpdater = new NestedLoopJoinMetricsUpdater(metrics)

  override def genSampleTransformerMetrics(sparkContext: SparkContext): Map[String, SQLMetric] =
    Map.empty

  override def genSampleTransformerMetricsUpdater(metrics: Map[String, SQLMetric]): MetricsUpdater =
    new MockMetricsUpdater()

  override def genUnionTransformerMetrics(sparkContext: SparkContext): Map[String, SQLMetric] =
    Map.empty[String, SQLMetric]

  override def genUnionTransformerMetricsUpdater(metrics: Map[String, SQLMetric]): MetricsUpdater =
    new MockMetricsUpdater()

  override def genInputIteratorTransformerMetrics(
      child: SparkPlan,
      sparkContext: SparkContext,
      forBroadcast: Boolean): Map[String, SQLMetric] = {
    def metricsPlan(plan: SparkPlan): SparkPlan = {
      plan match {
        case ColumnarInputAdapter(child) => metricsPlan(child)
        case q: QueryStageExec => metricsPlan(q.plan)
        case _ => plan
      }
    }

    val outputMetrics = if (forBroadcast) {
      metricsPlan(child).metrics
        .filterKeys(key => key.equals("numOutputRows") || key.equals("numOutputVectorBatches"))
    } else {
      Map(
        "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
        "numOutputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of output bytes"),
        "numOutputVectorBatches" -> SQLMetrics.createMetric(sparkContext, "number of output vecBatches"),
        "getOutputTime" -> SQLMetrics.createTimingMetric(sparkContext, "output time of input iterator"),
        "getOutputCpuCount" -> SQLMetrics.createMetric(sparkContext, "output calls count")
      )
    }

    Map(
      "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
      "numInputVectorBatches" -> SQLMetrics.createMetric(sparkContext, "number of input vecBatches"),
      "numInputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of input bytes"),
      "addInputCpuCount" -> SQLMetrics.createMetric(sparkContext, "input calls count"),
      "addInputTime" -> SQLMetrics.createTimingMetric(sparkContext, "input time of input iterator")
    ) ++ outputMetrics
  }

  override def genInputIteratorTransformerMetricsUpdater(
      metrics: Map[String, SQLMetric],
      forBroadcast: Boolean): MetricsUpdater = new OmniInputIteratorMetricsUpdater(metrics, forBroadcast)

  override def genWriteFilesTransformerMetrics(sparkContext: SparkContext): Map[String, SQLMetric] =
    Map.empty

  override def genWriteFilesTransformerMetricsUpdater(
      metrics: Map[String, SQLMetric]): MetricsUpdater = new MockMetricsUpdater()
}
