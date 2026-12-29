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

import org.apache.gluten.substrait.AggregationParams
import org.apache.spark.sql.execution.metric.SQLMetric

trait OmniHashAggregateMetricsUpdater extends MetricsUpdater {
  def updateAggregationMetrics(
    aggregationMetrics: java.util.ArrayList[OperatorMetrics],
    aggParams: AggregationParams): Unit
}

class OmniHashAggregateMetricsUpdaterImpl(val metrics: Map[String, SQLMetric])
  extends OmniHashAggregateMetricsUpdater {
  val numOutputRows: SQLMetric = metrics("numOutputRows")
  val numOutputVecBatches: SQLMetric = metrics("numOutputVecBatches")
  val numOutputBytes: SQLMetric = metrics("numOutputBytes")

  val numInputRows: SQLMetric = metrics("numInputRows")
  val numInputVecBatches: SQLMetric = metrics("numInputVecBatches")
  val numInputBytes: SQLMetric = metrics("numInputBytes")

  val addInputCount: SQLMetric = metrics("addInputCount")
  val addInputTime: SQLMetric = metrics("addInputTime")
  val getOutputCount: SQLMetric = metrics("getOutputCount")
  val getOutputTime: SQLMetric = metrics("getOutputTime")

  val numSpilledBytes: SQLMetric = metrics("numSpilledBytes")
  val numSpilledRows: SQLMetric = metrics("numSpilledRows")
  val numSpilledFiles: SQLMetric = metrics("numSpilledFiles")

  override def updateAggregationMetrics(
    aggregationMetrics: java.util.ArrayList[OperatorMetrics],
    aggParams: AggregationParams): Unit = {
    if (aggregationMetrics == null || aggregationMetrics.isEmpty) {
      return
    }

    // A plan node can contain more than one native suite. Keep boundary I/O counts on the
    // primary suite while summing spill and UB metrics across every independent suite.
    var spilledBytes = 0L
    var spilledInputBytes = 0L
    var spilledRows = 0L
    var spilledFiles = 0L
    var i = 0
    while (i < aggregationMetrics.size()) {
      val m = aggregationMetrics.get(i)
      OmniUbMetrics.update(metrics, m)
      spilledBytes += m.getSpilledBytes
      spilledInputBytes += m.getSpilledInputBytes
      spilledRows += m.getSpilledRows
      spilledFiles += m.getSpilledFiles
      i += 1
    }

    val aggMetrics = aggregationMetrics.get(0)
    numOutputRows += aggMetrics.getNumOutputRows
    numOutputVecBatches += aggMetrics.getNumOutputVecBatches
    numOutputBytes += aggMetrics.getNumOutputBytes
    numInputRows += aggMetrics.getNumInputRows
    numInputVecBatches += aggMetrics.getNumInputVecBatches
    numInputBytes += aggMetrics.getNumInputBytes
    numSpilledBytes += spilledBytes
    numSpilledRows += spilledRows
    numSpilledFiles += spilledFiles

    getOutputCount += aggMetrics.getOutputCpuCount
    getOutputTime += aggMetrics.getGetOutputTime
    addInputTime += aggMetrics.getAddInputTime
    addInputCount += aggMetrics.getInputCpuCount

    OmniUbMetrics.incTaskSpillMetrics(spilledInputBytes, spilledBytes)
  }
}


