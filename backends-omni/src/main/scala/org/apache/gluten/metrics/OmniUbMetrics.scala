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

import org.apache.gluten.runtime.OmniUbConfig

import org.apache.spark.SparkContext
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.utils.SparkMetricsUtil
import org.apache.spark.task.TaskResources

/** Operator UB borrow payloads (cumulative, not the executor's pool occupancy). */
private[gluten] object OmniUbMetrics {
  private val metricSpecs: Seq[(String, String)] = Seq(
    "ubBorrowedBytes" -> "UB borrowed bytes (cumulative)",
    "ubBeforeReclaimBytes" -> "UB borrowed bytes before reclaim")

  val Keys: Set[String] = metricSpecs.map(_._1).toSet

  def create(sc: SparkContext, operator: String): Map[String, SQLMetric] = {
    if (!sc.getConf.contains(OmniUbConfig.PoolSize)) return Map.empty
    if (!OmniUbConfig.current.borrow.split(",").contains(operator)) {
      return Map.empty
    }
    metricSpecs.map { case (key, desc) => key -> SQLMetrics.createSizeMetric(sc, desc) }.toMap
  }

  def update(metrics: Map[String, SQLMetric], op: OperatorMetrics): Unit = {
    if (!metrics.contains("ubBorrowedBytes")) return
    metrics("ubBorrowedBytes") += op.getUbBorrowedBytes
    metrics("ubBeforeReclaimBytes") += op.getUbBeforeReclaimBytes
  }

  def incTaskSpillMetrics(memorySpilled: Long, diskSpilled: Long): Unit = {
    if (TaskResources.inSparkTask()) {
      val taskMetrics = TaskResources.getLocalTaskContext().taskMetrics()
      SparkMetricsUtil.incMemoryBytesSpilled(taskMetrics, memorySpilled)
      SparkMetricsUtil.incDiskBytesSpilled(taskMetrics, diskSpilled)
    }
  }
}
