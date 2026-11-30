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

import org.apache.gluten.columnarbatch.OmniBatch
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.extension.ValidationResult
import org.apache.gluten.extension.columnar.FallbackTags
import org.apache.gluten.extension.columnar.transition.{Convention, ConventionReq}
import org.apache.gluten.sql.shims.SparkShimLoader

import org.apache.spark.SparkEnv
import org.apache.spark.rdd.RDD
import org.apache.spark.shuffle.sort.ColumnarShuffleManager
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.physical.{Partitioning, SinglePartition}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{CollectLimitExec, ColumnarCollapseTransformStages, OmniColumnarShuffleExchangeExec, OmniColumnarToRowExec, SparkPlan, SQLExecution, UnaryExecNode}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.vectorized.ColumnarBatch

case class OmniCollectLimitExec(end: Int, offset: Int, child: SparkPlan)
  extends UnaryExecNode
  with ValidatablePlan {

  private def count: Int = if (end < 0) -1 else math.max(0, end - offset)

  override def output: Seq[Attribute] = child.output
  override def outputPartitioning: Partitioning = SinglePartition
  override def batchType(): Convention.BatchType = OmniBatch
  override def rowType0(): Convention.RowType = Convention.RowType.VanillaRow
  override def requiredChildConvention(): Seq[ConventionReq] =
    Seq(ConventionReq.ofBatch(ConventionReq.BatchType.Is(OmniBatch)))

  @transient override lazy val metrics: Map[String, SQLMetric] =
    Map("numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(child = newChild)

  override protected def doValidateInternal(): ValidationResult = {
    val limitValidation = LimitExecTransformer(child, offset, count).doValidate()
    if (!limitValidation.ok()) {
      return limitValidation
    }
    val rowValidation = OmniColumnarToRowExec(child).doValidate()
    if (!rowValidation.ok() || child.outputPartitioning == SinglePartition) {
      return rowValidation
    }
    if (!glutenConf.enableColumnarShuffle ||
      !SparkEnv.get.shuffleManager.isInstanceOf[ColumnarShuffleManager]) {
      return ValidationResult.failed("CollectLimit requires Omni columnar shuffle for multiple partitions")
    }
    gather(child).doValidate()
  }

  override def executeCollect(): Array[InternalRow] = {
    if (count == 0) {
      return Array.empty
    }
    if (end < 0) {
      return super.executeCollect()
    }
    // Keep Spark's incremental partition collection. The child already applies the native local cap.
    val rows = OmniColumnarToRowExec(child).executeTake(end).drop(offset)
    val outputRows = longMetric("numOutputRows")
    outputRows.set(rows.length.toLong)
    SQLMetrics.postDriverMetricUpdates(
      sparkContext,
      sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY),
      Seq(outputRows))
    rows
  }

  override protected def doExecute(): RDD[InternalRow] =
    OmniColumnarToRowExec(this).execute()

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    if (count == 0) {
      return sparkContext.parallelize(Seq.empty[ColumnarBatch], 1)
    }
    val childRDD = child.executeColumnar()
    val outputRDD = childRDD.getNumPartitions match {
      case 0 => sparkContext.parallelize(Seq.empty[ColumnarBatch], 1)
      case 1 if offset == 0 => childRDD
      case n =>
        val input = if (n == 1) child else gather(child)
        val adapter = ColumnarCollapseTransformStages.wrapInputIteratorTransformer(input)
        val limit = LimitExecTransformer(adapter, offset, count)
        val stageId = ColumnarCollapseTransformStages.transformStageCounter.incrementAndGet()
        WholeStageTransformer(limit)(stageId).executeColumnar()
    }
    val outputRows = longMetric("numOutputRows")
    outputRDD.map { batch =>
      outputRows += batch.numRows()
      batch
    }
  }

  private def gather(input: SparkPlan): OmniColumnarShuffleExchangeExec =
    OmniColumnarShuffleExchangeExec(SinglePartition, input, projectOutputAttributes = input.output)
}

object OmniCollectLimitExec {
  object Offload extends Rule[SparkPlan] {
    override def apply(plan: SparkPlan): SparkPlan = {
      if (!GlutenConfig.get.enableColumnarLimit) {
        return plan
      }
      plan.transformUp {
        case limit: CollectLimitExec if !FallbackTags.nonEmpty(limit) =>
          val child = limit.child
          // The RDD path can shuffle multiple partitions and change their order.
          if (child.outputOrdering.nonEmpty && child.outputPartitioning != SinglePartition) {
            limit
          } else {
            val offset = SparkShimLoader.getSparkShims.getCollectLimitOffset(limit)
            val replacement = OmniCollectLimitExec(limit.limit, offset, child)
            val validation = replacement.doValidate()
            if (!validation.ok()) {
              FallbackTags.add(limit, validation)
              limit
            } else if (limit.limit >= 0) {
              replacement.copy(child = LimitExecTransformer(child, 0, limit.limit))
            } else {
              replacement
            }
          }
      }
    }
  }
}
