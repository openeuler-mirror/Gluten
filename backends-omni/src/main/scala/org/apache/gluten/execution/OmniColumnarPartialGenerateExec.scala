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

import org.apache.gluten.backendsapi.omni.DataTypeUtils
import org.apache.gluten.columnarbatch.OmniBatch
import org.apache.gluten.extension.{OmniOffloadGenerate, ValidationResult}
import org.apache.gluten.extension.columnar.transition.Convention
import org.apache.gluten.utils.SparkMemoryUtils

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.execution.{SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.ColumnarBatch

/** A JVM generator between two Omni stages. Hive owns conversion to/from ObjectInspectors. */
case class OmniColumnarPartialGenerateExec(
    generator: Generator,
    requiredChildOutput: Seq[Attribute],
    outer: Boolean,
    generatorOutput: Seq[Attribute],
    child: SparkPlan)
  extends UnaryExecNode
  with ValidatablePlan {

  override def output: Seq[Attribute] = requiredChildOutput ++ generatorOutput
  override def producedAttributes: AttributeSet = AttributeSet(generatorOutput)
  override def outputPartitioning: Partitioning = child.outputPartitioning
  override def batchType(): Convention.BatchType = OmniBatch
  override def rowType0(): Convention.RowType = Convention.RowType.None

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(child = newChild)

  @transient override lazy val metrics: Map[String, SQLMetric] = Map(
    "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "numOutputBatches" -> SQLMetrics.createMetric(sparkContext, "number of output batches"),
    "evalTime" -> SQLMetrics.createNanoTimingMetric(sparkContext, "Hive generator evaluation"),
    "writeTime" -> SQLMetrics.createNanoTimingMetric(sparkContext, "Omni output construction")
  )

  override protected def doValidateInternal(): ValidationResult = {
    def readable(dt: DataType): Boolean = dt match {
      case ArrayType(element, _) => DataTypeUtils.isPrimitiveType(element)
      case other => DataTypeUtils.isPrimitiveType(other)
    }
    val inputs = generator.references ++ requiredChildOutput
    if (!inputs.forall(child.outputSet.contains)) {
      ValidationResult.failed("Missing generator input or required child attribute")
    } else if (!inputs.forall(a => readable(a.dataType))) {
      ValidationResult.failed("Unsupported Omni generator input")
    } else if (generatorOutput.isEmpty || !output.forall(a => DataTypeUtils.isPrimitiveType(a.dataType))) {
      ValidationResult.failed("Unsupported Omni generator output")
    } else {
      ValidationResult.succeeded
    }
  }

  override protected def doExecute(): RDD[InternalRow] =
    throw new UnsupportedOperationException("Partial Generate requires Omni columnar execution")

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val prefix = OmniOffloadGenerate.prefix
    val sqlConf = SQLConf.get
    val rows = sqlConf.getConfString(prefix + ".maxRows", glutenConf.maxBatchSize.toString).toInt
    val bytes = sqlConf.getConfString(prefix + ".maxBytes", "8388608").toLong
    require(rows > 0 && bytes > 0, "Partial Generate batch limits must be positive")

    val input = child.output
    val bound = BindReferences.bindReference(generator, input)
    val kept = requiredChildOutput
    val outputTypes = output.map(_.dataType).toArray
    val isOuter = outer
    val counters = metrics
    child.executeColumnar().mapPartitionsWithIndex { (partition, batches) =>
      bound.foreach {
        case n: Nondeterministic => n.initialize(partition)
        case _ =>
      }
      val keepProjection = if (kept.isEmpty) None else Some(UnsafeProjection.create(kept, input))
      val cursor = new OmniGenerateRows(
        batches, bound, keepProjection, isOuter, outputTypes.length - kept.size, counters("numInputRows"))
      SparkMemoryUtils.addLeakSafeTaskCompletionListener[Unit](_ => cursor.close())
      new OmniGenerateIterator(cursor, outputTypes, rows, bytes, counters)
    }
  }
}
