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
package org.apache.spark.sql.execution

import org.apache.gluten.columnarbatch.OmniBatch
import org.apache.gluten.execution.GlutenPlan
import org.apache.gluten.extension.columnar.transition.{Convention, ConventionReq}
import org.apache.gluten.vectorized.OmniColumnVector

import nova.hetu.omniruntime.vector.VecBatch

import org.apache.spark.TaskContext
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, Expression, SortOrder}
import org.apache.spark.sql.catalyst.expressions.codegen.{GenerateOrdering, GenerateUnsafeProjection}
import org.apache.spark.sql.catalyst.plans.physical.{ClusteredDistribution, Distribution}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.SparkVersionUtil

/** Finds group boundaries in Omni batches and uses Spark's encoders and cogroup merge. */
case class OmniCoGroupExec(
    func: (Any, Iterator[Any], Iterator[Any]) => Iterator[Any],
    keyDeserializer: Expression,
    leftDeserializer: Expression,
    rightDeserializer: Expression,
    leftGroup: Seq[Attribute],
    rightGroup: Seq[Attribute],
    leftAttr: Seq[Attribute],
    rightAttr: Seq[Attribute],
    leftOrdering: Seq[SortOrder],
    rightOrdering: Seq[SortOrder],
    outputObjAttr: Attribute,
    left: SparkPlan,
    right: SparkPlan)
  extends BinaryExecNode
  with ObjectProducerExec
  with GlutenPlan {

  import OmniCoGroupExec._

  override def batchType(): Convention.BatchType = Convention.BatchType.None

  override def rowType0(): Convention.RowType = Convention.RowType.VanillaRow

  override def requiredChildDistribution: Seq[Distribution] =
    Seq(ClusteredDistribution(leftGroup), ClusteredDistribution(rightGroup))

  override def requiredChildOrdering: Seq[Seq[SortOrder]] =
    Seq(leftOrdering, rightOrdering)

  override def requiredChildConvention(): Seq[ConventionReq] =
    children.map { child =>
      if (isOmni(child)) ConventionReq.ofBatch(ConventionReq.BatchType.Is(OmniBatch))
      else ConventionReq.row
    }

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "leftNativeBatches" -> SQLMetrics.createMetric(sparkContext, "left batches grouped natively"),
    "rightNativeBatches" -> SQLMetrics.createMetric(sparkContext, "right batches grouped natively"))

  private def groupChild(
      child: SparkPlan,
      grouping: Seq[Attribute],
      nativeBatches: SQLMetric): RDD[(InternalRow, Iterator[InternalRow])] = {
    val input = child.output
    if (isOmni(child)) {
      child.executeColumnar().mapPartitionsInternal { batches =>
        new BatchGroups(batches, grouping, input, nativeBatches)
      }
    } else {
      child.execute().mapPartitionsInternal(rows => GroupedIterator(rows, grouping, input))
    }
  }

  override protected def doExecute(): RDD[InternalRow] = {
    val leftGroups = groupChild(left, leftGroup, longMetric("leftNativeBatches"))
    val rightGroups = groupChild(right, rightGroup, longMetric("rightNativeBatches"))
    val keyAttributes = leftGroup
    val keyExpr = keyDeserializer
    val leftExpr = leftDeserializer
    val rightExpr = rightDeserializer
    val leftInput = leftAttr
    val rightInput = rightAttr
    val objType = outputObjectType
    val applyFunc = func

    leftGroups.zipPartitions(rightGroups) { (leftData, rightData) =>
      val getKey = ObjectOperator.deserializeRowToObject(keyExpr, keyAttributes)
      val getLeft = ObjectOperator.deserializeRowToObject(leftExpr, leftInput)
      val getRight = ObjectOperator.deserializeRowToObject(rightExpr, rightInput)
      val wrapOutput = ObjectOperator.wrapObjectToRow(objType)
      new CoGroupedIterator(leftData, rightData, keyAttributes).flatMap {
        case (key, leftValues, rightValues) =>
          applyFunc(getKey(key), leftValues.map(getLeft), rightValues.map(getRight)).map(wrapOutput)
      }
    }
  }

  override protected def withNewChildrenInternal(
      newLeft: SparkPlan,
      newRight: SparkPlan): OmniCoGroupExec =
    copy(left = newLeft, right = newRight)
}

object OmniCoGroupExec {
  private def isOmni(plan: SparkPlan): Boolean = Convention.get(plan).batchType == OmniBatch

  object Offload extends Rule[SparkPlan] {
    override def apply(plan: SparkPlan): SparkPlan = {
      if (SparkVersionUtil.majorMinorVersion() != (3, 5)) {
        return plan
      }

      plan.transformUp {
        case group: CoGroupExec if group.children.exists(isOmni) =>
          val func = group.func
          val Seq(leftOrdering, rightOrdering) = group.requiredChildOrdering
          OmniCoGroupExec(
            (key, left, right) => func(key, left, right).toIterator,
            group.keyDeserializer,
            group.leftDeserializer,
            group.rightDeserializer,
            group.leftGroup,
            group.rightGroup,
            group.leftAttr,
            group.rightAttr,
            leftOrdering,
            rightOrdering,
            group.outputObjAttr,
            group.left,
            group.right)
      }
    }
  }

  private class BatchGroups(
      batches: Iterator[ColumnarBatch],
      grouping: Seq[Attribute],
      input: Seq[Attribute],
      nativeBatches: SQLMetric)
    extends Iterator[(InternalRow, Iterator[InternalRow])] {

    private val keyOrdinals = grouping.map(key => input.indexWhere(_.exprId == key.exprId)).toArray
    private val projectKey = GenerateUnsafeProjection.generate(grouping, input)
    private val keyOrdering = GenerateOrdering.generate(grouping.map(SortOrder(_, Ascending)), grouping)

    private var batch: ColumnarBatch = _
    private var starts: Array[Int] = _
    private var nextStart = 0
    private var row = 0
    private var group: GroupValues = _
    private var pending = false

    TaskContext.get().addTaskCompletionListener[Unit](_ => closeBatch())

    private def closeBatch(): Unit = {
      if (batch != null) {
        val closing = batch
        batch = null
        closing.close()
      }
    }

    private def findStarts(): Array[Int] = {
      val handles = keyOrdinals.map { ordinal =>
        batch.column(ordinal) match {
          case vector: OmniColumnVector =>
            val vec = vector.getVec
            if (vec == null) 0L else vec.getNativeVector
          case _ => 0L
        }
      }
      if (handles.contains(0L)) null else VecBatch.findGroupStarts(handles, batch.numRows())
    }

    private def ensureRow(): Boolean = {
      while (batch == null || row == batch.numRows()) {
        closeBatch()
        if (!batches.hasNext) {
          return false
        }
        batch = batches.next()
        row = 0
        nextStart = 1
        if (batch.numRows() != 0) {
          starts = findStarts()
          if (starts != null) {
            nativeBatches += 1
          }
        }
      }
      true
    }

    private def segmentEnd(): Int = {
      if (starts == null) {
        row + 1
      } else if (nextStart == starts.length) {
        batch.numRows()
      } else {
        val end = starts(nextStart)
        nextStart += 1
        end
      }
    }

    override def hasNext: Boolean = {
      if (!pending) {
        if (group != null) {
          group.skipRemaining()
        }
        if (ensureRow()) {
          group = new GroupValues(projectKey(batch.getRow(row)).copy())
          pending = true
        }
      }
      pending
    }

    override def next(): (InternalRow, Iterator[InternalRow]) = {
      if (!hasNext) {
        throw new NoSuchElementException("no more cogroup keys")
      }
      pending = false
      (group.key, group)
    }

    private class GroupValues(val key: InternalRow) extends Iterator[InternalRow] {
      private var end = segmentEnd()
      private var finished = false

      override def hasNext: Boolean = {
        if (finished) {
          false
        } else if (row < end) {
          true
        } else if (
          // Native offsets already distinguish adjacent groups inside the same batch.
          (starts != null && row < batch.numRows()) ||
          !ensureRow() ||
          keyOrdering.compare(key, projectKey(batch.getRow(row))) != 0) {
          finished = true
          false
        } else {
          end = segmentEnd()
          true
        }
      }

      override def next(): InternalRow = {
        if (!hasNext) {
          throw new NoSuchElementException("no more rows in this cogroup")
        }
        val value = batch.getRow(row)
        row += 1
        value
      }

      def skipRemaining(): Unit = {
        while (hasNext) {
          row = end
        }
      }
    }
  }
}

