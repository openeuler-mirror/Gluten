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

import org.apache.gluten.vectorized.OmniColumnVector

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Generator, GenericInternalRow, JoinedRow, UnsafeProjection}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}

import nova.hetu.omniruntime.vector.VarcharVec

/** Consume each eval result before advancing the input row. In particular, a batch boundary
 * must not re-evaluate a stateful UDTF, nor invalidate the input backing pending results.
 */
private[execution] final class OmniGenerateRows(
    batches: Iterator[ColumnarBatch],
    generator: Generator,
    keep: Option[UnsafeProjection],
    outer: Boolean,
    width: Int,
    inputCount: SQLMetric)
  extends Iterator[InternalRow] {

  private val nullRow = new GenericInternalRow(width)
  private val joined = new JoinedRow
  private var input: ColumnarBatch = _
  private var position = 0
  private var pending: Iterator[InternalRow] = Iterator.empty
  private var terminated = false
  var evalNanos = 0L
  var fetchNanos = 0L

  private def releaseInput(): Unit = {
    if (input != null) {
      input.close()
      input = null
    }
  }

  def close(): Unit = {
    releaseInput()
    pending = Iterator.empty
    terminated = true
  }

  // Only a normally exhausted partition calls terminate. A trailing empty batch must not
  // suppress it. The projection owns the last left row even after the input batch closes.
  override def hasNext: Boolean = {
    while (!pending.hasNext && !terminated) {
      if (input == null || position == input.numRows()) {
        val beforeFetch = System.nanoTime()
        releaseInput()
        if (batches.hasNext) {
          input = batches.next()
          position = 0
          inputCount += input.numRows()
          fetchNanos += System.nanoTime() - beforeFetch
        } else {
          terminated = true
          val start = System.nanoTime()
          fetchNanos += start - beforeFetch
          pending = generator.terminate().toIterator
          evalNanos += System.nanoTime() - start
        }
      } else {
        val row = input.getRow(position)
        position += 1
        if (keep.isDefined) joined.withLeft(keep.get.apply(row))
        val start = System.nanoTime()
        pending = generator.eval(row).toIterator
        if (outer && !pending.hasNext) pending = Iterator.single(nullRow)
        evalNanos += System.nanoTime() - start
      }
    }
    pending.hasNext
  }

  override def next(): InternalRow = {
    if (!hasNext) throw new NoSuchElementException("Partial Generate exhausted")
    val row = pending.next()
    if (keep.isEmpty) row else joined.withRight(row)
  }
}

/** Consume the reusable row view immediately. Do not fetch another input batch after the
 * output limit is reached. This also avoids evaluating the next UDTF when a LIMIT stops here.
 */
private[execution] final class OmniGenerateIterator(
    rows: OmniGenerateRows,
    types: Array[DataType],
    maxRows: Int,
    maxBytes: Long,
    metrics: Map[String, SQLMetric])
  extends Iterator[ColumnarBatch] {

  override def hasNext: Boolean = {
    val more = rows.hasNext
    if (!more) flushEvalTime()
    more
  }

  private def flushEvalTime(): Unit = {
    metrics("evalTime") += rows.evalNanos
    rows.evalNanos = 0L
  }

  override def next(): ColumnarBatch = {
    if (!hasNext) throw new NoSuchElementException("Partial Generate exhausted")
    // Time the entire batch, not every emitted pair. Exclude upstream work and Hive evaluation.
    val previousEval = rows.evalNanos
    rows.fetchNanos = 0L
    val start = System.nanoTime()
    val writer = new OmniGenerateOutputBuilder(types, maxRows)
    try {
      do {
        writer.append(rows.next())
      } while (writer.rows < maxRows && writer.bytes < maxBytes && rows.hasNext)
      val elapsed = System.nanoTime() - start
      metrics("writeTime") += elapsed - rows.fetchNanos - (rows.evalNanos - previousEval)
      metrics("numOutputRows") += writer.rows
      metrics("numOutputBatches") += 1
      flushEvalTime()
      writer.finish()
    } finally {
      writer.close()
    }
  }
}

/** Flat output columns are independent of the input. Ownership transfers only on finish. */
private final class OmniGenerateOutputBuilder(types: Array[DataType], capacity: Int) {
  private val columns = new Array[OmniColumnVector](types.length)
  private var handedOff = false
  var rows = 0
  var bytes = 0L

  def append(row: InternalRow): Unit = {
    var i = 0
    while (i < types.length) {
      if (rows == 0) columns(i) = new OmniColumnVector(capacity, types(i), true)
      val c = columns(i)
      if (row.isNullAt(i)) {
        c.putNull(rows)
      } else {
        types(i) match {
          case IntegerType | DateType => c.putInt(rows, row.getInt(i))
          case LongType | TimestampType => c.putLong(rows, row.getLong(i))
          case BooleanType => c.putBoolean(rows, row.getBoolean(i))
          case ByteType => c.putByte(rows, row.getByte(i))
          case ShortType => c.putShort(rows, row.getShort(i))
          case DoubleType => c.putDouble(rows, row.getDouble(i))
          case FloatType => c.putFloat(rows, row.getFloat(i))
          case StringType | BinaryType =>
            val value = if (types(i) == StringType) row.getUTF8String(i).getBytes else row.getBinary(i)
            c.getVec.asInstanceOf[VarcharVec].set(rows, value)
            bytes += value.length
          case d: DecimalType => c.putDecimal(rows, row.getDecimal(i, d.precision, d.scale), d.precision)
          case other => throw new IllegalArgumentException(s"Unsupported generator result: $other")
        }
      }
      i += 1
    }
    rows += 1
    // Estimated fixed payload plus variable data. An oversized single row is emitted alone.
    bytes += 8L * types.length
  }

  def finish(): ColumnarBatch = {
    if (rows < capacity) columns.foreach(_.getVec.setSize(rows))
    val result = new ColumnarBatch(columns.asInstanceOf[Array[ColumnVector]], rows)
    handedOff = true
    result
  }

  def close(): Unit = if (!handedOff) columns.foreach(c => if (c != null) c.close())
}
