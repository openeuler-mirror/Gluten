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

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.vectorized.{OmniColumnVector, OmniPassthroughCopy}
import org.apache.spark.SparkConf
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.columnar.{CachedBatch, CachedBatchSerializer}
import org.apache.spark.sql.execution.columnar.DefaultCachedBatchSerializer
import org.apache.spark.sql.execution.vectorized.{OnHeapColumnVector, WritableColumnVector}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.apache.spark.storage.StorageLevel

import java.io.{ObjectInputStream, ObjectOutputStream}
import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

/**
 * A [[CachedBatchSerializer]] that keeps cached blocks in on-heap column vectors and reports
 * columnar output for every supported schema.
 *
 * Spark's default serializer only supports columnar output for non nullable-agnostic primitive
 * types. A table with a STRING, DATE, TIMESTAMP, DECIMAL or nested column is therefore read back
 * through the row path (column accessor -> UnsafeRow), and Gluten has to convert those rows to
 * Omni vectors again. With this serializer such tables are handed to Gluten as column vectors
 * through `SparkCacheColumnarInput`, which copies them into Omni vectors directly.
 *
 * The cached blocks hold plain JVM vectors, not Omni vectors: Spark drops an evicted or
 * uncached block without any callback, and a native Vec that is never closed would leak.
 *  - Blocks written to disk are stored as UnsafeRows and rebuilt on first use.
 *  - Column min/max stats are not collected, so partition pruning on cached data is disabled.
 *  - This file targets the Spark 3.2.0 serializer API and lives in Spark's package to reuse
 *    `RowToColumnConverter`.
 */
class OmniColumnarCachedBatchSerializer extends CachedBatchSerializer with Logging {
  import OmniColumnarCachedBatchSerializer._

  private val default = new DefaultCachedBatchSerializer

  // Spark creates one serializer per JVM, so the flag is resolved on the driver when the first
  // table of the JVM is cached, and travels with the serializer to executors.
  private lazy val enabled: Boolean = OmniColumnarCachedBatchSerializer.enabled()

  override def supportsColumnarOutput(schema: StructType): Boolean =
    enabled && supported(schema)

  override def supportsColumnarInput(schema: Seq[Attribute]): Boolean = {
    enabled && supported(toStructType(schema))
  }

  override def vectorTypes(
      attributes: Seq[Attribute],
      conf: SQLConf): Option[Seq[String]] = None

  override def convertInternalRowToCachedBatch(
      input: RDD[InternalRow],
      schema: Seq[Attribute],
      storageLevel: StorageLevel,
      conf: SQLConf): RDD[CachedBatch] = {
    val structType = toStructType(schema)
    if (!enabled || !supported(structType)) {
      default.convertInternalRowToCachedBatch(input, schema, storageLevel, conf)
    } else {
      // Cached batches are handed to Gluten as they are, so keep them within one Omni batch.
      val batchSize = glutenBatchSize(conf)
      input.mapPartitions { rows => OmniColumnarCachedBatch.fromRows(rows, structType, batchSize) }
    }
  }

  override def convertColumnarBatchToCachedBatch(
      input: RDD[ColumnarBatch],
      schema: Seq[Attribute],
      storageLevel: StorageLevel,
      conf: SQLConf): RDD[CachedBatch] = {
    val structType = toStructType(schema)
    if (!enabled || !supported(structType)) {
      default.convertColumnarBatchToCachedBatch(input, schema, storageLevel, conf)
    } else {
      val batchSize = glutenBatchSize(conf)
      val directWrite = conf.getConf(GlutenConfig.OMNI_COLUMNAR_CACHE_DIRECT_WRITE_ENABLED) &&
        structType.fields.forall(field => OmniPassthroughCopy.supportsScalar(field.dataType))
      if (directWrite) {
        input.mapPartitions { batches =>
          batches.flatMap { batch =>
            try {
              // Copy all ranges before advancing the input iterator, which may reuse its vectors.
              (0 until batch.numRows() by batchSize).map { start =>
                val count = math.min(batch.numRows() - start, batchSize)
                OmniColumnarCachedBatch.copyFromBatch(batch, structType, start, count)
              }
            } finally {
              releaseInputBatch(batch)
            }
          }
        }
      } else {
        input.mapPartitions { batches =>
          batches.flatMap { batch =>
            val rows = ArrayBuffer[InternalRow]()
            try {
              val iterator = batch.rowIterator()
              while (iterator.hasNext) {
                rows += iterator.next().copy()
              }
            } finally {
              releaseInputBatch(batch)
            }
            OmniColumnarCachedBatch.fromRows(rows.iterator, structType, batchSize)
          }
        }
      }
    }
  }

  override def convertCachedBatchToColumnarBatch(
      input: RDD[CachedBatch],
      cacheAttributes: Seq[Attribute],
      selectedAttributes: Seq[Attribute],
      conf: SQLConf): RDD[ColumnarBatch] = {
    if (!enabled || !supported(toStructType(cacheAttributes))) {
      return default.convertCachedBatchToColumnarBatch(
        input,
        cacheAttributes,
        selectedAttributes,
        conf)
    }
    val columnIndices = selectedColumns(cacheAttributes, selectedAttributes)
    input.mapPartitions {
      _.map {
        case batch: OmniColumnarCachedBatch => batch.toColumnarBatch(columnIndices)
        case other =>
          throw new IllegalStateException(
            s"Unexpected cached batch ${other.getClass.getName} in the Omni columnar cache")
      }
    }
  }

  override def convertCachedBatchToInternalRow(
      input: RDD[CachedBatch],
      cacheAttributes: Seq[Attribute],
      selectedAttributes: Seq[Attribute],
      conf: SQLConf): RDD[InternalRow] = {
    if (!enabled || !supported(toStructType(cacheAttributes))) {
      return default.convertCachedBatchToInternalRow(
        input,
        cacheAttributes,
        selectedAttributes,
        conf)
    }
    val columnIndices = selectedColumns(cacheAttributes, selectedAttributes)
    input.mapPartitions {
      _.flatMap {
        case batch: OmniColumnarCachedBatch => batch.toRows(columnIndices)
        case other =>
          throw new IllegalStateException(
            s"Unexpected cached batch ${other.getClass.getName} in the Omni columnar cache")
      }
    }
  }

  override def buildFilter(
      predicates: Seq[Expression],
      cachedAttributes: Seq[Attribute]): (Int, Iterator[CachedBatch]) => Iterator[CachedBatch] =
    (_, batches) => batches
}

object OmniColumnarCachedBatchSerializer {
  val SPARK_CACHE_SERIALIZER_CONF = "spark.sql.cache.serializer"

  private def releaseInputBatch(batch: ColumnarBatch): Unit = {
    // Spark readers may reuse their vectors for the next batch and close them at task completion.
    // Omni vectors handed downstream require the consumer to release them after copying.
    var ordinal = 0
    while (ordinal < batch.numCols()) {
      batch.column(ordinal) match {
        case vector: OmniColumnVector => vector.close()
        case _ =>
      }
      ordinal += 1
    }
  }

  /**
   * Registers this serializer in the driver SparkConf. `spark.sql.cache.serializer` is a static
   * SQL conf and Spark instantiates the serializer once per JVM, so it has to be set before the
   * first table is cached. An explicitly configured serializer is left untouched.
   */
  def register(conf: SparkConf): Unit = {
    val enabled = conf.getBoolean(GlutenConfig.OMNI_COLUMNAR_CACHE_ENABLED.key, defaultValue = true)
    val configured = conf.getOption(SPARK_CACHE_SERIALIZER_CONF).exists(_.trim.nonEmpty)
    if (enabled && !configured) {
      conf.set(SPARK_CACHE_SERIALIZER_CONF, classOf[OmniColumnarCachedBatchSerializer].getName)
    }
  }

  /** Whether the Omni columnar cache is on for the session that is about to cache a table. */
  private def enabled(): Boolean =
    try {
      GlutenConfig.get.enableOmniColumnarCache
    } catch {
      case _: Exception => false
    }

  private def glutenBatchSize(conf: SQLConf): Int =
    try {
      math.min(conf.columnBatchSize, GlutenConfig.get.maxBatchSize)
    } catch {
      case _: Exception => conf.columnBatchSize
    }

  private def toStructType(schema: Seq[Attribute]): StructType =
    StructType(schema.map(a => StructField(a.name, a.dataType, a.nullable, a.metadata)))

  /**
   * Types that both `RowToColumnConverter` and `OmniAdaptorUtil.transColumnVector` can handle.
   * Binary, interval, null and user defined types fall back to Spark's default serializer.
   */
  def supported(schema: StructType): Boolean = schema.fields.forall(f => supported(f.dataType))

  private def supported(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | DateType | LongType | TimestampType |
        FloatType | DoubleType | StringType | _: DecimalType =>
      true
    case StructType(fields) => fields.forall(f => supported(f.dataType))
    case ArrayType(elementType, _) => supported(elementType)
    case MapType(keyType, valueType, _) => supported(keyType) && supported(valueType)
    case _ => false
  }

  private def selectedColumns(
      cacheAttributes: Seq[Attribute],
      selectedAttributes: Seq[Attribute]): Array[Int] = {
    val indices = selectedAttributes.map(a => cacheAttributes.map(_.exprId).indexOf(a.exprId))
    require(indices.forall(_ >= 0), "Selected column is not part of the cached output")
    indices.toArray
  }
}

@com.esotericsoftware.kryo.DefaultSerializer(classOf[com.esotericsoftware.kryo.serializers.JavaSerializer])
class OmniColumnarCachedBatch(
    override val numRows: Int,
    override val sizeInBytes: Long,
    private val schema: StructType,
    @transient private var columns: Array[WritableColumnVector])
  extends CachedBatch with Serializable {

  /** Rows read back from disk, converted to column vectors on first use. */
  @transient private var pendingRows: Array[UnsafeRow] = _

  def this(schema: StructType, columns: Array[WritableColumnVector], numRows: Int) =
    this(numRows, OmniColumnarCachedBatch.estimateSize(schema, numRows), schema, columns)

  private def vectors: Array[WritableColumnVector] = synchronized {
    if (columns == null) {
      columns = OmniColumnarCachedBatch.toColumns(pendingRows.iterator, schema, numRows)
      pendingRows = null
    }
    columns
  }

  /**
   * Exposes a borrowed view. The cached block owns the vectors.
   */
  def toColumnarBatch(columnIndices: Array[Int]): ColumnarBatch = {
    val cached = vectors
    val identity = columnIndices.length == cached.length && columnIndices.indices.forall(i =>
        columnIndices(i) == i)
    val selected: Array[ColumnVector] =
      if (identity) {
        cached.map(c => c: ColumnVector)
      } else {
        columnIndices.map(i => cached(i): ColumnVector)
      }
    new ColumnarBatch(selected, numRows) {
      override def close(): Unit = ()
    }
  }

  def toRows(columnIndices: Array[Int]): Iterator[InternalRow] =
    toColumnarBatch(columnIndices).rowIterator().asScala.map(_.copy())

  // Cached batches are Java serialized one by one when a block is evicted to disk.
  private def writeObject(out: ObjectOutputStream): Unit = {
    out.defaultWriteObject()
    val projection = UnsafeProjection.create(schema)
    toColumnarBatch((0 until schema.length).toArray).rowIterator().asScala.foreach { row =>
      val unsafe = projection.apply(row).asInstanceOf[UnsafeRow]
      val bytes = unsafe.getBytes
      out.writeInt(bytes.length)
      out.write(bytes)
    }
  }

  private def readObject(in: ObjectInputStream): Unit = {
    in.defaultReadObject()
    pendingRows = new Array[UnsafeRow](numRows)
    var i = 0
    while (i < numRows) {
      val sizeInBytes = in.readInt()
      val bytes = new Array[Byte](sizeInBytes)
      in.readFully(bytes)
      val row = new UnsafeRow(schema.length)
      row.pointTo(bytes, sizeInBytes)
      pendingRows(i) = row
      i += 1
    }
  }
}

private object OmniColumnarCachedBatch {
  def copyFromBatch(
      batch: ColumnarBatch,
      schema: StructType,
      start: Int,
      count: Int): CachedBatch = {
    val columns: Array[WritableColumnVector] =
      OnHeapColumnVector.allocateColumns(count, schema).map(c => c: WritableColumnVector)
    columns.indices.foreach { ordinal =>
      OmniPassthroughCopy.copyScalar(batch.column(ordinal), columns(ordinal), start, count)
    }
    new OmniColumnarCachedBatch(schema, columns, count)
  }

  def fromRows(
      rows: Iterator[InternalRow],
      schema: StructType,
      batchSize: Int): Iterator[CachedBatch] = {
    new Iterator[CachedBatch] {
      private var nextBatch: OmniColumnarCachedBatch = _

      private def prepare(): Unit =
        nextBatch match {
          case null if rows.hasNext =>
            val buffered = ArrayBuffer[InternalRow]()
            while (buffered.size < batchSize && rows.hasNext) {
              buffered += rows.next().copy()
            }
            nextBatch = new OmniColumnarCachedBatch(
              schema,
              toColumns(buffered.iterator, schema, buffered.size),
              buffered.size)
          case _ =>
        }

      override def hasNext: Boolean = {
        prepare()
        nextBatch != null
      }

      override def next(): CachedBatch = {
        prepare()
        if (nextBatch == null) {
          throw new NoSuchElementException("next on empty iterator")
        }
        val batch = nextBatch
        nextBatch = null
        batch
      }
    }
  }

  def toColumns(
      rows: Iterator[InternalRow],
      schema: StructType,
      numRows: Int): Array[WritableColumnVector] = {
    val columns: Array[WritableColumnVector] =
      OnHeapColumnVector.allocateColumns(numRows, schema).map(c => c: WritableColumnVector)
    columns.foreach(_.reset())
    val converter = new RowToColumnConverter(schema)
    rows.foreach(converter.convert(_, columns))
    columns
  }

  private def estimateSize(schema: StructType, numRows: Int): Long =
    numRows.toLong * schema.fields.map(_.dataType.defaultSize).sum
}
