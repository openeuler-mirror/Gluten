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

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.InternalRowToColumnarBatch
import org.apache.gluten.expression.ConverterUtils
import org.apache.gluten.utils.OmniAdaptorUtil.transColBatchToOmniVecs
import org.apache.gluten.vectorized.{NativeColumnCache, VectorTransferUtils}

import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.{InternalRow, SQLConfHelper}
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, AttributeReference, EqualTo, Expression, GreaterThan, GreaterThanOrEqual, IsNotNull, IsNull, LessThan, LessThanOrEqual, Literal, Or}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.sql.columnar.{CachedBatch, SimpleMetricsCachedBatch, SimpleMetricsCachedBatchSerializer}
import org.apache.spark.sql.execution.columnar.DefaultCachedBatchSerializer
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{StructField, StructType}
import org.apache.spark.sql.vectorized.{ColumnVector, ColumnarBatch}
import org.apache.spark.storage.StorageLevel

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}

import scala.collection.mutable

/**
 * One cached Omni batch. Columns are stored separately and statistics come from the native serializer.
 * [[sizeInBytes]] is stored directly so a null `stats` row is not read.
 */
case class OmniCachedBatch(
    override val numRows: Int,
    override val sizeInBytes: Long,
    bytes: Array[Byte],
    override val stats: InternalRow)
  extends SimpleMetricsCachedBatch

/**
 * Reads and writes Spark table cache as Omni columnar batches.
 * `InMemoryTableScanExec` stays a Spark leaf. [[OmniBackend]] marks its output as `OmniBatch`.
 */
class OmniColumnarCachedBatchSerializer
  extends SimpleMetricsCachedBatchSerializer
  with SQLConfHelper
  with Logging {

  private lazy val rowBased = new DefaultCachedBatchSerializer

  private def toStructType(schema: Seq[Attribute]): StructType = {
    StructType(schema.map(a => StructField(a.name, a.dataType, a.nullable, a.metadata)))
  }

  private def validateSchema(schema: StructType): Boolean = {
    val reason = BackendsApiManager.getValidatorApiInstance.doSchemaValidate(schema)
    if (reason.isDefined) {
      logInfo(s"Omni columnar cache does not support schema $schema, due to ${reason.get}")
      false
    } else {
      true
    }
  }

  override def supportsColumnarInput(schema: Seq[Attribute]): Boolean = {
    conf.getConf(GlutenConfig.GLUTEN_ENABLED) && validateSchema(toStructType(schema))
  }

  override def supportsColumnarOutput(schema: StructType): Boolean = {
    conf.getConf(GlutenConfig.GLUTEN_ENABLED) && validateSchema(schema)
  }

  override def convertColumnarBatchToCachedBatch(
      input: RDD[ColumnarBatch],
      schema: Seq[Attribute],
      storageLevel: StorageLevel,
      conf: SQLConf): RDD[CachedBatch] = {
    input.mapPartitions { it =>
      it.map { batch =>
        val vectors = transColBatchToOmniVecs(batch)
        try {
          val (bytes, stats) = serializeColumns(vectors, schema, batch.numRows())
          OmniCachedBatch(batch.numRows(), bytes.length, bytes, stats)
        } finally {
          vectors.foreach { vector =>
            if (vector != null) vector.close()
          }
        }
      }
    }
  }

  override def convertInternalRowToCachedBatch(
      input: RDD[InternalRow],
      schema: Seq[Attribute],
      storageLevel: StorageLevel,
      conf: SQLConf): RDD[CachedBatch] = {
    val localSchema = toStructType(schema)
    if (!validateSchema(localSchema)) {
      return rowBased.convertInternalRowToCachedBatch(input, schema, storageLevel, conf)
    }
    val numRows = conf.columnBatchSize
    val batches = input.mapPartitions { it =>
      InternalRowToColumnarBatch.convert(
        enableOffHeapColumnVector = false,
        new SQLMetric("sum"),
        new SQLMetric("sum"),
        new SQLMetric("timing"),
        numRows,
        localSchema,
        it)
    }
    convertColumnarBatchToCachedBatch(batches, schema, storageLevel, conf)
  }

  override def convertCachedBatchToColumnarBatch(
      input: RDD[CachedBatch],
      cacheAttributes: Seq[Attribute],
      selectedAttributes: Seq[Attribute],
      conf: SQLConf): RDD[ColumnarBatch] = {
    if (!validateSchema(toStructType(cacheAttributes))) {
      return rowBased.convertCachedBatchToColumnarBatch(
        input,
        cacheAttributes,
        selectedAttributes,
        conf)
    }
    val indices = selectedAttributes.map(a => cacheAttributes.map(_.exprId).indexOf(a.exprId)).toArray
    require(indices.forall(_ >= 0), "selectedAttributes is not a subset of the cached attributes")
    val selectedTypes = ConverterUtils.collectAttributeTypeNodes(selectedAttributes)
    input.mapPartitions { it =>
      it.map { cached =>
        val (rowCount, columns) = readColumns(cached.asInstanceOf[OmniCachedBatch].bytes)
        if (indices.isEmpty) {
          new ColumnarBatch(Array.empty[ColumnVector], rowCount)
        } else {
          val loaded = mutable.Map[Int, nova.hetu.omniruntime.vector.Vec]()
          val keep = indices.map { index =>
            loaded.getOrElseUpdate(index, NativeColumnCache.wrap(columns(index)))
          }
          val seen = mutable.Set[Int]()
          val projected = indices.indices.map { position =>
            val index = indices(position)
            val source = keep(position)
            if (seen.add(index)) source else source.slice(0, rowCount)
          }.toArray
          VectorTransferUtils.vectorsToNativeColumnarBatch(projected, selectedTypes, rowCount)
        }
      }
    }
  }

  override def convertCachedBatchToInternalRow(
      input: RDD[CachedBatch],
      cacheAttributes: Seq[Attribute],
      selectedAttributes: Seq[Attribute],
      conf: SQLConf): RDD[InternalRow] = {
    if (!validateSchema(toStructType(cacheAttributes))) {
      return rowBased.convertCachedBatchToInternalRow(
        input,
        cacheAttributes,
        selectedAttributes,
        conf)
    }
    convertCachedBatchToColumnarBatch(input, cacheAttributes, selectedAttributes, conf)
      .mapPartitions { it =>
        ColumnarBatchToInternalRow.convert(
          selectedAttributes,
          it,
          new SQLMetric("sum"),
          new SQLMetric("sum"),
          new SQLMetric("timing"))
      }
  }

  override def buildFilter(
      predicates: Seq[Expression],
      cachedAttributes: Seq[Attribute]): (Int, Iterator[CachedBatch]) => Iterator[CachedBatch] = {
    (_, it) => it.filter { cached =>
      cached match {
        case batch: OmniCachedBatch if batch.stats != null =>
          batchKept(predicates, cachedAttributes, batch.stats)
        case _ => true
      }
    }
  }

  private val ColumnarFlag: Byte = 2

  private def serializeColumns(
      vectors: Array[nova.hetu.omniruntime.vector.Vec],
      schema: Seq[Attribute],
      rowCount: Int): (Array[Byte], InternalRow) = {
    val body = new ByteArrayOutputStream()
    writeInt(body, rowCount)
    writeInt(body, vectors.length)
    val columnStats = vectors.map { vector =>
      val stats = new Array[Long](5)
      val packed = NativeColumnCache.serialize(vector.getNativeVector, stats)
      if (packed == null) {
        throw new IllegalStateException("native cache serializer does not support this vector")
      }
      writeInt(body, packed.length)
      body.write(packed)
      stats
    }
    val framed = body.toByteArray
    val out = new Array[Byte](1 + framed.length)
    out(0) = ColumnarFlag
    System.arraycopy(framed, 0, out, 1, framed.length)
    (out, nativeStatsRow(schema, columnStats))
  }

  private def nativeStatsRow(schema: Seq[Attribute], columnStats: Array[Array[Long]]): InternalRow = {
    val values = new Array[Any](schema.length * 5)
    schema.indices.foreach { i =>
      val stats = columnStats(i)
      val base = i * 5
      val (lower, upper) = if (stats(0) == 1) decodeBound(schema(i).dataType, stats(3), stats(4)) else (null, null)
      values(base) = lower
      values(base + 1) = upper
      values(base + 2) = stats(1).toInt
      values(base + 3) = stats(2).toInt
      values(base + 4) = 8L * stats(2)
    }
    new org.apache.spark.sql.catalyst.expressions.GenericInternalRow(values)
  }

  private def decodeBound(dataType: DataType, minBits: Long, maxBits: Long): (Any, Any) = {
    def one(bits: Long): Any = dataType match {
      case BooleanType => bits != 0
      case ByteType => bits.toByte
      case ShortType => bits.toShort
      case IntegerType | DateType => bits.toInt
      case LongType | TimestampType => bits
      case FloatType => java.lang.Float.intBitsToFloat(bits.toInt)
      case DoubleType => java.lang.Double.longBitsToDouble(bits)
      case decimal: DecimalType => org.apache.spark.sql.types.Decimal(bits, decimal.precision, decimal.scale)
      case _ => null
    }
    (one(minBits), one(maxBits))
  }

  private def readColumns(bytes: Array[Byte]): (Int, Array[Array[Byte]]) = {
    require(bytes.nonEmpty && bytes(0) == ColumnarFlag, "unsupported Omni cache batch layout")
    val input = new ByteArrayInputStream(bytes, 1, bytes.length - 1)
    val rowCount = readInt(input)
    val columnCount = readInt(input)
    val columns = new Array[Array[Byte]](columnCount)
    var i = 0
    while (i < columnCount) {
      val length = readInt(input)
      val column = new Array[Byte](length)
      var offset = 0
      while (offset < length) {
        val n = input.read(column, offset, length - offset)
        require(n >= 0, "truncated Omni cache column")
        offset += n
      }
      columns(i) = column
      i += 1
    }
    (rowCount, columns)
  }

  private def writeInt(output: ByteArrayOutputStream, value: Int): Unit = {
    output.write((value >>> 24) & 0xff)
    output.write((value >>> 16) & 0xff)
    output.write((value >>> 8) & 0xff)
    output.write(value & 0xff)
  }

  private def readInt(input: ByteArrayInputStream): Int = {
    val b0 = input.read()
    val b1 = input.read()
    val b2 = input.read()
    val b3 = input.read()
    require(b0 >= 0 && b1 >= 0 && b2 >= 0 && b3 >= 0, "truncated Omni cache header")
    (b0 << 24) | (b1 << 16) | (b2 << 8) | b3
  }

  private def compareBound(left: Any, right: Any): Int = (left, right) match {
    case (l: Boolean, r: Boolean) => java.lang.Boolean.compare(l, r)
    case (l: Byte, r: Byte) => java.lang.Byte.compare(l, r)
    case (l: Short, r: Short) => java.lang.Short.compare(l, r)
    case (l: Int, r: Int) => java.lang.Integer.compare(l, r)
    case (l: Long, r: Long) => java.lang.Long.compare(l, r)
    case (l: Float, r: Float) => java.lang.Float.compare(l, r)
    case (l: Double, r: Double) => java.lang.Double.compare(l, r)
    case (l: Decimal, r: Decimal) => l.compare(r)
    case (l: UTF8String, r: UTF8String) => l.compareTo(r)
    case _ => 0
  }

  private def batchKept(
      predicates: Seq[Expression],
      cachedAttributes: Seq[Attribute],
      stats: InternalRow): Boolean = {
    def indexOf(attribute: Attribute): Int =
      cachedAttributes.indexWhere(_.exprId == attribute.exprId)

    def bounds(attribute: Attribute): (Any, Any, Int, Int) = {
      val index = indexOf(attribute)
      if (index < 0) return (null, null, -1, -1)
      val base = index * 5
      (stats.get(base, cachedAttributes(index).dataType),
        stats.get(base + 1, cachedAttributes(index).dataType),
        stats.getInt(base + 2),
        stats.getInt(base + 3))
    }

    def covers(attribute: Attribute, literal: Any): Int = {
      val (lower, upper, _, _) = bounds(attribute)
      if (lower == null || upper == null) -1
      else if (compareBound(lower, literal) <= 0 && compareBound(literal, upper) <= 0) 1
      else 0
    }

    def eval(expression: Expression): Int = expression match {
      case And(left, right) =>
        val l = eval(left)
        val r = eval(right)
        if (l == 0 || r == 0) 0 else if (l < 0 || r < 0) -1 else 1
      case Or(left, right) =>
        val l = eval(left)
        val r = eval(right)
        if (l == 1 || r == 1) 1 else if (l < 0 || r < 0) -1 else 0
      case EqualTo(attribute: AttributeReference, Literal(value, _)) => covers(attribute, value)
      case EqualTo(Literal(value, _), attribute: AttributeReference) => covers(attribute, value)
      case LessThan(attribute: AttributeReference, Literal(value, _)) =>
        val (lower, _, _, _) = bounds(attribute)
        if (lower == null) -1 else if (compareBound(lower, value) < 0) 1 else 0
      case GreaterThan(attribute: AttributeReference, Literal(value, _)) =>
        val (_, upper, _, _) = bounds(attribute)
        if (upper == null) -1 else if (compareBound(value, upper) < 0) 1 else 0
      case LessThanOrEqual(attribute: AttributeReference, Literal(value, _)) =>
        val (lower, _, _, _) = bounds(attribute)
        if (lower == null) -1 else if (compareBound(lower, value) <= 0) 1 else 0
      case GreaterThanOrEqual(attribute: AttributeReference, Literal(value, _)) =>
        val (_, upper, _, _) = bounds(attribute)
        if (upper == null) -1 else if (compareBound(value, upper) <= 0) 1 else 0
      case IsNull(attribute: Attribute) =>
        val (_, _, nulls, _) = bounds(attribute)
        if (nulls < 0) -1 else if (nulls > 0) 1 else 0
      case IsNotNull(attribute: Attribute) =>
        val (_, _, nulls, count) = bounds(attribute)
        if (nulls < 0) -1 else if (count - nulls > 0) 1 else 0
      case _ => -1
    }

    predicates.forall(predicate => eval(predicate) != 0)
  }
}
