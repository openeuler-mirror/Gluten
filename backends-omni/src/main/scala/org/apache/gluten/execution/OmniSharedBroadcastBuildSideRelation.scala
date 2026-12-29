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

import java.util.UUID

import com.fasterxml.jackson.databind.ObjectMapper
import nova.hetu.omniruntime.memory.RemoteMemoryManager.SharedMemoryUnavailableException
import nova.hetu.omniruntime.utils.{OmniRuntimeException, VectorBatchSerDeUtil}
import nova.hetu.omniruntime.vector.VecBatch
import nova.hetu.omniruntime.vector.serialize.VecBatchSerializerFactory
import org.apache.gluten.runtime.OmniUbConfig
import org.apache.gluten.vectorized.OmniSharedColumnarBatch
import org.apache.spark.{SparkContext, SparkEnv, TaskContext}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, UnsafeProjection}
import org.apache.spark.sql.catalyst.plans.physical.BroadcastMode
import org.apache.spark.sql.execution.OmniSharedBroadcastManager
import org.apache.spark.sql.execution.OmniSharedBroadcastManager.PublicationUnavailable
import org.apache.spark.sql.execution.joins.{BuildSideRelation, HashedRelationBroadcastMode}
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.ColumnarBatch

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

/** Portable shared-object metadata. No producer virtual address or Build payload is broadcast. */
case class OmniSharedBroadcastDescriptor(
    id: String,
    name: String,
    mappedBytes: Long,
    domainId: String,
    rows: Long,
    typeIds: Seq[Int],
    encodings: Seq[Int],
    formatVersion: Int)
  extends Serializable

/** Common lifecycle and task-reader wiring shared by single-domain and multi-domain relations. */
private[execution] trait OmniSharedBroadcastRelation
  extends BuildSideRelation with BroadcastResourceLifecycle {
  override def asReadOnlyCopy(): this.type = this
  // AQE calls cleanupResources after materializing a broadcast stage, before its consumers run.
  // The exchange also retains its broadcast across repeated actions/reused exchanges. Retire only
  // when the actual Spark Broadcast is cleaned, or when publication fails/application stops.
  override def reset(): Unit = ()
  override def deserialized: Iterator[ColumnarBatch] = forTask("")

  protected def openTaskReader(cachePrefix: String): Iterator[ColumnarBatch] with AutoCloseable

  /** Acquire before cache admission. A READY hit still consumes the shared input batch. */
  private[execution] def forTask(cachePrefix: String): Iterator[ColumnarBatch] = {
    val context = TaskContext.get()
    require(context != null && !context.isCompleted(), "Shared BHJ requires a live task")
    if (context.isInterrupted()) throw new InterruptedException("Shared BHJ task cancelled")
    val reader = openTaskReader(cachePrefix)
    try {
      if (context.isInterrupted()) throw new InterruptedException("Shared BHJ task cancelled")
      context.addTaskCompletionListener[Unit](_ => reader.close())
      reader
    } catch {
      case failure: Throwable =>
        try reader.close() catch { case cleanup: Throwable => failure.addSuppressed(cleanup) }
        throw failure
    }
  }
}

case class OmniSharedBroadcastBuildSideRelation(
    mode: BroadcastMode,
    output: Seq[Attribute],
    descriptor: OmniSharedBroadcastDescriptor)
  extends OmniSharedBroadcastRelation {

  private def acquire(prefix: String): AutoCloseable = {
    require(OmniUbConfig.current.sharedBhj,
      "A shared broadcast requires spark.omni.ub.sharedBhj.enabled in the consuming query")
    require(descriptor.name.nonEmpty && descriptor.mappedBytes > 0, "Invalid shared BHJ object")
    OmniSharedBroadcastBuildSideRelation.validateLayout(
      descriptor.formatVersion, descriptor.rows, output.size,
      descriptor.typeIds.size, descriptor.encodings.size)
    OmniSharedBroadcastManager.requireLocalDomain(descriptor.domainId)
    OmniSharedBroadcastManager.acquire(descriptor.id, descriptor.name, prefix)
  }

  private def openBatch(): OmniSharedColumnarBatch = {
    // A flat list of SDK hosts cannot prove reachability of this object. On a new
    // node the first map imports it, so a separate lookup can fail even for a valid name.
    OmniSharedBroadcastBuildSideRelation.mapSharedBatch(
      descriptor.id, descriptor.name, descriptor.rows, output, descriptor.typeIds,
      descriptor.encodings.map(Int.box).asJava, descriptor.mappedBytes,
      OmniSharedBroadcastManager.mapped, OmniSharedBroadcastManager.closeOrRetry,
      wrapDeserializeError = Some(e => {
        val executor = Option(SparkEnv.get).map(_.executorId).getOrElse("unknown")
        new IllegalStateException(
          s"Cannot map published Shared BHJ id=${descriptor.id} name=${descriptor.name} " +
            s"executor=$executor. Verify driver and reader share a UB domain", e)
      }))
  }

  override protected def openTaskReader(
      cachePrefix: String): Iterator[ColumnarBatch] with AutoCloseable =
    new OmniSharedBroadcastBuildSideRelation.TaskReader(acquire(cachePrefix), () => openBatch())

  override def onBroadcastCreated(broadcastId: Long): Unit =
    OmniSharedBroadcastManager.registerBroadcast(descriptor.id, broadcastId)

  override def onBroadcastCreationFailed(): Unit =
    OmniSharedBroadcastManager.retire(descriptor.id)

  /** Driver-side DPP/subquery access uses the same pinned mapping, with no native handoff. */
  override def transform(key: Expression): Array[InternalRow] = {
    val reader = openTaskReader("")
    try OmniSharedBroadcastBuildSideRelation.transformBatch(mode, key, reader.next())
    finally reader.close()
  }
}

object OmniSharedBroadcastBuildSideRelation extends Logging {
  private[execution] def validateLayout(
      formatVersion: Int,
      rows: Long,
      outputSize: Int,
      typeCount: Int,
      encodingCount: Int = -1): Unit = {
    require(formatVersion == 2, "Unsupported shared BHJ layout version")
    require(rows > 0 && rows <= Int.MaxValue - 64L, "Invalid shared BHJ row count")
    require(outputSize > 0 && outputSize == typeCount &&
      (encodingCount < 0 || outputSize == encodingCount), "Shared BHJ schema width mismatch")
  }

  private[execution] def mapSharedBatch(
      id: String,
      name: String,
      rows: Long,
      output: Seq[Attribute],
      typeIds: Seq[Int],
      encodings: java.util.List[java.lang.Integer],
      mappedBytes: Long,
      onMapped: (String, String, Long) => Unit,
      onCloseRetry: AutoCloseable => Unit,
      wrapDeserializeError: Option[OmniRuntimeException => Throwable] = None)
    : OmniSharedColumnarBatch = {
    val mapped = try VectorBatchSerDeUtil.deserialize(
      name, rows, output.size, typeIds.map(Int.box).asJava, encodings, mappedBytes)
    catch {
      case e: OmniRuntimeException if wrapDeserializeError.isDefined =>
        throw wrapDeserializeError.get(e)
    }
    try {
      val batch = new OmniSharedColumnarBatch(mapped, output.map(_.dataType).asJava)
      onMapped(id, name, mappedBytes)
      batch
    } catch {
      case failure: Throwable =>
        try onCloseRetry(mapped)
        catch { case cleanup: Throwable => failure.addSuppressed(cleanup) }
        throw failure
    }
  }

  private[execution] def transformBatch(
      mode: BroadcastMode, key: Expression, batch: ColumnarBatch): Array[InternalRow] = {
    val keys = mode match {
      case HashedRelationBroadcastMode(exprs, _) => UnsafeProjection.create(exprs)
      case _ => throw new IllegalStateException("Shared BHJ requires hashed broadcast mode")
    }
    val projection = UnsafeProjection.create(Seq(key))
    batch.rowIterator().asScala.map(keys).map(projection).map(_.copy()).toArray
  }
  /** One task, one possible batch. Completion cannot race past a mapping in progress. */
  private[execution] final class TaskReader(lease: AutoCloseable, open: () => ColumnarBatch)
    extends Iterator[ColumnarBatch] with AutoCloseable {
    private var completed = false
    private var batch: ColumnarBatch = _

    override def hasNext: Boolean = synchronized { !completed && batch == null }

    override def next(): ColumnarBatch = synchronized {
      if (completed || batch != null) {
        throw new NoSuchElementException("Shared BHJ reader closed or consumed")
      }
      try {
        batch = open()
        batch
      } catch {
        case failure: Throwable =>
          try close() catch { case cleanup: Throwable => failure.addSuppressed(cleanup) }
          throw failure
      }
    }

    override def close(): Unit = synchronized {
      if (!completed) {
        completed = true
        try {
          if (batch != null) OmniSharedBroadcastManager.closeOrRetry(batch)
        } finally {
          lease.close()
        }
      }
    }
  }

  private lazy val mapper = new ObjectMapper()
  private val supportedNativeTypes = Set(1, 2, 3, 4, 5, 6, 7, 8, 9, 12, 15, 16, 18, 19, 20)
  private val supportedEncodings = Set(0, 1, 6) // flat, dictionary, constant

  // JNI declares the first nonempty batch's encodings. Later batches may mix any
  // supported encodings, but must all be eligible before we allocate a shared object.
  private[execution] def checkedBuildEncodings[A](batches: Iterator[A])(
      rows: A => Int, encodings: A => Iterator[Int]): (A, Vector[Int]) = {
    val nonEmpty = batches.filter(batch => rows(batch) > 0)
    if (!nonEmpty.hasNext) {
      throw new IllegalStateException("Nonempty shared BHJ has no nonempty input batch")
    }
    val first = nonEmpty.next()
    val declared = encodings(first).toVector
    if (!declared.forall(supportedEncodings.contains) ||
        nonEmpty.exists(batch => !encodings(batch).forall(supportedEncodings.contains))) {
      throw new PublicationUnavailable("Unsupported shared BHJ encoding")
    }
    (first, declared)
  }

  private class CleanupFailure(message: String, cause: Throwable)
    extends IllegalStateException(message, cause)

  private def supportedSchema(output: Seq[Attribute]): Boolean = {
    output.nonEmpty && output.forall { attribute =>
      attribute.dataType match {
        case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType |
            DoubleType | StringType | BinaryType | DateType | TimestampType => true
        case _: DecimalType => true
        case _ => false
      }
    }
  }

  private[execution] def parseDescriptor(
      id: String,
      serialized: Array[String],
      domainId: String,
      rows: Long,
      types: Seq[Int]): OmniSharedBroadcastDescriptor = {
    try {
      require(domainId.nonEmpty, "Missing shared BHJ domain")
      require(serialized.length == 2, "Invalid named shared descriptor")
      val parsed = mapper.readTree(serialized(1))
      require(parsed != null && parsed.path("shareMemoryName").asText() == serialized(0),
        "Shared BHJ descriptor identity differs from native owner")
      val size = parsed.path("vecBatchSize").asLong()
      val version = parsed.path("formatVersion").asInt()
      require(size > 0 && version == 2 && parsed.path("rowCount").asLong() == rows &&
        parsed.path("vecCount").asInt() == types.size, "Invalid shared BHJ producer dimensions")
      // Native production materializes a flat shared layout even for encoded inputs.
      OmniSharedBroadcastDescriptor(
        id, serialized(0), size, domainId, rows, types, Seq.fill(types.size)(0), version)
    } catch {
      case NonFatal(error) =>
        throw new CleanupFailure("Invalid shared BHJ producer descriptor", error)
    }
  }

  // Only the named writer may request fallback, after JNI has completed rollback.
  private[execution] def writeUnpublished(write: => Array[String]): Array[String] = {
    try write
    catch {
      case e: SharedMemoryUnavailableException
          if e.getSuppressed.isEmpty && !Thread.currentThread().isInterrupted =>
        throw new PublicationUnavailable(e.getMessage, e)
    }
  }

  private[execution] def attemptPublication[T](id: String)(publish: => T): Option[T] = {
    try Some(publish)
    catch {
      case failure: Throwable =>
        try OmniSharedBroadcastManager.retire(id)
        catch {
          case cleanup: Throwable =>
            failure.addSuppressed(cleanup)
            throw failure
        }
        failure match {
          case unavailable: PublicationUnavailable
              if !Thread.currentThread().isInterrupted && unavailable.getSuppressed.isEmpty =>
            logWarning(s"[OmniSharedBHJ] using ordinary broadcast before publication id=$id",
              unavailable)
            None
          case _ => throw failure
        }
    }
  }

  def eligible(mode: BroadcastMode, output: Seq[Attribute]): Boolean = mode match {
    case value: HashedRelationBroadcastMode => !value.isNullAware && supportedSchema(output)
    case _ => false
  }

  // The strict publisher and every multi-domain writer must use the same JNI layout,
  // first non-empty encoding declaration and cleanup order.
  private[execution] final class DecodedBuild(batchCount: Int) extends AutoCloseable {
    // Reserve references before allocating native batches so appending cannot strand an owner.
    private val decoded = new ArrayBuffer[VecBatch](batchCount)

    override def close(): Unit = {
      var first: Throwable = null
      def closeQuietly(resource: AutoCloseable): Unit = {
        try resource.close()
        catch {
          case failure: Throwable =>
            if (first == null) first = failure else first.addSuppressed(failure)
        }
      }
      while (decoded.nonEmpty) {
        val batch = decoded.remove(decoded.size - 1)
        batch.getVectors.foreach(v => if (!v.isClosed) closeQuietly(v))
        closeQuietly(batch)
      }
      if (first != null) {
        throw new CleanupFailure("Failed to close shared BHJ temporary inputs", first)
      }
    }

    def decode(input: Iterator[Array[Byte]], width: Int): (Vector[Int], Vector[Int]) = {
      val deserializer = VecBatchSerializerFactory.create()
      input.foreach { serialized =>
        if (Thread.currentThread().isInterrupted) {
          throw new InterruptedException("Shared BHJ creation cancelled")
        }
        decoded += deserializer.deserialize(serialized)
      }
      val (first, encodings) = checkedBuildEncodings(decoded.iterator)(
        _.getRowCount, _.getVectors.iterator.map(_.getEncoding.ordinal()))
      val types = first.getVectors.map(_.getType.getIdValue).toVector
      require(types.size == width, "Shared BHJ native schema width mismatch")
      if (!types.forall(supportedNativeTypes.contains)) {
        throw new PublicationUnavailable("Unsupported shared BHJ native type")
      }
      (types, encodings)
    }

    def write(
        id: String,
        domain: String,
        rows: Long,
        types: Seq[Int],
        encodings: Seq[Int],
        nonCache: Boolean,
        available: Long,
        recordName: String => Unit): OmniSharedBroadcastDescriptor = {
      val addresses = decoded.map(batch => Long.box(batch.getNativeVectorBatch)).asJava
      val typeIds = types.map(Int.box).asJava
      val encodingIds = encodings.map(Int.box).asJava
      val serialized = writeUnpublished {
        if (nonCache) {
          VectorBatchSerDeUtil.serializeNonCacheWithName(
            addresses, typeIds, encodingIds, available)
        } else {
          VectorBatchSerDeUtil.serializeWithName(addresses, typeIds, encodingIds, available)
        }
      }
      // JNI retains ownership on failure. Once returned, save the name independently of JSON.
      if (serialized == null || serialized.isEmpty ||
          serialized(0) == null || serialized(0).isEmpty) {
        throw new CleanupFailure("Native shared BHJ producer returned no identity", null)
      }
      recordName(serialized(0))
      parseDescriptor(id, serialized, domain, rows, types)
    }
  }

  /** Only pre-publication failures may fall back to the original broadcast. */
  def tryCreate(
      mode: BroadcastMode,
      output: Seq[Attribute],
      input: Array[OmniSerializerResult],
      rows: Long,
      sc: SparkContext,
      config: OmniUbConfig): Option[BuildSideRelation] = {
    if (!config.sharedBhj || !eligible(mode, output)) {
      return None
    }
    // Keep empty/oversize relations on the existing path. The shared layout uses int32 row/offsets.
    if (rows <= 0 || rows > Int.MaxValue - 64L) return None

    val id = "SharedBHJ-" + UUID.randomUUID().toString
    val decoded = new DecodedBuild(input.length)
    try attemptPublication(id) {
      val domain = OmniSharedBroadcastManager.publisherDomain(sc)
      OmniSharedBroadcastManager.verifyExecutors(sc)
      val relation = OmniSharedBroadcastManager.createOwned(sc, id, config.poolBytes) { draft =>
        val (types, encodings) = decoded.decode(input.iterator.map(_.getBatches), output.size)
        val descriptor = decoded.write(id, domain, rows, types, encodings, config.nonCache,
          draft.available, name => draft.name = name)
        draft.mappedBytes = descriptor.mappedBytes
        decoded.close()
        OmniSharedBroadcastBuildSideRelation(mode, output, descriptor)
      }
      logInfo(s"[OmniSharedBHJ] created id=$id name=${relation.descriptor.name} " +
        s"domain=$domain nonCache=${config.nonCache} " +
        s"rows=$rows mappedBytes=${relation.descriptor.mappedBytes}")
      relation
    } finally {
      decoded.close()
    }
  }
}
