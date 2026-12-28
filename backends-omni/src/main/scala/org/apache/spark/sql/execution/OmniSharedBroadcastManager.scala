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

import nova.hetu.omniruntime.memory.RemoteMemoryManager
import nova.hetu.omniruntime.utils.TopologyUtil
import org.apache.gluten.execution.OmniBroadcastBuildSideCache
import org.apache.spark.{CleanerListener, SparkContext, SparkEnv, TaskContext}
import org.apache.spark.internal.Logging
import org.apache.spark.rpc.{RpcCallContext, RpcEndpointRef, RpcEnv, RpcTimeout, ThreadSafeRpcEndpoint}
import org.apache.spark.scheduler.{SparkListener, SparkListenerExecutorAdded, SparkListenerExecutorRemoved}
import org.apache.spark.util.RpcUtils

import java.lang.ref.WeakReference
import java.net.{InetAddress, UnknownHostException}
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.{Locale, UUID}
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.locks.ReentrantLock
import scala.collection.JavaConverters._
import scala.concurrent.duration._
import scala.reflect.ClassTag
import scala.util.control.NonFatal

/**
 * One publisher per Spark application. Only the driver needs a listening RPC address.
 * Executor RPC environments may be client-only, so consumers poll retirement in one batch
 * and acknowledge only after invalidation and a successful unmap. Silence is never an ACK.
 */
object OmniSharedBroadcastManager extends Logging {
  private val EndpointName = "OmniSharedBroadcast"
  private case class Acquire(id: String, name: String, consumer: String)
  private case class Retired(ids: Array[String], consumer: String)
  private case class Released(objects: Vector[(String, String)], consumer: String)

  private class Endpoint(override val rpcEnv: RpcEnv, owners: OmniSharedBroadcastRegistry)
    extends ThreadSafeRpcEndpoint {
    override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
      case Acquire(id, name, consumer) =>
        context.reply(!stopped && owners.acquire(id, name, consumer))
      case Retired(ids, consumer) => context.reply(owners.retired(ids, consumer))
      case Released(objects, consumer) => context.reply(acknowledge(owners, objects, consumer))
    }
  }

  private[execution] final class BroadcastCleanerListener(onCleaned: Long => Unit)
    extends CleanerListener {
    override def rddCleaned(id: Int): Unit = {}
    override def shuffleCleaned(id: Int): Unit = {}
    override def accumCleaned(id: Long): Unit = {}
    override def checkpointCleaned(id: Long): Unit = {}
    override def broadcastCleaned(id: Long): Unit = onCleaned(id)
  }

  private[execution] def addSuppressedQuietly(primary: Throwable)(action: => Unit): Unit = {
    try action
    catch {
      case cleanup: Throwable =>
        if (cleanup ne primary) primary.addSuppressed(cleanup)
    }
  }

  private[execution] def closeOrQueue(
      resource: AutoCloseable, queue: ConcurrentLinkedQueue[AutoCloseable]): Unit = {
    try resource.close()
    catch {
      case failure: Throwable =>
        if (queue != null) addSuppressedQuietly(failure)(queue.add(resource))
        throw failure
    }
  }

  private[execution] def drainFailedCloses(queue: ConcurrentLinkedQueue[AutoCloseable]): Unit = {
    queue.iterator().asScala.foreach { resource =>
      try {
        resource.close()
        queue.remove(resource)
      } catch {
        case NonFatal(error) => logWarning("Shared batch close will retry", error)
      }
    }
  }

  // Only the driver owns the registered endpoint. An executor holds a borrowed RPC ref.
  private[execution] final class EndpointRegistration[A <: AnyRef](
      owned: Boolean, stop: A => Unit) {
    private var current: A = _
    def ref: A = current

    def start(abort: () => Unit, detach: () => Unit)(open: => A)(finish: => Unit): Unit = {
      try {
        current = open
        finish
      } catch {
        case failure: Throwable =>
          addSuppressedQuietly(failure)(abort())
          addSuppressedQuietly(failure)(detach())
          addSuppressedQuietly(failure)(close())
          throw failure
      }
    }

    def close(): Unit = {
      if (owned && current != null) stop(current)
      current = null.asInstanceOf[A]
    }
  }

  private def acknowledge(
      owners: OmniSharedBroadcastRegistry,
      objects: Vector[(String, String)],
      consumer: String): Array[String] = {
    objects.collect { case (id, name) if owners.released(id, name, consumer) => id }.toArray
  }

  /** Only expected resource or representation limits may select ordinary broadcast. */
  final class PublicationUnavailable(message: String, cause: Throwable = null)
    extends RuntimeException(message, cause)

  private val MinObjectBytes = 128L << 20

  private def validateLimit(limit: Long): Unit = {
    require(limit >= MinObjectBytes, "Shared BHJ needs spark.omni.ub.pool.size >= 128 MiB")
  }

  /** Record the independent JNI name before parsing JSON or allocating a Scala descriptor. */
  final class Publication private[execution] (val available: Long) {
    var name: String = _
    var mappedBytes: Long = 0L
  }

  // Configure the full process cap even for a BHJ-only application. In local mode the
  // native pool may already hold ordinary or spill blocks. Only native allocation can
  // atomically check those blocks together with the new named object.
  private[execution] def preparePublication(
      owners: OmniSharedBroadcastRegistry,
      limit: Long,
      configurePool: Long => Unit,
      pendingBytes: => Long): Publication = {
    validateLimit(limit)
    configurePool(limit)
    val remaining = owners.available(limit, pendingBytes)
    // This is only an early rejection before decoding. JNI checks the exact rounded size.
    if (remaining < MinObjectBytes) {
      throw new PublicationUnavailable("Shared broadcast publisher budget exhausted")
    }
    new Publication(remaining)
  }

  @volatile private var active: State = _
  @volatile private var stopped = false
  @volatile private var started = false
  def wasStarted: Boolean = started

  // Called only for applications with a configured pool. No JNI, RPC or thread at startup.
  def onPluginStart(): Unit = synchronized {
    if (stopped && active == null) stopped = false
  }

  private[execution] def validateStartup(supported: Boolean, cleanerAvailable: Boolean): Unit = {
    require(supported,
      "spark.omni.ub.sharedBhj.enabled requires Omni built with ENABLE_REMOTE_MEMORY=ON")
    if (!cleanerAvailable) {
      throw new IllegalStateException("Shared BHJ requires spark.cleaner.referenceTracking")
    }
  }

  private def normalizeHost(host: String): String =
    Option(host).getOrElse("").trim.stripSuffix(".").toLowerCase(Locale.ROOT)

  // The legacy fingerprint uses sorted, distinct SDK names. Region hosts are a
  // consistency check, not proof that a particular object is mapped or has been released.
  private[execution] def domainId(hosts: Seq[String]): String = {
    val names = hosts.map(normalizeHost).filter(_.nonEmpty).distinct.sorted
    require(names.nonEmpty, "Shared BHJ cannot verify an empty UB rack topology")
    val bytes = names.mkString("\u0000").getBytes(StandardCharsets.UTF_8)
    val hash = MessageDigest.getInstance("SHA-256").digest(bytes)
    "ub-" + hash.take(8).map(b => f"${b & 0xff}%02x").mkString
  }

  private final case class Domain(hosts: Vector[String], id: String)
  @volatile private var topology: Option[(WeakReference[SparkEnv], Domain)] = None

  private[execution] def requireEnv(env: SparkEnv): SparkEnv = {
    require(env != null, "Shared BHJ requires a live SparkEnv")
    env
  }

  private def localDomain(): Domain = {
    val env = requireEnv(SparkEnv.get)
    def cached: Option[Domain] = topology.collect {
      case (owner, id) if owner.get() eq env => id
    }
    cached.getOrElse(synchronized {
      cached.getOrElse {
        require(!stopped, "Shared broadcast plugin is stopping")
        validateStartup(RemoteMemoryManager.isRemoteMemorySupported(), cleanerAvailable = true)
        // Topology discovery itself may initialize the SDK, even on a build-only executor.
        started = true
        val hosts = Option(TopologyUtil.parseRackTopology()).map(_.asScala.toVector)
          .getOrElse(Vector.empty)
        val domain = Domain(hosts, domainId(hosts))
        topology = Some((new WeakReference(env), domain))
        domain
      }
    })
  }

  def publisherDomain(sc: SparkContext): String = {
    validateStartup(RemoteMemoryManager.isRemoteMemorySupported(), sc.cleaner.isDefined)
    localDomain().id
  }

  // Use actual SDK names and registered BlockManager hosts. Do not guess a rack from
  // a subnet or a short hostname. Resolve aliases only when a direct match is absent.
  private def addresses(host: String): Set[String] = {
    try InetAddress.getAllByName(host).iterator
      .filterNot(a => a.isLoopbackAddress || a.isAnyLocalAddress || a.isLinkLocalAddress)
      .map(_.getHostAddress).toSet
    catch { case _: UnknownHostException => Set.empty }
  }

  private[execution] def verifyHosts(
      sdkHosts: Seq[String],
      expected: Set[String],
      registered: Map[String, String],
      resolve: String => Set[String]): Unit = {
    val names = sdkHosts.map(normalizeHost).filter(_.nonEmpty).toSet
    require(names.nonEmpty, "Shared BHJ cannot verify an empty UB rack topology")
    if (expected.isEmpty && registered.isEmpty) {
      throw new PublicationUnavailable("Shared BHJ has no active executors for publication")
    }
    require(registered.nonEmpty, "Shared BHJ found no registered executor BlockManagers")
    val missing = expected -- registered.keySet
    require(missing.isEmpty,
      s"Shared BHJ cannot verify executor hosts. Missing BlockManagers: ${missing.mkString(",")}")
    lazy val domainAddresses = names.flatMap(resolve)
    registered.foreach { case (executor, raw) =>
      val host = normalizeHost(raw)
      if (!names.contains(host)) {
        val ips = if (host.isEmpty) Set.empty[String] else resolve(host)
        require(ips.nonEmpty && ips.subsetOf(domainAddresses),
          s"Shared BHJ cannot verify executor=$executor host=$raw in the driver's UB domain")
      }
    }
  }

  def verifyExecutors(sc: SparkContext): Unit = {
    if (!sc.isLocal) {
      val expected = sc.getExecutorIds().toSet
      val hosts = sc.env.blockManager.master.getMemoryStatus.keysIterator
        .filterNot(_.isDriver).map(bm => bm.executorId -> bm.host).toMap
      verifyHosts(localDomain().hosts, expected, hosts, addresses)
    }
  }

  private[execution] def checkDomain(expected: String, actual: String): Unit = {
    require(expected.nonEmpty && expected == actual,
      s"Shared BHJ UB domain mismatch: publisher=$expected reader=$actual")
  }

  def requireLocalDomain(expected: String): Unit = checkDomain(expected, localDomain().id)

  private def state(sc: Option[SparkContext], limit: Long = 0L): State = {
    val existing = active
    if (existing != null) return existing
    synchronized {
      require(!stopped, "Shared broadcast plugin is stopping")
      if (active == null) {
        val env = requireEnv(SparkEnv.get)
        validateStartup(
          RemoteMemoryManager.isRemoteMemorySupported(), sc.forall(_.cleaner.isDefined))
        if (sc.isDefined) {
          // Reject a conflicting process cap before registering any Spark service.
          validateLimit(limit)
          RemoteMemoryManager.configureTaskUbPool(limit)
          // Native pool configuration may require exit cleanup even if RPC startup fails.
          started = true
        }
        val created = new State(env, sc.isDefined, limit)
        created.start(sc)
        started = true
        active = created
      }
      active
    }
  }

  def createOwned[T](sc: SparkContext, id: String, limit: Long)(create: Publication => T): T =
    state(Some(sc), limit).createOwned(id, limit)(create)

  def registerBroadcast(id: String, broadcastId: Long): Unit = {
    val runtime = active
    require(runtime != null && !stopped, "Shared broadcast manager is stopping")
    runtime.owners.published(id, broadcastId)
    logInfo(s"[OmniSharedBHJ] published id=$id sparkBroadcastId=$broadcastId")
  }

  def retire(id: String): Unit = Option(active).foreach(_.owners.retire(id))

  def acquire(id: String, name: String, prefix: String): AutoCloseable =
    state(None).acquire(id, name, prefix)

  /** Deserialize has checked the actual mapping length, header version, rows and schema. */
  def mapped(id: String, name: String, bytes: Long): Unit = {
    if (Option(active).exists(_.firstMapping(id))) {
      val executor = Option(SparkEnv.get).map(_.executorId).getOrElse("unknown")
      logInfo(s"[OmniSharedBHJ] mapped executor=$executor " +
        s"id=$id name=$name mappedBytes=$bytes")
    }
  }

  /** OwnedSharedBatch.close can be retried if a column or the shell failed to close. */
  def closeOrRetry(resource: AutoCloseable): Unit =
    closeOrQueue(resource, Option(active).map(_.failedCloses).orNull)

  // No state was created on the OFF path. Do not close admission for an unused manager.
  private def stopActive(): State = synchronized {
    if (active != null) stopped = true
    active
  }

  def stopAdmission(): Unit = {
    stopActive()
  }

  def shutdown(): Boolean = {
    val runtime = stopActive()
    // Never wait while holding the manager monitor. The reaper needs it to detach.
    runtime == null || runtime.shutdown()
  }

  // Keep each failed item in its ledger. A failed poll must not stall already retired
  // readers, and a failed unpublished cleanup must not block unrelated creator releases.
  private[execution] def retry(operation: String)(action: => Unit): Unit = {
    try action
    catch {
      case NonFatal(error) => logWarning(s"Shared BHJ $operation will retry", error)
    }
  }

  // No registry monitor across JNI. DeleteCreatorLocked returns true only on SDK success.
  // IN_USING (6024), NOT_FOUND and all other failures leave both the name and charge intact.
  private[execution] def releaseCandidates(
      owners: OmniSharedBroadcastRegistry,
      release: String => Boolean): Unit = {
    owners.deletable.foreach { case (id, name) =>
      retry(s"creator release id=$id") {
        if (release(name)) {
          owners.deleted(id)
          logInfo(s"[OmniSharedBHJ] creator released id=$id name=$name")
        }
      }
    }
  }

  private final class State(env: SparkEnv, driver: Boolean, publisherLimit: Long) {
    val owners = new OmniSharedBroadcastRegistry
    val failedCloses = new ConcurrentLinkedQueue[AutoCloseable]()
    private val timeout = new RpcTimeout(5.seconds, "omni.sharedBroadcast.rpcTimeout")
    private val incarnation = env.executorId + ":" + UUID.randomUUID().toString
    private val consumers = new ConcurrentHashMap[String, OmniSharedBroadcastConsumer]()
    private val cacheEnabled =
      env.conf.getBoolean("spark.gluten.omni.buildHashTableOncePerExecutor.enabled", false)
    private val publishing = new ReentrantLock()
    // If JNI throws before accepting the name, the native pending ledger may not own
    // the debt yet. Retain this slot and pause publication until the handoff succeeds.
    @volatile private var rollback: Publication = _
    private val reaper = new OmniSharedBroadcastReaper(maintain)
    private val endpoint = new EndpointRegistration[RpcEndpointRef](driver, env.rpcEnv.stop)
    @volatile private var removeListener: Option[() => Unit] = None
    @volatile private var publicationClosed = false

    private def detachListener(): Unit = {
      removeListener.foreach(_.apply())
      removeListener = None
    }

    def start(sc: Option[SparkContext]): Unit = {
      endpoint.start(() => reaper.abortStartup(), () => detachListener()) {
        sc match {
          case Some(_) => env.rpcEnv.setupEndpoint(EndpointName, new Endpoint(env.rpcEnv, owners))
          case None => RpcUtils.makeDriverRef(EndpointName, env.conf, env.rpcEnv)
        }
      } {
        sc.foreach { context =>
          val registry = owners
          val listener = new SparkListener {
            override def onExecutorAdded(event: SparkListenerExecutorAdded): Unit =
              registry.executorAdded(event.executorId, event.time)

            override def onExecutorRemoved(event: SparkListenerExecutorRemoved): Unit = {
              val pending = registry.executorRemoved(event.executorId, event.time)
              if (pending.nonEmpty) {
                logWarning(s"Shared BHJ executor=${event.executorId} removed without ACK, " +
                  s"SDK confirmation required after retirement for ${pending.mkString(",")}")
              }
            }
          }
          removeListener = Some(() => context.removeSparkListener(listener))
          context.addSparkListener(listener)
        }
        reaper.start()
        sc.foreach { context =>
          // ContextCleaner has no detach API. Attach last, after all fallible setup.
          context.cleaner.get.attachListener(new BroadcastCleanerListener(owners.retireBroadcast))
        }
      }
    }

    private def askDriver[T: ClassTag](local: => T)(msg: => Any): T =
      if (driver) local else endpoint.ref.askSync[T](msg, timeout)

    // Only publishers serialize the size check + SDK allocation. No reader, cleaner or
    // task allocator needs this gate. Unpublished native debt occupies the same limit.
    def createOwned[T](id: String, limit: Long)(create: Publication => T): T = {
      publishing.lockInterruptibly()
      try {
        require(driver, "Only the driver may publish shared broadcasts")
        if (stopped || publicationClosed) {
          throw new InterruptedException("Shared BHJ publisher is stopping")
        }
        require(rollback == null, "Shared broadcast rollback is pending")
        val draft = preparePublication(
          owners,
          limit,
          bytes => require(bytes == publisherLimit, "Conflicting spark.omni.ub.pool.size"),
          RemoteMemoryManager.getPendingSharedMemoryCleanupBytes())
        try {
          val value = create(draft)
          if (stopped) throw new InterruptedException("Shared BHJ publication cancelled")
          owners.add(id, draft.name, draft.mappedBytes, draft.available)
          value
        } catch {
          case failure: Throwable =>
            if (draft.name != null && draft.name.nonEmpty) {
              val released = try RemoteMemoryManager.releaseUnpublishedSharedMemory(draft.name)
              catch {
                case cleanup: Throwable =>
                  rollback = draft
                  failure.addSuppressed(cleanup)
                  false
              }
              if (!released) {
                // A normal false result already transferred the charge to native pending.
                val error = new RemoteMemoryManager.SharedMemoryCleanupException(
                  s"Shared broadcast cleanup pending id=$id name=${draft.name}")
                error.addSuppressed(failure)
                throw error
              }
            }
            throw failure
        }
      } finally {
        publishing.unlock()
      }
    }

    def firstMapping(id: String): Boolean =
      Option(consumers.get(id)).exists(_.firstMapping())

    def acquire(id: String, name: String, prefix: String): AutoCloseable = {
      require(!stopped && !publicationClosed, "Shared broadcast manager is stopping")
      val consumer = consumers.computeIfAbsent(id, _ => new OmniSharedBroadcastConsumer(name))
      val cacheKey = if (cacheEnabled && prefix != null) prefix else ""
      if (cacheEnabled && cacheKey.isEmpty && TaskContext.get() != null &&
          consumer.warnMissingPrefix()) {
        logWarning(s"Shared BHJ id=$id has no cache prefix. Retirement must wait for " +
          "task completion and native view release before ACK")
      }
      val lease = new AutoCloseable {
        private val closed = new AtomicBoolean(false)
        override def close(): Unit = if (closed.compareAndSet(false, true)) consumer.leave()
      }
      consumer.enter(name, cacheKey)
      try {
        if (stopped || publicationClosed) {
          consumer.retire()
          throw new IllegalStateException("Shared broadcast manager is stopping")
        }
        // Ask on each task, including a cache hit. An earlier local mapping is not a
        // permit for a later task to start reading after driver-side retirement.
        val accepted = askDriver(owners.acquire(id, name, incarnation))(Acquire(id, name, incarnation))
        if (!accepted) {
          consumer.retire()
          throw new IllegalStateException(s"Shared broadcast has retired or changed: $id")
        }
        lease
      } catch {
        case failure: Throwable =>
          // A timed out Acquire may have been accepted. Keep the consumer for unmap + ACK.
          lease.close()
          throw failure
      }
    }

    private def releaseReaders(shutdown: Boolean): Unit = {
      if (consumers.isEmpty) return
      val ids = consumers.keySet().asScala.toArray
      if (shutdown) {
        // Repeat on each pass to cover a task that raced the admission fence.
        ids.foreach(id => Option(consumers.get(id)).foreach(_.retire()))
      } else retry("retirement poll") {
        askDriver(owners.retired(ids, incarnation))(Retired(ids, incarnation))
          .foreach(id => Option(consumers.get(id)).foreach(_.retire()))
      }
      val ready = Vector.newBuilder[(String, String)]
      ids.foreach { id =>
        val consumer = consumers.get(id)
        try {
          if (consumer.tryUnmap(
              OmniBroadcastBuildSideCache.invalidate, RemoteMemoryManager.unmapSharedMemory)) {
            ready += ((id, consumer.name))
          }
        } catch {
          case NonFatal(error) => logWarning(s"Shared broadcast release will retry id=$id", error)
        }
      }
      // At most one ACK RPC for the whole executor, even during shutdown.
      val objects = ready.result()
      if (objects.nonEmpty) retry("release ACK") {
        askDriver(acknowledge(owners, objects, incarnation))(Released(objects, incarnation))
          .foreach { id =>
            Option(consumers.remove(id)).foreach { consumer =>
              logInfo(s"[OmniSharedBHJ] unmapped and acknowledged id=$id name=${consumer.name}")
            }
          }
      }
    }

    private def releaseOwned(): Unit = {
      val failed = rollback
      if (failed != null) retry("unpublished rollback") {
        // Both true (deleted) and false (native pending) establish ownership of cleanup.
        RemoteMemoryManager.releaseUnpublishedSharedMemory(failed.name)
        rollback = null
      }
      retry("pending native cleanup") {
        RemoteMemoryManager.retryPendingSharedMemoryCleanup()
      }
      releaseCandidates(owners, RemoteMemoryManager.releaseSharedMemory)
    }

    /** Only the reaper runs this method, including during shutdown. */
    private def maintain(shutdown: Boolean): Boolean = {
      if (shutdown && !publicationClosed) {
        // Retire existing objects immediately, even while a publisher is inside JNI.
        // Repeat until the gate proves no publisher can still add an owner or rollback.
        val fenced = publishing.tryLock()
        try {
          owners.retireAll()
          publicationClosed = fenced
        } finally {
          if (fenced) publishing.unlock()
        }
      }
      drainFailedCloses(failedCloses)
      retry("reader cleanup") { releaseReaders(shutdown) }
      if (driver) retry("creator cleanup") { releaseOwned() }
      val clean = publicationClosed && consumers.isEmpty && failedCloses.isEmpty &&
        owners.isEmpty && rollback == null &&
        (!driver || RemoteMemoryManager.getPendingSharedMemoryCleanupBytes() == 0L)
      if (clean) {
        // The driver must keep accepting final ACKs until all named objects are gone.
        try detachListener()
        finally endpoint.close()
        OmniSharedBroadcastManager.synchronized {
          if (active eq this) active = null
        }
      }
      clean
    }

    def shutdown(): Boolean = reaper.shutdown()
  }
}

/**
 * Serialize shutdown behind any in-flight cleanup. Spark's shutdown thread only waits on
 * the latch, so a blocked RPC or JNI call cannot consume more than the shutdown grace period.
 * The worker keeps retrying unconfirmed releases after a timeout, without forcing deletion.
 */
private[execution] final class OmniSharedBroadcastReaper(
    maintain: Boolean => Boolean,
    interval: FiniteDuration = 1.second,
    grace: FiniteDuration = 12.seconds) extends Logging {
  private val worker = Executors.newSingleThreadScheduledExecutor { runnable =>
    val thread = new Thread(runnable, "omni-shared-broadcast-reaper")
    thread.setDaemon(true)
    thread
  }
  private val complete = new CountDownLatch(1)
  private var deadline: Option[Deadline] = None
  private var draining = false // worker thread only

  private val pass: Runnable = () => {
    try {
      val clean = maintain(draining)
      if (draining && clean) {
        worker.shutdown()
        complete.countDown()
      }
    } catch {
      case error: Throwable =>
        // Even a logging failure under memory pressure must not cancel future passes.
        try logWarning("Shared broadcast cleanup will retry, ownership retained", error)
        catch { case _: Throwable => () }
    }
  }

  def start(): Unit =
    worker.scheduleWithFixedDelay(pass, interval.toNanos, interval.toNanos, TimeUnit.NANOSECONDS)

  // Only before a State has been exposed. Live owners must always use the drain path.
  def abortStartup(): Unit = worker.shutdownNow()

  def requestShutdown(): Deadline = synchronized {
    deadline.getOrElse {
      // Driver and executor plugins can both stop in local mode. Share one deadline.
      val end = grace.fromNow
      worker.execute(() => { draining = true; pass.run() })
      deadline = Some(end)
      end
    }
  }

  def shutdown(): Boolean = {
    if (complete.getCount == 0L) return true
    val until = requestShutdown()
    try complete.await(until.timeLeft.toNanos, TimeUnit.NANOSECONDS)
    catch {
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
        complete.getCount == 0L
    }
  }
}
