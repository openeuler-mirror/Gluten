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

import org.apache.gluten.execution.BroadcastResourceLifecycle
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.util.SparkFatalException
import org.scalatest.funsuite.AnyFunSuite

import java.util.concurrent.{CancellationException, CountDownLatch, Executors, FutureTask, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Await, Promise}
import scala.concurrent.duration._

class OmniSharedBroadcastRegistrySuite extends AnyFunSuite {
  test("charge one creator until both executors ACK and physical deletion succeeds") {
    val ledger = new OmniSharedBroadcastRegistry
    val limit = 6L << 30
    val pending = 128L << 20
    val granted = ledger.available(limit, pending)
    intercept[IllegalArgumentException] {
      ledger.add("too-big", "name", granted + 1, granted)
    }
    ledger.add("id", "name", granted, granted)
    assert(!ledger.acquire("id", "name", "early"))
    ledger.published("id", 7L)
    assert(!ledger.acquire("id", "wrong-name", "exec-1"))
    assert(ledger.acquire("id", "name", "exec-1"))
    assert(ledger.acquire("id", "name", "exec-1"))
    assert(ledger.acquire("id", "name", "exec-2"))
    assert(ledger.available(limit, pending) == 0L)
    ledger.retireBroadcast(6L)
    assert(ledger.retired(Array("id")).isEmpty)
    ledger.retireBroadcast(7L)
    assert(!ledger.acquire("id", "name", "late"))
    assert(ledger.released("id", "name", "exec-1"))
    assert(ledger.released("id", "name", "exec-1"))
    assert(!ledger.released("id", "wrong-name", "exec-2"))
    assert(ledger.deletable.isEmpty)
    assert(ledger.released("id", "name", "exec-2"))
    // A failed SDK delete leaves the same candidate and budget for the next pass.
    assert(ledger.deletable == Vector(("id", "name")))
    assert(ledger.available(limit, 0L) == pending)
    assert(ledger.deletable == Vector(("id", "name")))
    ledger.deleted("id")
    assert(ledger.available(limit, 0L) == limit)
    assert(ledger.released("id", "name", "exec-2"))
    assert(!ledger.acquire("id", "name", "retry"))
  }

  test("failed publication retires only its own object and delayed acquire cannot undo an ACK") {
    val ledger = new OmniSharedBroadcastRegistry
    ledger.add("failed", "name-a", 64L, 128L)
    ledger.add("live", "name-b", 64L, 64L)
    ledger.published("live", 11L)
    ledger.retire("failed")
    assert(ledger.deletable == Vector(("failed", "name-a")))
    assert(ledger.released("live", "name-b", "first"))
    assert(!ledger.acquire("live", "name-b", "first"))
    assert(ledger.acquire("live", "name-b", "replacement"))
    ledger.retireAll()
    assert(ledger.deletable == Vector(("failed", "name-a")))
  }

  test("retirement waits for cached tasks and invalidates every SQL execution prefix") {
    val state = new OmniSharedBroadcastConsumer("name")
    state.enter("name", "omni-bhj:app:1:exchange")
    state.enter("name", "omni-bhj:app:2:exchange")
    state.retire()
    intercept[IllegalArgumentException](state.enter("name", "late"))
    state.leave()
    var invalidated = Set.empty[String]
    def invalidate(key: String): Unit = invalidated += key
    assert(!state.tryUnmap(invalidate, _ => fail("reader is live")))
    assert(invalidated.isEmpty)
    state.leave()
    assert(!state.tryUnmap(invalidate, _ => false)) // native view still pinned
    assert(invalidated == Set("omni-bhj:app:1:exchange", "omni-bhj:app:2:exchange"))
    assert(state.tryUnmap(_ => fail("already invalidated"), _ == "name"))
    // Lost driver response. Resend the ACK without re-entering JNI.
    assert(state.tryUnmap(_ => fail("already invalidated"), _ => fail("already unmapped")))
  }

  test("configure the full physical limit before considering outstanding named objects") {
    val owners = new OmniSharedBroadcastRegistry
    val cap = 6L << 30
    val block = 128L << 20
    var events = Vector.empty[String]
    def configure(bytes: Long): Unit = events :+= s"configure:$bytes"
    def pending: Long = {
      events :+= "pending"
      block
    }
    intercept[IllegalArgumentException] {
      OmniSharedBroadcastManager.preparePublication(owners, 0L, configure, pending)
    }
    assert(events.isEmpty)
    val first = OmniSharedBroadcastManager.preparePublication(owners, cap, configure, pending)
    owners.add("broadcast", "name", block, first.available)
    val next = OmniSharedBroadcastManager.preparePublication(owners, cap, configure, pending)
    assert(events == Vector(s"configure:$cap", "pending", s"configure:$cap", "pending"))
    assert(first.available == cap - block && next.available == cap - 2 * block)
    intercept[IllegalStateException] {
      OmniSharedBroadcastManager.preparePublication(owners, cap,
        _ => throw new IllegalStateException("conflicting process budget"), pending)
    }
    assert(events.size == 4)
    assert(owners.available(cap, 0L) == cap - block)
  }

  test("shutdown queues behind busy maintenance and retries pinned views and a lost ACK") {
    val entered = new CountDownLatch(1)
    val resume = new CountDownLatch(1)
    val consumer = new OmniSharedBroadcastConsumer("name")
    consumer.enter("name", "prefix")
    consumer.leave()
    var invalidations = 0
    var unmaps = 0
    var acknowledgements = 0
    val reaper = new OmniSharedBroadcastReaper(shutdown => {
      if (!shutdown) {
        entered.countDown()
        resume.await(5, TimeUnit.SECONDS)
        false
      } else {
        consumer.retire()
        val unmapped = consumer.tryUnmap(_ => invalidations += 1, _ => {
          unmaps += 1
          unmaps > 1
        })
        if (unmapped) {
          acknowledgements += 1
          if (acknowledgements == 1) throw new IllegalStateException("simulated lost ACK")
        }
        acknowledgements == 2
      }
    }, interval = 10.millis, grace = 5.seconds)
    reaper.start()
    try {
      assert(entered.await(5, TimeUnit.SECONDS))
      val deadline = reaper.requestShutdown()
      assert(reaper.requestShutdown() == deadline)
      resume.countDown()
      assert(reaper.shutdown())
      assert(invalidations == 1 && unmaps == 2 && acknowledgements == 2)
      assert(reaper.shutdown())
    } finally {
      resume.countDown()
      reaper.abortStartup()
    }
  }

  test("a bounded shutdown retains unacknowledged bytes and keeps retrying after timeout") {
    val owners = new OmniSharedBroadcastRegistry
    val cap = 6L << 30
    owners.add("id", "name", cap, cap)
    owners.published("id", 42L)
    assert(owners.acquire("id", "name", "executor"))
    val inRpc = new CountDownLatch(1)
    val reply = new CountDownLatch(1)
    val released = new CountDownLatch(1)
    val reaper = new OmniSharedBroadcastReaper(shutdown => {
      if (!shutdown) false
      else {
        owners.retireAll()
        inRpc.countDown()
        if (reply.await(5, TimeUnit.SECONDS)) owners.released("id", "name", "executor")
        owners.deletable.foreach { case (id, _) => owners.deleted(id) }
        if (owners.isEmpty) released.countDown()
        owners.isEmpty
      }
    }, interval = 10.millis, grace = 100.millis)
    reaper.start()
    try {
      val result = new FutureTask[Boolean](() => reaper.shutdown())
      val caller = new Thread(result, "shared-bhj-shutdown-test")
      caller.setDaemon(true)
      caller.start()
      assert(inRpc.await(2, TimeUnit.SECONDS))
      assert(!result.get(2, TimeUnit.SECONDS))
      assert(owners.deletable.isEmpty && owners.available(cap, 0L) == 0L)
      reply.countDown()
      assert(released.await(2, TimeUnit.SECONDS))
      assert(owners.available(cap, 0L) == cap)
    } finally {
      reply.countDown()
      reaper.abortStartup()
    }
  }

  test("a fixed invalid limit is fatal, exhausted budget is a temporary rejection") {
    val ledger = new OmniSharedBroadcastRegistry
    val limit = 6L << 30
    ledger.add("live", "name", limit, limit)
    intercept[IllegalArgumentException] {
      OmniSharedBroadcastManager.preparePublication(ledger, 1L, _ => fail("bad cap"), 0L)
    }
    intercept[OmniSharedBroadcastManager.PublicationUnavailable] {
      OmniSharedBroadcastManager.preparePublication(ledger, limit, _ => (), 0L)
    }
    assert(ledger.available(limit, 0L) == 0L)
  }

  test("stop only the owned RPC endpoint, keep it retryable on failure") {
    var stops = 0
    def stop(name: String): Unit = {
      assert(name == "driver")
      stops += 1
      if (stops == 1) throw new IllegalStateException("stop failed")
    }
    val executor = new OmniSharedBroadcastManager.EndpointRegistration[String](false, stop)
    executor.start(() => (), () => ())("borrowed") { () }
    executor.close()
    assert(stops == 0)
    val driver = new OmniSharedBroadcastManager.EndpointRegistration[String](true, stop)
    driver.start(() => (), () => ())("driver") { () }
    intercept[IllegalStateException](driver.close())
    assert(driver.ref == "driver")
    driver.close()
    driver.close()
    assert(stops == 2)
  }

  test("startup rollback preserves the trigger and attempts every registered cleanup") {
    var events = Vector.empty[String]
    val services = new OmniSharedBroadcastManager.EndpointRegistration[String](
      true, name => events :+= name)
    val startup = new IllegalStateException("attach failed")
    val secondary = new IllegalStateException("reaper failed")
    val thrown = intercept[IllegalStateException] {
      services.start(() => throw secondary, () => events :+= "detach")("stop") {
        throw startup
      }
    }
    assert(thrown eq startup)
    assert(thrown.getSuppressed.toList == List(secondary))
    assert(events == Vector("detach", "stop"))
    intercept[IllegalArgumentException] {
      services.start(() => events :+= "abort", () => ())(
        throw new IllegalArgumentException("setup failed")) { fail("must not start") }
    }
    assert(events == Vector("detach", "stop", "abort"))
  }

  test("a removed reader permits a delete probe only after retirement and every live ACK") {
    val owners = new OmniSharedBroadcastRegistry
    val limit = 6L << 30
    owners.add("id", "ub", limit, limit)
    owners.published("id", 42L)
    assert(owners.acquire("id", "ub", "7:old"))
    assert(owners.executorRemoved("70").isEmpty)
    assert(owners.executorRemoved("7") == Vector("id"))
    assert(!owners.acquire("id", "ub", "7:old"))
    assert(owners.retired(Array("id"), "7:old").sameElements(Array("id")))
    assert(owners.deletable.isEmpty) // still published
    assert(!owners.acquire("id", "ub", "7:late"))
    owners.executorAdded("7", 10L)
    assert(owners.acquire("id", "ub", "7:replacement"))
    assert(owners.retired(Array("id"), "7:replacement").isEmpty)
    owners.retireAll()
    assert(owners.deletable.isEmpty) // the replacement still owes an ACK
    assert(owners.released("id", "ub", "7:replacement"))
    assert(owners.deletable == Vector(("id", "ub")))
    assert(owners.available(limit, 0L) == 0L)

    import OmniSharedBroadcastManager.releaseCandidates
    var probes = 0
    def probe(result: Boolean): Unit = releaseCandidates(owners, name => {
      assert(name == "ub")
      probes += 1
      result
    })
    probe(false) // IN_USING and every other nonzero SDK status map to false
    assert(probes == 1 && owners.available(limit, 0L) == 0L)
    releaseCandidates(owners, _ => throw new IllegalStateException("transient JNI failure"))
    assert(!owners.isEmpty && owners.available(limit, 0L) == 0L)
    probe(true)
    assert(probes == 2 && owners.isEmpty && owners.available(limit, 0L) == limit)
    assert(owners.released("id", "ub", "7:old")) // late ACK after confirmed deletion
    probe(true)
    assert(probes == 2)
  }

  test("a removal fences unseen and acknowledged tokens and a stale event cannot retire a replacement") {
    val owners = new OmniSharedBroadcastRegistry
    owners.add("one", "first", 1L, 2L)
    owners.add("two", "second", 1L, 2L)
    owners.published("one", 10L)
    owners.published("two", 11L)
    assert(owners.acquire("one", "first", "1:old"))
    assert(owners.released("one", "first", "1:old"))
    assert(owners.executorRemoved("1", 20L).isEmpty)
    assert(owners.executorRemoved("2", 20L).isEmpty)
    owners.executorAdded("2", 10L)
    assert(!owners.acquire("two", "second", "2:unseen"))
    owners.executorAdded("1", 30L)
    assert(!owners.acquire("two", "second", "1:old"))
    assert(owners.acquire("two", "second", "1:new"))
    assert(owners.executorRemoved("1", 20L).isEmpty)
    owners.retire("two")
    assert(owners.deletable.isEmpty)
    assert(owners.released("two", "second", "1:new"))
    assert(owners.deletable == Vector(("two", "second")))
  }

  test("a timeout never substitutes for the removal of every outstanding executor") {
    val owners = new OmniSharedBroadcastRegistry
    owners.add("id", "ub", 128L, 128L)
    owners.published("id", 5L)
    assert(owners.acquire("id", "ub", "1:a"))
    assert(owners.acquire("id", "ub", "2:b"))
    owners.retire("id")
    OmniSharedBroadcastManager.retry("test retirement poll") {
      throw new java.util.concurrent.TimeoutException("RPC timeout")
    }
    var probes = 0
    def attempt(): Unit = OmniSharedBroadcastManager.releaseCandidates(
      owners, _ => {
        probes += 1
        false
      })
    attempt()
    assert(probes == 0)
    owners.executorRemoved("1")
    attempt()
    assert(probes == 0)
    owners.executorRemoved("2")
    attempt()
    assert(probes == 1)
    assert(!owners.isEmpty && owners.available(128L, 0L) == 0L)
  }

  test("failed releases do not block unrelated objects in the same maintenance pass") {
    val owners = new OmniSharedBroadcastRegistry
    owners.add("a", "failed", 64L, 128L)
    owners.add("b", "successful", 64L, 64L)
    owners.retireAll()
    OmniSharedBroadcastManager.releaseCandidates(owners, name => {
      if (name == "failed") throw new IllegalStateException("simulated SDK error")
      true
    })
    assert(owners.deletable == Vector(("a", "failed")))
    assert(owners.available(128L, 0L) == 64L)
  }

  test("activation requires UB support and a cleaner before RPC registration") {
    val off = intercept[IllegalArgumentException] {
      OmniSharedBroadcastManager.validateStartup(supported = false, cleanerAvailable = true)
    }
    assert(off.getMessage.contains("ENABLE_REMOTE_MEMORY"))
    val cleaner = intercept[IllegalStateException] {
      OmniSharedBroadcastManager.validateStartup(supported = true, cleanerAvailable = false)
    }
    assert(cleaner.getMessage.contains("spark.cleaner.referenceTracking"))
  }

  test("shared startup rejects a missing Spark environment before touching JNI") {
    val error = intercept[IllegalArgumentException](OmniSharedBroadcastManager.requireEnv(null))
    assert(error.getMessage.contains("SparkEnv"))
  }

  test("domain fingerprint and direct executor matching normalize the same SDK names") {
    import OmniSharedBroadcastManager.{domainId, verifyHosts}
    val sdk = Seq(" NODE-A. ", "node-a", "Node-B.", null, " . ")
    assert(domainId(sdk) == domainId(Seq("node-b", "node-a")))
    verifyHosts(sdk, Set("1", "2"), Map("1" -> "Node-A", "2" -> " NODE-B. "),
      _ => fail("normalized names should match without DNS"))
    intercept[IllegalArgumentException](domainId(Seq(null, " . ")))
  }

  test("topology depends on actual SDK members, not order or duplicate entries") {
    import OmniSharedBroadcastManager.{checkDomain, domainId}
    val driver = domainId(Seq("node-a", "node-b"))
    checkDomain(driver, domainId(Seq(" node-b ", null, "node-a", "node-a")))
    intercept[IllegalArgumentException](checkDomain(driver, domainId(Seq("node-a", "node-c"))))
    intercept[IllegalArgumentException](domainId(Seq("", " ", null)))
  }

  test("zero active executors allows fallback only when both inventories are empty") {
    import OmniSharedBroadcastManager.{PublicationUnavailable, verifyHosts}
    def unresolved(host: String): Set[String] = Set.empty
    val sdk = Seq("node-a")
    intercept[PublicationUnavailable](verifyHosts(sdk, Set.empty, Map.empty, unresolved))
    intercept[IllegalArgumentException](verifyHosts(sdk, Set("1"), Map.empty, unresolved))
    intercept[IllegalArgumentException] {
      verifyHosts(sdk, Set.empty, Map("1" -> "node-b"), unresolved)
    }
    verifyHosts(sdk, Set.empty, Map("1" -> "node-a"), unresolved)
    intercept[IllegalArgumentException](verifyHosts(Nil, Set.empty, Map.empty, unresolved))
  }

  test("all registered executors must match the SDK domain before publication") {
    val sdk = Seq("node-a", "node-b")
    val addresses = Map("node-b" -> Set("10.0.0.2"), "alias" -> Set("10.0.0.2"),
      "other" -> Set("10.0.0.3"), "ambiguous" -> Set("10.0.0.2", "10.0.0.3"))
    def verify(hosts: Map[String, String]): Unit =
      OmniSharedBroadcastManager.verifyHosts(
        sdk, Set("1", "2"), hosts, host => addresses.getOrElse(host, Set.empty))
    verify(Map("1" -> "Node-A.", "2" -> "alias"))
    Seq("other", "unknown", "ambiguous", "").foreach { host =>
      val error = intercept[IllegalArgumentException](verify(Map("1" -> "node-a", "2" -> host)))
      assert(error.getMessage.contains("executor=2"))
    }
    intercept[IllegalArgumentException](verify(Map("1" -> "node-a")))
    intercept[IllegalArgumentException](verify(Map.empty))
  }

  test("missing manager preserves close failure and absent mapping telemetry is harmless") {
    OmniSharedBroadcastManager.mapped("unknown-id", "object", 128L)
    val failure = new IllegalStateException("close failure")
    val thrown = intercept[IllegalStateException] {
      OmniSharedBroadcastManager.closeOrRetry(() => throw failure)
    }
    assert(thrown eq failure)
    val consumer = new OmniSharedBroadcastConsumer("name")
    assert(consumer.warnMissingPrefix())
    assert(!consumer.warnMissingPrefix())
  }

  test("empty ledger retains executor removal fence, same-ms add stays fenced, delete keeps fences") {
    val owners = new OmniSharedBroadcastRegistry
    // 1. Removal on an empty ledger persists for subsequent broadcasts.
    assert(owners.executorRemoved("1", 20L).isEmpty)
    // Same-millisecond out-of-order add must not lift the removal fence.
    owners.executorAdded("1", 20L)
    owners.add("b1", "obj-1", 64L, 128L)
    owners.published("b1", 101L)
    assert(!owners.acquire("b1", "obj-1", "1:old"))
    // Strictly newer add lifts executorId fence for a fresh incarnation.
    owners.executorAdded("1", 21L)
    assert(owners.acquire("b1", "obj-1", "1:v2"))

    // 2. Deleting the last owner must retain removed/disconnected fences across broadcasts.
    assert(owners.executorRemoved("1", 30L) == Vector("b1"))
    owners.retire("b1")
    assert(owners.deletable == Vector(("b1", "obj-1")))
    owners.deleted("b1")
    assert(owners.isEmpty)

    owners.add("b2", "obj-2", 64L, 128L)
    owners.published("b2", 102L)
    // Still fenced before replacement arrives.
    assert(!owners.acquire("b2", "obj-2", "1:v2"))
    assert(!owners.acquire("b2", "obj-2", "1:v3"))
    // Stale/same-ms add still blocked; strictly newer add admits only a new incarnation.
    owners.executorAdded("1", 30L)
    assert(!owners.acquire("b2", "obj-2", "1:v3"))
    owners.executorAdded("1", 31L)
    assert(!owners.acquire("b2", "obj-2", "1:v2"))
    assert(owners.acquire("b2", "obj-2", "1:v3"))
  }

  private final class FakeBroadcast(broadcastId: Long) extends Broadcast[Any](broadcastId) {
    val destroys = new AtomicInteger(0)
    override protected def getValue(): Any = "payload"
    override protected def doUnpersist(blocking: Boolean): Unit = ()
    override protected def doDestroy(blocking: Boolean): Unit = { destroys.incrementAndGet() }
  }

  private final class FakeLifecycle extends BroadcastResourceLifecycle {
    val created = new AtomicInteger(0)
    val failed = new AtomicInteger(0)
    override def onBroadcastCreated(broadcastId: Long): Unit = { created.incrementAndGet() }
    override def onBroadcastCreationFailed(): Unit = { failed.incrementAndGet() }
  }

  test("ColumnarBroadcastExchangeExec atomic state machine resolves cancel vs commit races") {
    val pool = Executors.newFixedThreadPool(2)
    try {
      def submitOnPool(body: => Broadcast[Any]): java.util.concurrent.Future[Broadcast[Any]] =
        pool.submit(new java.util.concurrent.Callable[Broadcast[Any]] {
          override def call(): Broadcast[Any] = body
        })

      // 1. Pre-start cancellation completes promise without running creation.
      val preStartPromise = Promise[Broadcast[Any]]()
      val preStartRuns = new AtomicInteger(0)
      var queued: FutureTask[Broadcast[Any]] = null
      val preStartFuture = ColumnarBroadcastExchangeExec.launchBroadcast(
        preStartPromise,
        body => {
          queued = new FutureTask[Broadcast[Any]](() => body)
          queued
        },
        () => { preStartRuns.incrementAndGet(); new FakeLifecycle },
        _ => new FakeBroadcast(1L),
        () => ())
      assert(preStartFuture.cancel(true))
      assert(!preStartFuture.cancel(true))
      queued.run()
      assert(preStartFuture.isCancelled && preStartFuture.isDone)
      intercept[CancellationException](preStartFuture.get())
      intercept[CancellationException](Await.result(preStartPromise.future, 5.seconds))
      assert(preStartRuns.get() == 0)

      // 2. External cancel after broadcast while underlying code clears interrupt flag still cleans up once.
      val clearPromise = Promise[Broadcast[Any]]()
      val clearLifecycle = new FakeLifecycle
      val clearBroadcast = new FakeBroadcast(2L)
      val inBroadcast = new CountDownLatch(1)
      val resumeBroadcast = new CountDownLatch(1)
      val workerExited = new CountDownLatch(1)
      val clearFuture = ColumnarBroadcastExchangeExec.launchBroadcast(
        clearPromise,
        body => submitOnPool {
          try body finally workerExited.countDown()
        },
        () => clearLifecycle,
        _ => {
          inBroadcast.countDown()
          try resumeBroadcast.await(5, TimeUnit.SECONDS)
          catch { case _: InterruptedException => () } // simulates code clearing interrupt flag
          Thread.interrupted()
          clearBroadcast
        },
        () => ())
      assert(inBroadcast.await(5, TimeUnit.SECONDS))
      assert(clearFuture.cancel(true))
      resumeBroadcast.countDown()
      assert(workerExited.await(5, TimeUnit.SECONDS))
      assert(clearLifecycle.failed.get() == 1 && clearBroadcast.destroys.get() == 1)
      intercept[CancellationException](clearFuture.get())
      intercept[CancellationException](Await.result(clearPromise.future, 5.seconds))

      // 3. External cancel right before commit CAS cleans up once and fails promise with CancellationException.
      val preCommitPromise = Promise[Broadcast[Any]]()
      val preCommitLifecycle = new FakeLifecycle
      val preCommitBroadcast = new FakeBroadcast(3L)
      val atBeforeCommit = new CountDownLatch(1)
      val resumeBeforeCommit = new CountDownLatch(1)
      val preCommitDone = new CountDownLatch(1)
      val preCommitFuture = ColumnarBroadcastExchangeExec.launchBroadcast(
        preCommitPromise,
        body => submitOnPool {
          try body finally preCommitDone.countDown()
        },
        () => preCommitLifecycle,
        _ => preCommitBroadcast,
        () => (),
        onBeforeCommit = () => {
          atBeforeCommit.countDown()
          try resumeBeforeCommit.await(5, TimeUnit.SECONDS)
          catch { case _: InterruptedException => () }
          Thread.interrupted()
        })
      assert(atBeforeCommit.await(5, TimeUnit.SECONDS))
      assert(preCommitLifecycle.created.get() == 1)
      assert(preCommitFuture.cancel(true))
      resumeBeforeCommit.countDown()
      assert(preCommitDone.await(5, TimeUnit.SECONDS))
      assert(preCommitLifecycle.failed.get() == 1 && preCommitBroadcast.destroys.get() == 1)
      intercept[CancellationException](preCommitFuture.get())
      intercept[CancellationException](Await.result(preCommitPromise.future, 5.seconds))

      // 4. Commit CAS wins before worker returns: cancel returns false and never destroys broadcast.
      val committedPromise = Promise[Broadcast[Any]]()
      val committedLifecycle = new FakeLifecycle
      val committedBroadcast = new FakeBroadcast(4L)
      val atAfterCommit = new CountDownLatch(1)
      val resumeAfterCommit = new CountDownLatch(1)
      val committedFuture = ColumnarBroadcastExchangeExec.launchBroadcast(
        committedPromise,
        submitOnPool,
        () => committedLifecycle,
        _ => committedBroadcast,
        () => (),
        onAfterCommit = () => {
          atAfterCommit.countDown()
          assert(resumeAfterCommit.await(5, TimeUnit.SECONDS))
        })
      assert(atAfterCommit.await(5, TimeUnit.SECONDS))
      assert(!committedFuture.cancel(true))
      assert(!committedFuture.isCancelled)
      resumeAfterCommit.countDown()
      assert(committedFuture.get(5, TimeUnit.SECONDS) eq committedBroadcast)
      assert(Await.result(committedPromise.future, 5.seconds) eq committedBroadcast)
      assert(committedLifecycle.created.get() == 1 && committedLifecycle.failed.get() == 0)
      assert(committedBroadcast.destroys.get() == 0)

      // 4b. A post-commit hook failure never rolls back a committed broadcast or converts to cancel.
      val hookErr = new IllegalStateException("post-commit hook failure")
      val afterCommitErrPromise = Promise[Broadcast[Any]]()
      val afterCommitErrLifecycle = new FakeLifecycle
      val afterCommitErrBroadcast = new FakeBroadcast(42L)
      val afterCommitErrFuture = ColumnarBroadcastExchangeExec.launchBroadcast(
        afterCommitErrPromise,
        submitOnPool,
        () => afterCommitErrLifecycle,
        _ => afterCommitErrBroadcast,
        () => (),
        onAfterCommit = () => throw hookErr)
      val hookExecErr = intercept[java.util.concurrent.ExecutionException](
        afterCommitErrFuture.get(5, TimeUnit.SECONDS))
      assert(hookExecErr.getCause eq hookErr)
      assert(Await.result(afterCommitErrPromise.future, 5.seconds) eq afterCommitErrBroadcast)
      assert(afterCommitErrLifecycle.created.get() == 1 && afterCommitErrLifecycle.failed.get() == 0)
      assert(afterCommitErrBroadcast.destroys.get() == 0)
      assert(!afterCommitErrFuture.isCancelled)

      // 5. Ordinary broadcast preserves OOM -> SparkFatalException wrapping and synchronous submit rejection.
      val oomPromise = Promise[Broadcast[Any]]()
      val oomFuture = ColumnarBroadcastExchangeExec.launchBroadcast(
        oomPromise,
        submitOnPool,
        () => throw new OutOfMemoryError("driver heap"),
        _ => new FakeBroadcast(5L),
        () => ())
      val execErr = intercept[java.util.concurrent.ExecutionException](oomFuture.get(5, TimeUnit.SECONDS))
      assert(execErr.getCause.isInstanceOf[SparkFatalException])
      intercept[SparkFatalException](Await.result(oomPromise.future, 5.seconds))
      assert(!oomFuture.cancel(true))

      val rejectedPromise = Promise[Broadcast[Any]]()
      intercept[java.util.concurrent.RejectedExecutionException] {
        ColumnarBroadcastExchangeExec.launchBroadcast(
          rejectedPromise,
          _ => throw new java.util.concurrent.RejectedExecutionException("pool shut down"),
          () => new FakeLifecycle,
          _ => new FakeBroadcast(6L),
          () => ())
      }
      intercept[java.util.concurrent.RejectedExecutionException](
        Await.result(rejectedPromise.future, 5.seconds))
    } finally {
      pool.shutdownNow()
    }
  }
}
