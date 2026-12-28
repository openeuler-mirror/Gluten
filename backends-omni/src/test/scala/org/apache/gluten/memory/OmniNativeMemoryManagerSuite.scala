/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0.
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
package org.apache.gluten.memory

import org.apache.gluten.memory.listener.ReservationListeners
import org.apache.gluten.memory.memtarget.{MemoryTarget, MemoryTargetVisitor, Spiller, Spillers, TreeMemoryTargets}
import org.apache.gluten.memory.memtarget.spark.TreeMemoryConsumers
import org.apache.gluten.proto.MemoryUsageStats

import org.apache.spark.memory.TaskMemoryManager
import org.apache.spark.storage.BlockManagerId
import org.apache.spark.task.{TaskResource, TaskResources}

import org.scalatest.funsuite.AnyFunSuite

import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}

import scala.collection.JavaConverters._
import scala.collection.mutable

class OmniNativeMemoryManagerSuite extends AnyFunSuite {
  test("failed external repayment restores the full native credit") {
    val failure = new IllegalStateException("repayment rejected")
    var reconciled = -1L
    val thrown = intercept[IllegalStateException] {
      OmniNativeMemoryManager.repayAndReconcile(throw failure)(actual => reconciled = actual)
    }
    assert(thrown eq failure)
    assert(reconciled == 0L)
  }

  test("partial external repayment reconciles only the actual credit") {
    var reconciled = -1L
    val repaid = OmniNativeMemoryManager.repayAndReconcile(4L)(actual => reconciled = actual)
    assert(repaid == 4L)
    assert(reconciled == 4L)
  }

  test("Omni calls its spill body only for SPILL phase") {
    var calls = 0
    def spillBody: Long = { calls += 1; 4L }
    assert(OmniNativeMemoryManager.spillInPhase(Spiller.Phase.SHRINK)(spillBody) == 0L)
    assert(calls == 0)
    assert(OmniNativeMemoryManager.spillInPhase(Spiller.Phase.SPILL)(spillBody) == 4L)
    assert(calls == 1)
  }

  private class FakeNmm(released: AtomicLong)
    extends OmniNativeMemoryManager
    with TaskResource {
    private val handle = FakeNmm.nextHandle.incrementAndGet()

    override def getHandle(): Long = handle
    override def getPoolAddress(): Long = handle + 1000L
    override def hold(): Unit = {}
    override def release(): Unit = released.incrementAndGet()
    override def priority(): Int = 0
    override def resourceName(): String = "fake-omni-nmm"
  }

  private class TrackedFakeNmm(released: AtomicLong)
    extends FakeNmm(released)
    with OmniNativeMemoryManager.ReleaseTracked {
    @volatile private var done = false
    override def isReleased: Boolean = done
    override def release(): Unit = {
      done = true
      OmniNativeMemoryManager.forgetCached(this)
      super.release()
    }
  }

  private object FakeNmm {
    val nextHandle = new AtomicLong(0L)
  }

  test("runtime names in one task share one backend NMM") {
    val created = new AtomicLong(0L)
    val released = new AtomicLong(0L)

    TaskResources.runUnsafe {
      def create(): OmniNativeMemoryManager.ManagedNmm = {
        created.incrementAndGet()
        new FakeNmm(released)
      }

      val first = OmniNativeMemoryManager.contextInstanceWithFactory("omni", () => create())
      val second = OmniNativeMemoryManager.contextInstanceWithFactory("omni", () => create())

      assert(first eq second)
      assert(first.getHandle() == second.getHandle())
      assert(first.getPoolAddress() == second.getPoolAddress())
      assert(created.get() == 1L)
      assert(released.get() == 0L)
    }

    assert(released.get() == 1L)
  }

  test("repeated lookups in one task skip the TaskResources registry") {
    val created = new AtomicLong(0L)
    val released = new AtomicLong(0L)
    var first: OmniNativeMemoryManager = null

    TaskResources.runUnsafe {
      def create(): OmniNativeMemoryManager.ManagedNmm = {
        created.incrementAndGet()
        new TrackedFakeNmm(released)
      }

      first = OmniNativeMemoryManager.contextInstanceWithFactory("omni", () => create())
      // A throwing factory proves the second lookup is served from the memo.
      val second = OmniNativeMemoryManager.contextInstanceWithFactory(
        "omni",
        () => throw new IllegalStateException("registry consulted again"))
      assert(first eq second)
      assert(created.get() == 1L)
    }
    assert(released.get() == 1L)

    // A new task on the same thread must not see the released NMM.
    TaskResources.runUnsafe {
      val next = OmniNativeMemoryManager.contextInstanceWithFactory(
        "omni",
        () => new TrackedFakeNmm(released))
      assert(!(next eq first))
    }
  }

  test("backend remains part of the task memory-domain key") {
    val created = new AtomicLong(0L)
    val released = new AtomicLong(0L)

    TaskResources.runUnsafe {
      def create(): OmniNativeMemoryManager.ManagedNmm = {
        created.incrementAndGet()
        new FakeNmm(released)
      }

      val omni = OmniNativeMemoryManager.contextInstanceWithFactory("omni", () => create())
      val other = OmniNativeMemoryManager.contextInstanceWithFactory("other", () => create())

      assert(!(omni eq other))
      assert(omni.getHandle() != other.getHandle())
      assert(created.get() == 2L)
    }

    assert(released.get() == 2L)
  }

  test("external repayment updates shared usage once and preserves the real peak") {
    val usage = new SimpleMemoryUsageRecorder()
    val lock = new Object()
    var repays = 0
    var repayLimit = 4L
    val target = new MemoryTarget {
      private var used = 0L
      override def borrow(size: Long): Long = { used += size; size }
      override def repay(size: Long): Long = {
        assert(Thread.holdsLock(lock))
        repays += 1
        val repaid = math.min(used, math.min(size, repayLimit))
        used -= repaid
        repaid
      }
      override def usedBytes(): Long = used
      override def accept[T](visitor: MemoryTargetVisitor[T]): T =
        throw new UnsupportedOperationException()
    }
    // Another manager contributes 2 bytes to the same task recorder.
    usage.inc(2)
    usage.inc(target.borrow(8))
    for (_ <- 0 until 10) {
      assert(OmniMemoryRepayment.repayAndRecord(target, 8, usage, lock) == 4)
      assert(usage.current() == 6)
      usage.inc(target.borrow(4))
      assert(usage.current() == 10)
      assert(usage.peak() == 10)
    }
    assert(repays == 10)
    repayLimit = 0
    assert(OmniMemoryRepayment.repayAndRecord(target, 8, usage, lock) == 0)
    assert(usage.current() == 10)
    repayLimit = 8
    assert(OmniMemoryRepayment.repayAndRecord(target, 8, usage, lock) == 8)
    assert(usage.current() == 2)
    usage.inc(-2)
    assert(usage.current() == 0)
    assert(usage.peak() == 10)
    assert(repays == 12)
  }

  test("high-priority release failure still releases lower-priority NMM and exposes lock-free flag") {
    val lowReleased = new AtomicLong(0L)
    var sawFailureDuringRelease = false
    val firstErr = new IllegalStateException("runtime release failed")
    val secondErr = new IllegalStateException("secondary release failed")

    val thrown = intercept[Throwable] {
      TaskResources.runUnsafe {
        TaskResources.addResource("low-nmm", new TaskResource {
          override def release(): Unit = {
            sawFailureDuringRelease = TaskResources.hasReleaseFailure()
            lowReleased.incrementAndGet()
          }
          override def priority(): Int = 0
          override def resourceName(): String = "low-nmm"
        })
        TaskResources.addResource("mid-fail", new TaskResource {
          override def release(): Unit = throw secondErr
          override def priority(): Int = 10
          override def resourceName(): String = "mid-fail"
        })
        TaskResources.addResource("high-fail", new TaskResource {
          override def release(): Unit = throw firstErr
          override def priority(): Int = 20
          override def resourceName(): String = "high-fail"
        })
      }
    }
    assert(thrown.getMessage != null && thrown.getMessage.contains("runtime release failed"))
    assert(firstErr.getSuppressed.toSeq == Seq(secondErr))
    assert(lowReleased.get() == 1L)
    assert(sawFailureDuringRelease)

    // Registry was removed in finally, so a subsequent task on the same thread starts cleanly.
    TaskResources.runUnsafe {
      assert(!TaskResources.hasReleaseFailure())
    }
  }

  test("TaskResources detects FetchFailed on the live TaskContext") {
    assert(!TaskResources.isFetchFailed(null))
    TaskResources.runUnsafe {
      val tc = TaskResources.getLocalTaskContext()
      assert(!TaskResources.isFetchFailed(tc))
      val ctor = Class.forName("org.apache.spark.shuffle.FetchFailedException").getConstructor(
        classOf[BlockManagerId],
        java.lang.Integer.TYPE,
        java.lang.Long.TYPE,
        java.lang.Integer.TYPE,
        java.lang.Integer.TYPE,
        classOf[String],
        classOf[Throwable])
      ctor.newInstance(
        null,
        Int.box(0),
        Long.box(0L),
        Int.box(0),
        Int.box(0),
        "simulated shuffle fetch failure",
        null)
      assert(TaskResources.isFetchFailed(tc))
    }
  }

  test("failed TaskResources registration rolls back mapping and releases factory resource once") {
    val released = new AtomicLong(0L)
    TaskResources.runUnsafe {
      val err = intercept[IllegalStateException] {
        TaskResources.addResourceIfNotRegistered("broken-nmm", () => new TaskResource {
          override def release(): Unit = released.incrementAndGet()
          override def priority(): Int = throw new IllegalStateException("priority lookup failed")
          override def resourceName(): String = "broken-nmm"
        })
      }
      assert(err.getMessage == "priority lookup failed")
      assert(released.get() == 1L)
      assert(!TaskResources.isResourceRegistered("broken-nmm"))
    }
    // Task completion must not release the rolled-back resource a second time.
    assert(released.get() == 1L)
  }

  test("same exception instance does not self-suppress and InterruptedException preserves flag") {
    val sharedErr = new IllegalStateException("shared failure")
    val lowReleased = new AtomicInteger(0)
    var flagReader: () => Boolean = null
    var sawFailure = false

    try {
      val thrown = intercept[Throwable] {
        TaskResources.runUnsafe {
          flagReader = TaskResources.captureReleaseFailureFlag()
          TaskResources.addResource("low-nmm", new TaskResource {
            override def release(): Unit = {
              sawFailure = flagReader()
              lowReleased.incrementAndGet()
            }
            override def priority(): Int = 0
            override def resourceName(): String = "low-nmm"
          })
          TaskResources.addResource("int-3", new TaskResource {
            override def release(): Unit = throw new InterruptedException("task interrupted")
            override def priority(): Int = 10
            override def resourceName(): String = "int-3"
          })
          TaskResources.addResource("dup-1", new TaskResource {
            override def release(): Unit = throw sharedErr
            override def priority(): Int = 20
            override def resourceName(): String = "dup-1"
          })
          TaskResources.addResource("dup-2", new TaskResource {
            override def release(): Unit = throw sharedErr
            override def priority(): Int = 30
            override def resourceName(): String = "dup-2"
          })
        }
      }
      assert(thrown.getMessage != null && thrown.getMessage.contains("shared failure"))
      assert(sharedErr.getSuppressed.exists(_.isInstanceOf[InterruptedException]))
      assert(lowReleased.get() == 1)
      assert(sawFailure)
      assert(Thread.interrupted())
    } finally {
      Thread.interrupted()
    }
  }

  test("memory tree callbacks after registration rollback never invoke released native handle") {
    val spillCalls = new AtomicInteger(0)
    val reconcileCalls = new AtomicInteger(0)
    val statsCalls = new AtomicInteger(0)
    val releaseCalls = new AtomicInteger(0)

    TaskResources.runUnsafe {
      val spillers = Spillers.appendable()
      val mutableStats = mutable.Map.empty[String, MemoryUsageStatsBuilder]
      val rl = ReservationListeners.create("rollback-nmm", spillers, mutableStats.asJava, true)
      val tmm = OmniMemoryRepayment.currentTaskMemoryLock().asInstanceOf[TaskMemoryManager]
      val root = TreeMemoryConsumers.factory(tmm).legacyRoot()
      val lease = new OmniNativeMemoryManager.NativeHandleLease
      lease.activate(42L)
      spillers.append(OmniNativeMemoryManager.createManagedSpiller(
        lease,
        TaskResources.getSharedUsage(),
        OmniMemoryRepayment.currentTaskMemoryLock(),
        reclaimSuccessTelemetryEnabled = false,
        (_, _) => { spillCalls.incrementAndGet(); 1024L },
        (_, _, _) => { reconcileCalls.incrementAndGet() }))
      mutableStats += "single" -> OmniNativeMemoryManager.createManagedStatsBuilder(
        lease,
        _ => { statsCalls.incrementAndGet(); MemoryUsageStats.getDefaultInstance.toByteArray })

      intercept[IllegalStateException] {
        TaskResources.addResourceIfNotRegistered("rollback-nmm", () => new TaskResource {
          override def release(): Unit = {
            lease.close(())(_ => { releaseCalls.incrementAndGet() })
          }
          override def priority(): Int = throw new IllegalStateException("registration failed")
          override def resourceName(): String = "rollback-nmm"
        })
      }
      assert(releaseCalls.get() == 1)
      assert(lease.isClosed)

      // Retain the exact same real Spark/Gluten memory tree and trigger spill + stats.
      rl.reserve(4096L)
      assert(TreeMemoryTargets.spillTree(root, 4096L) == 0L)
      val treeStats = root.stats()
      assert(treeStats != null)
      assert(spillCalls.get() == 0)
      assert(reconcileCalls.get() == 0)
      assert(statsCalls.get() == 0)
      rl.unreserve(4096L)
    }
    assert(releaseCalls.get() == 1)
  }

  test("native handle release waits for in-flight spill callback and runs mark/release once") {
    val events = java.util.Collections.synchronizedList(new java.util.ArrayList[String]())
    val entered = new CountDownLatch(1)
    val proceed = new CountDownLatch(1)
    val markCalls = new AtomicInteger(0)
    val releaseCalls = new AtomicInteger(0)
    val spillCalls = new AtomicInteger(0)
    val pool = Executors.newSingleThreadExecutor()

    try {
      TaskResources.runUnsafe {
        val spillers = Spillers.appendable()
        val mutableStats = mutable.Map.empty[String, MemoryUsageStatsBuilder]
        val rl = ReservationListeners.create("inflight-nmm", spillers, mutableStats.asJava, true)
        val tmm = OmniMemoryRepayment.currentTaskMemoryLock().asInstanceOf[TaskMemoryManager]
        val root = TreeMemoryConsumers.factory(tmm).legacyRoot()
        val lease = new OmniNativeMemoryManager.NativeHandleLease
        lease.activate(99L)
        spillers.append(OmniNativeMemoryManager.createManagedSpiller(
          lease,
          TaskResources.getSharedUsage(),
          OmniMemoryRepayment.currentTaskMemoryLock(),
          reclaimSuccessTelemetryEnabled = false,
          (_, _) => {
            spillCalls.incrementAndGet()
            events.add("spill-enter")
            entered.countDown()
            assert(proceed.await(5, TimeUnit.SECONDS))
            1024L
          },
          (_, _, _) => {
            events.add("reconcile")
          }))

        rl.reserve(2048L)
        val spillFuture = pool.submit(new java.util.concurrent.Callable[Long] {
          override def call(): Long = TreeMemoryTargets.spillTree(root, 1024L)
        })
        assert(entered.await(5, TimeUnit.SECONDS))

        val closeDone = new CountDownLatch(1)
        val closer = new Thread(new Runnable {
          override def run(): Unit = {
            val closedNow = lease.close {
              markCalls.incrementAndGet()
              events.add("guard-mark")
            } { _ =>
              releaseCalls.incrementAndGet()
              events.add("native-release")
            }
            assert(closedNow)
            closeDone.countDown()
          }
        })
        closer.start()

        val waitClosedDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        while (!lease.isClosed && System.nanoTime() < waitClosedDeadline) {
          Thread.sleep(2L)
        }
        assert(lease.isClosed)
        // While the in-flight spill is paused, close must wait and new spills must short-circuit.
        assert(!closeDone.await(80, TimeUnit.MILLISECONDS))
        assert(markCalls.get() == 0 && releaseCalls.get() == 0)
        assert(TreeMemoryTargets.spillTree(root, 1024L) == 0L)
        assert(spillCalls.get() == 1)

        proceed.countDown()
        assert(spillFuture.get(5, TimeUnit.SECONDS) == 1024L)
        assert(closeDone.await(5, TimeUnit.SECONDS))
        closer.join(5000L)
        assert(!lease.close(markCalls.incrementAndGet())(_ => releaseCalls.incrementAndGet()))
        assert(markCalls.get() == 1 && releaseCalls.get() == 1)
        assert(events.asScala.toVector ==
          Vector("spill-enter", "reconcile", "guard-mark", "native-release"))
        rl.unreserve(1024L)
      }
    } finally {
      proceed.countDown()
      pool.shutdownNow()
    }
  }
}
