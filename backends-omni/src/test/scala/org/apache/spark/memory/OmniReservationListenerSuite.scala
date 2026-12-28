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
package org.apache.spark.memory

import org.apache.gluten.memory.SimpleMemoryUsageRecorder
import org.apache.gluten.memory.listener.ManagedReservationListener
import org.apache.gluten.memory.memtarget._
import org.apache.gluten.memory.memtarget.spark.TreeMemoryConsumers

import org.apache.spark.{SparkConf, TaskContext, TaskContextImpl}
import org.apache.spark.executor.TaskMetrics
import org.apache.spark.storage.RDDBlockId

import org.scalatest.funsuite.AnyFunSuite

import java.util.{Collections, Properties}

class OmniReservationListenerSuite extends AnyFunSuite {
  private val GiB = 1L << 30
  private val capacity = 6 * GiB

  // Real Spark memory accounting without allocating pages or starting a SparkContext.
  private def withTask(body: (UnifiedMemoryManager, TaskContext) => Unit): Unit =
    withTaskLimit(capacity)(body)

  private def withTaskLimit(limit: Long)(body: (UnifiedMemoryManager, TaskContext) => Unit): Unit = {
    val conf = new SparkConf(false)
      .set("spark.testing.memory", GiB.toString)
      .set("spark.memory.offHeap.enabled", "true")
      .set("spark.memory.offHeap.size", limit.toString)
    val mm = UnifiedMemoryManager(conf, 2)
    val tmm = new TaskMemoryManager(mm, 1L)
    val task = new TaskContextImpl(
      0, 0, 0, 1L, 0, 1, tmm, new Properties, null, TaskMetrics.empty, 1, Map.empty)
    val previous = TaskContext.get()
    TaskContext.setTaskContext(task)
    try {
      body(mm, task)
    } finally {
      if (previous == null) TaskContext.unset() else TaskContext.setTaskContext(previous)
      tmm.cleanUpAllAllocatedMemory()
      mm.releaseAllExecutionMemoryForTask(2L)
    }
  }

  private class Donor extends Spiller {
    var calls = 0
    override def spill(self: MemoryTarget, phase: Spiller.Phase, size: Long): Long = {
      if (phase == Spiller.Phase.SPILL) calls += 1
      0L
    }
  }

  test("preview respects unused storage, global free bytes and a new or existing task's share") {
    withTask {
      (mm, task) =>
        val tmm = task.taskMemoryManager()
        val donor = new Donor
        val root = TreeMemoryConsumers.factory(tmm).legacyRoot()
        val target = root.newChild("omni", Long.MaxValue, donor, Collections.emptyMap())
        val usage = new SimpleMemoryUsageRecorder()
        val delegate = new ManagedReservationListener(
          new ThrowOnOomMemoryTarget(target, true), usage, tmm)
        val listener = new OmniReservationListener(delegate, task, 0, null, 0L, false)
        assert(!listener.wouldSpill(capacity))
        assert(listener.wouldSpill(capacity + 1))
        // The preview must not insert task 1 into Spark's active set.
        assert(mm.acquireExecutionMemory(5 * GiB, 2L, MemoryMode.OFF_HEAP) == 5 * GiB)
        assert(!listener.wouldSpill(GiB))
        assert(listener.wouldSpill(GiB + 1))
        mm.releaseExecutionMemory(4 * GiB, 2L, MemoryMode.OFF_HEAP)
        assert(mm.acquireStorageMemory(RDDBlockId(1, 0), 2 * GiB, MemoryMode.OFF_HEAP))
        assert(!listener.wouldSpill(2 * GiB))
        assert(listener.wouldSpill(2 * GiB + 1))
        mm.releaseStorageMemory(2 * GiB, MemoryMode.OFF_HEAP)
        assert(!listener.wouldSpill(3 * GiB))
        assert(listener.wouldSpill(3 * GiB + 1))
        assert(usage.current() == 0 && usage.peak() == 0 && donor.calls == 0)
        assert(listener.reserve(3 * GiB) == 3 * GiB)
        assert(listener.wouldSpill(1))
        assert(listener.getUsedBytes == 3 * GiB && donor.calls == 0)
        // UB unavailable: the ordinary request still goes through the real spill/denial path.
        intercept[ThrowOnOomMemoryTarget.OutOfMemoryException](listener.reserve(1))
        assert(donor.calls > 0)
        assert(listener.unreserve(3 * GiB) == 3 * GiB)
        assert(usage.current() == 0 && usage.peak() == 3 * GiB)
    }
  }

  test("isolation includes siblings and OverAcquire uses the post-grant total") {
    withTask {
      (_, task) =>
        val tmm = task.taskMemoryManager()
        val donor = new Donor
        val root = TreeMemoryConsumers.factory(tmm).legacyRoot()
          .newChild("isolated", 3 * GiB, Spillers.NOOP, Collections.emptyMap())
        def child(name: String, spiller: Spiller): TreeMemoryTarget =
          root.newChild(name, Long.MaxValue, spiller, Collections.emptyMap())
        val sibling = child("sibling", Spillers.NOOP)
        val main = child("main", donor)
        val extra = child("extra", Spillers.NOOP)
        val usage = new SimpleMemoryUsageRecorder()
        val delegate = new ManagedReservationListener(
          MemoryTargets.overAcquire(main, extra, 0.5), usage, tmm)
        val listener = new OmniReservationListener(delegate, task, 0.5, root, 3 * GiB, false)
        assert(sibling.borrow(3 * GiB / 4) == 3 * GiB / 4)
        assert(listener.reserve(GiB) == GiB)
        assert(!listener.wouldSpill(GiB / 2))
        assert(listener.wouldSpill(GiB / 2 + 1))
        assert(donor.calls == 0 && usage.current() == GiB && extra.usedBytes() == 0)
        assert(listener.reserve(GiB / 2 + 1) == GiB / 2 + 1)
        assert(donor.calls > 0 && extra.usedBytes() == 0)
        listener.unreserve(listener.getUsedBytes)
        sibling.repay(sibling.usedBytes())
        assert(root.usedBytes() == 0 && usage.current() == 0)
    }
  }

  test("dynamic sizing can reject just the temporary extra before it reaches Spark") {
    assert(OmniReservationListener.peakDemand(GiB, 3 * GiB, 0.5, 3 * GiB) == 3 * GiB)
    assert(OmniReservationListener.peakDemand(GiB, 3 * GiB, 0.5, 3 * GiB - 1) == GiB)
  }

  test("repeated peak overflow leaves the original admission check in charge") {
    withTask {
      (mm, task) =>
        val tmm = task.taskMemoryManager()
        val root = TreeMemoryConsumers.factory(tmm).legacyRoot()
        val usage = new SimpleMemoryUsageRecorder()
        val rejected = new ArithmeticException("original admission rejected the size")
        var attempts = 0
        val delegate = new ManagedReservationListener(root, usage, tmm) {
          override def reserve(size: Long): Long = {
            if (size == Long.MaxValue) {
              attempts += 1
              throw rejected
            }
            super.reserve(size)
          }
        }
        val listener = new OmniReservationListener(delegate, task, 0.5, null, 0L, false)
        assert(listener.reserve(1L) == 1L)
        (1 to 2).foreach { n =>
          assert(!listener.wouldSpill(Long.MaxValue))
          assert(attempts == n - 1)
          assert(intercept[ArithmeticException](listener.reserve(Long.MaxValue)) eq rejected)
          assert(attempts == n)
          assert(usage.current() == 1L && mm.offHeapExecutionMemoryUsed == 1L)
        }
        assert(listener.wouldSpill(Long.MaxValue - 1L)) // used + bytes still fits
        assert(listener.unreserve(1L) == 1L)
        assert(usage.current() == 0L && mm.offHeapExecutionMemoryUsed == 0L)
    }
  }

  test("dynamic sizing reads the real counters even when Spark alone has room") {
    // The process-wide limit may already be initialized. Leave it and the live counter untouched.
    val max = OmniReservationListener.field(
      classOf[DynamicOffHeapSizingMemoryTarget], "MAX_MEMORY_IN_BYTES", java.lang.Long.TYPE)
    val request = math.max(1L, max.getLong(null))
    withTaskLimit(math.max(capacity, request)) {
      (mm, task) =>
        val tmm = task.taskMemoryManager()
        val root = TreeMemoryConsumers.factory(tmm).legacyRoot()
        val usage = new SimpleMemoryUsageRecorder()
        val delegate = new ManagedReservationListener(
          new DynamicOffHeapSizingMemoryTarget(root), usage, tmm)
        val plain = new OmniReservationListener(delegate, task, 0, null, 0L, false)
        val dynamic = new OmniReservationListener(delegate, task, 0, null, 0L, true)
        assert(!plain.wouldSpill(request))
        assert(dynamic.wouldSpill(request)) // the live JVM heap consumes part of the dynamic limit
        assert(usage.current() == 0L && usage.peak() == 0L && mm.offHeapExecutionMemoryUsed == 0L)
    }
  }

  test("unavailable Spark fields disable the preview without masking unexpected listener failures") {
    assert(OmniReservationListener.field(
      classOf[TaskMemoryManager], "missingField", classOf[MemoryManager]) == null)
    assert(OmniReservationListener.field(
      classOf[TaskMemoryManager], "memoryManager", classOf[String]) == null)
    withTask {
      (mm, task) =>
        val tmm = task.taskMemoryManager()
        val root = TreeMemoryConsumers.factory(tmm).legacyRoot()
        val failures = Seq(
          new IllegalStateException("failed to read usage"),
          new ArithmeticException("counter failure"))
        failures.foreach { failure =>
          val delegate = new ManagedReservationListener(root, new SimpleMemoryUsageRecorder(), tmm) {
            override def getUsedBytes(): Long = throw failure
          }
          val listener = new OmniReservationListener(delegate, task, 0.5, null, 0L, false)
          assert(intercept[RuntimeException](listener.wouldSpill(capacity)) eq failure)
        }
        assert(mm.offHeapExecutionMemoryUsed == 0)
    }
  }

  test("the wrapped listener skips a foreign context and existing Spark callbacks") {
    withTask {
      (mm, task) =>
        val tmm = task.taskMemoryManager()
        val root = TreeMemoryConsumers.factory(tmm).legacyRoot()
        val delegate = new ManagedReservationListener(root, new SimpleMemoryUsageRecorder(), tmm)
        val listener = OmniReservationListener.wrap(delegate, task).asInstanceOf[OmniReservationListener]
        assert(listener.wouldSpill(capacity + 1))
        tmm.synchronized { assert(!listener.wouldSpill(capacity + 1)) }
        mm.synchronized { assert(!listener.wouldSpill(capacity + 1)) }
        withTask { (_, _) => assert(!listener.wouldSpill(capacity + 1)) }
        assert(listener.wouldSpill(capacity + 1))
    }
  }
}
