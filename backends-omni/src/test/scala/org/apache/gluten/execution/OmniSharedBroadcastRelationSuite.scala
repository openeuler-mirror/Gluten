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

import nova.hetu.omniruntime.memory.RemoteMemoryManager.{SharedMemoryCleanupException, SharedMemoryUnavailableException}
import nova.hetu.omniruntime.utils.OmniRuntimeException
import org.apache.gluten.execution.OmniSharedBroadcastBuildSideRelation.{TaskReader, attemptPublication, parseDescriptor, writeUnpublished}
import org.apache.gluten.runtime.OmniUbConfig
import org.apache.spark.sql.catalyst.expressions.{Add, AttributeReference, Literal}
import org.apache.spark.sql.catalyst.plans.physical.IdentityBroadcastMode
import org.apache.spark.sql.execution.joins.HashedRelationBroadcastMode
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.scalatest.funsuite.AnyFunSuite

class OmniSharedBroadcastRelationSuite extends AnyFunSuite {
  test("disabled or ineligible broadcasts return before touching Spark or native resources") {
    val app = Map(OmniUbConfig.PoolSize -> "16g", OmniUbConfig.SharedBhj -> "true")
    val enabled = OmniUbConfig.parse(app.get, _ => None)
    val output = Seq(AttributeReference("a", IntegerType)())
    val mode = HashedRelationBroadcastMode(output)
    val input = Array.empty[OmniSerializerResult]
    assert(OmniSharedBroadcastBuildSideRelation.tryCreate(
      mode, output, input, 1L, null, OmniUbConfig.Disabled).isEmpty)
    assert(OmniSharedBroadcastBuildSideRelation.tryCreate(
      IdentityBroadcastMode, output, input, 1L, null, enabled).isEmpty)
    assert(OmniSharedBroadcastBuildSideRelation.tryCreate(
      mode, output, input, 0L, null, enabled).isEmpty)
    assert(OmniSharedBroadcastBuildSideRelation.tryCreate(
      mode, output, input, Int.MaxValue.toLong, null, enabled).isEmpty)
  }

  test("mixed supported encodings keep the declaration of the first nonempty batch") {
    import OmniSharedBroadcastBuildSideRelation.checkedBuildEncodings
    val batches = Seq(0 -> Seq(7, 8), 2 -> Seq(1, 0), 0 -> Seq(3, 4), 1 -> Seq(6, 1))
    val (first, declared) = checkedBuildEncodings(batches.iterator)(
      _._1, batch => {
        assert(batch._1 > 0)
        batch._2.iterator
      })
    assert(first == batches(1))
    assert(declared == Vector(1, 0))
    intercept[IllegalStateException] {
      checkedBuildEncodings(batches.take(1).iterator)(_._1, _._2.iterator)
    }
  }

  test("an unsupported encoding in any nonempty batch falls back before the writer") {
    import OmniSharedBroadcastBuildSideRelation.checkedBuildEncodings
    val good = Seq(0, 1, 6)
    val bad = Seq(6, 1, 7)
    Seq(Seq(bad, good), Seq(good, bad, good), Seq(good, good, bad)).foreach { batches =>
      val result = attemptPublication("unsupported-encoding") {
        checkedBuildEncodings(batches.iterator)(_ => 1, _.iterator)
        fail("ineligible input must not reach the shared writer")
      }
      assert(result.isEmpty)
    }
  }

  test("validate the independent JNI name, layout, dimensions and flat encoding") {
    val metadata = """{"shareMemoryName":"object","vecBatchSize":134217728,
      "rowCount":17,"vecCount":1,"formatVersion":2}"""
    val result = parseDescriptor("id", Array("object", metadata), "domain", 17L, Seq(1))
    assert(result.id == "id" && result.name == "object" && result.encodings == Seq(0))
    assert(result.mappedBytes == (128L << 20) && result.domainId == "domain")
    intercept[IllegalStateException] {
      parseDescriptor("id", Array("object", metadata), "", 17L, Seq(1))
    }
    intercept[IllegalStateException] {
      parseDescriptor("id", Array("other", metadata), "domain", 17L, Seq(1))
    }
    intercept[IllegalStateException] {
      parseDescriptor("id", Array("object", metadata), "domain", 18L, Seq(1))
    }
    intercept[IllegalStateException] {
      parseDescriptor("id", Array("object", metadata), "domain", 17L, Seq(1, 2))
    }
  }

  test("cancellation before the first pull releases admission once without mapping") {
    var closed = 0
    val reader = new TaskReader(() => closed += 1, () => fail("unexpected mapping"))
    reader.close()
    reader.close()
    assert(!reader.hasNext && closed == 1)
    intercept[NoSuchElementException](reader.next())
  }

  test("close a batch before dropping the reader and propagate map failure") {
    var events = List.empty[String]
    val reader = new TaskReader(() => events :+= "release", () =>
      new ColumnarBatch(Array.empty[ColumnVector], 1) {
        override def close(): Unit = events :+= "close"
      })
    assert(reader.next().numRows() == 1)
    assert(!reader.hasNext)
    reader.close()
    reader.close()
    assert(events == List("close", "release"))
    val failed = new TaskReader(() => events :+= "release", () =>
      throw new IllegalStateException("mapping failed"))
    intercept[IllegalStateException](failed.next())
    assert(!failed.hasNext)
    failed.close()
    assert(events == List("close", "release", "release"))
  }

  test("joins over different positions or expressions cannot reuse a shared build signature") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val output = Seq(a, b)
    val first = OmniSharedBroadcastKey.signature(Seq(a), output)
    assert(first != OmniSharedBroadcastKey.signature(Seq(b), output))
    assert(first != OmniSharedBroadcastKey.signature(Seq(Add(a, Literal(1))), output))
    assert(first == OmniSharedBroadcastKey.signature(Seq(a), output))
  }

  test("explicit activation propagates pool and startup failures") {
    val startup = new IllegalStateException("RPC endpoint registration failed")
    assert(intercept[IllegalStateException](attemptPublication("rpc")(throw startup)) eq startup)
    val conflict = new OmniRuntimeException("Conflicting Executor UB pool sizes")
    assert(intercept[OmniRuntimeException](attemptPublication("size")(throw conflict)) eq conflict)
  }

  test("only typed resource failures from the unpublished writer permit fallback") {
    val message = "shared-memory allocation failed, SDK status=12"
    val shortage = new SharedMemoryUnavailableException(message)
    assert(attemptPublication("capacity")(writeUnpublished(throw shortage)).isEmpty)
    val generic = new OmniRuntimeException(message)
    assert(intercept[OmniRuntimeException] {
      attemptPublication("same-text")(writeUnpublished(throw generic))
    } eq generic)
    assert(intercept[SharedMemoryUnavailableException] {
      attemptPublication("outside-writer")(throw shortage)
    } eq shortage)
    val cleanup = new SharedMemoryCleanupException("unpublished object still live")
    assert(intercept[SharedMemoryCleanupException] {
      attemptPublication("debt")(writeUnpublished(throw cleanup))
    } eq cleanup)
    shortage.addSuppressed(cleanup)
    assert(intercept[SharedMemoryUnavailableException] {
      attemptPublication("suppressed")(writeUnpublished(throw shortage))
    } eq shortage)
  }

  test("interruption and post-publication mapping errors never request fallback") {
    val failure = new SharedMemoryUnavailableException("capacity unavailable")
    val thread = Thread.currentThread()
    val previous = thread.isInterrupted
    try {
      thread.interrupt()
      assert(intercept[SharedMemoryUnavailableException] {
        attemptPublication("cancelled")(writeUnpublished(throw failure))
      } eq failure)
      assert(thread.isInterrupted)
    } finally {
      if (!previous) Thread.interrupted()
    }
    intercept[InterruptedException] {
      attemptPublication("cancelled")(writeUnpublished(throw new InterruptedException()))
    }
    val reader = new TaskReader(() => (), () => throw failure)
    assert(intercept[SharedMemoryUnavailableException](reader.next()) eq failure)
    assert(!reader.hasNext)
  }
}
