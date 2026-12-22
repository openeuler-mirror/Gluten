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
package org.apache.spark.sql.execution.omni

import com.google.protobuf.{Any => ProtoAny, StringValue}
import io.substrait.proto.{JoinRel, Plan, PlanRel, Rel, RelRoot}
import io.substrait.proto.AdvancedExtension
import com.codahale.metrics.MetricRegistry
import org.apache.spark.{SparkConf, SparkContext, SparkEnv}
import org.apache.spark.api.plugin.PluginContext
import org.apache.spark.resource.ResourceInformation
import org.apache.spark.rpc.{RpcCallContext, RpcEndpoint, RpcEndpointAddress, RpcEnv}
import org.apache.spark.sql.execution.SQLExecution
import org.scalatest.funsuite.AnyFunSuite

import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

object OmniBroadcastCacheRpcSuite {
  val holderAsks = new AtomicInteger

  /** Accepts every registration and counts RegisterHolder asks. */
  final class CountingPluginContext(sparkConf: SparkConf) extends PluginContext {
    override def metricRegistry(): MetricRegistry = new MetricRegistry
    override def conf(): SparkConf = sparkConf
    override def executorID(): String = "test-executor"
    override def hostname(): String = "localhost"
    override def resources(): java.util.Map[String, ResourceInformation] =
      java.util.Collections.emptyMap()
    override def send(message: AnyRef): Unit = ()
    override def ask(message: AnyRef): AnyRef = {
      if (message.isInstanceOf[OmniBroadcastCacheRpc.RegisterHolder]) holderAsks.incrementAndGet()
      java.lang.Boolean.TRUE
    }
  }

  def joinWithKey(key: String, left: Option[Rel] = None): JoinRel = {
    val optimization = StringValue.newBuilder()
      .setValue(s"JoinParameters:\nisBHJ=1\nisNullAwareAntiJoin=0\nbuildHashTableId=$key\n" +
        "isBuildLeft=0\nisExistenceJoin=0\n")
      .build()
    val join = JoinRel.newBuilder()
      .setAdvancedExtension(AdvancedExtension.newBuilder()
        .setOptimization(ProtoAny.pack(optimization, "")))
    left.foreach(rel => join.setLeft(rel))
    join.build()
  }

  def planOf(join: JoinRel): Plan =
    Plan.newBuilder()
      .addRelations(PlanRel.newBuilder()
        .setRoot(RelRoot.newBuilder().setInput(Rel.newBuilder().setJoin(join))))
      .build()

  def planWithKey(key: String): Plan = planOf(joinWithKey(key))
}

class OmniBroadcastCacheRpcSuite extends AnyFunSuite {
  import OmniBroadcastCacheRpcSuite._

  test("finds native broadcast cache keys inside a serialized Substrait plan") {
    val key = "omni-bhj:app-1:42:exchange-1#join-a"
    val plan = planWithKey(key)
    assert(OmniBroadcastCacheRpc.cacheKeys(Plan.parseFrom(plan.toByteArray)) == Set(key))
  }

  test("reads the same cache keys from plan bytes as the protobuf walk") {
    val inner = joinWithKey("omni-bhj:app-1:42:exchange-1#join-a")
    val outer = joinWithKey("omni-bhj:app-1:42:exchange-2#join-b",
      Some(Rel.newBuilder().setJoin(inner).build()))
    val shuffled = joinWithKey("")   // a shuffled hash join writes an empty id
    for (plan <- Seq(planOf(outer), planOf(inner), planOf(shuffled), Plan.newBuilder().build())) {
      val bytes = plan.toByteArray
      assert(OmniBroadcastCacheRpc.scanCacheKeys(bytes) ==
        OmniBroadcastCacheRpc.cacheKeys(Plan.parseFrom(bytes)))
    }
    assert(OmniBroadcastCacheRpc.scanCacheKeys(planOf(outer).toByteArray) == Set(
      "omni-bhj:app-1:42:exchange-1#join-a", "omni-bhj:app-1:42:exchange-2#join-b"))
    assert(OmniBroadcastCacheRpc.scanCacheKeys(planOf(shuffled).toByteArray).isEmpty)
  }

  test("falls back to parsing when a key line is not laid out as expected") {
    val optimization = StringValue.newBuilder()
      .setValue("JoinParameters:buildHashTableId=omni-bhj:app:7:exchange#sig")
      .build()
    val join = JoinRel.newBuilder()
      .setAdvancedExtension(AdvancedExtension.newBuilder()
        .setOptimization(ProtoAny.pack(optimization, "")))
      .build()
    val bytes = planOf(join).toByteArray
    val parsedBefore = OmniBroadcastCacheRpc.executorRegistrationSavings._2
    assert(OmniBroadcastCacheRpc.scanCacheKeys(bytes) ==
      OmniBroadcastCacheRpc.cacheKeys(Plan.parseFrom(bytes)))
    assert(OmniBroadcastCacheRpc.executorRegistrationSavings._2 == parsedBefore + 1)
  }

  test("an executor asks the driver once per key without parsing the plan") {
    val conf = new SparkConf(false)
      .setMaster("local[1]")
      .setAppName("omni-broadcast-cache-rpc-once")
      .set("spark.ui.enabled", "false")
    val sc = new SparkContext(conf)
    try {
      holderAsks.set(0)
      OmniBroadcastCacheRpc.startExecutor(new CountingPluginContext(conf))
      val (asksBefore, hitsBefore) = OmniBroadcastCacheRpc.executorRegistrationSavings
      val acceptedBefore = OmniBroadcastCacheRpc.executorRegistrationCounts._2
      sc.setLocalProperty(SQLExecution.EXECUTION_ID_KEY, "42")
      // Every task deserializes its own copy of the plan bytes, as Spark tasks do.
      val bytes = planWithKey("omni-bhj:app:42:exchange#signature").toByteArray
      sc.parallelize(1 to 4, 4).foreach(_ => OmniBroadcastCacheRpc.registerPlan(bytes))
      val (asksAfter, hitsAfter) = OmniBroadcastCacheRpc.executorRegistrationSavings
      assert(holderAsks.get() == 1)
      assert(OmniBroadcastCacheRpc.executorRegistrationCounts._2 - acceptedBefore == 1)
      assert(asksAfter - asksBefore == 3)
      assert(hitsAfter == hitsBefore, "well-formed plans must not be parsed")
    } finally {
      OmniBroadcastCacheRpc.stopExecutor()
      sc.stop()
    }
  }

  test("execution retirement reaches a holder and rejects late registration") {
    import OmniBroadcastCacheRpc._

    val conf = new SparkConf(false)
      .setMaster("local[1]")
      .setAppName("omni-broadcast-cache-rpc")
      .set("spark.ui.enabled", "false")
    val sc = new SparkContext(conf)
    val rpcEnv = SparkEnv.get.rpcEnv
    val acknowledged = new CountDownLatch(1)
    val endpoint = new RpcEndpoint {
      override val rpcEnv: RpcEnv = SparkEnv.get.rpcEnv
      override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
        case RetireExecution("42", prefixes) =>
          assert(prefixes == Seq("omni-bhj:app:42:exchange"))
          acknowledged.countDown()
          context.reply(java.lang.Boolean.TRUE)
      }
    }
    val ref = rpcEnv.setupEndpoint("omni-broadcast-cache-test-" + UUID.randomUUID(), endpoint)
    try {
      startDriver(sc)
      openExecution("42")
      val uri = RpcEndpointAddress(rpcEnv.address, ref.name).toString
      val executor = RegisterExecutor("test-executor", "incarnation-1", uri)
      val holder = RegisterHolder(
        "42", "omni-bhj:app:42:exchange#signature", "test-executor", "incarnation-1")
      assert(onDriverMessage(executor).contains(java.lang.Boolean.TRUE))
      assert(onDriverMessage(holder).contains(java.lang.Boolean.TRUE))

      retireExecution("42")
      assert(acknowledged.await(10, TimeUnit.SECONDS))
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
      while (cleanupAcks == 0 && System.nanoTime() < deadline) {
        Thread.sleep(10)
      }
      assert(cleanupAcks == 1)
      assert(cleanupFailures == 0)
      assert(onDriverMessage(holder).contains(java.lang.Boolean.FALSE))
    } finally {
      stopDriver()
      rpcEnv.stop(ref)
      sc.stop()
    }
  }
}
