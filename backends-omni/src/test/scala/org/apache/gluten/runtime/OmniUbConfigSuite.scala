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
package org.apache.gluten.runtime

import org.apache.gluten.backendsapi.omni.OmniListenerApi
import org.apache.gluten.config.GlutenConfig
import org.scalatest.funsuite.AnyFunSuite

class OmniUbConfigSuite extends AnyFunSuite {
  import OmniUbConfig._

  private val empty = Map.empty[String, String]
  private val app = Map(PoolSize -> "16g")

  private def snapshot(application: Map[String, String], session: Map[String, String]) = {
    val native = GlutenConfig.getOmniConf("omni", application ++ session)
    parse(application.get, session.get).writeTo(native)
    native
  }

  private def assertDefaultWithoutUbKeys(conf: java.util.Map[String, String]): Unit = {
    val baseline = GlutenConfig.getOmniConf("omni", empty)
    assert(conf == baseline)
    val it = conf.keySet().iterator()
    while (it.hasNext) {
      val key = it.next()
      assert(!key.startsWith("spark.omni.ub."), s"unexpected UB key: $key")
    }
  }

  test("defaults do not add UB keys and setting a limit grants no permissions") {
    assertDefaultWithoutUbKeys(snapshot(empty, empty))
    assert(!parse(app.get, empty.get).enabled)
    assert(parse(Map(PoolSize -> "6442450944").get, empty.get).poolBytes == (6L << 30))
    assert(snapshot(app, empty).get(PoolSize) == (16L << 30).toString)
  }

  test("non-cache is an optional writer mode and never enables the pool by itself") {
    val previous = Map(NonCache -> "true")
    assert(!parse(previous.get, empty.get).enabled)
    assert(!parse((app ++ previous).get, empty.get).nonCache)
    val enabled = app ++ previous + (SharedBhj -> "true")
    assert(parse(enabled.get, empty.get).nonCache)
    assert(!parse(enabled.get, Map(NonCache -> "false").get).nonCache)
    assert(!parse(enabled.get, Map(SharedBhj -> "false").get).nonCache)
    intercept[IllegalArgumentException](parse(enabled.get, Map(NonCache -> "on").get))
  }

  test("legacy shared-memory controls cannot enable sharing and multi-domain is explicitly rejected") {
    val old = "spark.gluten.sql.columnar.backend.omni.broadcast.sharedMemory."
    val legacy = Map(old + "enabled" -> "true", old + "maxBytes" -> "1g")
    assert(parse(legacy.get, empty.get) eq Disabled)
    assert(parse(Map(MultiDomain -> "true").get, empty.get) eq Disabled)
    val strict = app ++ legacy + (SharedBhj -> "true")
    val strictConfig = parse(strict.get, empty.get)
    assert(strictConfig.sharedBhj && strictConfig.poolBytes == (16L << 30))
    assert(strictConfig.borrow.isEmpty)
    assert(parse((strict + (MultiDomain -> "false")).get, Map(MultiDomain -> "false").get).sharedBhj)
    intercept[IllegalArgumentException] {
      parse((strict + (MultiDomain -> "true")).get, empty.get)
    }
    intercept[IllegalArgumentException] {
      parse(strict.get, Map(MultiDomain -> "true").get)
    }
    intercept[IllegalArgumentException] {
      parse((app + (MultiDomain -> "true")).get, Map(SharedBhj -> "true").get)
    }
    intercept[IllegalArgumentException] {
      parse(strict.get, Map(MultiDomain -> "yes").get)
    }
    intercept[IllegalArgumentException] {
      parse((strict + (MultiDomain -> " TrUe ")).get, Map(MultiDomain -> "false").get)
    }
    assert(!parse((strict + (MultiDomain -> "true")).get, Map(SharedBhj -> "false").get).sharedBhj)
    val native = new java.util.HashMap[String, String]()
    native.put(MultiDomain, "false")
    strictConfig.writeTo(native)
    assert(!native.containsKey(MultiDomain) && native.get(SharedBhj) == "true")
    val appOnly = snapshot(Map(MultiDomain -> "true"), empty)
    assert(!appOnly.containsKey(MultiDomain))
    val sessionOnly = snapshot(empty, Map(MultiDomain -> "true"))
    assert(!sessionOnly.containsKey(MultiDomain))
  }

  test("one executor can run different policies without modifying earlier snapshots") {
    val defaults = app ++ Map(Borrow -> "HashJoin", SharedBhj -> "true")
    val first = snapshot(
      defaults, Map(Borrow -> "HashAgg, hashjoin,hashagg", SharedBhj -> "false"))
    val second = snapshot(defaults, Map(Borrow -> ""))
    assert(first.get(Borrow) == "hashagg,hashjoin" && !first.containsKey(Spill))
    assert(first.get(SharedBhj) == "false")
    assert(second.get(Borrow) == "" && !second.containsKey(Spill))
    assert(second.get(SharedBhj) == "true")
    val cleared = snapshot(app + (Spill -> "hashagg"), Map(Spill -> ""))
    assert(!cleared.containsKey(Spill))
    assert(!parse(app.get, Map(Borrow -> "hashjoin").get).sharedBhj)
    val shared = snapshot(app, Map(SharedBhj -> "true"))
    assert(shared.get(Borrow) == "" && !shared.containsKey(Spill))
    assert(shared.get(SharedBhj) == "true")
  }

  test("shared-only and mixed queries use the same startup cap without sharing permissions") {
    val startup = Map(PoolSize -> "6g")
    val shared = parse(startup.get, Map(SharedBhj -> "true").get)
    val mixed = parse(startup.get, Map(PoolSize -> "6442450944", SharedBhj -> "true",
      Borrow -> "hashjoin,hashagg").get)
    assert(shared.sharedBhj && shared.borrow.isEmpty)
    assert(shared.poolBytes == (6L << 30) && mixed.poolBytes == shared.poolBytes)
    assert(mixed.sharedBhj && mixed.borrow == "hashjoin,hashagg")
    assert(!parse(startup.get, empty.get).enabled)
  }

  test("reject bad operators, removed sort/window/spill, invalid limits, missing capacity and ambiguous switches") {
    Seq(Map(Borrow -> "hashagg,,hashjoin"), Map(Borrow -> "sort"), Map(Borrow -> "window"),
      Map(Borrow -> "Sort,hashagg"), Map(Spill -> "hashagg"), Map(Spill -> "sort"),
      Map(Spill -> "shuffle"), Map(Spill -> "*"), Map(Spill -> "none"),
      Map(SharedBhj -> "yes"), Map(PoolSize -> "32g")).foreach { session =>
      intercept[IllegalArgumentException](snapshot(app, session))
    }
    Seq(Map(PoolSize -> "-1"), Map(PoolSize -> "3.2g"), Map(Borrow -> "hashagg"),
      Map(PoolSize -> "16g", Borrow -> "sort"), Map(PoolSize -> "16g", Borrow -> "window"),
      Map(Spill -> "window"), Map(PoolSize -> "16g", Spill -> "hashagg"),
      Map(SharedBhj -> "true")).foreach { application =>
      intercept[IllegalArgumentException](snapshot(application, empty))
    }
    assertDefaultWithoutUbKeys(snapshot(empty, Map(Spill -> "   ")))
  }

  test("listener native shutdown isolates LinkageError and never destroys JNI when capability is unknown") {
    // 1. OFF path never touches UB JNI and destroys native once.
    var destroyed = 0
    OmniListenerApi.shutdownNativeWith(
      stopAdmission = () => (),
      sharedStarted = () => false,
      drainBroadcasts = () => fail("no shared broadcast"),
      mayHaveUsedUb = () => false,
      shutdownUb = () => fail("OFF path must not touch UB JNI"),
      destroy = () => destroyed += 1)
    assert(destroyed == 1)

    // 2. Stats-only LinkageError degrades cleanly and still allows destroy when shutdown succeeds.
    assert(OmniListenerApi.shutdownUbWith(
      statsSummary = () => throw new UnsatisfiedLinkError("stats missing"),
      needsShutdown = () => true,
      shutdownForExit = () => true))

    // 3. Shutdown capability LinkageError retains JNI (never calls destroy).
    var destroyedOnLinkage = 0
    OmniListenerApi.shutdownNativeWith(
      stopAdmission = () => (),
      sharedStarted = () => false,
      drainBroadcasts = () => true,
      mayHaveUsedUb = () => true,
      shutdownUb = () => OmniListenerApi.shutdownUbWith(
        statsSummary = () => "ok",
        needsShutdown = () => throw new NoSuchMethodError("needsShutdownOnExit"),
        shutdownForExit = () => fail("unreachable")),
      destroy = () => destroyedOnLinkage += 1)
    assert(destroyedOnLinkage == 0)

    // 4. shutdownUbsMemForExit LinkageError also retains JNI.
    OmniListenerApi.shutdownNativeWith(
      stopAdmission = () => (),
      sharedStarted = () => false,
      drainBroadcasts = () => true,
      mayHaveUsedUb = () => true,
      shutdownUb = () => OmniListenerApi.shutdownUbWith(
        statsSummary = () => "ok",
        needsShutdown = () => true,
        shutdownForExit = () => throw new UnsatisfiedLinkError("shutdownUbsMemForExit")),
      destroy = () => destroyedOnLinkage += 1)
    assert(destroyedOnLinkage == 0)

    // 5. Confirmed no-shutdown-needed destroys native once.
    var destroyedClean = 0
    OmniListenerApi.shutdownNativeWith(
      stopAdmission = () => (),
      sharedStarted = () => false,
      drainBroadcasts = () => true,
      mayHaveUsedUb = () => true,
      shutdownUb = () => OmniListenerApi.shutdownUbWith(
        statsSummary = () => "ok",
        needsShutdown = () => false,
        shutdownForExit = () => fail("not needed")),
      destroy = () => destroyedClean += 1)
    assert(destroyedClean == 1)
  }
}
