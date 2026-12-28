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
package org.apache.gluten.backendsapi.omni

import nova.hetu.omniruntime.memory.RemoteMemoryManager
import org.apache.commons.lang3.StringUtils
import org.apache.gluten.backendsapi.ListenerApi
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.expression.UDFMappings
import org.apache.gluten.init.OmniNativeBackendInitializer
import org.apache.gluten.runtime.{OmniRuntime, OmniUbConfig}
import org.apache.spark.memory.OmniBroadcastStorageTarget
import org.apache.gluten.jni.JniLibLoader
import org.apache.gluten.udf.UdfJniWrapper
import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.api.plugin.PluginContext
import org.apache.spark.internal.Logging
import org.apache.spark.sql.expression.UDFResolver
import org.apache.spark.sql.internal.GlutenConfigUtil
import org.apache.spark.util.{SparkDirectoryUtil, SparkResourceUtil, SparkShutdownManagerUtil}
import org.apache.gluten.datasources.OmniOrcFormatWriterInjects
import org.apache.gluten.datasources.parquet.OmniParquetFormatWriterInjects
import org.apache.gluten.datasources.text.OmniTextFormatWriterInjects
import org.apache.gluten.execution.datasource.GlutenFormatFactory
import org.apache.gluten.vectorized.OmniNativePlanEvaluator.destroyNative
import org.apache.spark.sql.execution.datasources.OmniGlutenWriterColumnarRules
import org.apache.spark.sql.execution.OmniSharedBroadcastManager
import org.apache.spark.sql.execution.omni.OmniBroadcastCacheRpc
import java.util.concurrent.atomic.AtomicBoolean
import scala.util.control.NonFatal
import scala.util.matching.Regex

class OmniListenerApi extends ListenerApi with Logging {

  import OmniListenerApi._

  override def onDriverStart(sc: SparkContext, pc: PluginContext): Unit = {
    val conf = pc.conf()
    if (driverInitialized.compareAndSet(false, true)) {
      SparkDirectoryUtil.init(conf)
      UDFResolver.resolveUdfConf(conf, isDriver = true)
      initialize(conf, isDriver = true)
      UdfJniWrapper.registerFunctionSignatures()
    } else {
      logInfo(
        "Skip rerunning static initializers since they are only supposed to run once." +
          " You see this message probably because you are creating a new SparkSession.")
    }
    // The coordinator follows each SparkContext even when native/UDF static
    // initialization was already completed in this JVM.
    if (buildHashTableOncePerExecutor(conf)) {
      OmniBroadcastCacheRpc.startDriver(sc)
    }
    if (conf.contains(OmniUbConfig.PoolSize)) OmniSharedBroadcastManager.onPluginStart()
  }

  override def onExecutorStart(pc: PluginContext): Unit = {
    val conf = pc.conf()

    val firstInitialization = executorInitialized.compareAndSet(false, true)
    if (!firstInitialization) {
      logInfo(
        "Skip rerunning static initializers since they are only supposed to run once." +
          " You see this message probably because you are creating a new SparkSession.")
    }
    if (firstInitialization && inLocalMode(conf)) {
      logInfo(
        "Gluten is running with Spark local mode. Skip running static initializer for executor.")
    } else if (firstInitialization) {
      SparkDirectoryUtil.init(conf)
      // Executors run native UDAF code, so they must load the UDF/UDAF configuration.
      UDFResolver.resolveUdfConf(conf, isDriver = false)
      initialize(conf, isDriver = false)
    }
    // Cache storage and RPC endpoint are SparkContext-scoped, also in local mode.
    startBroadcastCache(conf, pc)
    if (conf.contains(OmniUbConfig.PoolSize)) OmniSharedBroadcastManager.onPluginStart()
  }

  override def onDriverMessage(message: AnyRef): Option[AnyRef] = {
    OmniBroadcastCacheRpc.onDriverMessage(message)
  }

  // BHJ hash-table reuse: explicit spark.gluten.omni.buildHashTableOncePerExecutor.enabled wins,
  // unset follows spark.omni.stringview.enabled. Must match what native reads from the runtime
  // conf (GlutenConfig.getOmniConf applies the same resolver).
  private def buildHashTableOncePerExecutor(conf: SparkConf): Boolean =
    GlutenConfig.followsOmniStringView(
      conf.getOption, GlutenConfig.OMNI_BUILD_HASH_TABLE_ONCE_PER_EXECUTOR_KEY)

  private def startBroadcastCache(conf: SparkConf, pc: PluginContext): Unit = {
    val enabled = buildHashTableOncePerExecutor(conf)
    logInfo(s"${GlutenConfig.OMNI_BUILD_HASH_TABLE_ONCE_PER_EXECUTOR_KEY} effective=$enabled " +
      s"(explicit=${conf.getOption(GlutenConfig.OMNI_BUILD_HASH_TABLE_ONCE_PER_EXECUTOR_KEY)}, " +
      s"stringview=${conf.getOption(GlutenConfig.OMNI_STRING_VIEW_ENABLED_KEY)})")
    if (!enabled) {
      return
    }
    initializeBroadcastCache(conf)
    try {
      OmniBroadcastCacheRpc.startExecutor(pc)
    } catch {
      case NonFatal(e) =>
        OmniNativeBackendInitializer.forBackend(OmniBackend.BACKEND_NAME)
          .shutdownBroadcastCache()
        throw e
    }
  }

  private def initializeBroadcastCache(conf: SparkConf): Unit = {
    if (!buildHashTableOncePerExecutor(conf)) {
      return
    }
    val maxBytes = conf.getSizeAsBytes(
      "spark.gluten.omni.broadcastCache.maxBytes",
      conf.get("spark.memory.offHeap.size", "1g"))
    val target = OmniBroadcastStorageTarget.forCurrentExecutor(maxBytes)
    OmniNativeBackendInitializer.forBackend(OmniBackend.BACKEND_NAME)
      .initializeBroadcastCache(target)
  }

  private def drainBroadcasts(): Boolean = {
    // Stop new mappings first. Releasing the cache drops its native vector pins before
    // the shared manager attempts unmap/ACK. Keep the Spark storage listener alive until then.
    OmniSharedBroadcastManager.stopAdmission()
    OmniNativeBackendInitializer.forBackend(OmniBackend.BACKEND_NAME)
      .shutdownBroadcastCache()
    OmniSharedBroadcastManager.shutdown()
  }

  override def onExecutorShutdown(): Unit = {
    if (!drainBroadcasts()) logWarning("Shared BHJ cleanup pending, retaining native resources")
    OmniBroadcastCacheRpc.stopExecutor()
    OmniBroadcastStorageTarget.clearCurrent()
  }

  override def onDriverShutdown(): Unit = {
    // The same JVM owns both plugins in local mode; shutdown is idempotent.
    onExecutorShutdown()
    OmniBroadcastCacheRpc.stopDriver()
  }

  private def replaceEnvVarsWithDefaults(input: String, defaultForMissing: String = ""): String = {
    val pattern: Regex = """\$\{([^}]+)\}""".r

    pattern.replaceAllIn(input, { m =>
      val envVarName = m.group(1)
      sys.env.getOrElse(envVarName, defaultForMissing)
    })
  }

  private def initialize(conf: SparkConf, isDriver: Boolean): Unit = {
    // Initial native backend with configurations.
    val parsed = GlutenConfigUtil.parseConfig(conf.getAll.toMap)

    val libPath = conf.get(GlutenConfig.GLUTEN_LIB_PATH, StringUtils.EMPTY)
    if (StringUtils.isBlank(libPath)) {
      throw new IllegalArgumentException(
        "Please set spark.gluten.sql.columnar.libpath to enable omni backend")
    }

    // Load supported hive/python/scala udfs
    UDFMappings.loadFromSparkConf(conf)

    if (isDriver) {
      JniLibLoader.loadFromPath(libPath)
    } else {
      val executorLibPath = conf.get(GlutenConfig.GLUTEN_EXECUTOR_LIB_PATH, libPath)
      val actualLibPath = replaceEnvVarsWithDefaults(executorLibPath)
      JniLibLoader.loadFromPath(actualLibPath)
    }
    // Inject backend-specific implementations to override spark classes.
    GlutenFormatFactory.register(
      new OmniOrcFormatWriterInjects(),
      new OmniParquetFormatWriterInjects(),
      new OmniTextFormatWriterInjects(),
      new org.apache.gluten.datasources.text.OmniCsvFormatWriterInjects())
    GlutenFormatFactory.injectPostRuleFactory(
      session => OmniGlutenWriterColumnarRules.NativeWritePostRule(session))
    OmniNativeBackendInitializer.forBackend(OmniBackend.BACKEND_NAME).initialize(parsed)
  }

  private def shutdownUb(): Boolean = OmniListenerApi.shutdownUbWith(
    () => RemoteMemoryManager.getRemoteMemoryStatsSummary(),
    () => RemoteMemoryManager.needsShutdownOnExit(),
    () => RemoteMemoryManager.shutdownUbsMemForExit())

  private def shutdownNative(): Unit = OmniListenerApi.shutdownNativeWith(
    () => OmniSharedBroadcastManager.stopAdmission(),
    () => OmniSharedBroadcastManager.wasStarted,
    () => drainBroadcasts(),
    () => OmniRuntime.mayHaveUsedUb,
    () => shutdownUb(),
    () => destroyNative())

  if (shutdownHookAdded.compareAndSet(false, true)) {
    try SparkShutdownManagerUtil.addHookForLibUnloading(() => shutdownNative())
    catch {
      case failure: Throwable =>
        shutdownHookAdded.set(false)
        throw failure
    }
  }
}

object OmniListenerApi extends Logging {
  // TODO: Implement graceful shutdown and remove these flags.
  //  As spark conf may change when active Spark session is recreated.
  private val driverInitialized: AtomicBoolean = new AtomicBoolean(false)
  private val executorInitialized: AtomicBoolean = new AtomicBoolean(false)
  private val shutdownHookAdded = new AtomicBoolean(false)

  private def inLocalMode(conf: SparkConf): Boolean = {
    SparkResourceUtil.isLocalMaster(conf)
  }

  private[gluten] def shutdownUbWith(
      statsSummary: () => String,
      needsShutdown: () => Boolean,
      shutdownForExit: () => Boolean): Boolean = {
    def stats(): String = try statsSummary() catch {
      case error: Throwable if error.isInstanceOf[LinkageError] || NonFatal(error) =>
        logWarning("UB stats unavailable during shutdown", error)
        val detail = if (error.isInstanceOf[LinkageError]) {
          s"${error.getClass.getSimpleName}: ${Option(error.getMessage).getOrElse("")}"
        } else {
          String.valueOf(error.getMessage)
        }
        s"stats unavailable: $detail"
    }
    val before = stats()
    val clean = try !needsShutdown() || shutdownForExit() catch {
      case error: Throwable if error.isInstanceOf[LinkageError] || NonFatal(error) =>
        val reason = if (error.isInstanceOf[LinkageError]) {
          "UB shutdown capability unavailable"
        } else "UB shutdown failed"
        logWarning(s"$reason, retaining JNI resources", error)
        false
    }
    logInfo(s"OmniRemoteMemory shutdown clean=$clean before=[$before] after=[${stats()}]")
    clean
  }

  private[gluten] def shutdownNativeWith(
      stopAdmission: () => Unit,
      sharedStarted: () => Boolean,
      drainBroadcasts: () => Boolean,
      mayHaveUsedUb: () => Boolean,
      shutdownUb: () => Boolean,
      destroy: () => Unit): Unit = try {
    // Avoid SDK class initialization on the OFF path, and never finalize over live owners.
    stopAdmission()
    val shared = sharedStarted()
    if (shared && !drainBroadcasts()) {
      logWarning("Shared BHJ shutdown pending, retaining JNI resources")
    } else if ((!shared && !mayHaveUsedUb()) || shutdownUb()) {
      destroy()
    } else {
      logWarning("UB shutdown pending, retaining JNI resources")
    }
  } catch {
    case error: LinkageError =>
      logWarning("Omni native shutdown capability unavailable, retaining JNI resources", error)
    case NonFatal(error) =>
      logWarning("Omni native shutdown did not complete", error)
  }
}
