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

import org.apache.commons.lang3.StringUtils
import org.apache.gluten.GlutenBuildInfo._
import org.apache.gluten.backendsapi.ListenerApi
import org.apache.gluten.component.Component
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.expression.UDFMappings
import org.apache.gluten.init.OmniNativeBackendInitializer
import org.apache.gluten.jni.JniLibLoader
import org.apache.gluten.udf.UdfJniWrapper
import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.api.plugin.PluginContext
import org.apache.spark.internal.Logging
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expression.UDFResolver
import org.apache.spark.sql.internal.GlutenConfigUtil
import org.apache.spark.util.{SparkDirectoryUtil, SparkResourceUtil, SparkShutdownManagerUtil}
import org.apache.gluten.datasources.OmniOrcFormatWriterInjects
import org.apache.gluten.datasources.parquet.OmniParquetFormatWriterInjects
import org.apache.gluten.datasources.text.OmniTextFormatWriterInjects
import org.apache.gluten.execution.datasource.GlutenFormatFactory
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.spark.sql.execution.OmniColumnarCachedBatchSerializer
import org.apache.gluten.vectorized.OmniNativePlanEvaluator.destroyNative
import org.apache.spark.sql.execution.datasources.OmniGlutenWriterColumnarRules
import java.util.concurrent.atomic.AtomicBoolean
import scala.util.control.NonFatal
import scala.util.matching.Regex

class OmniListenerApi extends ListenerApi with Logging {

  import OmniListenerApi._

  override def onDriverStart(sc: SparkContext, pc: PluginContext): Unit = {
    val conf = pc.conf()
    SparkShimLoader.getSparkShims.configureExecutorJavaOptions(conf)
    setBuildInfoConfigs(conf)
    val warmup = GlutenConfig.OMNI_HIVE_METASTORE_WARMUP_ENABLED
    if (conf.getBoolean(warmup.key, warmup.defaultValue.get)) {
      registerHiveMetastoreWarmup(sc)
    }
    // Static initializers for driver.
    if (!driverInitialized.compareAndSet(false, true)) {
      // Make sure we call the static initializers only once.
      logInfo(
        "Skip rerunning static initializers since they are only supposed to run once." +
          " You see this message probably because you are creating a new SparkSession.")
      return
    }
    SparkDirectoryUtil.init(conf)
    UDFResolver.resolveUdfConf(conf, isDriver = true)
    initialize(conf, isDriver = true)
    UdfJniWrapper.registerFunctionSignatures()
    // Spark resolves the table cache serializer once per JVM, register it before any table is cached.
    OmniColumnarCachedBatchSerializer.register(conf)
  }

  private def registerHiveMetastoreWarmup(sc: SparkContext): Unit = {
    sc.addSparkListener(new SparkListener {
      private var scheduled = false

      override def onJobStart(event: SparkListenerJobStart): Unit = {
        if (scheduled) {
          return
        }
        // The DriverPlugin can start before the application creates its SparkSession.
        SparkSession.getDefaultSession.filter(_.sparkContext eq sc).foreach { session =>
          scheduled = true
          val worker = new Thread(
            () => {
              try {
                sc.removeSparkListener(this)
                if (!sc.isStopped &&
                    session.conf.get("spark.sql.catalogImplementation") == "hive") {
                  val start = System.nanoTime()
                  logInfo("Starting asynchronous Hive metastore warmup")
                  val defaultExists = session.catalog.databaseExists("default")
                  val elapsedMs = (System.nanoTime() - start) / 1000000
                  logInfo(
                    s"Hive metastore warmup completed in ${elapsedMs} ms, " +
                      s"default database exists: $defaultExists")
                }
              } catch {
                case NonFatal(e) => logWarning("Asynchronous Hive metastore warmup failed", e)
              }
            },
            "gluten-omni-hive-metastore-warmup")
          worker.setDaemon(true)
          worker.start()
        }
      }
    })
  }

  private def setBuildInfoConfigs(conf: SparkConf): Unit = {
    conf.set("spark.gluten.branch", BRANCH)
    conf.set("spark.gluten.revision", REVISION)
    conf.set("spark.gluten.revisionTime", REVISION_TIME)
    conf.set("spark.gluten.buildTime", BUILD_DATE)

    Component.sorted().foreach {
      component =>
        val buildInfo = component.buildInfo()
        val prefix = s"spark.gluten.${buildInfo.name}"
        conf.set(s"$prefix.branch", buildInfo.branch)
        conf.set(s"$prefix.revision", buildInfo.revision)
        conf.set(s"$prefix.revisionTime", buildInfo.revisionTime)
    }
  }

  override def onExecutorStart(pc: PluginContext): Unit = {
    val conf = pc.conf()

    // Static initializers for executor.
    if (!executorInitialized.compareAndSet(false, true)) {
      // Make sure we call the static initializers only once.
      logInfo(
        "Skip rerunning static initializers since they are only supposed to run once." +
          " You see this message probably because you are creating a new SparkSession.")
      return
    }
    if (inLocalMode(conf)) {
      // Don't do static initializations from executor side in local mode.
      // Driver already did that.
      logInfo(
        "Gluten is running with Spark local mode. Skip running static initializer for executor.")
      return
    }

    SparkDirectoryUtil.init(conf)
    UDFResolver.resolveUdfConf(conf, isDriver = false)
    initialize(conf, isDriver = false)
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

    if (!shutdownHookAdded) {
      SparkShutdownManagerUtil.addHookForLibUnloading(() => destroyNative())
      shutdownHookAdded = true
    }
  }
}

object OmniListenerApi {
  // TODO: Implement graceful shutdown and remove these flags.
  //  As spark conf may change when active Spark session is recreated.
  private val driverInitialized: AtomicBoolean = new AtomicBoolean(false)
  private val executorInitialized: AtomicBoolean = new AtomicBoolean(false)
  private var shutdownHookAdded: Boolean = false

  private def inLocalMode(conf: SparkConf): Boolean = {
    SparkResourceUtil.isLocalMaster(conf)
  }
}
