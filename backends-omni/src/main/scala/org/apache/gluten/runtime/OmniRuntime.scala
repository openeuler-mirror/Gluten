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

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.exception.GlutenException
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.gluten.utils.ConfigUtil

import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.internal.{GlutenConfigUtil, SQLConf}
import org.apache.spark.task.TaskResource

import org.slf4j.LoggerFactory

import java.util.TimeZone
import java.util.concurrent.atomic.AtomicBoolean

trait OmniRuntime {
  def getHandle(): Long
}

object OmniRuntime {
  private[runtime] def putLegacyTimeConf(
      conf: java.util.Map[String, String],
      sqlConf: SQLConf,
      sparkVersion: String,
      jvmZone: TimeZone): Unit = {
    val policy = sqlConf.legacyTimeParserPolicy.toString
    // SPARK-49065 changed LEGACY calendar rebasing in 3.5.2. SparkShimLoader
    // supplies the numeric major.minor.patch version without vendor suffixes.
    val Array(major, minor, patch) = sparkVersion.split('.').map(_.toInt)
    val useSessionZone = major > 3 || (major == 3 && (minor > 5 || (minor == 5 && patch >= 2)))
    val rebaseZone = if (useSessionZone && policy == "LEGACY") {
      DateTimeUtils.getTimeZone(sqlConf.sessionLocalTimeZone)
    } else {
      jvmZone
    }
    // Native LEGACY parsing and formatting consume this pair as the rebase
    // zone. Keep the existing wire keys and leave the JVM default untouched.
    conf.put("spark.sql.legacy.timeParserPolicy", policy)
    conf.put("spark.gluten.sql.omni.jvmTimeZone", rebaseZone.toZoneId.getId)
    conf.put("spark.gluten.sql.omni.jvmRawOffsetSeconds", (rebaseZone.getRawOffset / 1000).toString)
  }

  private[runtime] def apply(backendName: String, name: String): OmniRuntime with TaskResource = {
    new RuntimeImpl(backendName, name)
  }

  private class RuntimeImpl(backendName: String, name: String) extends OmniRuntime with TaskResource {
    private val LOGGER = LoggerFactory.getLogger(classOf[OmniRuntime])

    private def nativeSessionConf(): Array[Byte] = {
      val sqlConf = SQLConf.get
      val conf = GlutenConfig
        .getOmniConf(backendName, GlutenConfigUtil.parseConfig(sqlConf.getAllConfs))
      putLegacyTimeConf(conf, sqlConf, SparkShimLoader.getSparkVersion, TimeZone.getDefault)
      ConfigUtil.serialize(conf)
    }

    private val handle = OmniRuntimeJniWrapper.createRuntime(
      backendName,
      -1,
      nativeSessionConf()
    )

    private val released: AtomicBoolean = new AtomicBoolean(false)

    override def getHandle(): Long = handle

    override def release(): Unit = {
      if (!released.compareAndSet(false, true)) {
        throw new GlutenException(
          s"Runtime instance already released: $handle, ${resourceName()}, ${priority()}")
      }
      OmniRuntimeJniWrapper.releaseRuntime(handle)

    }

    override def priority(): Int = 20

    override def resourceName(): String = s"runtime"
  }
}
