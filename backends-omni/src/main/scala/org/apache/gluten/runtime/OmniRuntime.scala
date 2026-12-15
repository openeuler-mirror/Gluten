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
import org.apache.gluten.utils.ConfigUtil

import org.apache.spark.sql.internal.{GlutenConfigUtil, SQLConf}
import org.apache.spark.task.TaskResource

import org.slf4j.LoggerFactory

import java.util.TimeZone
import java.util.concurrent.atomic.AtomicBoolean

trait OmniRuntime {
  def getHandle(): Long
}

object OmniRuntime {
  private[runtime] def apply(backendName: String, name: String): OmniRuntime with TaskResource = {
    new RuntimeImpl(backendName, name)
  }

  private class RuntimeImpl(backendName: String, name: String) extends OmniRuntime with TaskResource {
    private val LOGGER = LoggerFactory.getLogger(classOf[OmniRuntime])

    private def nativeSessionConf(): Array[Byte] = {
      val conf = GlutenConfig
        .getOmniConf(backendName, GlutenConfigUtil.parseConfig(SQLConf.get.getAllConfs))
      // Spark's legacy parser rebases timestamps in the executor JVM's default time zone.
      val jvmTimeZone = TimeZone.getDefault
      conf.put("spark.gluten.sql.omni.jvmTimeZone", jvmTimeZone.toZoneId.getId)
      conf.put("spark.gluten.sql.omni.jvmRawOffsetSeconds", (jvmTimeZone.getRawOffset / 1000).toString)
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
