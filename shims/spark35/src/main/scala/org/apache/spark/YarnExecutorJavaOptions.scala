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
package org.apache.spark

import org.apache.gluten.config.GlutenConfig._
import org.apache.spark.internal.config.{EXECUTOR_CORES, EXECUTOR_JAVA_OPTIONS}
import org.apache.spark.internal.config.{EXECUTOR_CORES, EXECUTOR_JAVA_OPTIONS}
import org.apache.spark.util.Utils

object YarnExecutorJavaOptions {
  def configure(conf: SparkConf): Unit = {
    if (
      !conf.get(YARN_EXECUTOR_ACTIVE_PROCESSOR_COUNT_ENABLED) ||
      !conf.getOption("spark.master").contains("yarn")) {
      return
    }

    val prefix = "-XX:ActiveProcessorCount="
    val hasProcessorCount = conf.get(EXECUTOR_JAVA_OPTIONS).exists {
      options => Utils.splitCommandString(options).exists(_.startsWith(prefix))
    }
    if (!hasProcessorCount) {
      val option = s"$prefix${conf.get(EXECUTOR_CORES)}"
      // Read only extra options here since the typed entry also prepends default options.
      val extraOptions = conf.get(EXECUTOR_JAVA_OPTIONS.key, "")
      conf.set(
        EXECUTOR_JAVA_OPTIONS.key,
        Seq(extraOptions, option).filter(_.nonEmpty).mkString(" "))
    }
  }
}
