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
package org.apache.gluten.sql.shims.spark35

import org.apache.spark.SparkConf

import org.scalatest.funsuite.AnyFunSuite

class Spark35ExecutorJavaOptionsSuite extends AnyFunSuite {
  private val extraOptionsKey = "spark.executor.extraJavaOptions"
  private val defaultOptionsKey = "spark.executor.defaultJavaOptions"
  private val shims = new Spark35Shims
  private def yarnConf: SparkConf = new SparkConf(false).setMaster("yarn")

  test("append the configured executor core count once and preserve existing options") {
    val existingOptions = """-XX:+UseG1GC "-Dlabel=-XX:ActiveProcessorCount=2 test""""
    val conf = yarnConf.set("spark.executor.cores", "8").set(extraOptionsKey, existingOptions)
    shims.configureExecutorJavaOptions(conf)
    shims.configureExecutorJavaOptions(conf)
    assert(conf.get(extraOptionsKey) == s"$existingOptions -XX:ActiveProcessorCount=8")
  }

  test("preserve an explicit executor processor count") {
    val existingOptions = """-XX:+UseG1GC "-XX:ActiveProcessorCount=4""""
    val conf = yarnConf.set("spark.executor.cores", "8").set(extraOptionsKey, existingOptions)
    shims.configureExecutorJavaOptions(conf)
    assert(conf.get(extraOptionsKey) == existingOptions)
  }

  test("preserve an explicit processor count in the default Java options") {
    val conf = yarnConf
      .set(defaultOptionsKey, "-XX:ActiveProcessorCount=4")
      .set(extraOptionsKey, "-XX:+UseG1GC")
    shims.configureExecutorJavaOptions(conf)
    assert(conf.get(extraOptionsKey) == "-XX:+UseG1GC")
  }

  test("use Spark's default executor core count when none is configured") {
    val conf = yarnConf.set(defaultOptionsKey, "-XX:+UseG1GC")
    shims.configureExecutorJavaOptions(conf)
    assert(conf.get(extraOptionsKey) == "-XX:ActiveProcessorCount=1")
  }

  test("leave non-YARN executor options unset") {
    val conf = new SparkConf(false).setMaster("local[8]").set("spark.executor.cores", "8")
    shims.configureExecutorJavaOptions(conf)
    assert(!conf.contains(extraOptionsKey))
  }
}
