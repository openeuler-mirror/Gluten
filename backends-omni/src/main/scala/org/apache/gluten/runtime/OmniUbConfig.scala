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

import org.apache.spark.SparkEnv
import org.apache.spark.network.util.JavaUtils
import org.apache.spark.sql.internal.SQLConf

import java.util.Locale

/** The pool limit belongs to the application. Permissions belong to this SQL execution. */
final case class OmniUbConfig private (
    poolBytes: Long,
    borrow: String,
    sharedBhj: Boolean,
    nonCache: Boolean) {

  def enabled: Boolean = borrow.nonEmpty || sharedBhj

  // getOmniConf also includes raw "omni" keys. Replace those values with this validated
  // snapshot, including explicit empty lists that override application defaults.
  def writeTo(conf: java.util.Map[String, String]): Unit = {
    conf.remove(OmniUbConfig.Spill)
    conf.remove(OmniUbConfig.MultiDomain)
    if (this ne OmniUbConfig.Disabled) {
      conf.put(OmniUbConfig.PoolSize, poolBytes.toString)
      conf.put(OmniUbConfig.Borrow, borrow)
      conf.put(OmniUbConfig.SharedBhj, sharedBhj.toString)
    }
  }
}

object OmniUbConfig {
  val PoolSize = "spark.omni.ub.pool.size"
  val Borrow = "spark.omni.ub.borrow.operators"
  val Spill = "spark.omni.ub.spill.operators"
  val SharedBhj = "spark.omni.ub.sharedBhj.enabled"
  val MultiDomain = "spark.omni.ub.sharedBhj.multiDomain.enabled"
  // The existing writer option is only meaningful for an explicitly enabled shared broadcast.
  val NonCache = "spark.gluten.sql.columnar.backend.omni.broadcast.sharedMemory.nonCache.enabled"
  val Disabled: OmniUbConfig = OmniUbConfig(0L, "", sharedBhj = false, nonCache = false)

  private val supported = Set("hashjoin", "hashagg")

  private def operators(key: String, raw: String): String = {
    if (raw.trim.isEmpty) return ""
    val names = raw.split(",", -1).map(_.trim.toLowerCase(Locale.ROOT))
    names.foreach(n => require(supported.contains(n),
      s"Invalid $key entry '$n'. Expected hashjoin or hashagg"))
    names.distinct.mkString(",")
  }

  private def bytes(value: String): Long = try {
    val size = JavaUtils.byteStringAsBytes(value)
    require(size >= 0 && !value.startsWith("-"), s"$PoolSize must be nonnegative")
    size
  } catch {
    case e: NumberFormatException =>
      throw new IllegalArgumentException(s"Invalid $PoolSize '$value'. Use 16g or bytes", e)
  }

  private def flag(key: String, raw: Option[String]): Boolean =
    raw.getOrElse("false").trim.toLowerCase(Locale.ROOT) match {
      case "true" => true
      case "false" => false
      case value => throw new IllegalArgumentException(s"$key must be true or false, got '$value'")
    }

  /** Neither the driver nor an executor may enlarge the process limit via SET. */
  def parse(
      application: String => Option[String],
      session: String => Option[String]): OmniUbConfig = {
    def setting(key: String): Option[String] = session(key).orElse(application(key))
    val (limit, overrideSize) = (application(PoolSize), session(PoolSize))
    val (borrow, spill, shared) = (setting(Borrow), setting(Spill), setting(SharedBhj))
    spill.foreach { v =>
      require(v.trim.isEmpty,
        s"$Spill is no longer supported (got '${v.trim}'). Remove it or set it to empty")
    }
    if (limit.isEmpty && overrideSize.isEmpty && borrow.isEmpty && shared.isEmpty) return Disabled
    val size = limit.getOrElse("0").trim.toLowerCase(Locale.ROOT)
    val poolBytes = bytes(size)
    overrideSize.foreach { v =>
      require(v == size || bytes(v.trim) == poolBytes,
        s"$PoolSize is fixed at Spark startup ($size), cannot change it to '$v'")
    }
    val sharedBhj = flag(SharedBhj, shared)
    if (sharedBhj) {
      val appMulti = flag(MultiDomain, application(MultiDomain))
      val sessionMulti = flag(MultiDomain, session(MultiDomain))
      require(!appMulti && !sessionMulti,
        s"$MultiDomain=true is not supported in this single-domain shared BHJ build; " +
          s"disable $MultiDomain to avoid cross-domain misconfiguration")
    }
    val config = OmniUbConfig(poolBytes, operators(Borrow, borrow.getOrElse("")),
      sharedBhj, sharedBhj && flag(NonCache, setting(NonCache)))
    require(!config.enabled || poolBytes > 0, s"UB requires a positive $PoolSize at Spark startup")
    config
  }

  /** Read the same SQL properties as OmniRuntime, including on the broadcast exchange thread. */
  def current: OmniUbConfig = {
    val env = SparkEnv.get
    val sql = SQLConf.get
    parse(key => Option(env).flatMap(_.conf.getOption(key)),
      key => Option(sql.getConfString(key, null)))
  }
}
