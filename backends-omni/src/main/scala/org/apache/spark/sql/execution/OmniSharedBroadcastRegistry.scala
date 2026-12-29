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
package org.apache.spark.sql.execution

import scala.collection.mutable

/**
 * Driver-side ownership of named objects. Operations here only change bookkeeping.
 * The publisher serializes admission and performs the actual SDK calls outside this monitor.
 */
private[execution] final class OmniSharedBroadcastRegistry {
  private final class Owner(val name: String, val bytes: Long) {
    var broadcastId: Option[Long] = None
    var retired = false
    // A final ACK also fences an Acquire that timed out and arrived out of order.
    val consumers: mutable.Map[String, Boolean] = mutable.Map.empty
  }

  private val owners = mutable.Map.empty[String, Owner]
  // Keeping a Broadcast here would prevent Spark's ContextCleaner from ever releasing it.
  private val byBroadcast = mutable.Map.empty[Long, String]
  private val disconnected = mutable.Set.empty[String]
  // A removal can beat the first Acquire RPC, before any token has been registered.
  // Spark's executor events use driver timestamps. Do not let a stale removal displace
  // a newer registration with the same id.
  private val lastAdded = mutable.Map.empty[String, Long]
  private val removed = mutable.Map.empty[String, Long]
  private var ownedBytes = 0L

  def available(limit: Long, pendingBytes: Long): Long = synchronized {
    require(limit >= 0 && pendingBytes >= 0, "Invalid shared broadcast accounting")
    val remaining = math.max(0L, limit - ownedBytes)
    remaining - math.min(remaining, pendingBytes)
  }

  def add(id: String, name: String, bytes: Long, granted: Long): Unit = synchronized {
    require(!owners.contains(id) && name.nonEmpty, s"Invalid shared broadcast identity $id")
    require(bytes > 0 && bytes <= granted, "Invalid or over-budget shared broadcast")
    val total = Math.addExact(ownedBytes, bytes)
    owners.put(id, new Owner(name, bytes))
    ownedBytes = total
  }

  def published(id: String, broadcastId: Long): Unit = synchronized {
    val owner = owners(id)
    require(!owner.retired && owner.broadcastId.isEmpty && !byBroadcast.contains(broadcastId),
      s"Invalid shared broadcast publication $id ($broadcastId)")
    owner.broadcastId = Some(broadcastId)
    byBroadcast.put(broadcastId, id)
  }

  def retireBroadcast(broadcastId: Long): Unit = synchronized {
    byBroadcast.get(broadcastId).foreach(id => owners(id).retired = true)
  }

  def retire(id: String): Unit = synchronized {
    owners.get(id).foreach(_.retired = true)
  }

  def retireAll(): Unit = synchronized {
    owners.values.foreach(_.retired = true)
  }

  def acquire(id: String, name: String, consumer: String): Boolean = synchronized {
    owners.get(id).exists { owner =>
      val accepted = owner.broadcastId.isDefined && !owner.retired && owner.name == name &&
        !removed.contains(consumer.takeWhile(_ != ':')) && !disconnected.contains(consumer) &&
        !owner.consumers.get(consumer).contains(false)
      if (accepted) owner.consumers.update(consumer, true)
      accepted
    }
  }

  // Spark removal cannot prove that a process has unmapped its views. Fence known
  // incarnations, retain their ACK obligations and allow a replacement with a new UUID.
  def executorAdded(executorId: String, time: Long): Unit = synchronized {
    if (removed.get(executorId).forall(_ < time) && lastAdded.get(executorId).forall(_ <= time)) {
      lastAdded.update(executorId, time)
      removed.remove(executorId)
    }
  }

  def executorRemoved(executorId: String, time: Long = 0L): Vector[String] = synchronized {
    if (lastAdded.get(executorId).exists(_ > time) || removed.get(executorId).exists(_ >= time)) {
      Vector.empty
    } else {
      lastAdded.remove(executorId)
      removed.update(executorId, time)
      val prefix = executorId + ":"
      val pending = Vector.newBuilder[String]
      owners.foreach { case (id, owner) =>
        owner.consumers.foreach { case (token, waiting) =>
          if (token.startsWith(prefix)) {
            // Fence even an acknowledged incarnation against other broadcasts.
            disconnected += token
            if (waiting) pending += id
          }
        }
      }
      pending.result()
    }
  }

  def retired(ids: Array[String], consumer: String = ""): Array[String] = synchronized {
    if (disconnected.contains(consumer)) ids
    else ids.filter(id => owners.get(id).forall(_.retired))
  }

  def released(id: String, name: String, consumer: String): Boolean = synchronized {
    owners.get(id).forall { owner =>
      if (owner.name != name) false
      else {
        owner.consumers.update(consumer, false)
        true
      }
    }
  }

  // Retirement prevents new acquires. Only an explicit Spark removal allows a missing
  // ACK to reach the SDK delete check. A timeout or lost RPC alone never does.
  private def canAttemptDelete(owner: Owner): Boolean = {
    owner.retired && owner.consumers.forall {
      case (token, awaitingAck) => !awaitingAck || disconnected.contains(token)
    }
  }

  def deletable: Vector[(String, String)] = synchronized {
    owners.iterator.collect {
      case (id, owner) if canAttemptDelete(owner) => (id, owner.name)
    }.toVector
  }

  /** Keep charging on deletion failure. Called only after creator-side release succeeds. */
  def deleted(id: String): Unit = synchronized {
    owners.get(id).foreach { owner =>
      owner.broadcastId.foreach(byBroadcast.remove)
      ownedBytes -= owner.bytes
      owners.remove(id)
    }
  }

  def isEmpty: Boolean = synchronized { owners.isEmpty }
}

/** A READY table skips rebuilding. The native builder still drains and frees its input. */
private[execution] final class OmniSharedBroadcastConsumer(val name: String) {
  private val prefixes = mutable.Set.empty[String]
  private var readers = 0
  private var retired = false

  def enter(expectedName: String, prefix: String): Unit = synchronized {
    require(name == expectedName && !retired, s"Invalid or retired shared broadcast $expectedName")
    if (prefix.nonEmpty) prefixes += prefix
    readers += 1
  }

  def leave(): Unit = synchronized {
    require(readers > 0, "Unbalanced shared broadcast reader")
    readers -= 1
  }

  def retire(): Unit = synchronized { retired = true }

  private var missingPrefixLogged = false
  def warnMissingPrefix(): Boolean = synchronized {
    val first = !missingPrefixLogged
    missingPrefixLogged = true
    first
  }

  private var mapped = false
  def firstMapping(): Boolean = synchronized {
    val first = !mapped
    mapped = true
    first
  }

  // Only the maintenance worker advances these steps. Do not hold the reader monitor
  // across cache destruction or JNI. On a lost ACK, retry only the acknowledgement.
  private var invalidated = false
  private var unmapped = false

  def tryUnmap(invalidate: String => Unit, unmap: String => Boolean): Boolean = {
    if (!invalidated) {
      val keys = synchronized {
        if (!retired || readers != 0) return false
        prefixes.toVector
      }
      keys.foreach(invalidate)
      invalidated = true
    }
    if (!unmapped) unmapped = unmap(name)
    unmapped
  }
}
