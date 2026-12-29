/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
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
package org.apache.spark.memory;

import org.apache.gluten.config.GlutenConfig;
import org.apache.gluten.memory.listener.ManagedReservationListener;
import org.apache.gluten.memory.listener.ReservationListener;
import org.apache.gluten.memory.memtarget.DynamicOffHeapSizingMemoryTarget;
import org.apache.gluten.memory.memtarget.TreeMemoryTarget;
import org.apache.gluten.memory.memtarget.spark.TreeMemoryConsumers;

import org.apache.spark.TaskContext;

import java.lang.reflect.Field;
import java.util.concurrent.atomic.AtomicLong;

/** Optional, read-only spill prediction for the Omni task pool. All grants still go through Gluten. */
public final class OmniReservationListener implements ReservationListener {
    private final ReservationListener delegate;
    private final TaskContext owner;
    private final double overRatio;
    private final TreeMemoryTarget isolatedRoot;
    private final long isolatedCapacity;
    private final boolean dynamicSizing;

    /** Capture the same task settings as ReservationListeners.create, before any worker callbacks. */
    public static ReservationListener wrap(ReservationListener delegate, TaskContext owner) {
        if (!(delegate instanceof ManagedReservationListener) || owner == null || owner.taskAttemptId() < 0) {
            return delegate;
        }
        try {
            GlutenConfig conf = GlutenConfig.get();
            // Both consumers have already been registered under this root by ReservationListeners.
            TreeMemoryTarget root = conf.memoryIsolation()
                    ? TreeMemoryConsumers.factory(owner.taskMemoryManager()).isolatedRoot() : null;
            return new OmniReservationListener(delegate, owner, conf.memoryOverAcquiredRatio(), root,
                    root == null ? Long.MAX_VALUE : conf.conservativeTaskOffHeapMemorySize(),
                    conf.dynamicOffHeapSizingEnabled());
        } catch (NoSuchMethodError | NoSuchFieldError | NoClassDefFoundError unavailable) {
            // An optional probe must not prevent binding the original reservation listener.
            return delegate;
        }
    }

    OmniReservationListener(ReservationListener delegate, TaskContext owner, double overRatio,
            TreeMemoryTarget isolatedRoot, long isolatedCapacity, boolean dynamicSizing) {
        this.delegate = delegate;
        this.owner = owner;
        this.overRatio = overRatio;
        this.isolatedRoot = isolatedRoot;
        this.isolatedCapacity = isolatedCapacity;
        this.dynamicSizing = dynamicSizing;
    }

    @Override
    public long reserve(long size) {
        return delegate.reserve(size);
    }

    @Override
    public long unreserve(long size) {
        return delegate.unreserve(size);
    }

    @Override
    public long getUsedBytes() {
        return delegate.getUsedBytes();
    }

    /**
     * JNI advisory only. A false result always leaves the real request, including retry and
     * spill, to the original listener. Neither a snapshot nor the hint reserves any memory.
     */
    public boolean wouldSpill(long bytes) {
        if (bytes <= 0 || TaskContext.get() != owner || owner.isCompleted() || owner.isInterrupted()) {
            return false;
        }
        TaskMemoryManager tmm = owner.taskMemoryManager();
        if (tmm == null || Thread.holdsLock(tmm)) {
            return false;
        }
        final UnifiedMemoryManager mm;
        final long dynamicFree;
        try {
            if (Access.MANAGER == null || Access.TASKS == null
                    || (dynamicSizing && (DynamicSizing.MAX == null || DynamicSizing.USED == null))) {
                return false;
            }
            Object manager = Access.MANAGER.get(tmm);
            if (!(manager instanceof UnifiedMemoryManager) || Thread.holdsLock(manager)) {
                return false;
            }
            mm = (UnifiedMemoryManager) manager;
            if (mm.maxOffHeapMemory() <= 0) {
                return false;
            }
            dynamicFree = dynamicSizing ? DynamicSizing.available() : Long.MAX_VALUE;
        } catch (IllegalAccessException | NoSuchMethodError | NoSuchFieldError | NoClassDefFoundError unavailable) {
            return false;
        }
        // Read atomic tree recorders outside the Spark compatibility handlers.
        // Never take the TMM monitor while the native pool holds its accounting lock.
        long demand = bytes;
        if (overRatio != 0) {
            long used = delegate.getUsedBytes();
            // An unrepresentable estimate must leave size validation to the original reservation.
            if (used > Long.MAX_VALUE - bytes) return false;
            demand = peakDemand(bytes, used, overRatio, dynamicFree);
        }
        if (bytes > dynamicFree
                || (isolatedRoot != null && demand > isolatedCapacity - isolatedRoot.usedBytes())) {
            return true;
        }
        try {
            return demand > availableWithoutReclaim(mm, owner.taskAttemptId());
        } catch (IllegalAccessException | NoSuchMethodError | NoSuchFieldError | NoClassDefFoundError unavailable) {
            // Spark forks and older Gluten jars may not expose the same counters.
            return false;
        }
    }

    static long peakDemand(long bytes, long used, double ratio, long dynamicFree) {
        // OverAcquire briefly borrows a fraction of the *post-grant total*. If dynamic
        // sizing rejects just that extra borrow, it never reaches the tree or Spark.
        long extra = (long) (ratio * Math.addExact(used, bytes));
        return extra > 0 && extra <= dynamicFree - bytes ? bytes + extra : bytes;
    }

    @SuppressWarnings("unchecked")
    private static long availableWithoutReclaim(UnifiedMemoryManager mm, long taskId)
            throws IllegalAccessException {
        synchronized (mm) {
            ExecutionMemoryPool execution = mm.offHeapExecutionMemoryPool();
            StorageMemoryPool storage = mm.offHeapStorageMemoryPool();
            scala.collection.Map<Long, Long> tasks =
                    (scala.collection.Map<Long, Long>) Access.TASKS.get(execution);
            // ExecutionMemoryPool inserts a new task with zero usage before dividing.
            long count = tasks.size() + (tasks.contains(taskId) ? 0L : 1L);
            long maxExecution = mm.maxOffHeapMemory()
                    - Math.min(storage.memoryUsed(), mm.offHeapStorageMemory());
            long share = maxExecution / count - execution.getMemoryUsageForTask(taskId);
            // Empty storage space can be transferred without evicting any cached blocks.
            return Math.min(share, execution.memoryFree() + storage.memoryFree());
        }
    }

    // Resolve private fields lazily, only when native ordinary borrowing actually asks.
    private static final class Access {
        static final Field MANAGER = field(TaskMemoryManager.class, "memoryManager", MemoryManager.class);
        static final Field TASKS = field(ExecutionMemoryPool.class, "memoryForTask", scala.collection.Map.class);
    }

    private static final class DynamicSizing {
        static final Field MAX = field(DynamicOffHeapSizingMemoryTarget.class, "MAX_MEMORY_IN_BYTES", long.class);
        static final Field USED = field(DynamicOffHeapSizingMemoryTarget.class, "USED_OFFHEAP_BYTES", AtomicLong.class);

        static long available() throws IllegalAccessException {
            Runtime runtime = Runtime.getRuntime();
            long heap = runtime.totalMemory() - runtime.freeMemory();
            long offHeap = ((AtomicLong) USED.get(null)).get();
            return Math.max(0L, MAX.getLong(null) - offHeap - heap);
        }
    }

    // Cache missing or incompatible fields without failing class initialization.
    static Field field(Class<?> type, String name, Class<?> expectedType) {
        try {
            Field field = type.getDeclaredField(name);
            if (!expectedType.isAssignableFrom(field.getType())) return null;
            field.setAccessible(true);
            return field;
        } catch (NoSuchFieldException | SecurityException unavailable) {
            return null;
        } catch (RuntimeException failure) {
            // InaccessibleObjectException is absent on Java 8.
            if ("java.lang.reflect.InaccessibleObjectException".equals(failure.getClass().getName())) {
                return null;
            }
            throw failure;
        }
    }
}
