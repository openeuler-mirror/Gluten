/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026-2026. All rights reserved.
 */

package org.apache.gluten.metrics;

import org.apache.spark.sql.connector.metric.CustomTaskMetric;

import java.util.ArrayList;

/**
 * Columnar write task metrics; returned by IcebergWriteJniWrapper.metrics().
 *
 * @since 2026
 */
public class BatchWriteMetrics {
    private final long numWrittenBytes;
    private final int numWrittenFiles;
    private final long writeIOTimeNs;
    private final long writeWallNs;
    private final long routeTimeNs;
    private final long nativeWriteTimeNs;
    private final long closeTimeNs;
    private final long wholeBatchCount;
    private final long splitRangeCount;
    private final long inputBatchCount;
    private final long maxOpenWriters;

    /**
     * Constructs batch write metrics.
     *
     * @param numWrittenBytes total bytes written
     * @param numWrittenFiles number of files written
     * @param writeIOTimeNs   IO time in nanoseconds
     * @param writeWallNs     wall-clock time in nanoseconds
     */
    public BatchWriteMetrics(
            long numWrittenBytes, int numWrittenFiles, long writeIOTimeNs, long writeWallNs) {
        this(
                numWrittenBytes,
                numWrittenFiles,
                writeIOTimeNs,
                writeWallNs,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L);
    }

    public BatchWriteMetrics(
            long numWrittenBytes,
            int numWrittenFiles,
            long writeIOTimeNs,
            long writeWallNs,
            long routeTimeNs,
            long nativeWriteTimeNs,
            long closeTimeNs,
            long wholeBatchCount,
            long splitRangeCount,
            long inputBatchCount,
            long maxOpenWriters) {
        this.numWrittenBytes = numWrittenBytes;
        this.numWrittenFiles = numWrittenFiles;
        this.writeIOTimeNs = writeIOTimeNs;
        this.writeWallNs = writeWallNs;
        this.routeTimeNs = routeTimeNs;
        this.nativeWriteTimeNs = nativeWriteTimeNs;
        this.closeTimeNs = closeTimeNs;
        this.wholeBatchCount = wholeBatchCount;
        this.splitRangeCount = splitRangeCount;
        this.inputBatchCount = inputBatchCount;
        this.maxOpenWriters = maxOpenWriters;
    }

    /**
     * Converts to Spark CustomTaskMetric array for reporting.
     *
     * @return array of custom task metrics
     */
    public CustomTaskMetric[] toCustomTaskMetrics() {
        ArrayList<CustomTaskMetric> customTaskMetrics = new ArrayList<>();
        customTaskMetrics.add(customTaskMetric("numWrittenBytes", numWrittenBytes));
        customTaskMetrics.add(customTaskMetric("numWrittenFiles", numWrittenFiles));
        customTaskMetrics.add(customTaskMetric("writeIOTimeNs", writeIOTimeNs));
        customTaskMetrics.add(customTaskMetric("writeWallNs", writeWallNs));
        customTaskMetrics.add(customTaskMetric("routeTimeNs", routeTimeNs));
        customTaskMetrics.add(customTaskMetric("nativeWriteTimeNs", nativeWriteTimeNs));
        customTaskMetrics.add(customTaskMetric("closeTimeNs", closeTimeNs));
        customTaskMetrics.add(customTaskMetric("wholeBatchCount", wholeBatchCount));
        customTaskMetrics.add(customTaskMetric("splitRangeCount", splitRangeCount));
        customTaskMetrics.add(customTaskMetric("inputBatchCount", inputBatchCount));
        customTaskMetrics.add(customTaskMetric("maxOpenWriters", maxOpenWriters));
        return customTaskMetrics.toArray(new CustomTaskMetric[0]);
    }

    private CustomTaskMetric customTaskMetric(String name, long value) {
        return new CustomTaskMetric() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public long value() {
                return value;
            }
        };
    }
}
