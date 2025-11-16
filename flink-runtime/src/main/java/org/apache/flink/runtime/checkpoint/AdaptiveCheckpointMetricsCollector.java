/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.checkpoint;

import org.apache.flink.runtime.jobgraph.OperatorID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Set;

/**
 * Collector for gathering runtime metrics needed for adaptive checkpoint interval calculation.
 * This class collects metrics from various sources including checkpoint statistics, failure history,
 * and system state.
 */
public class AdaptiveCheckpointMetricsCollector {

    private static final Logger LOG = LoggerFactory.getLogger(AdaptiveCheckpointMetricsCollector.class);

    private static final int CHECKPOINT_HISTORY_SIZE = 10;
    private static final int FAILURE_TRACKING_WINDOW_MS = 3600_000; // 1 hour

    private final CheckpointStatsTracker statsTracker;
    private final CheckpointFailureManager failureManager;
    private final Set<OperatorID> backlogOperators;

    // Tracking history
    private final Deque<CheckpointCompletionInfo> recentCheckpoints = new ArrayDeque<>(CHECKPOINT_HISTORY_SIZE);
    private final Deque<FailureInfo> recentFailures = new ArrayDeque<>();

    public AdaptiveCheckpointMetricsCollector(
            @Nullable CheckpointStatsTracker statsTracker,
            CheckpointFailureManager failureManager,
            Set<OperatorID> backlogOperators) {
        this.statsTracker = statsTracker;
        this.failureManager = failureManager;
        this.backlogOperators = backlogOperators;
    }

    /**
     * Collect current runtime metrics for adaptive interval calculation.
     *
     * @return The collected metrics
     */
    public AdaptiveCheckpointMetrics collectMetrics() {
        return AdaptiveCheckpointMetrics.builder()
                .setLastCheckpointDuration(getLastCheckpointDuration())
                .setLastCheckpointSize(getLastCheckpointSize())
                .setCheckpointSuccessRate(calculateCheckpointSuccessRate())
                .setBackpressureRatio(getBackpressureRatio())
                .setProcessingLag(getProcessingLag())
                .setThroughput(getThroughput())
                .setCpuUtilization(getCpuUtilization())
                .setRecentFailures(countRecentFailures())
                .setThroughputStdDev(calculateThroughputStability())
                .setSourceBacklogged(!backlogOperators.isEmpty())
                .setDataRate(getDataRate())
                .setStateSize(getStateSize())
                .build();
    }

    /**
     * Record a completed checkpoint for metrics tracking.
     *
     * @param checkpointId The checkpoint ID
     * @param duration The checkpoint duration in milliseconds
     * @param size The checkpoint size in bytes
     * @param success Whether the checkpoint succeeded
     */
    public void recordCheckpoint(long checkpointId, long duration, long size, boolean success) {
        CheckpointCompletionInfo info = new CheckpointCompletionInfo(
                checkpointId,
                System.currentTimeMillis(),
                duration,
                size,
                success);

        recentCheckpoints.addLast(info);
        if (recentCheckpoints.size() > CHECKPOINT_HISTORY_SIZE) {
            recentCheckpoints.removeFirst();
        }
    }

    /**
     * Record a failure for metrics tracking.
     *
     * @param timestamp The failure timestamp
     */
    public void recordFailure(long timestamp) {
        recentFailures.addLast(new FailureInfo(timestamp));
        cleanupOldFailures();
    }

    private long getLastCheckpointDuration() {
        if (recentCheckpoints.isEmpty()) {
            return 0;
        }
        CheckpointCompletionInfo last = recentCheckpoints.peekLast();
        return last != null ? last.duration : 0;
    }

    private long getLastCheckpointSize() {
        if (recentCheckpoints.isEmpty()) {
            return 0;
        }
        CheckpointCompletionInfo last = recentCheckpoints.peekLast();
        return last != null ? last.size : 0;
    }

    private double calculateCheckpointSuccessRate() {
        if (recentCheckpoints.isEmpty()) {
            return 1.0; // Assume success if no history
        }

        long successCount = recentCheckpoints.stream()
                .filter(info -> info.success)
                .count();

        return (double) successCount / recentCheckpoints.size();
    }

    private double getBackpressureRatio() {
        // Placeholder: In a real implementation, this would query backpressure metrics
        // from execution vertices. For now, return a default value.
        // This could be integrated with the metrics system in a future enhancement.
        return 0.0;
    }

    private long getProcessingLag() {
        // Placeholder: In a real implementation, this would query source operators
        // for their lag metrics (e.g., Kafka consumer lag).
        // For now, return a default value.
        return 0;
    }

    private double getThroughput() {
        // Placeholder: Calculate throughput from recent checkpoints
        // In a real implementation, this would come from metrics
        return 0.0;
    }

    private double getCpuUtilization() {
        // Placeholder: In a real implementation, this would query system metrics
        // For now, return a default value
        return 0.0;
    }

    private int countRecentFailures() {
        cleanupOldFailures();
        return recentFailures.size();
    }

    private double calculateThroughputStability() {
        // Placeholder: Calculate standard deviation of throughput
        // For now, return a default value indicating stable throughput
        return 0.1;
    }

    private double getDataRate() {
        // Placeholder: Calculate data rate from metrics
        return 0.0;
    }

    private long getStateSize() {
        if (recentCheckpoints.isEmpty()) {
            return 0;
        }
        // Use the last checkpoint size as a proxy for state size
        CheckpointCompletionInfo last = recentCheckpoints.peekLast();
        return last != null ? last.size : 0;
    }

    private void cleanupOldFailures() {
        long cutoffTime = System.currentTimeMillis() - FAILURE_TRACKING_WINDOW_MS;
        while (!recentFailures.isEmpty() && recentFailures.peekFirst().timestamp < cutoffTime) {
            recentFailures.removeFirst();
        }
    }

    /** Information about a completed checkpoint. */
    private static class CheckpointCompletionInfo {
        final long checkpointId;
        final long timestamp;
        final long duration;
        final long size;
        final boolean success;

        CheckpointCompletionInfo(
                long checkpointId, long timestamp, long duration, long size, boolean success) {
            this.checkpointId = checkpointId;
            this.timestamp = timestamp;
            this.duration = duration;
            this.size = size;
            this.success = success;
        }
    }

    /** Information about a failure. */
    private static class FailureInfo {
        final long timestamp;

        FailureInfo(long timestamp) {
            this.timestamp = timestamp;
        }
    }
}
