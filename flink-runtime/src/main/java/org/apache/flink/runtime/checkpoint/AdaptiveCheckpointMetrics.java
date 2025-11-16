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

import org.apache.flink.annotation.VisibleForTesting;

import java.io.Serializable;

/**
 * Metrics collected from the runtime environment for adaptive checkpoint interval calculation.
 * These metrics provide insights into the system's health, performance, and stability.
 */
public class AdaptiveCheckpointMetrics implements Serializable {

    private static final long serialVersionUID = 1L;

    // Checkpoint metrics
    private final long lastCheckpointDuration;
    private final long lastCheckpointSize;
    private final double checkpointSuccessRate;

    // Processing metrics
    private final double backpressureRatio;
    private final long processingLag;
    private final double throughput;
    private final double cpuUtilization;

    // Stability metrics
    private final int recentFailures;
    private final double throughputStdDev;
    private final boolean isSourceBacklogged;

    // Data characteristics
    private final double dataRate;
    private final long stateSize;

    @VisibleForTesting
    public AdaptiveCheckpointMetrics(
            long lastCheckpointDuration,
            long lastCheckpointSize,
            double checkpointSuccessRate,
            double backpressureRatio,
            long processingLag,
            double throughput,
            double cpuUtilization,
            int recentFailures,
            double throughputStdDev,
            boolean isSourceBacklogged,
            double dataRate,
            long stateSize) {
        this.lastCheckpointDuration = lastCheckpointDuration;
        this.lastCheckpointSize = lastCheckpointSize;
        this.checkpointSuccessRate = checkpointSuccessRate;
        this.backpressureRatio = backpressureRatio;
        this.processingLag = processingLag;
        this.throughput = throughput;
        this.cpuUtilization = cpuUtilization;
        this.recentFailures = recentFailures;
        this.throughputStdDev = throughputStdDev;
        this.isSourceBacklogged = isSourceBacklogged;
        this.dataRate = dataRate;
        this.stateSize = stateSize;
    }

    public long getLastCheckpointDuration() {
        return lastCheckpointDuration;
    }

    public long getLastCheckpointSize() {
        return lastCheckpointSize;
    }

    public double getCheckpointSuccessRate() {
        return checkpointSuccessRate;
    }

    public double getBackpressureRatio() {
        return backpressureRatio;
    }

    public long getProcessingLag() {
        return processingLag;
    }

    public double getThroughput() {
        return throughput;
    }

    public double getCpuUtilization() {
        return cpuUtilization;
    }

    public int getRecentFailures() {
        return recentFailures;
    }

    public double getThroughputStdDev() {
        return throughputStdDev;
    }

    public boolean isSourceBacklogged() {
        return isSourceBacklogged;
    }

    public double getDataRate() {
        return dataRate;
    }

    public long getStateSize() {
        return stateSize;
    }

    @Override
    public String toString() {
        return "AdaptiveCheckpointMetrics{"
                + "lastCheckpointDuration="
                + lastCheckpointDuration
                + ", lastCheckpointSize="
                + lastCheckpointSize
                + ", checkpointSuccessRate="
                + checkpointSuccessRate
                + ", backpressureRatio="
                + backpressureRatio
                + ", processingLag="
                + processingLag
                + ", throughput="
                + throughput
                + ", cpuUtilization="
                + cpuUtilization
                + ", recentFailures="
                + recentFailures
                + ", throughputStdDev="
                + throughputStdDev
                + ", isSourceBacklogged="
                + isSourceBacklogged
                + ", dataRate="
                + dataRate
                + ", stateSize="
                + stateSize
                + '}';
    }

    /**
     * Builder for creating AdaptiveCheckpointMetrics instances.
     */
    public static class Builder {
        private long lastCheckpointDuration = 0;
        private long lastCheckpointSize = 0;
        private double checkpointSuccessRate = 1.0;
        private double backpressureRatio = 0.0;
        private long processingLag = 0;
        private double throughput = 0.0;
        private double cpuUtilization = 0.0;
        private int recentFailures = 0;
        private double throughputStdDev = 0.0;
        private boolean isSourceBacklogged = false;
        private double dataRate = 0.0;
        private long stateSize = 0;

        public Builder setLastCheckpointDuration(long lastCheckpointDuration) {
            this.lastCheckpointDuration = lastCheckpointDuration;
            return this;
        }

        public Builder setLastCheckpointSize(long lastCheckpointSize) {
            this.lastCheckpointSize = lastCheckpointSize;
            return this;
        }

        public Builder setCheckpointSuccessRate(double checkpointSuccessRate) {
            this.checkpointSuccessRate = checkpointSuccessRate;
            return this;
        }

        public Builder setBackpressureRatio(double backpressureRatio) {
            this.backpressureRatio = backpressureRatio;
            return this;
        }

        public Builder setProcessingLag(long processingLag) {
            this.processingLag = processingLag;
            return this;
        }

        public Builder setThroughput(double throughput) {
            this.throughput = throughput;
            return this;
        }

        public Builder setCpuUtilization(double cpuUtilization) {
            this.cpuUtilization = cpuUtilization;
            return this;
        }

        public Builder setRecentFailures(int recentFailures) {
            this.recentFailures = recentFailures;
            return this;
        }

        public Builder setThroughputStdDev(double throughputStdDev) {
            this.throughputStdDev = throughputStdDev;
            return this;
        }

        public Builder setSourceBacklogged(boolean isSourceBacklogged) {
            this.isSourceBacklogged = isSourceBacklogged;
            return this;
        }

        public Builder setDataRate(double dataRate) {
            this.dataRate = dataRate;
            return this;
        }

        public Builder setStateSize(long stateSize) {
            this.stateSize = stateSize;
            return this;
        }

        public AdaptiveCheckpointMetrics build() {
            return new AdaptiveCheckpointMetrics(
                    lastCheckpointDuration,
                    lastCheckpointSize,
                    checkpointSuccessRate,
                    backpressureRatio,
                    processingLag,
                    throughput,
                    cpuUtilization,
                    recentFailures,
                    throughputStdDev,
                    isSourceBacklogged,
                    dataRate,
                    stateSize);
        }
    }

    public static Builder builder() {
        return new Builder();
    }
}
