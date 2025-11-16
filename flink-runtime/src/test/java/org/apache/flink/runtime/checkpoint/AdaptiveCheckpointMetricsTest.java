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

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link AdaptiveCheckpointMetrics}. */
class AdaptiveCheckpointMetricsTest {

    @Test
    void testBuilderCreatesMetricsWithDefaults() {
        AdaptiveCheckpointMetrics metrics = AdaptiveCheckpointMetrics.builder().build();

        assertThat(metrics.getLastCheckpointDuration()).isEqualTo(0);
        assertThat(metrics.getLastCheckpointSize()).isEqualTo(0);
        assertThat(metrics.getCheckpointSuccessRate()).isEqualTo(1.0);
        assertThat(metrics.getBackpressureRatio()).isEqualTo(0.0);
        assertThat(metrics.getProcessingLag()).isEqualTo(0);
        assertThat(metrics.getThroughput()).isEqualTo(0.0);
        assertThat(metrics.getCpuUtilization()).isEqualTo(0.0);
        assertThat(metrics.getRecentFailures()).isEqualTo(0);
        assertThat(metrics.getThroughputStdDev()).isEqualTo(0.0);
        assertThat(metrics.isSourceBacklogged()).isFalse();
        assertThat(metrics.getDataRate()).isEqualTo(0.0);
        assertThat(metrics.getStateSize()).isEqualTo(0);
    }

    @Test
    void testBuilderSetsAllFields() {
        AdaptiveCheckpointMetrics metrics =
                AdaptiveCheckpointMetrics.builder()
                        .setLastCheckpointDuration(5000)
                        .setLastCheckpointSize(1024 * 1024)
                        .setCheckpointSuccessRate(0.95)
                        .setBackpressureRatio(0.3)
                        .setProcessingLag(1000)
                        .setThroughput(10000.0)
                        .setCpuUtilization(0.7)
                        .setRecentFailures(2)
                        .setThroughputStdDev(0.15)
                        .setSourceBacklogged(true)
                        .setDataRate(5000.0)
                        .setStateSize(2048 * 1024)
                        .build();

        assertThat(metrics.getLastCheckpointDuration()).isEqualTo(5000);
        assertThat(metrics.getLastCheckpointSize()).isEqualTo(1024 * 1024);
        assertThat(metrics.getCheckpointSuccessRate()).isEqualTo(0.95);
        assertThat(metrics.getBackpressureRatio()).isEqualTo(0.3);
        assertThat(metrics.getProcessingLag()).isEqualTo(1000);
        assertThat(metrics.getThroughput()).isEqualTo(10000.0);
        assertThat(metrics.getCpuUtilization()).isEqualTo(0.7);
        assertThat(metrics.getRecentFailures()).isEqualTo(2);
        assertThat(metrics.getThroughputStdDev()).isEqualTo(0.15);
        assertThat(metrics.isSourceBacklogged()).isTrue();
        assertThat(metrics.getDataRate()).isEqualTo(5000.0);
        assertThat(metrics.getStateSize()).isEqualTo(2048 * 1024);
    }

    @Test
    void testToString() {
        AdaptiveCheckpointMetrics metrics =
                AdaptiveCheckpointMetrics.builder()
                        .setLastCheckpointDuration(5000)
                        .setRecentFailures(3)
                        .build();

        String toString = metrics.toString();

        assertThat(toString).contains("lastCheckpointDuration=5000");
        assertThat(toString).contains("recentFailures=3");
    }
}
