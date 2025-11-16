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

/** Tests for {@link RuleBasedIntervalStrategy}. */
class RuleBasedIntervalStrategyTest {

    private static final long MIN_INTERVAL = 10_000L; // 10 seconds
    private static final long MAX_INTERVAL = 600_000L; // 10 minutes
    private static final long BASE_INTERVAL = 60_000L; // 60 seconds

    @Test
    void testHighBackpressureIncreasesInterval() {
        RuleBasedIntervalStrategy strategy = new RuleBasedIntervalStrategy();

        AdaptiveCheckpointMetrics metrics =
                AdaptiveCheckpointMetrics.builder()
                        .setBackpressureRatio(0.9) // High backpressure
                        .build();

        long nextInterval =
                strategy.calculateNextInterval(
                        BASE_INTERVAL, metrics, MIN_INTERVAL, MAX_INTERVAL);

        // Should increase interval to reduce load
        assertThat(nextInterval).isGreaterThan(BASE_INTERVAL);
    }

    @Test
    void testLowBackpressureDecreasesInterval() {
        RuleBasedIntervalStrategy strategy = new RuleBasedIntervalStrategy();

        AdaptiveCheckpointMetrics metrics =
                AdaptiveCheckpointMetrics.builder()
                        .setBackpressureRatio(0.1) // Low backpressure
                        .build();

        long nextInterval =
                strategy.calculateNextInterval(
                        BASE_INTERVAL, metrics, MIN_INTERVAL, MAX_INTERVAL);

        // Should decrease interval for more frequent checkpoints
        assertThat(nextInterval).isLessThan(BASE_INTERVAL);
    }

    @Test
    void testRecentFailuresDecreasesInterval() {
        RuleBasedIntervalStrategy strategy = new RuleBasedIntervalStrategy();

        AdaptiveCheckpointMetrics metrics =
                AdaptiveCheckpointMetrics.builder()
                        .setRecentFailures(10) // High failure count
                        .build();

        long nextInterval =
                strategy.calculateNextInterval(
                        BASE_INTERVAL, metrics, MIN_INTERVAL, MAX_INTERVAL);

        // Should decrease interval for faster recovery
        assertThat(nextInterval).isLessThan(BASE_INTERVAL);
    }

    @Test
    void testNoFailuresIncreasesInterval() {
        RuleBasedIntervalStrategy strategy = new RuleBasedIntervalStrategy();

        AdaptiveCheckpointMetrics metrics =
                AdaptiveCheckpointMetrics.builder()
                        .setRecentFailures(0) // No failures
                        .build();

        long nextInterval =
                strategy.calculateNextInterval(
                        BASE_INTERVAL, metrics, MIN_INTERVAL, MAX_INTERVAL);

        // Should increase interval for stable system
        assertThat(nextInterval).isGreaterThan(BASE_INTERVAL);
    }

    @Test
    void testIntervalRespectsBounds() {
        RuleBasedIntervalStrategy strategy = new RuleBasedIntervalStrategy();

        // Test with metrics that would push below minimum
        AdaptiveCheckpointMetrics lowMetrics =
                AdaptiveCheckpointMetrics.builder()
                        .setBackpressureRatio(0.1)
                        .setRecentFailures(20)
                        .build();

        long nextInterval =
                strategy.calculateNextInterval(
                        MIN_INTERVAL, lowMetrics, MIN_INTERVAL, MAX_INTERVAL);

        // Should not go below minimum
        assertThat(nextInterval).isGreaterThanOrEqualTo(MIN_INTERVAL);

        // Test with metrics that would push above maximum
        AdaptiveCheckpointMetrics highMetrics =
                AdaptiveCheckpointMetrics.builder()
                        .setBackpressureRatio(0.95)
                        .setProcessingLag(500_000)
                        .build();

        nextInterval =
                strategy.calculateNextInterval(
                        MAX_INTERVAL, highMetrics, MIN_INTERVAL, MAX_INTERVAL);

        // Should not exceed maximum
        assertThat(nextInterval).isLessThanOrEqualTo(MAX_INTERVAL);
    }

    @Test
    void testStableThroughputIncreasesInterval() {
        RuleBasedIntervalStrategy strategy = new RuleBasedIntervalStrategy();

        AdaptiveCheckpointMetrics metrics =
                AdaptiveCheckpointMetrics.builder()
                        .setThroughputStdDev(0.05) // Very stable
                        .build();

        long nextInterval =
                strategy.calculateNextInterval(
                        BASE_INTERVAL, metrics, MIN_INTERVAL, MAX_INTERVAL);

        // Should increase interval for stable system
        assertThat(nextInterval).isGreaterThan(BASE_INTERVAL);
    }

    @Test
    void testHighProcessingLagIncreasesInterval() {
        RuleBasedIntervalStrategy strategy = new RuleBasedIntervalStrategy();

        AdaptiveCheckpointMetrics metrics =
                AdaptiveCheckpointMetrics.builder()
                        .setProcessingLag(400_000) // 400 seconds lag
                        .build();

        long nextInterval =
                strategy.calculateNextInterval(
                        BASE_INTERVAL, metrics, MIN_INTERVAL, MAX_INTERVAL);

        // Should increase interval to allow system to catch up
        assertThat(nextInterval).isGreaterThan(BASE_INTERVAL);
    }

    @Test
    void testLowCheckpointSuccessRateIncreasesInterval() {
        RuleBasedIntervalStrategy strategy = new RuleBasedIntervalStrategy();

        AdaptiveCheckpointMetrics metrics =
                AdaptiveCheckpointMetrics.builder()
                        .setCheckpointSuccessRate(0.6) // 60% success rate
                        .build();

        long nextInterval =
                strategy.calculateNextInterval(
                        BASE_INTERVAL, metrics, MIN_INTERVAL, MAX_INTERVAL);

        // Should increase interval to give more time for checkpoints
        assertThat(nextInterval).isGreaterThan(BASE_INTERVAL);
    }
}
