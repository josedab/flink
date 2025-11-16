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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * A rule-based strategy for calculating adaptive checkpoint intervals.
 * This strategy applies a series of rules based on system metrics to adjust the checkpoint interval.
 *
 * <p>Rules include:
 * <ul>
 *   <li>Backpressure: Increase interval during high backpressure to reduce load</li>
 *   <li>Checkpoint success rate: Increase interval if checkpoints are failing</li>
 *   <li>Recent failures: Decrease interval after failures for faster recovery</li>
 *   <li>Processing lag: Increase interval to allow system to catch up</li>
 *   <li>Checkpoint duration: Increase interval if checkpoints take too long</li>
 *   <li>Throughput stability: Increase interval for stable systems</li>
 * </ul>
 */
public class RuleBasedIntervalStrategy implements AdaptiveIntervalStrategy {

    private static final Logger LOG = LoggerFactory.getLogger(RuleBasedIntervalStrategy.class);

    // Thresholds for rule evaluation
    private static final double HIGH_BACKPRESSURE_THRESHOLD = 0.8;
    private static final double LOW_BACKPRESSURE_THRESHOLD = 0.2;
    private static final double LOW_SUCCESS_RATE_THRESHOLD = 0.8;
    private static final int HIGH_FAILURE_COUNT = 5;
    private static final long HIGH_PROCESSING_LAG_MS = 300_000; // 5 minutes
    private static final double CHECKPOINT_DURATION_RATIO_THRESHOLD = 0.5; // 50% of interval
    private static final double LOW_THROUGHPUT_STD_DEV = 0.1; // Very stable

    // Adjustment multipliers
    private static final double INCREASE_MULTIPLIER_SMALL = 1.1;
    private static final double INCREASE_MULTIPLIER_MEDIUM = 1.2;
    private static final double INCREASE_MULTIPLIER_LARGE = 1.3;
    private static final double INCREASE_MULTIPLIER_XLARGE = 1.4;
    private static final double INCREASE_MULTIPLIER_XXLARGE = 1.5;
    private static final double DECREASE_MULTIPLIER_SMALL = 0.9;
    private static final double DECREASE_MULTIPLIER_MEDIUM = 0.7;

    private String lastAdaptationReason = "Initial interval";

    @Override
    public long calculateNextInterval(
            long currentInterval,
            AdaptiveCheckpointMetrics metrics,
            long minInterval,
            long maxInterval) {

        double multiplier = 1.0;
        List<String> reasons = new ArrayList<>();

        // Rule 1: Backpressure
        if (metrics.getBackpressureRatio() > HIGH_BACKPRESSURE_THRESHOLD) {
            multiplier *= INCREASE_MULTIPLIER_XXLARGE;
            reasons.add("high backpressure (" + String.format("%.2f", metrics.getBackpressureRatio()) + ")");
        } else if (metrics.getBackpressureRatio() < LOW_BACKPRESSURE_THRESHOLD) {
            multiplier *= DECREASE_MULTIPLIER_SMALL;
            reasons.add("low backpressure (" + String.format("%.2f", metrics.getBackpressureRatio()) + ")");
        }

        // Rule 2: Checkpoint success rate
        if (metrics.getCheckpointSuccessRate() < LOW_SUCCESS_RATE_THRESHOLD) {
            multiplier *= INCREASE_MULTIPLIER_MEDIUM;
            reasons.add("low checkpoint success rate (" + String.format("%.2f", metrics.getCheckpointSuccessRate()) + ")");
        }

        // Rule 3: Recent failures - prioritize faster recovery
        if (metrics.getRecentFailures() > HIGH_FAILURE_COUNT) {
            multiplier *= DECREASE_MULTIPLIER_MEDIUM;
            reasons.add("recent failures (" + metrics.getRecentFailures() + ")");
        } else if (metrics.getRecentFailures() == 0) {
            multiplier *= INCREASE_MULTIPLIER_SMALL;
            reasons.add("no recent failures");
        }

        // Rule 4: Processing lag - reduce checkpoint overhead to catch up
        if (metrics.getProcessingLag() > HIGH_PROCESSING_LAG_MS) {
            multiplier *= INCREASE_MULTIPLIER_LARGE;
            reasons.add("high processing lag (" + (metrics.getProcessingLag() / 1000) + "s)");
        }

        // Rule 5: Checkpoint duration vs interval
        if (currentInterval > 0 && metrics.getLastCheckpointDuration() > 0) {
            double durationRatio = metrics.getLastCheckpointDuration() / (double) currentInterval;
            if (durationRatio > CHECKPOINT_DURATION_RATIO_THRESHOLD) {
                multiplier *= INCREASE_MULTIPLIER_XLARGE;
                reasons.add("checkpoint duration too long (" + String.format("%.1f%%", durationRatio * 100) + " of interval)");
            }
        }

        // Rule 6: Throughput stability - stable systems can checkpoint less frequently
        if (metrics.getThroughputStdDev() < LOW_THROUGHPUT_STD_DEV) {
            multiplier *= INCREASE_MULTIPLIER_MEDIUM;
            reasons.add("stable throughput");
        }

        // Calculate new interval
        long newInterval = (long) (currentInterval * multiplier);

        // Clamp to bounds
        newInterval = Math.max(minInterval, Math.min(maxInterval, newInterval));

        // Build adaptation reason
        if (reasons.isEmpty()) {
            lastAdaptationReason = "No significant changes detected";
        } else {
            lastAdaptationReason = String.join(", ", reasons);
        }

        // Log adjustment
        if (newInterval != currentInterval) {
            LOG.info(
                    "Adaptive checkpoint interval adjusted: {}ms -> {}ms. Reason: {}",
                    currentInterval,
                    newInterval,
                    lastAdaptationReason);
        }

        return newInterval;
    }

    @Override
    public String getAdaptationReason() {
        return lastAdaptationReason;
    }
}
