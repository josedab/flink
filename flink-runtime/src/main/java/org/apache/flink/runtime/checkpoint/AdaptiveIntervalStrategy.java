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

/**
 * Strategy interface for calculating adaptive checkpoint intervals based on runtime metrics.
 * Implementations can use different approaches like rule-based, cost-based, or machine learning
 * to determine the optimal checkpoint interval.
 */
public interface AdaptiveIntervalStrategy {

    /**
     * Calculate the next checkpoint interval based on the current interval and runtime metrics.
     *
     * @param currentInterval The current checkpoint interval in milliseconds
     * @param metrics The collected runtime metrics
     * @param minInterval The minimum allowed interval in milliseconds
     * @param maxInterval The maximum allowed interval in milliseconds
     * @return The calculated next checkpoint interval in milliseconds (will be clamped to min/max bounds)
     */
    long calculateNextInterval(
            long currentInterval,
            AdaptiveCheckpointMetrics metrics,
            long minInterval,
            long maxInterval);

    /**
     * Get a human-readable description of why the interval was adjusted.
     *
     * @return A description of the adaptation reason
     */
    default String getAdaptationReason() {
        return "Adaptive interval adjustment";
    }
}
