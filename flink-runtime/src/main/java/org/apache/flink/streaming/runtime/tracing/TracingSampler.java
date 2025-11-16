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

package org.apache.flink.streaming.runtime.tracing;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

/**
 * Interface for sampling strategies in distributed tracing.
 *
 * <p>Implementations of this interface determine which records should be traced based on various
 * criteria such as probability, rate limiting, or adaptive strategies.
 */
@PublicEvolving
public interface TracingSampler {

    /**
     * Determines whether a record should be sampled for tracing.
     *
     * @param record The stream record to consider for sampling
     * @param operatorName The name of the operator processing the record
     * @return true if the record should be traced
     */
    boolean shouldSample(StreamRecord<?> record, String operatorName);

    /**
     * Returns a sampler that always samples (traces all records).
     *
     * @return An always-sampling sampler
     */
    static TracingSampler alwaysSample() {
        return new AlwaysSampler();
    }

    /**
     * Returns a sampler that never samples (disables tracing).
     *
     * @return A never-sampling sampler
     */
    static TracingSampler neverSample() {
        return new NeverSampler();
    }

    /**
     * Returns a probabilistic sampler with the given sampling rate.
     *
     * @param samplingRate The sampling rate (0.0 to 1.0)
     * @return A probabilistic sampler
     */
    static TracingSampler probabilistic(double samplingRate) {
        return new ProbabilisticSampler(samplingRate);
    }
}
