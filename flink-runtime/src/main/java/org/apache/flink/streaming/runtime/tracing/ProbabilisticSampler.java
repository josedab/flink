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

import org.apache.flink.annotation.Internal;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;

/** A sampler that samples records based on a probability. */
@Internal
class ProbabilisticSampler implements TracingSampler {

    private final double samplingRate;

    /**
     * Creates a new probabilistic sampler.
     *
     * @param samplingRate The sampling rate (0.0 to 1.0)
     */
    public ProbabilisticSampler(double samplingRate) {
        if (samplingRate < 0.0 || samplingRate > 1.0) {
            throw new IllegalArgumentException(
                    "Sampling rate must be between 0.0 and 1.0, but was " + samplingRate);
        }
        this.samplingRate = samplingRate;
    }

    @Override
    public boolean shouldSample(StreamRecord<?> record, String operatorName) {
        // Always trace if context exists (propagated from upstream)
        if (record.getTracingContext() != null) {
            return true;
        }

        // Otherwise, sample based on configured rate
        return ThreadLocalRandom.current().nextDouble() < samplingRate;
    }

    public double getSamplingRate() {
        return samplingRate;
    }
}
