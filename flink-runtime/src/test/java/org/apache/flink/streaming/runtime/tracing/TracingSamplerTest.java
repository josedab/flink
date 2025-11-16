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

import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link TracingSampler} implementations. */
class TracingSamplerTest {

    @Test
    void testAlwaysSampler() {
        TracingSampler sampler = TracingSampler.alwaysSample();
        StreamRecord<String> record = new StreamRecord<>("test");

        assertThat(sampler.shouldSample(record, "operator")).isTrue();
        assertThat(sampler.shouldSample(record, "operator")).isTrue();
    }

    @Test
    void testNeverSampler() {
        TracingSampler sampler = TracingSampler.neverSample();
        StreamRecord<String> record = new StreamRecord<>("test");

        assertThat(sampler.shouldSample(record, "operator")).isFalse();
        assertThat(sampler.shouldSample(record, "operator")).isFalse();
    }

    @Test
    void testProbabilisticSamplerWithZeroRate() {
        TracingSampler sampler = TracingSampler.probabilistic(0.0);
        StreamRecord<String> record = new StreamRecord<>("test");

        // Should never sample with 0.0 rate
        for (int i = 0; i < 100; i++) {
            assertThat(sampler.shouldSample(record, "operator")).isFalse();
        }
    }

    @Test
    void testProbabilisticSamplerWithFullRate() {
        TracingSampler sampler = TracingSampler.probabilistic(1.0);
        StreamRecord<String> record = new StreamRecord<>("test");

        // Should always sample with 1.0 rate
        for (int i = 0; i < 100; i++) {
            assertThat(sampler.shouldSample(record, "operator")).isTrue();
        }
    }

    @Test
    void testProbabilisticSamplerWithPartialRate() {
        TracingSampler sampler = TracingSampler.probabilistic(0.5);
        StreamRecord<String> record = new StreamRecord<>("test");

        // Should sample approximately 50% of the time
        int sampleCount = 0;
        int iterations = 1000;
        for (int i = 0; i < iterations; i++) {
            if (sampler.shouldSample(record, "operator")) {
                sampleCount++;
            }
        }

        // Allow for some variance (40% to 60%)
        assertThat(sampleCount).isBetween(400, 600);
    }

    @Test
    void testProbabilisticSamplerInvalidRate() {
        assertThatThrownBy(() -> TracingSampler.probabilistic(-0.1))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> TracingSampler.probabilistic(1.1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testProbabilisticSamplerAlwaysSamplesWithExistingContext() {
        ProbabilisticSampler sampler = new ProbabilisticSampler(0.0);
        StreamRecord<String> record = new StreamRecord<>("test");

        // Should not sample without context
        assertThat(sampler.shouldSample(record, "operator")).isFalse();

        // Should always sample with existing context (even with 0.0 rate)
        record.setTracingContext(io.opentelemetry.context.Context.current());
        assertThat(sampler.shouldSample(record, "operator")).isTrue();
    }
}
