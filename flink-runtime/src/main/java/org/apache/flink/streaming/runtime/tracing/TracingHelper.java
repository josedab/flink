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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.TraceOptions;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;

import javax.annotation.Nullable;

/**
 * Helper class for adding distributed tracing to Flink operators.
 *
 * <p>This class provides utilities to wrap operator processing logic with OpenTelemetry tracing
 * spans. It handles sampling, context propagation, and span lifecycle management.
 *
 * <p>Example usage in a custom operator:
 *
 * <pre>{@code
 * public class MyOperator extends AbstractStreamOperator<String>
 *         implements OneInputStreamOperator<String, String> {
 *
 *     private TracingHelper tracingHelper;
 *
 *     @Override
 *     public void open() throws Exception {
 *         super.open();
 *         this.tracingHelper = TracingHelper.create(
 *             getRuntimeContext().getExecutionConfig().getConfiguration(),
 *             "MyOperator",
 *             getOperatorID().toString(),
 *             getRuntimeContext().getIndexOfThisSubtask()
 *         );
 *     }
 *
 *     @Override
 *     public void processElement(StreamRecord<String> element) throws Exception {
 *         tracingHelper.traceProcessing(element, "MyOperator", () -> {
 *             // Your processing logic here
 *             output.collect(element.replace(element.getValue().toUpperCase()));
 *         });
 *     }
 * }
 * }</pre>
 */
@PublicEvolving
public class TracingHelper {

    private final boolean tracingEnabled;
    private final TracingSampler sampler;
    private final String operatorName;
    private final String operatorId;
    private final int subtaskIndex;

    private TracingHelper(
            boolean tracingEnabled,
            TracingSampler sampler,
            String operatorName,
            String operatorId,
            int subtaskIndex) {
        this.tracingEnabled = tracingEnabled;
        this.sampler = sampler;
        this.operatorName = operatorName;
        this.operatorId = operatorId;
        this.subtaskIndex = subtaskIndex;
    }

    /**
     * Creates a new TracingHelper from configuration.
     *
     * @param config The Flink configuration
     * @param operatorName The name of the operator
     * @param operatorId The ID of the operator
     * @param subtaskIndex The subtask index
     * @return A new TracingHelper instance
     */
    public static TracingHelper create(
            Configuration config, String operatorName, String operatorId, int subtaskIndex) {

        boolean enabled = config.get(TraceOptions.DISTRIBUTED_TRACING_ENABLED);
        TracingSampler sampler = createSampler(config);

        return new TracingHelper(enabled, sampler, operatorName, operatorId, subtaskIndex);
    }

    /**
     * Creates a disabled TracingHelper (no tracing).
     *
     * @return A disabled TracingHelper instance
     */
    public static TracingHelper disabled() {
        return new TracingHelper(
                false, TracingSampler.neverSample(), "unknown", "unknown", 0);
    }

    /**
     * Wraps record processing with tracing.
     *
     * @param record The record being processed
     * @param operatorName The name of the operator
     * @param processing The processing logic to execute
     * @throws Exception if the processing logic throws an exception
     */
    public void traceProcessing(
            StreamRecord<?> record, String operatorName, ProcessingFunction processing)
            throws Exception {

        if (!tracingEnabled || !FlinkTracingContext.isTracingAvailable()) {
            // Fast path: tracing disabled or not available
            processing.process();
            return;
        }

        if (!sampler.shouldSample(record, operatorName)) {
            // Not sampled, process without tracing
            processing.process();
            return;
        }

        // Create and start span
        Span span =
                FlinkTracingContext.startOperatorSpan(
                        this.operatorName, this.operatorId, this.subtaskIndex, record);

        if (span == null) {
            // Failed to create span, process without tracing
            processing.process();
            return;
        }

        // Make span current and execute processing
        Context context = FlinkTracingContext.makeSpanCurrent(span);
        Throwable error = null;
        try (Scope scope = context.makeCurrent()) {
            // Propagate context to output records
            record.setTracingContext(context);
            processing.process();
        } catch (Exception e) {
            error = e;
            throw e;
        } finally {
            FlinkTracingContext.endSpan(span, error);
        }
    }

    /**
     * Checks if tracing is enabled.
     *
     * @return true if tracing is enabled
     */
    public boolean isTracingEnabled() {
        return tracingEnabled;
    }

    private static TracingSampler createSampler(Configuration config) {
        String strategy = config.get(TraceOptions.DISTRIBUTED_TRACING_SAMPLING_STRATEGY);
        double samplingRate = config.get(TraceOptions.DISTRIBUTED_TRACING_SAMPLING_RATE);

        switch (strategy.toLowerCase()) {
            case "always":
                return TracingSampler.alwaysSample();
            case "never":
                return TracingSampler.neverSample();
            case "probabilistic":
            default:
                return TracingSampler.probabilistic(samplingRate);
        }
    }

    /** Functional interface for processing logic that can throw exceptions. */
    @FunctionalInterface
    public interface ProcessingFunction {
        void process() throws Exception;
    }
}
