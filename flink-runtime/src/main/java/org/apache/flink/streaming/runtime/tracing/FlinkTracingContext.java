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

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;

import javax.annotation.Nullable;

/**
 * Utility class for creating and managing distributed tracing spans in Flink operators.
 *
 * <p>This class provides methods to start and end spans for operator processing, integrating with
 * OpenTelemetry for distributed tracing.
 */
@Internal
public class FlinkTracingContext {

    private static final String INSTRUMENTATION_NAME = "flink";
    private static final Tracer tracer = GlobalOpenTelemetry.getTracer(INSTRUMENTATION_NAME);

    /**
     * Starts a new span for operator processing.
     *
     * @param operatorName The name of the operator
     * @param operatorId The ID of the operator
     * @param subtaskIndex The subtask index
     * @param record The stream record being processed
     * @return A new span, or null if tracing is not enabled
     */
    public static Span startOperatorSpan(
            String operatorName,
            String operatorId,
            int subtaskIndex,
            StreamRecord<?> record) {

        try {
            // Extract parent context from record (if exists)
            Context parentContext = record.getTracingContext();
            if (parentContext == null) {
                parentContext = Context.current();
            }

            // Start new span
            Span span =
                    tracer.spanBuilder(operatorName)
                            .setParent(parentContext)
                            .setAttribute("flink.operator.name", operatorName)
                            .setAttribute("flink.operator.id", operatorId)
                            .setAttribute("flink.parallelism.index", subtaskIndex)
                            .setAttribute("flink.record.timestamp", record.getTimestamp())
                            .setSpanKind(SpanKind.INTERNAL)
                            .startSpan();

            return span;
        } catch (Exception e) {
            // If OpenTelemetry is not properly configured, fail gracefully
            return null;
        }
    }

    /**
     * Starts a new span for operator processing with simplified parameters.
     *
     * @param operatorName The name of the operator
     * @param record The stream record being processed
     * @return A new span, or null if tracing is not enabled
     */
    public static Span startOperatorSpan(String operatorName, StreamRecord<?> record) {
        return startOperatorSpan(operatorName, "unknown", 0, record);
    }

    /**
     * Ends a span, recording any error that occurred.
     *
     * @param span The span to end (may be null)
     * @param error The error that occurred, or null if no error
     */
    public static void endSpan(@Nullable Span span, @Nullable Throwable error) {
        if (span == null) {
            return;
        }

        try {
            if (error != null) {
                span.recordException(error);
                span.setStatus(StatusCode.ERROR, error.getMessage());
            } else {
                span.setStatus(StatusCode.OK);
            }
            span.end();
        } catch (Exception e) {
            // Fail gracefully if span ending fails
        }
    }

    /**
     * Makes the given span the current active span and returns a context.
     *
     * @param span The span to make current
     * @return The context with the span set as current
     */
    public static Context makeSpanCurrent(@Nullable Span span) {
        if (span == null) {
            return Context.current();
        }
        return Context.current().with(span);
    }

    /**
     * Checks if tracing is available and properly configured.
     *
     * @return true if tracing is available
     */
    public static boolean isTracingAvailable() {
        try {
            // Try to access the tracer to check if OpenTelemetry is configured
            GlobalOpenTelemetry.get();
            return true;
        } catch (Exception e) {
            return false;
        }
    }
}
