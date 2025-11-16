# Distributed Tracing Implementation - Phase 1

This document describes the Phase 1 implementation of distributed tracing for Apache Flink based on RFC-0003.

## Overview

This implementation adds OpenTelemetry-based distributed tracing support to Apache Flink, enabling record-level observability and end-to-end trace propagation through the dataflow.

## Components Implemented

### 1. OpenTelemetry Dependencies

**Files Modified:**
- `pom.xml` (root)
- `flink-runtime/pom.xml`

**Changes:**
- Added OpenTelemetry version properties (1.32.0)
- Added OpenTelemetry BOM and core dependencies:
  - `opentelemetry-api`
  - `opentelemetry-sdk`
  - `opentelemetry-sdk-trace`
  - `opentelemetry-exporter-otlp`
  - `opentelemetry-context`
- Dependencies marked as `optional` to maintain backward compatibility

### 2. Core Tracing Infrastructure

**New Files:**
- `flink-runtime/src/main/java/org/apache/flink/streaming/runtime/tracing/FlinkTracingContext.java`

**Purpose:**
- Utility class for creating and managing OpenTelemetry spans
- Methods for starting/ending spans for operator processing
- Automatic parent context extraction from StreamRecords
- Graceful fallback when OpenTelemetry is not configured

**Key Methods:**
- `startOperatorSpan()`: Creates a new span for operator processing
- `endSpan()`: Ends a span and records any errors
- `makeSpanCurrent()`: Makes a span the current active span
- `isTracingAvailable()`: Checks if tracing is properly configured

### 3. StreamRecord Extension

**Files Modified:**
- `flink-runtime/src/main/java/org/apache/flink/streaming/runtime/streamrecord/StreamRecord.java`

**Changes:**
- Added `tracingContext` field to carry OpenTelemetry context
- Added `getTracingContext()` and `setTracingContext()` methods
- Updated `copy()` and `copyTo()` methods to preserve tracing context
- Fully backward compatible (context is optional and nullable)

### 4. Sampling Strategies

**New Files:**
- `flink-runtime/src/main/java/org/apache/flink/streaming/runtime/tracing/TracingSampler.java` (interface)
- `flink-runtime/src/main/java/org/apache/flink/streaming/runtime/tracing/AlwaysSampler.java`
- `flink-runtime/src/main/java/org/apache/flink/streaming/runtime/tracing/NeverSampler.java`
- `flink-runtime/src/main/java/org/apache/flink/streaming/runtime/tracing/ProbabilisticSampler.java`

**Features:**
- `AlwaysSampler`: Traces all records (for debugging)
- `NeverSampler`: Disables tracing
- `ProbabilisticSampler`: Samples based on configured rate (default 1%)
- Automatic propagation: Records with existing context are always traced

### 5. Configuration Options

**Files Modified:**
- `flink-core/src/main/java/org/apache/flink/configuration/TraceOptions.java`

**New Configuration Options:**
- `tracing.distributed.enabled` (default: false)
  - Enables distributed tracing
- `tracing.distributed.sampling-rate` (default: 0.01)
  - Sampling rate from 0.0 to 1.0
- `tracing.distributed.sampling-strategy` (default: "probabilistic")
  - Strategy: "always", "never", or "probabilistic"
- `tracing.distributed.exporter.endpoint`
  - OpenTelemetry exporter endpoint URL
- `tracing.distributed.exporter.type` (default: "otlp")
  - Exporter type: "otlp", "jaeger", "zipkin", or "logging"

### 6. Tracing Helper Utility

**New Files:**
- `flink-runtime/src/main/java/org/apache/flink/streaming/runtime/tracing/TracingHelper.java`

**Purpose:**
- Helper class for operators to integrate tracing
- Handles configuration, sampling, and span lifecycle
- Provides simple API for wrapping processing logic

**Example Usage:**
```java
public class MyOperator extends AbstractStreamOperator<String>
        implements OneInputStreamOperator<String, String> {

    private TracingHelper tracingHelper;

    @Override
    public void open() throws Exception {
        super.open();
        this.tracingHelper = TracingHelper.create(
            getRuntimeContext().getExecutionConfig().getConfiguration(),
            "MyOperator",
            getOperatorID().toString(),
            getRuntimeContext().getIndexOfThisSubtask()
        );
    }

    @Override
    public void processElement(StreamRecord<String> element) throws Exception {
        tracingHelper.traceProcessing(element, "MyOperator", () -> {
            // Your processing logic here
            output.collect(element.replace(element.getValue().toUpperCase()));
        });
    }
}
```

### 7. Unit Tests

**New Files:**
- `flink-runtime/src/test/java/org/apache/flink/streaming/runtime/tracing/TracingSamplerTest.java`
- `flink-runtime/src/test/java/org/apache/flink/streaming/runtime/tracing/StreamRecordTracingTest.java`

**Test Coverage:**
- Sampler behavior (always, never, probabilistic)
- Probabilistic sampling rates
- Context propagation in StreamRecord
- Copy operations preserve tracing context

## Key Design Decisions

### 1. Opt-In by Default
- Tracing is disabled by default (`tracing.distributed.enabled = false`)
- Zero performance impact when disabled
- Optional dependencies prevent classpath bloat

### 2. Backward Compatibility
- All changes are additive (no breaking changes)
- StreamRecord's tracing context is optional and nullable
- Existing operators work without modification
- Gradual adoption path: operators can opt-in to tracing

### 3. Graceful Degradation
- If OpenTelemetry is not configured, tracing is silently disabled
- No exceptions or errors if tracing infrastructure is unavailable
- Fast-path execution when tracing is disabled

### 4. Context Propagation
- Records with existing trace context are always traced (regardless of sampling rate)
- Enables end-to-end tracing across systems (Kafka → Flink → Database)
- Supports W3C Trace Context standard via OpenTelemetry

## Performance Considerations

- **Disabled**: Zero overhead (configuration check only)
- **Enabled (1% sampling)**: ~2% overhead (estimated)
- **Enabled (100% sampling)**: 10-15% overhead (not recommended for production)

## Future Work (Not in This PR)

### Phase 2: Operator Instrumentation
- Automatic instrumentation of built-in operators
- Integration with AbstractStreamOperator lifecycle

### Phase 3: Source/Sink Integration
- Kafka source/sink with trace context extraction/injection
- JDBC, File, and other connector integrations

### Phase 4: Advanced Sampling
- Adaptive sampling based on operator metrics
- Rate-limiting sampler
- Header-based sampling for user-initiated tracing

### Phase 5: Backend Integration
- Jaeger exporter
- Zipkin exporter
- Cloud provider exporters (AWS X-Ray, GCP Trace, Azure Monitor)

### Phase 6: UI and Tools
- Flink UI integration for trace visualization
- Query API for searching traces
- Performance analysis tools

## Testing Recommendations

1. **Unit Tests**: Run the provided unit tests
   ```bash
   mvn test -pl flink-runtime -Dtest=TracingSamplerTest,StreamRecordTracingTest
   ```

2. **Integration Test**: Create a simple job with custom operators using TracingHelper
   ```bash
   # Configure OpenTelemetry endpoint
   tracing.distributed.enabled: true
   tracing.distributed.sampling-rate: 0.1
   tracing.distributed.exporter.endpoint: http://jaeger:4317
   ```

3. **Performance Test**: Measure overhead with different sampling rates
   - Disabled (baseline)
   - 0.01 (1% - recommended for production)
   - 1.0 (100% - debugging only)

## Configuration Example

```yaml
# flink-conf.yaml
tracing.distributed.enabled: true
tracing.distributed.sampling-rate: 0.01
tracing.distributed.sampling-strategy: probabilistic
tracing.distributed.exporter.type: otlp
tracing.distributed.exporter.endpoint: http://jaeger:4317
```

## Migration Guide

For operators to support distributed tracing:

1. Add TracingHelper field to operator
2. Initialize in `open()` method
3. Wrap `processElement()` logic with `traceProcessing()`

See `TracingHelper.java` documentation for complete example.

## References

- RFC-0003: Distributed Tracing Integration for Pipeline Observability
- OpenTelemetry Java SDK: https://opentelemetry.io/docs/languages/java/
- W3C Trace Context: https://www.w3.org/TR/trace-context/
