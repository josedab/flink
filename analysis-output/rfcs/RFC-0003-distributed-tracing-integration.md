# RFC-0003: Distributed Tracing Integration for Pipeline Observability

**Status:** Draft
**Author:** Flink Analysis Team
**Created:** November 16, 2025
**Based on Commit:** [`7de3392b`](https://github.com/apache/flink/tree/7de3392b47096fb0f4163b9217a5d344b7361791)

---

## Summary

This RFC proposes comprehensive distributed tracing integration for Apache Flink using OpenTelemetry, enabling end-to-end visibility into record processing, operator performance, and pipeline behavior. Currently, Flink provides metrics and logs, but lacks the ability to trace individual records through the dataflow or correlate events across distributed operators. This proposal introduces record-level tracing, operator span instrumentation, and integration with popular tracing backends (Jaeger, Zipkin, Cloud providers).

---

## Motivation

### Current Observability Gaps

Flink provides excellent metrics (throughput, latency, backpressure) and logs, but:

1. **No Record-Level Visibility:** Cannot trace a single record's journey through the pipeline
2. **Limited Causality:** Hard to correlate events across operators and tasks
3. **Debugging Difficulty:** Finding root cause of errors requires manual log correlation
4. **Performance Analysis:** Cannot identify bottlenecks for specific record types
5. **Integration Gaps:** No native support for distributed tracing ecosystems

### Real-World Problems

**Problem 1: Debugging Data Quality Issues**
```
User report: "Some transactions are missing from the dashboard"

Current debugging process:
1. Check logs across 100+ task managers (hours)
2. Manually correlate timestamps
3. Guess which operator dropped the record
4. Still unclear why

Desired: Trace transaction ID through pipeline, see exactly where/why it was dropped
```

**Problem 2: Latency Spikes**
```
Observation: P99 latency increased from 100ms to 5s

Current debugging:
1. Check metrics - which operator is slow?
2. Check logs - any errors?
3. Profile JVM - hotspots?
4. Still don't know which record types are slow

Desired: See latency breakdown per operator for slow records
```

**Problem 3: Cross-Service Debugging**
```
Scenario: Flink reads from Kafka, enriches from database, writes to Elasticsearch

Problem: Some records fail in Elasticsearch

Current:  Check Flink logs, Kafka offsets, database logs, ES logs separately
Desired: Single trace showing record flow across all systems
```

### Benefits

- **Record-Level Debugging:** Trace individual records end-to-end
- **Performance Insights:** Identify slow operators for specific data patterns
- **Error Attribution:** Pinpoint exact operator and record causing errors
- **Cross-System Visibility:** Trace across Kafka, Flink, databases, etc.
- **Production Debugging:** Debug live systems without adding instrumentation

---

## Detailed Design

### 1. OpenTelemetry Integration

Use OpenTelemetry as the standard tracing API:

```java
public class FlinkTracingContext {

    private static final Tracer tracer = GlobalOpenTelemetry.getTracer("flink");

    public static Span startOperatorSpan(
            String operatorName,
            StreamRecord<?> record) {

        // Extract parent context from record (if exists)
        Context parentContext = record.getTracingContext();

        // Start new span
        Span span = tracer.spanBuilder(operatorName)
            .setParent(parentContext)
            .setAttribute("flink.operator.name", operatorName)
            .setAttribute("flink.operator.id", getOperatorId())
            .setAttribute("flink.parallelism.index", getSubtaskIndex())
            .setAttribute("flink.record.timestamp", record.getTimestamp())
            .setSpanKind(SpanKind.INTERNAL)
            .startSpan();

        return span;
    }

    public static void endSpan(Span span, Throwable error) {
        if (error != null) {
            span.recordException(error);
            span.setStatus(StatusCode.ERROR);
        }
        span.end();
    }
}
```

### 2. Record Context Propagation

Extend StreamRecord to carry tracing context:

```java
public final class StreamRecord<T> {

    private T value;
    private long timestamp;

    // New: Tracing context
    private Context tracingContext;

    public StreamRecord(T value, long timestamp) {
        this.value = value;
        this.timestamp = timestamp;
        this.tracingContext = Context.current();  // Capture current context
    }

    public Context getTracingContext() {
        return tracingContext;
    }

    public void setTracingContext(Context context) {
        this.tracingContext = context;
    }

    public StreamRecord<T> replaceWithContext(T newValue, Context context) {
        StreamRecord<T> record = this.replace(newValue);
        record.setTracingContext(context);
        return record;
    }
}
```

### 3. Operator Instrumentation

Automatically instrument operators:

```java
public abstract class AbstractStreamOperator<OUT> implements StreamOperator<OUT> {

    private boolean tracingEnabled;
    private double samplingRate = 0.01;  // Sample 1% of records

    @Override
    public final void processElement(StreamRecord<IN> element) throws Exception {
        Span span = null;

        if (tracingEnabled && shouldTrace(element)) {
            span = FlinkTracingContext.startOperatorSpan(
                getOperatorName(),
                element
            );

            // Make this span the active context
            try (Scope scope = span.makeCurrent()) {
                processElementInternal(element);
            } catch (Exception e) {
                FlinkTracingContext.endSpan(span, e);
                throw e;
            }

            FlinkTracingContext.endSpan(span, null);
        } else {
            processElementInternal(element);
        }
    }

    private boolean shouldTrace(StreamRecord<IN> element) {
        // Always trace if context exists (propagated from upstream)
        if (element.getTracingContext() != null) {
            return true;
        }

        // Otherwise, sample based on configured rate
        return Math.random() < samplingRate;
    }

    protected abstract void processElementInternal(StreamRecord<IN> element) throws Exception;
}
```

### 4. Source Integration

Integrate with external system traces:

```java
public class KafkaSourceWithTracing<T> extends KafkaSource<T> {

    @Override
    public void emitRecord(
            ConsumerRecord<byte[], byte[]> record,
            SourceOutput<T> output,
            KafkaPartitionState state) {

        // Extract trace context from Kafka headers
        Context parentContext = extractKafkaTraceContext(record.headers());

        // Start span for Flink processing
        Span span = tracer.spanBuilder("kafka-source")
            .setParent(parentContext)
            .setAttribute("messaging.system", "kafka")
            .setAttribute("messaging.destination", record.topic())
            .setAttribute("messaging.kafka.partition", record.partition())
            .setAttribute("messaging.kafka.offset", record.offset())
            .setSpanKind(SpanKind.CONSUMER)
            .startSpan();

        try (Scope scope = span.makeCurrent()) {
            T value = deserialize(record);
            StreamRecord<T> streamRecord = new StreamRecord<>(value, record.timestamp());
            streamRecord.setTracingContext(Context.current());
            output.collect(streamRecord);
        } finally {
            span.end();
        }
    }

    private Context extractKafkaTraceContext(Headers headers) {
        // Extract W3C trace context from Kafka headers
        TextMapGetter<Headers> getter = new TextMapGetter<>() {
            @Override
            public Iterable<String> keys(Headers carrier) {
                return StreamSupport.stream(carrier.spliterator(), false)
                    .map(Header::key)
                    .collect(Collectors.toList());
            }

            @Override
            public String get(Headers carrier, String key) {
                Header header = carrier.lastHeader(key);
                return header != null ? new String(header.value()) : null;
            }
        };

        return W3CTraceContextPropagator.getInstance()
            .extract(Context.current(), headers, getter);
    }
}
```

### 5. Sink Integration

Propagate context to external systems:

```java
public class ElasticsearchSinkWithTracing<T> extends ElasticsearchSink<T> {

    @Override
    public void invoke(T value, Context context) throws Exception {
        // Start span
        Span span = tracer.spanBuilder("elasticsearch-sink")
            .setSpanKind(SpanKind.CLIENT)
            .setAttribute("db.system", "elasticsearch")
            .setAttribute("db.operation", "index")
            .setAttribute("db.elasticsearch.index", indexName)
            .startSpan();

        try (Scope scope = span.makeCurrent()) {
            // Inject trace context into document
            Map<String, Object> document = toDocument(value);
            document.put("_trace_id", span.getSpanContext().getTraceId());
            document.put("_span_id", span.getSpanContext().getSpanId());

            // Index document
            elasticsearchClient.index(document);

            span.setStatus(StatusCode.OK);
        } catch (Exception e) {
            span.recordException(e);
            span.setStatus(StatusCode.ERROR);
            throw e;
        } finally {
            span.end();
        }
    }
}
```

### 6. Tracing Configuration

```yaml
# Enable tracing
tracing.enabled: true

# Sampling configuration
tracing.sampling.rate: 0.01  # Sample 1% of records
tracing.sampling.strategy: probabilistic  # or: always, never, rate-limiting

# OpenTelemetry exporter
tracing.exporter.type: otlp  # or: jaeger, zipkin, logging
tracing.exporter.endpoint: http://jaeger:4317
tracing.exporter.headers: "Authorization=Bearer ${TOKEN}"

# Batch configuration
tracing.batch.max-queue-size: 2048
tracing.batch.max-export-batch-size: 512
tracing.batch.schedule-delay: 5s

# Resource attributes
tracing.resource.attributes:
  service.name: flink-job
  service.namespace: production
  deployment.environment: prod
```

### 7. Sampling Strategies

```java
public interface TracingSampler {
    boolean shouldSample(StreamRecord<?> record, String operatorName);
}

// Probabilistic sampling
public class ProbabilisticSampler implements TracingSampler {
    private final double rate;

    @Override
    public boolean shouldSample(StreamRecord<?> record, String operatorName) {
        return Math.random() < rate;
    }
}

// Rate-limiting sampling
public class RateLimitingSampler implements TracingSampler {
    private final RateLimiter rateLimiter;

    @Override
    public boolean shouldSample(StreamRecord<?> record, String operatorName) {
        return rateLimiter.tryAcquire();
    }
}

// Adaptive sampling (smart)
public class AdaptiveSampler implements TracingSampler {
    private final Map<String, Double> operatorRates = new ConcurrentHashMap<>();
    private final MetricsCollector metrics;

    @Override
    public boolean shouldSample(StreamRecord<?> record, String operatorName) {
        // Sample more from slow/error-prone operators
        double rate = operatorRates.computeIfAbsent(operatorName, op -> {
            OperatorMetrics m = metrics.getMetrics(op);
            double baseRate = 0.01;

            if (m.getErrorRate() > 0.001) {
                baseRate *= 10;  // 10x sampling for operators with errors
            }

            if (m.getP99Latency() > 1000) {  // > 1s
                baseRate *= 5;   // 5x sampling for slow operators
            }

            return Math.min(baseRate, 0.5);  // Cap at 50%
        });

        return Math.random() < rate;
    }
}

// Header-based sampling (user-initiated)
public class HeaderBasedSampler implements TracingSampler {

    @Override
    public boolean shouldSample(StreamRecord<?> record, String operatorName) {
        // Always trace if user added debug header
        if (record.getValue() instanceof HasHeaders) {
            HasHeaders event = (HasHeaders) record.getValue();
            return event.getHeaders().containsKey("X-Debug-Trace");
        }
        return false;
    }
}
```

### 8. Query and Analysis UI

Provide UI for tracing queries:

```java
@RestController
@RequestMapping("/api/tracing")
public class TracingController {

    @GetMapping("/traces/{traceId}")
    public Trace getTrace(@PathVariable String traceId) {
        // Retrieve trace from backend
        return tracingBackend.getTrace(traceId);
    }

    @GetMapping("/traces")
    public List<Trace> searchTraces(
            @RequestParam(required = false) String serviceName,
            @RequestParam(required = false) Long minDuration,
            @RequestParam(required = false) String operatorName,
            @RequestParam(required = false) String errorType) {

        return tracingBackend.searchTraces(
            TracingQuery.builder()
                .serviceName(serviceName)
                .minDuration(minDuration)
                .operatorName(operatorName)
                .errorType(errorType)
                .build()
        );
    }

    @GetMapping("/traces/slow")
    public List<Trace> getSlowTraces(
            @RequestParam(defaultValue = "1000") long thresholdMs,
            @RequestParam(defaultValue = "100") int limit) {

        return tracingBackend.searchTraces(
            TracingQuery.builder()
                .minDuration(thresholdMs)
                .limit(limit)
                .orderBy("duration DESC")
                .build()
        );
    }
}
```

---

## Example Usage

### Example 1: End-to-End Trace

```java
// Job definition
env.getConfig().set("tracing.enabled", true);
env.getConfig().set("tracing.sampling.rate", 0.01);

DataStream<Event> events = env.addSource(new KafkaSourceWithTracing<>());
events
    .map(new ParseEvent())        // Span 1: parse
    .keyBy(Event::getUserId)
    .process(new EnrichEvent())   // Span 2: enrich
    .addSink(new ElasticsearchSinkWithTracing<>());  // Span 3: sink

// Trace visualization:
// Kafka (100ms)
//   └─ parse (5ms)
//       └─ enrich (200ms) <- bottleneck!
//           └─ elasticsearch-sink (50ms)
```

### Example 2: Debug Specific Record

```bash
# Add debug header to Kafka message
kafka-console-producer --topic events \
  --property "headers=X-Debug-Trace:true" \
  --bootstrap-server localhost:9092

# Send record
{"userId": "user123", "action": "purchase"}

# Flink will automatically trace this record end-to-end
# View trace in Jaeger UI using user123 as filter
```

### Example 3: Performance Analysis

```java
// Enable adaptive sampling for operator with high latency
AdaptiveSampler sampler = new AdaptiveSampler(metricsCollector);

// Sampler automatically increases sampling for slow operators
// Query slow traces
List<Trace> slowTraces = tracingBackend.searchTraces(
    TracingQuery.builder()
        .operatorName("EnrichEvent")
        .minDuration(1000)  // > 1s
        .limit(100)
        .build()
);

// Analyze common patterns in slow traces
slowTraces.forEach(trace -> {
    analyzeBottleneck(trace);
});
```

---

## Implementation Plan

### Phase 1: Core Infrastructure (3 months)

- [ ] Integrate OpenTelemetry SDK
- [ ] Extend StreamRecord with tracing context
- [ ] Implement context propagation through operators
- [ ] Basic span creation and export

### Phase 2: Operator Instrumentation (3 months)

- [ ] Instrument AbstractStreamOperator
- [ ] Instrument all built-in operators
- [ ] Add operator-specific attributes
- [ ] Performance optimization (minimal overhead)

### Phase 3: Source/Sink Integration (3 months)

- [ ] Kafka source/sink with trace context
- [ ] JDBC source/sink with trace context
- [ ] File source/sink with trace context
- [ ] Custom connector API for tracing

### Phase 4: Sampling and Configuration (2 months)

- [ ] Implement sampling strategies
- [ ] Configuration framework
- [ ] Runtime sampler adjustment
- [ ] Documentation

### Phase 5: Backends and UIs (3 months)

- [ ] Jaeger exporter
- [ ] Zipkin exporter
- [ ] Cloud provider exporters (AWS X-Ray, GCP Trace, Azure Monitor)
- [ ] Query API
- [ ] Flink UI integration

### Phase 6: Advanced Features (3 months)

- [ ] Adaptive sampling
- [ ] Cross-job tracing (for pipelines with multiple jobs)
- [ ] Trace-based debugging tools
- [ ] Performance analysis tools

**Total Estimated Time:** 17 months

---

## Backwards Compatibility

### Full Compatibility

- Tracing is opt-in (disabled by default)
- No changes to existing APIs
- No performance impact when disabled
- StreamRecord changes are additive

### Performance

- **Disabled:** Zero overhead
- **Enabled (1% sampling):** < 2% overhead
- **Enabled (100% sampling):** 10-15% overhead (not recommended for production)

---

## Alternatives Considered

### Alternative 1: Log-Based Correlation

**Approach:** Add correlation IDs to logs instead of distributed tracing.

**Pros:** Simpler, uses existing infrastructure

**Cons:** No timing information, manual correlation, no cross-system support

**Decision:** Rejected - doesn't provide structured visibility

### Alternative 2: Custom Tracing Framework

**Approach:** Build Flink-specific tracing instead of OpenTelemetry.

**Pros:** Optimized for Flink

**Cons:** Proprietary, no ecosystem integration, reinventing the wheel

**Decision:** Rejected - OpenTelemetry is the standard

### Alternative 3: Sampling at Source Only

**Approach:** Only trace records selected at source.

**Pros:** Consistent sampling

**Cons:** Can't trace errors that only happen downstream

**Decision:** Rejected - need flexibility to sample at any point

---

## Open Questions

1. **Should tracing context be serialized during shuffles?**
   - Proposed: Yes, serialize as part of StreamRecord

2. **How to handle context size overhead?**
   - Proposed: Compress context, use TraceID+SpanID only (128 bits)

3. **What about user-defined functions?**
   - Proposed: Provide TracingHelper API for manual instrumentation

4. **Checkpoint interaction?**
   - Proposed: Don't persist tracing context in checkpoints (ephemeral)

5. **Multi-tenancy?**
   - Proposed: Add tenant ID as span attribute

---

## Success Metrics

- **Adoption:** 40%+ of jobs enable tracing within 6 months
- **Debug Time:** 50%+ reduction in time to root-cause issues
- **Overhead:** < 2% performance impact with 1% sampling
- **Integration:** Support for all major tracing backends
- **User Satisfaction:** 85%+ find tracing valuable for debugging

---

## References

- [OpenTelemetry Specification](https://opentelemetry.io/docs/reference/specification/)
- [W3C Trace Context](https://www.w3.org/TR/trace-context/)
- [Google Dapper Paper](https://research.google/pubs/pub36356/)
- [Jaeger](https://www.jaegertracing.io/)

**Analysis Base Commit:** [`7de3392b`](https://github.com/apache/flink/tree/7de3392b47096fb0f4163b9217a5d344b7361791)

---

*This RFC addresses a critical observability gap in Apache Flink and aligns with industry standards for distributed tracing.*
