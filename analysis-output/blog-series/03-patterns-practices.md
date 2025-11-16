# Patterns and Practices in Apache Flink

**Part 3 of 5 in the Apache Flink Deep Dive Series**

**Author:** Technical Analysis Team
**Date:** November 16, 2025
**Based on Commit:** [`7de3392b`](https://github.com/apache/flink/tree/7de3392b47096fb0f4163b9217a5d344b7361791)

---

## Introduction

Apache Flink's codebase is a masterclass in software engineering. With 173 Maven modules and millions of lines of code, it maintains remarkable consistency and quality. This is no accident—it's the result of carefully applied design patterns, rigorous testing practices, and thoughtful code organization.

In this post, we'll explore:
- Core design patterns employed throughout Flink
- State management best practices
- Comprehensive testing strategies
- Error handling and resilience patterns
- Code organization principles

Whether you're contributing to Flink or building your own distributed system, these patterns provide valuable lessons.

---

## Design Patterns in Flink

### 1. Builder Pattern

Flink makes extensive use of the Builder pattern for complex configuration objects:

```java
// StreamExecutionEnvironment configuration
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

env.setParallelism(4)
    .setBufferTimeout(100)
    .setRestartStrategy(RestartStrategies.fixedDelayRestart(
        3,  // number of restart attempts
        Time.of(10, TimeUnit.SECONDS)
    ));

env.getCheckpointConfig()
    .setCheckpointInterval(60000)
    .setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE)
    .setMinPauseBetweenCheckpoints(30000)
    .setCheckpointTimeout(600000)
    .enableExternalizedCheckpoints(ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION)
    .enableUnalignedCheckpoints();
```

**Why this works:**
- Immutable configuration objects prevent accidental changes
- Fluent API improves readability
- Validation can occur at build time
- Default values are clearly defined

**Implementation example:**

```java
public class CheckpointConfig {
    private long checkpointInterval = -1;
    private CheckpointingMode mode = CheckpointingMode.EXACTLY_ONCE;
    private long minPause = 0;
    private long timeout = 10 * 60 * 1000; // 10 minutes
    private boolean unalignedCheckpoints = false;

    public CheckpointConfig setCheckpointInterval(long interval) {
        checkArgument(interval > 0, "Interval must be positive");
        this.checkpointInterval = interval;
        return this;
    }

    public CheckpointConfig setCheckpointingMode(CheckpointingMode mode) {
        this.mode = checkNotNull(mode);
        return this;
    }

    public CheckpointConfig enableUnalignedCheckpoints() {
        this.unalignedCheckpoints = true;
        return this;
    }

    // ... more configuration methods
}
```

### 2. Strategy Pattern

The Strategy pattern is pervasive in Flink, enabling pluggable behavior:

**Partitioning Strategies:**

```java
// Different partitioning strategies for different needs
public abstract class StreamPartitioner<T> {
    public abstract int selectChannel(T record, int numberOfChannels);
}

public class RebalancePartitioner<T> extends StreamPartitioner<T> {
    @Override
    public int selectChannel(T record, int numberOfChannels) {
        return (nextChannelToSendTo++ % numberOfChannels);
    }
}

public class ShufflePartitioner<T> extends StreamPartitioner<T> {
    @Override
    public int selectChannel(T record, int numberOfChannels) {
        return random.nextInt(numberOfChannels);
    }
}

public class KeyGroupStreamPartitioner<T> extends StreamPartitioner<T> {
    private final KeySelector<T, ?> keySelector;

    @Override
    public int selectChannel(T record, int numberOfChannels) {
        K key = keySelector.getKey(record);
        return KeyGroupRangeAssignment.assignKeyToParallelOperator(
            key, maxParallelism, numberOfChannels);
    }
}
```

**State Backend Strategies:**

```java
// Pluggable state storage
public interface StateBackend extends Serializable {
    <K> AbstractKeyedStateBackend<K> createKeyedStateBackend(
        Environment env,
        JobID jobID,
        String operatorIdentifier,
        TypeSerializer<K> keySerializer,
        int numberOfKeyGroups,
        KeyGroupRange keyGroupRange,
        TaskKvStateRegistry kvStateRegistry,
        CheckpointStorageAccess checkpointStorage
    ) throws Exception;
}

// In-memory implementation
public class MemoryStateBackend implements StateBackend { ... }

// RocksDB implementation
public class EmbeddedRocksDBStateBackend implements StateBackend { ... }

// Custom implementation
public class MyCustomStateBackend implements StateBackend { ... }
```

**Scheduler Strategies:**

```java
// Different scheduling strategies for different workloads
public interface SchedulerNG extends AutoCloseable {
    void startScheduling();
    void suspend(Throwable cause);
    void cancel();
    // ...
}

public class DefaultScheduler implements SchedulerNG { ... }
public class AdaptiveBatchScheduler implements SchedulerNG { ... }
```

### 3. Template Method Pattern

Operators use Template Method to define execution skeleton while allowing customization:

```java
public abstract class AbstractStreamOperator<OUT> implements StreamOperator<OUT> {

    // Template method defines the algorithm structure
    public final void processElement(StreamRecord<IN> element) throws Exception {
        // Before processing hook
        beforeProcessElement(element);

        // Actual processing (implemented by subclasses)
        processElementInternal(element);

        // After processing hook
        afterProcessElement(element);

        // Metrics collection
        numRecordsIn.inc();
    }

    // Abstract method to be implemented by subclasses
    protected abstract void processElementInternal(StreamRecord<IN> element) throws Exception;

    // Hooks with default implementations
    protected void beforeProcessElement(StreamRecord<IN> element) {}
    protected void afterProcessElement(StreamRecord<IN> element) {}

    // Lifecycle template methods
    public void open() throws Exception {
        initializeState();
        initializeMetrics();
        openSubclass();  // Hook for subclass initialization
    }

    public void close() throws Exception {
        closeSubclass();  // Hook for subclass cleanup
        cleanupState();
        cleanupMetrics();
    }

    protected void openSubclass() throws Exception {}
    protected void closeSubclass() throws Exception {}
}
```

**Concrete implementations:**

```java
public class StreamMap<IN, OUT> extends AbstractStreamOperator<OUT>
        implements OneInputStreamOperator<IN, OUT> {

    private final MapFunction<IN, OUT> mapper;

    @Override
    protected void processElementInternal(StreamRecord<IN> element) throws Exception {
        OUT result = mapper.map(element.getValue());
        output.collect(element.replace(result));
    }
}

public class StreamFilter<IN> extends AbstractStreamOperator<IN>
        implements OneInputStreamOperator<IN, IN> {

    private final FilterFunction<IN> filter;

    @Override
    protected void processElementInternal(StreamRecord<IN> element) throws Exception {
        if (filter.filter(element.getValue())) {
            output.collect(element);
        }
    }
}
```

### 4. Factory Pattern

Factories handle complex object creation with dependency injection:

```java
// Operator factory allows delayed instantiation
public interface StreamOperatorFactory<OUT> extends Serializable {
    <T extends StreamOperator<OUT>> T createStreamOperator(
        StreamOperatorParameters<OUT> parameters);

    Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader classLoader);
}

// Simple factory for stateless operators
public class SimpleOperatorFactory<OUT> implements StreamOperatorFactory<OUT> {
    private final StreamOperator<OUT> operator;

    @Override
    public <T extends StreamOperator<OUT>> T createStreamOperator(
            StreamOperatorParameters<OUT> parameters) {
        return (T) operator;
    }
}

// Complex factory for stateful operators
public class ProcessOperatorFactory<IN, OUT> implements StreamOperatorFactory<OUT> {
    private final ProcessFunction<IN, OUT> function;

    @Override
    public <T extends StreamOperator<OUT>> T createStreamOperator(
            StreamOperatorParameters<OUT> parameters) {
        ProcessOperator<IN, OUT> operator = new ProcessOperator<>(function);
        operator.setup(
            parameters.getContainingTask(),
            parameters.getStreamConfig(),
            parameters.getOutput()
        );
        return (T) operator;
    }
}
```

### 5. Visitor Pattern

Used for traversing execution graphs and applying transformations:

```java
public interface ExecutionGraphVisitor {
    void visitExecutionJobVertex(ExecutionJobVertex vertex);
    void visitExecutionVertex(ExecutionVertex vertex);
    void visitExecution(Execution execution);
}

// Example: Collecting metrics
public class MetricsCollectorVisitor implements ExecutionGraphVisitor {
    private final Map<JobVertexID, Metrics> metrics = new HashMap<>();

    @Override
    public void visitExecutionJobVertex(ExecutionJobVertex vertex) {
        Metrics m = new Metrics();
        m.parallelism = vertex.getParallelism();
        m.name = vertex.getName();
        metrics.put(vertex.getJobVertexId(), m);
    }

    @Override
    public void visitExecutionVertex(ExecutionVertex vertex) {
        // Collect per-subtask metrics
    }

    @Override
    public void visitExecution(Execution execution) {
        // Collect execution attempt metrics
    }

    public Map<JobVertexID, Metrics> getMetrics() {
        return metrics;
    }
}

// Usage
ExecutionGraph graph = ...;
MetricsCollectorVisitor visitor = new MetricsCollectorVisitor();
graph.accept(visitor);
Map<JobVertexID, Metrics> metrics = visitor.getMetrics();
```

### 6. Chain of Responsibility Pattern

Output collectors form a chain of responsibility:

```java
// Base interface
public interface Output<T> {
    void collect(StreamRecord<T> record);
    void emitWatermark(Watermark mark);
}

// Chain element 1: Metrics collection
public class CountingOutput<T> implements Output<T> {
    private final Output<T> delegate;
    private long count = 0;

    @Override
    public void collect(StreamRecord<T> record) {
        count++;
        delegate.collect(record);
    }

    @Override
    public void emitWatermark(Watermark mark) {
        delegate.emitWatermark(mark);
    }
}

// Chain element 2: Latency tracking
public class LatencyTrackingOutput<T> implements Output<T> {
    private final Output<T> delegate;

    @Override
    public void collect(StreamRecord<T> record) {
        long latency = System.currentTimeMillis() - record.getTimestamp();
        recordLatency(latency);
        delegate.collect(record);
    }

    @Override
    public void emitWatermark(Watermark mark) {
        delegate.emitWatermark(mark);
    }
}

// Chain element 3: Actual output
public class RecordWriterOutput<T> implements Output<T> {
    private final RecordWriter<SerializationDelegate<StreamRecord<T>>> recordWriter;

    @Override
    public void collect(StreamRecord<T> record) {
        recordWriter.emit(new SerializationDelegate<>(record));
    }

    @Override
    public void emitWatermark(Watermark mark) {
        recordWriter.broadcastEvent(new WatermarkEvent(mark));
    }
}

// Building the chain
Output<Event> output = new CountingOutput<>(
    new LatencyTrackingOutput<>(
        new RecordWriterOutput<>(recordWriter)
    )
);
```

### 7. Observer Pattern (Listeners)

Flink uses observers extensively for lifecycle and state change notifications:

```java
// Job status changes
public interface JobStatusListener {
    void jobStatusChanges(JobID jobId, JobStatus newStatus, long timestamp, Throwable error);
}

// Checkpoint completion
public interface CheckpointListener {
    void notifyCheckpointComplete(long checkpointId) throws Exception;
    void notifyCheckpointAborted(long checkpointId) throws Exception;
}

// Task lifecycle
public interface TaskManagerListener {
    void taskAdded(TaskExecutionState task);
    void taskRemoved(TaskExecutionState task);
    void taskFailed(TaskExecutionState task, Throwable cause);
}

// Implementation example
public class MetricsReporter implements JobStatusListener {
    @Override
    public void jobStatusChanges(JobID jobId, JobStatus newStatus, long timestamp, Throwable error) {
        metricsSystem.recordJobStatus(jobId, newStatus, timestamp);
        if (newStatus.isTerminalState()) {
            generateJobReport(jobId);
        }
    }
}
```

---

## State Management Patterns

### Pattern 1: State Descriptors

State is accessed through descriptors that define structure and serialization:

```java
public class MyStatefulFunction extends RichFlatMapFunction<Event, Result> {

    // State descriptors (configured once)
    private transient ValueState<Long> count;
    private transient ListState<Event> buffer;
    private transient MapState<String, Integer> lookup;

    @Override
    public void open(Configuration parameters) {
        // Initialize state from descriptors
        ValueStateDescriptor<Long> countDesc =
            new ValueStateDescriptor<>("count", Long.class, 0L);
        count = getRuntimeContext().getState(countDesc);

        ListStateDescriptor<Event> bufferDesc =
            new ListStateDescriptor<>("buffer", Event.class);
        buffer = getRuntimeContext().getListState(bufferDesc);

        MapStateDescriptor<String, Integer> lookupDesc =
            new MapStateDescriptor<>("lookup", String.class, Integer.class);
        lookup = getRuntimeContext().getMapState(lookupDesc);
    }

    @Override
    public void flatMap(Event event, Collector<Result> out) throws Exception {
        // Use state
        long currentCount = count.value();
        count.update(currentCount + 1);

        buffer.add(event);

        lookup.put(event.getKey(), event.getValue());

        if (currentCount > threshold) {
            emitResult(out);
        }
    }
}
```

**Benefits:**
- Type-safe state access
- Automatic serialization configuration
- Checkpoint integration
- Queryable state support

### Pattern 2: State TTL (Time-To-Live)

Automatic state cleanup to prevent unbounded growth:

```java
StateTtlConfig ttlConfig = StateTtlConfig
    .newBuilder(Time.days(7))
    .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
    .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
    .cleanupFullSnapshot()
    .build();

ValueStateDescriptor<String> stateDescriptor =
    new ValueStateDescriptor<>("myState", String.class);
stateDescriptor.enableTimeToLive(ttlConfig);

ValueState<String> state = getRuntimeContext().getState(stateDescriptor);
```

**Cleanup strategies:**
- **Full snapshot:** Clean during checkpoints
- **Incremental:** Clean during state access
- **Background:** Periodic cleanup in background thread (RocksDB only)

### Pattern 3: Broadcast State

Share read-only state across all parallel instances:

```java
// Control stream with rules/config
DataStream<Rule> rules = env.addSource(new RuleSource());
MapStateDescriptor<String, Rule> ruleStateDesc =
    new MapStateDescriptor<>("rules", String.class, Rule.class);
BroadcastStream<Rule> broadcastRules = rules.broadcast(ruleStateDesc);

// Data stream
DataStream<Event> events = env.addSource(new EventSource());

// Connect and process
events.connect(broadcastRules)
    .process(new RuleEvaluator())
    .addSink(new ResultSink());

// Processor with broadcast state
public class RuleEvaluator extends KeyedBroadcastProcessFunction<
        String, Event, Rule, Result> {

    @Override
    public void processBroadcastElement(
            Rule rule,
            Context ctx,
            Collector<Result> out) throws Exception {
        // Update broadcast state (all instances get this)
        ctx.getBroadcastState(ruleStateDesc).put(rule.getId(), rule);
    }

    @Override
    public void processElement(
            Event event,
            ReadOnlyContext ctx,
            Collector<Result> out) throws Exception {
        // Read broadcast state (read-only)
        for (Map.Entry<String, Rule> entry :
                ctx.getBroadcastState(ruleStateDesc).immutableEntries()) {
            Rule rule = entry.getValue();
            if (rule.matches(event)) {
                out.collect(new Result(event, rule));
            }
        }
    }
}
```

### Pattern 4: Queryable State

Expose state for external queries:

```java
// Make state queryable
ValueStateDescriptor<Long> descriptor =
    new ValueStateDescriptor<>("count", Long.class);
descriptor.setQueryable("queryable-count");

ValueState<Long> state = getRuntimeContext().getState(descriptor);

// External client queries state
QueryableStateClient client = new QueryableStateClient(tmHostname, proxyPort);

CompletableFuture<ValueState<Long>> resultFuture =
    client.getKvState(
        jobId,
        "queryable-count",
        key,
        BasicTypeInfo.STRING_TYPE_INFO,
        descriptor
    );

ValueState<Long> result = resultFuture.get();
Long count = result.value();
```

---

## Testing Strategies

Flink's codebase demonstrates comprehensive testing at multiple levels.

### 1. Unit Tests

Test individual components in isolation:

```java
public class StreamMapTest {

    @Test
    public void testMapFunction() throws Exception {
        // Setup
        StreamMap<Integer, String> operator = new StreamMap<>(
            new MapFunction<Integer, String>() {
                @Override
                public String map(Integer value) {
                    return "Number: " + value;
                }
            }
        );

        OneInputStreamOperatorTestHarness<Integer, String> testHarness =
            new OneInputStreamOperatorTestHarness<>(operator);

        testHarness.open();

        // Execute
        testHarness.processElement(1, 10);
        testHarness.processElement(2, 20);
        testHarness.processElement(3, 30);

        // Verify
        Queue<Object> output = testHarness.getOutput();
        assertEquals(3, output.size());

        StreamRecord<String> result1 = (StreamRecord<String>) output.poll();
        assertEquals("Number: 1", result1.getValue());

        StreamRecord<String> result2 = (StreamRecord<String>) output.poll();
        assertEquals("Number: 2", result2.getValue());

        testHarness.close();
    }

    @Test
    public void testCheckpointing() throws Exception {
        // Test operator handles checkpoints correctly
        OneInputStreamOperatorTestHarness<Integer, String> testHarness = ...;

        testHarness.processElement(1, 10);
        OperatorSubtaskState snapshot = testHarness.snapshot(0, 0);

        testHarness.processElement(2, 20);

        // Restore from snapshot
        testHarness.initializeState(snapshot);
        testHarness.open();

        // Verify state was restored correctly
    }
}
```

**Test Harness Utilities:**
- `OneInputStreamOperatorTestHarness`
- `TwoInputStreamOperatorTestHarness`
- `KeyedOneInputStreamOperatorTestHarness`
- `BroadcastOperatorTestHarness`

### 2. Integration Tests

Test multiple components together:

```java
public class WindowIntegrationTest {

    @Test
    public void testTumblingEventTimeWindow() throws Exception {
        StreamExecutionEnvironment env =
            StreamExecutionEnvironment.getExecutionEnvironment();
        env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime);
        env.setParallelism(1);

        DataStream<Tuple2<String, Integer>> input = env.fromElements(
            Tuple2.of("a", 1),
            Tuple2.of("a", 2),
            Tuple2.of("b", 3),
            Tuple2.of("a", 4)
        );

        DataStream<Tuple2<String, Integer>> windowed = input
            .assignTimestampsAndWatermarks(...)
            .keyBy(value -> value.f0)
            .window(TumblingEventTimeWindows.of(Duration.ofSeconds(5)))
            .sum(1);

        // Collect results
        CollectSink.values.clear();
        windowed.addSink(new CollectSink());

        env.execute();

        // Verify results
        assertEquals(expectedResults, CollectSink.values);
    }

    private static class CollectSink implements SinkFunction<Tuple2<String, Integer>> {
        public static final List<Tuple2<String, Integer>> values = new ArrayList<>();

        @Override
        public void invoke(Tuple2<String, Integer> value) {
            values.add(value);
        }
    }
}
```

### 3. MiniCluster Tests

Test on a full Flink cluster (in-process):

```java
public class CheckpointRecoveryTest {

    @Test
    public void testExactlyOnceWithFailure() throws Exception {
        Configuration config = new Configuration();
        config.setString(JobManagerOptions.EXECUTION_FAILOVER_STRATEGY, "region");

        MiniClusterWithClientResource cluster = new MiniClusterWithClientResource(
            new MiniClusterResourceConfiguration.Builder()
                .setConfiguration(config)
                .setNumberTaskManagers(2)
                .setNumberSlotsPerTaskManager(2)
                .build()
        );

        cluster.before();

        try {
            StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();
            env.enableCheckpointing(100);

            DataStream<Integer> numbers = env.addSource(new FailingSource())
                .keyBy(x -> x % 2)
                .map(new StatefulMapper());

            numbers.addSink(new ValidatingSink());

            JobExecutionResult result = env.execute();

            // Verify exactly-once semantics maintained despite failure
            assertTrue(ValidatingSink.isValid());

        } finally {
            cluster.after();
        }
    }
}
```

### 4. End-to-End Tests

Full system tests with real external systems:

```java
public class KafkaEndToEndTest {

    @ClassRule
    public static KafkaContainer kafka = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:latest")
    );

    @Test
    public void testKafkaSourceAndSink() throws Exception {
        // Create Kafka topics
        createTopic("input-topic");
        createTopic("output-topic");

        // Produce test data to Kafka
        produceTestData("input-topic", testRecords);

        // Run Flink job
        StreamExecutionEnvironment env = ...;
        env.addSource(
            KafkaSource.<Event>builder()
                .setBootstrapServers(kafka.getBootstrapServers())
                .setTopics("input-topic")
                .build()
        )
        .map(new ProcessEvent())
        .sinkTo(
            KafkaSink.<Result>builder()
                .setBootstrapServers(kafka.getBootstrapServers())
                .setRecordSerializer(...)
                .build()
        );

        env.execute();

        // Verify output in Kafka
        List<Result> results = consumeResults("output-topic");
        assertEquals(expectedResults, results);
    }
}
```

### 5. Property-Based Testing

Using QuickCheck-style property testing:

```java
public class SerializationTest {

    @Test
    public void testSerializationRoundTrip() {
        // Generate random instances
        Generator<MyData> generator = MyDataGenerator.create();

        qt()
            .forAll(generator)
            .check(data -> {
                // Property: serialize then deserialize should equal original
                TypeSerializer<MyData> serializer = new MyDataSerializer();

                ByteBuffer buffer = serialize(data, serializer);
                MyData deserialized = deserialize(buffer, serializer);

                return data.equals(deserialized);
            });
    }
}
```

---

## Error Handling Patterns

### Pattern 1: Restart Strategies

Configure automatic recovery from failures:

```java
// Fixed delay restart
env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
    3,      // number of restart attempts
    Time.of(10, TimeUnit.SECONDS)  // delay between attempts
));

// Failure rate restart
env.setRestartStrategy(RestartStrategies.failureRateRestart(
    3,      // max failures per interval
    Time.of(5, TimeUnit.MINUTES),  // failure rate interval
    Time.of(10, TimeUnit.SECONDS)  // delay between attempts
));

// Exponential backoff
env.setRestartStrategy(RestartStrategies.exponentialDelayRestart(
    Time.milliseconds(1),     // initial backoff
    Time.milliseconds(1000),  // max backoff
    1.5,                      // backoff multiplier
    Time.milliseconds(10000), // reset threshold
    0.1                       // jitter
));
```

### Pattern 2: Side Outputs for Error Handling

Route errors to a separate stream:

```java
final OutputTag<Event> errorTag = new OutputTag<Event>("errors"){};

DataStream<Result> results = events
    .process(new ProcessFunction<Event, Result>() {
        @Override
        public void processElement(Event event, Context ctx, Collector<Result> out) {
            try {
                Result result = process(event);
                out.collect(result);
            } catch (Exception e) {
                // Route to side output
                ctx.output(errorTag, event);
            }
        }
    });

// Process errors separately
DataStream<Event> errors = results.getSideOutput(errorTag);
errors.addSink(new ErrorSink());
```

### Pattern 3: Graceful Degradation

Continue processing even when external services are unavailable:

```java
public class ResilientEnrichmentFunction extends AsyncFunction<Event, EnrichedEvent> {

    private final CircuitBreaker circuitBreaker = new CircuitBreaker();

    @Override
    public void asyncInvoke(Event event, ResultFuture<EnrichedEvent> resultFuture) {
        if (circuitBreaker.isOpen()) {
            // Circuit open, use cached data or default
            resultFuture.complete(Collections.singleton(
                new EnrichedEvent(event, getCachedData(event))));
            return;
        }

        externalService.enrichAsync(event)
            .whenComplete((enrichedData, throwable) -> {
                if (throwable != null) {
                    circuitBreaker.recordFailure();
                    // Fallback to partial enrichment
                    resultFuture.complete(Collections.singleton(
                        new EnrichedEvent(event, getDefaultData())));
                } else {
                    circuitBreaker.recordSuccess();
                    resultFuture.complete(Collections.singleton(enrichedData));
                }
            });
    }
}
```

---

## Code Organization Principles

### 1. Module Structure

Flink organizes code into logical modules:

```
flink-core/           # Core utilities, type system, serialization
flink-runtime/        # Execution engine, schedulers, network
flink-streaming-java/ # DataStream API
flink-table/          # Table API and SQL
flink-connectors/     # External system connectors
flink-state-backends/ # State storage implementations
flink-formats/        # Serialization formats
flink-metrics/        # Metrics system
```

**Dependency rules:**
- Core modules have no dependencies on higher-level modules
- API modules depend on core, not runtime
- Runtime can depend on core and APIs
- Connectors depend on APIs, not runtime internals

### 2. Package Organization

Within modules, packages follow consistent structure:

```
org.apache.flink.runtime.
├── checkpoint/       # Checkpointing logic
├── executiongraph/   # Execution graph
├── jobgraph/         # Job graph
├── jobmaster/        # JobMaster components
├── operators/        # Operator implementations
├── scheduler/        # Scheduling logic
├── state/            # State management
└── taskmanager/      # TaskManager components
```

### 3. Visibility and Access Control

Thoughtful use of access modifiers:

```java
// Public API - stable, documented
@Public
public class DataStream<T> { ... }

// Public evolving - may change in minor versions
@PublicEvolving
public class AsyncDataStream { ... }

// Internal - not for external use
@Internal
public class StreamTask { ... }

// Visible for testing
@VisibleForTesting
protected void internalMethod() { ... }
```

### 4. Configuration Management

Centralized configuration through ConfigOptions:

```java
public class CheckpointingOptions {

    public static final ConfigOption<Long> CHECKPOINTING_INTERVAL =
        ConfigOptions.key("execution.checkpointing.interval")
            .durationType()
            .noDefaultValue()
            .withDescription("Gets the interval in which checkpoints are periodically scheduled.");

    public static final ConfigOption<CheckpointingMode> CHECKPOINTING_MODE =
        ConfigOptions.key("execution.checkpointing.mode")
            .enumType(CheckpointingMode.class)
            .defaultValue(CheckpointingMode.EXACTLY_ONCE)
            .withDescription("The checkpointing mode (exactly-once vs. at-least-once).");
}
```

---

## Key Takeaways

1. **Design Patterns** - Builder, Strategy, Template Method, Factory, Visitor, Observer enable flexibility and maintainability

2. **State Management** - Descriptors, TTL, broadcast state, and queryable state provide powerful abstractions

3. **Comprehensive Testing** - Unit, integration, MiniCluster, and E2E tests ensure quality at all levels

4. **Error Resilience** - Restart strategies, side outputs, and graceful degradation handle failures elegantly

5. **Code Organization** - Modular structure with clear dependencies and access control

6. **Configuration** - Type-safe, centralized configuration with validation

These patterns are not just implementation details—they're fundamental to Flink's success as a distributed system framework.

---

## What's Next

In Part 4, **"Extending and Integrating Apache Flink"**, we'll explore:

- Building custom sources and sinks
- Implementing custom state backends
- Creating custom functions and operators
- Connector framework deep dive
- Integration patterns for real-world systems

---

## References

- [Flink GitHub Repository](https://github.com/apache/flink)
- [Design Patterns: Elements of Reusable Object-Oriented Software](https://en.wikipedia.org/wiki/Design_Patterns)

**Analysis Base Commit:** [`7de3392b`](https://github.com/apache/flink/tree/7de3392b47096fb0f4163b9217a5d344b7361791)

---

*This blog post is part of a comprehensive analysis of the Apache Flink codebase. All code references are based on commit 7de3392b.*
