# Extending and Integrating Apache Flink

**Part 4 of 5 in the Apache Flink Deep Dive Series**

**Author:** Technical Analysis Team
**Date:** November 16, 2025
**Based on Commit:** [`7de3392b`](https://github.com/apache/flink/tree/7de3392b47096fb0f4163b9217a5d344b7361791)

---

## Introduction

One of Flink's greatest strengths is its extensibility. The framework provides well-defined extension points that allow you to integrate with virtually any external system, customize execution behavior, and implement domain-specific optimizations.

In this post, we'll explore:
- The new Source/Sink connector API (FLIP-27)
- Building custom state backends
- Creating custom operators and functions
- Extending the Table/SQL ecosystem
- Real-world integration patterns

---

## Modern Connector API: Sources

### The New Source API (FLIP-27)

Flink's new connector API provides a unified interface for both bounded (batch) and unbounded (streaming) data sources:

```java
@Public
public interface Source<T, SplitT extends SourceSplit, EnumChkT>
        extends Serializable {

    Boundedness getBoundedness();

    SplitEnumerator<SplitT, EnumChkT> createEnumerator(
        SplitEnumeratorContext<SplitT> enumContext) throws Exception;

    SourceReader<T, SplitT> createReader(
        SourceReaderContext readerContext) throws Exception;

    SimpleVersionedSerializer<SplitT> getSplitSerializer();

    SimpleVersionedSerializer<EnumChkT> getEnumeratorCheckpointSerializer();
}
```

### Building a Custom Source

Let's build a custom source for reading from a REST API with pagination:

```java
public class RestApiSource implements Source<JsonNode, RestApiSplit, RestApiEnumState> {

    private final String apiEndpoint;
    private final int recordsPerPage;

    public RestApiSource(String apiEndpoint, int recordsPerPage) {
        this.apiEndpoint = apiEndpoint;
        this.recordsPerPage = recordsPerPage;
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;  // Pagination has an end
    }

    @Override
    public SplitEnumerator<RestApiSplit, RestApiEnumState> createEnumerator(
            SplitEnumeratorContext<RestApiSplit> context) {
        return new RestApiSplitEnumerator(apiEndpoint, recordsPerPage, context);
    }

    @Override
    public SourceReader<JsonNode, RestApiSplit> createReader(
            SourceReaderContext context) {
        return new RestApiSourceReader(apiEndpoint, context);
    }

    @Override
    public SimpleVersionedSerializer<RestApiSplit> getSplitSerializer() {
        return new RestApiSplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<RestApiEnumState> getEnumeratorCheckpointSerializer() {
        return new RestApiEnumStateSerializer();
    }
}
```

### Split Enumerator

The enumerator discovers and assigns splits (work units) to readers:

```java
public class RestApiSplitEnumerator implements
        SplitEnumerator<RestApiSplit, RestApiEnumState> {

    private final String apiEndpoint;
    private final int recordsPerPage;
    private final SplitEnumeratorContext<RestApiSplit> context;

    private int nextPage = 0;
    private Set<Integer> assignedReaders = new HashSet<>();

    @Override
    public void start() {
        // Discover initial splits
        discoverSplits();
    }

    @Override
    public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
        // Assign next page to requesting reader
        if (hasMorePages()) {
            RestApiSplit split = new RestApiSplit(nextPage++);
            context.assignSplit(split, subtaskId);
            assignedReaders.add(subtaskId);
        } else {
            context.signalNoMoreSplits(subtaskId);
        }
    }

    @Override
    public void addSplitsBack(List<RestApiSplit> splits, int subtaskId) {
        // Handle split reassignment on failure
        splits.forEach(split -> pendingSplits.add(split));
    }

    @Override
    public RestApiEnumState snapshotState(long checkpointId) {
        return new RestApiEnumState(nextPage, assignedReaders);
    }

    @Override
    public void close() {
        // Cleanup
    }

    private void discoverSplits() {
        // Discover total number of pages from API
        int totalRecords = fetchTotalRecordsFromApi();
        int totalPages = (totalRecords + recordsPerPage - 1) / recordsPerPage;
        // Signal readers can start requesting splits
    }
}
```

### Source Reader

The reader processes assigned splits:

```java
public class RestApiSourceReader extends SourceReaderBase<
        JsonNode, JsonNode, RestApiSplit, RestApiSplit> {

    private final String apiEndpoint;

    public RestApiSourceReader(
            String apiEndpoint,
            SourceReaderContext context) {
        super(
            new SingleThreadFetcherManager<>(
                () -> new RestApiSplitFetcher(apiEndpoint)
            ),
            new JsonRecordEmitter(),
            context.getConfiguration(),
            context
        );
        this.apiEndpoint = apiEndpoint;
    }

    @Override
    public void start() {
        // Request first split
        context.sendSplitRequest();
    }

    @Override
    protected void onSplitFinished(Map<String, RestApiSplit> finishedSplitIds) {
        // Request next split when current finishes
        context.sendSplitRequest();
    }

    @Override
    protected RestApiSplit initializedState(RestApiSplit split) {
        return split;
    }

    @Override
    protected RestApiSplit toSplitType(String splitId, RestApiSplit splitState) {
        return splitState;
    }
}
```

### Split Fetcher

Fetches data from the external system:

```java
public class RestApiSplitFetcher implements SplitFetcher<JsonNode, RestApiSplit> {

    private final String apiEndpoint;
    private final HttpClient httpClient;

    @Override
    public void fetch(FetchTask<RestApiSplit> fetchTask) {
        RestApiSplit split = fetchTask.getSplit();

        // Fetch page from REST API
        String url = String.format("%s?page=%d", apiEndpoint, split.getPageNumber());
        HttpResponse response = httpClient.get(url);

        // Parse JSON response
        JsonNode[] records = parseResponse(response.getBody());

        // Emit records
        for (JsonNode record : records) {
            fetchTask.emitRecord(record);
        }

        // Mark split as complete
        fetchTask.markSplitFinished();
    }
}
```

---

## Modern Connector API: Sinks

### Building a Custom Sink

Let's build a sink for writing to a time-series database:

```java
public class TimeSeriesSink implements Sink<Metric> {

    private final String endpoint;
    private final int batchSize;

    @Override
    public SinkWriter<Metric> createWriter(InitContext context) {
        return new TimeSeriesWriter(endpoint, batchSize, context);
    }

    @Override
    public Optional<Committer<TimeSeriesCommittable>> createCommitter() {
        return Optional.of(new TimeSeriesCommitter(endpoint));
    }

    @Override
    public Optional<SimpleVersionedSerializer<TimeSeriesCommittable>>
            getCommittableSerializer() {
        return Optional.of(new TimeSeriesCommittableSerializer());
    }
}
```

### Sink Writer

Buffers and writes data:

```java
public class TimeSeriesWriter implements SinkWriter<Metric> {

    private final String endpoint;
    private final int batchSize;
    private final TimeSeriesClient client;
    private final List<Metric> buffer = new ArrayList<>();

    @Override
    public void write(Metric metric, Context context) throws IOException {
        buffer.add(metric);

        if (buffer.size() >= batchSize) {
            flush();
        }
    }

    @Override
    public List<TimeSeriesCommittable> prepareCommit(boolean flush) {
        if (flush || buffer.size() >= batchSize) {
            String transactionId = client.beginTransaction();
            client.write(buffer, transactionId);
            buffer.clear();
            return Collections.singletonList(
                new TimeSeriesCommittable(transactionId));
        }
        return Collections.emptyList();
    }

    @Override
    public void close() throws Exception {
        flush();
        client.close();
    }

    private void flush() throws IOException {
        if (!buffer.isEmpty()) {
            client.write(buffer, null);  // Auto-commit
            buffer.clear();
        }
    }
}
```

### Committer (Two-Phase Commit)

Ensures exactly-once semantics with external systems:

```java
public class TimeSeriesCommitter implements Committer<TimeSeriesCommittable> {

    private final TimeSeriesClient client;

    @Override
    public void commit(List<TimeSeriesCommittable> committables) {
        for (TimeSeriesCommittable committable : committables) {
            try {
                // Commit transaction
                client.commit(committable.getTransactionId());
            } catch (Exception e) {
                // Abort on failure
                client.abort(committable.getTransactionId());
                throw new IOException("Commit failed", e);
            }
        }
    }

    @Override
    public void close() throws Exception {
        client.close();
    }
}
```

---

## Custom State Backends

### Implementing a State Backend

State backends provide pluggable state storage:

```java
public class RedisStateBackend implements StateBackend {

    private final String redisHost;
    private final int redisPort;

    @Override
    public <K> AbstractKeyedStateBackend<K> createKeyedStateBackend(
            Environment env,
            JobID jobID,
            String operatorIdentifier,
            TypeSerializer<K> keySerializer,
            int numberOfKeyGroups,
            KeyGroupRange keyGroupRange,
            TaskKvStateRegistry kvStateRegistry,
            CheckpointStorageAccess checkpointStorage) throws IOException {

        return new RedisKeyedStateBackend<>(
            redisHost,
            redisPort,
            keySerializer,
            numberOfKeyGroups,
            keyGroupRange,
            kvStateRegistry,
            checkpointStorage,
            env.getUserCodeClassLoader()
        );
    }

    @Override
    public OperatorStateBackend createOperatorStateBackend(
            Environment env,
            String operatorIdentifier,
            Collection<OperatorStateHandle> stateHandles,
            CloseableRegistry cancelStreamRegistry) throws Exception {

        // Implement operator state backend
        return new DefaultOperatorStateBackendBuilder(...)
            .build();
    }
}
```

### Keyed State Backend Implementation

```java
public class RedisKeyedStateBackend<K> extends AbstractKeyedStateBackend<K> {

    private final JedisPool jedisPool;
    private final TypeSerializer<K> keySerializer;

    @Override
    public <N, V> InternalValueState<K, N, V> createInternalState(
            TypeSerializer<N> namespaceSerializer,
            ValueStateDescriptor<V> stateDesc) {

        return new RedisValueState<>(
            jedisPool,
            keySerializer,
            namespaceSerializer,
            stateDesc.getSerializer()
        );
    }

    @Override
    public RunnableFuture<SnapshotResult<KeyedStateHandle>> snapshot(
            long checkpointId,
            long timestamp,
            CheckpointStreamFactory streamFactory,
            CheckpointOptions checkpointOptions) {

        // Create Redis snapshot
        return new RedisSna pshotStrategy(jedisPool, checkpointId)
            .snapshot(streamFactory);
    }
}
```

---

## Custom Functions and Operators

### Rich Functions

Rich functions provide lifecycle hooks and runtime context:

```java
public class EnrichmentFunction extends RichMapFunction<Event, EnrichedEvent> {

    private transient DatabaseConnection db;
    private transient Counter recordCounter;

    @Override
    public void open(Configuration parameters) throws Exception {
        // Initialize resources
        db = new DatabaseConnection(
            getRuntimeContext().getExecutionConfig().getGlobalJobParameters()
        );

        // Get metric
        recordCounter = getRuntimeContext()
            .getMetricGroup()
            .counter("enriched_records");
    }

    @Override
    public EnrichedEvent map(Event event) throws Exception {
        String enrichedData = db.lookup(event.getId());
        recordCounter.inc();
        return new EnrichedEvent(event, enrichedData);
    }

    @Override
    public void close() throws Exception {
        if (db != null) {
            db.close();
        }
    }
}
```

### Process Functions

Most flexible operator for custom logic:

```java
public class SessionWindowFunction extends KeyedProcessFunction<
        String, Event, SessionSummary> {

    private final long sessionGap;
    private transient ValueState<SessionState> sessionState;
    private transient MapState<Long, Event> eventBuffer;

    @Override
    public void open(Configuration parameters) {
        ValueStateDescriptor<SessionState> stateDesc =
            new ValueStateDescriptor<>("session", SessionState.class);
        sessionState = getRuntimeContext().getState(stateDesc);

        MapStateDescriptor<Long, Event> bufferDesc =
            new MapStateDescriptor<>("events", Long.class, Event.class);
        eventBuffer = getRuntimeContext().getMapState(bufferDesc);
    }

    @Override
    public void processElement(
            Event event,
            Context ctx,
            Collector<SessionSummary> out) throws Exception {

        SessionState state = sessionState.value();
        long eventTime = event.getTimestamp();

        if (state == null) {
            // Start new session
            state = new SessionState(eventTime, eventTime);
            ctx.timerService().registerEventTimeTimer(eventTime + sessionGap);
        } else {
            // Extend session
            state.setLastEventTime(eventTime);
            // Cancel old timer, register new one
            ctx.timerService().deleteEventTimeTimer(state.getTimerTime());
            ctx.timerService().registerEventTimeTimer(eventTime + sessionGap);
        }

        // Buffer event
        eventBuffer.put(eventTime, event);
        sessionState.update(state);
    }

    @Override
    public void onTimer(
            long timestamp,
            OnTimerContext ctx,
            Collector<SessionSummary> out) throws Exception {

        // Session timeout - emit summary
        SessionState state = sessionState.value();
        List<Event> events = new ArrayList<>();
        for (Map.Entry<Long, Event> entry : eventBuffer.entries()) {
            events.add(entry.getValue());
        }

        out.collect(new SessionSummary(
            ctx.getCurrentKey(),
            state.getFirstEventTime(),
            state.getLastEventTime(),
            events
        ));

        // Clear state
        sessionState.clear();
        eventBuffer.clear();
    }
}
```

---

## Table API Extensions

### Custom Table Functions

Create reusable table functions:

```java
@FunctionHint(output = @DataTypeHint("ROW<word STRING, length INT>"))
public class SplitFunction extends TableFunction<Row> {

    public void eval(String str) {
        if (str == null) return;

        for (String word : str.split(" ")) {
            collect(Row.of(word, word.length()));
        }
    }
}

// Usage in Table API
tableEnv.createTemporarySystemFunction("split_words", SplitFunction.class);

Table result = tableEnv.sqlQuery(
    "SELECT word, length FROM MyTable, LATERAL TABLE(split_words(sentence))"
);
```

### Custom Aggregate Functions

```java
public class WeightedAvgAccumulator {
    public double sum = 0;
    public double weight = 0;
}

public class WeightedAvg extends AggregateFunction<Double, WeightedAvgAccumulator> {

    @Override
    public WeightedAvgAccumulator createAccumulator() {
        return new WeightedAvgAccumulator();
    }

    public void accumulate(WeightedAvgAccumulator acc, double value, double weight) {
        acc.sum += value * weight;
        acc.weight += weight;
    }

    @Override
    public Double getValue(WeightedAvgAccumulator acc) {
        return acc.weight == 0 ? null : acc.sum / acc.weight;
    }
}

// Usage
tableEnv.createTemporarySystemFunction("weighted_avg", WeightedAvg.class);

Table result = tableEnv.sqlQuery(
    "SELECT user_id, weighted_avg(score, importance) FROM Scores GROUP BY user_id"
);
```

---

## Real-World Integration Patterns

### Pattern 1: Change Data Capture (CDC)

```java
// Using Flink CDC connectors
StreamExecutionEnvironment env = ...;

// Create MySQL CDC source
MySqlSource<String> mySqlSource = MySqlSource.<String>builder()
    .hostname("localhost")
    .port(3306)
    .databaseList("inventory")
    .tableList("inventory.products")
    .username("reader")
    .password("secret")
    .deserializer(new JsonDebeziumDeserializationSchema())
    .build();

DataStream<String> cdcStream = env.fromSource(
    mySqlSource,
    WatermarkStrategy.noWatermarks(),
    "MySQL CDC"
);

// Transform CDC events
DataStream<ProductUpdate> updates = cdcStream
    .map(new ParseCDCEvent())
    .filter(event -> event.getOperation() != DELETE);

// Sync to data warehouse
updates.addSink(new ElasticsearchSink<>(...));
```

### Pattern 2: Lambda Architecture

```java
// Batch layer - process historical data
ExecutionEnvironment batchEnv = ExecutionEnvironment.getExecutionEnvironment();
DataSet<Event> historical = batchEnv.readTextFile("hdfs:///historical");

DataSet<Aggregate> batchAggregates = historical
    .groupBy("userId")
    .reduceGroup(new AggregateFunction());

// Speed layer - process real-time data
StreamExecutionEnvironment streamEnv = StreamExecutionEnvironment.getExecutionEnvironment();
DataStream<Event> realtime = streamEnv.addSource(new KafkaSource<>());

DataStream<Aggregate> realtimeAggregates = realtime
    .keyBy(Event::getUserId)
    .window(TumblingEventTimeWindows.of(Duration.ofHours(1)))
    .aggregate(new AggregateFunction());

// Serving layer - merge batch and realtime views
```

### Pattern 3: Event-Driven Microservices

```java
// Service 1: Order Processing
DataStream<Order> orders = env.addSource(new KafkaSource<>("orders"));

DataStream<ValidatedOrder> validated = orders
    .process(new OrderValidator());

validated.addSink(KafkaSink.builder()
    .setTopic("validated-orders")
    .build());

// Service 2: Inventory Management
DataStream<ValidatedOrder> validatedOrders =
    env.addSource(new KafkaSource<>("validated-orders"));

DataStream<InventoryUpdate> updates = validatedOrders
    .keyBy(Order::getProductId)
    .process(new InventoryUpdater());

updates.addSink(KafkaSink.builder()
    .setTopic("inventory-updates")
    .build());
```

---

## Key Takeaways

1. **Modern Connector API** provides unified, scalable interface for sources and sinks
2. **State Backends** are pluggable - implement custom storage for domain-specific needs
3. **Rich/Process Functions** offer maximum flexibility for custom logic
4. **Table API Extensions** enable reusable SQL functions
5. **Integration Patterns** - CDC, Lambda Architecture, Event-Driven all supported

---

## What's Next

In Part 5, **"Performance Analysis and Optimization Opportunities"**, we'll explore:

- Performance benchmarking methodology
- Bottleneck identification
- Optimization techniques
- Scaling strategies
- Resource tuning

---

## References

- [FLIP-27: Refactor Source Interface](https://cwiki.apache.org/confluence/display/FLINK/FLIP-27%3A+Refactor+Source+Interface)
- [Flink Connector Development Guide](https://flink.apache.org/docs/)

**Analysis Base Commit:** [`7de3392b`](https://github.com/apache/flink/tree/7de3392b47096fb0f4163b9217a5d344b7361791)

---

*This blog post is part of a comprehensive analysis of the Apache Flink codebase.*
