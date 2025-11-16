# Understanding Apache Flink: Architecture and Core Concepts

**Part 1 of 5 in the Apache Flink Deep Dive Series**

**Author:** Technical Analysis Team
**Date:** November 16, 2025
**Based on Commit:** [`7de3392b`](https://github.com/apache/flink/tree/7de3392b47096fb0f4163b9217a5d344b7361791)

---

## Introduction

Apache Flink is a distributed stream processing framework that has revolutionized how we think about data processing. Unlike traditional batch processing systems that were later adapted for streaming, Flink was designed from the ground up as a true streaming system that also excels at batch processing. This architectural decision permeates every aspect of the codebase and is key to understanding why Flink performs so well in production environments.

In this first post of our five-part series, we'll explore Flink's high-level architecture, core design decisions, and the fundamental abstractions that make it one of the most powerful data processing frameworks available today.

### What You'll Learn

- Flink's position in the data processing landscape
- The layered architecture and why it matters
- Core abstractions: Streams, Operators, and State
- The execution model from API to runtime
- Key design trade-offs and their implications

---

## The Problem Flink Solves

Before diving into architecture, let's understand the problem space. Modern applications need to process data in real-time:

- **E-commerce:** Fraud detection, recommendation engines, inventory management
- **Finance:** Trading systems, risk analysis, compliance monitoring
- **IoT:** Sensor data processing, predictive maintenance, anomaly detection
- **Social Media:** Content recommendation, trending topics, real-time analytics

Traditional batch processing (e.g., Hadoop MapReduce) processes data in large chunks with high latency. Stream processing frameworks process data as it arrives, but many suffer from limitations:

1. **Limited fault tolerance:** Many systems offer at-most-once or at-least-once guarantees
2. **Event-time complexity:** Handling out-of-order events is challenging
3. **State management:** Maintaining large state across distributed systems is hard
4. **Batch/Stream dichotomy:** Separate systems for batch and stream processing

Flink addresses all these challenges with a unified, stateful stream processing architecture.

---

## High-Level Architecture

Flink's architecture consists of five distinct layers, each with specific responsibilities:

```
┌─────────────────────────────────────────────────┐
│         DataStream API / Table API / SQL       │  User-Facing APIs
├─────────────────────────────────────────────────┤
│              StreamGraph                        │  Logical Plan
├─────────────────────────────────────────────────┤
│               JobGraph                          │  Physical Plan (Optimized)
├─────────────────────────────────────────────────┤
│           ExecutionGraph                        │  Runtime Representation
├─────────────────────────────────────────────────┤
│      Tasks / Operators / State / Network       │  Execution Layer
└─────────────────────────────────────────────────┘
```

### Layer 1: User APIs

Flink provides three primary APIs, each targeting different user personas:

**DataStream API** - Imperative programming for stream/batch processing:
```java
// Located at: flink-runtime/src/main/java/org/apache/flink/streaming/api/environment/StreamExecutionEnvironment.java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

DataStream<String> text = env.readTextFile("input.txt");
DataStream<Tuple2<String, Integer>> counts = text
    .flatMap(new Tokenizer())
    .keyBy(value -> value.f0)
    .sum(1);

counts.print();
env.execute("WordCount");
```

Reference: [`StreamExecutionEnvironment.java`](https://github.com/apache/flink/blob/7de3392b47096fb0f4163b9217a5d344b7361791/flink-runtime/src/main/java/org/apache/flink/streaming/api/environment/StreamExecutionEnvironment.java)

**Table API** - Relational operations on streams:
```java
Table result = tableEnv.from("Orders")
    .groupBy($("user"))
    .select($("user"), $("amount").sum().as("total"));
```

**SQL** - Standard SQL for stream processing:
```sql
SELECT user, SUM(amount) as total
FROM Orders
GROUP BY user
```

### Layer 2: StreamGraph (Logical Plan)

When you call `env.execute()`, Flink transforms your API calls into a **StreamGraph**, which represents the logical dataflow:

- **Nodes:** Operators (map, filter, window, etc.)
- **Edges:** Data streams between operators
- **Properties:** Parallelism, resource requirements, operator types

This layer is about **what** needs to be computed, not **how** it will be executed.

### Layer 3: JobGraph (Physical Plan)

The StreamGraph is optimized into a **JobGraph**:

- **Operator Chaining:** Multiple operators are fused into single tasks when possible
- **Slot Sharing:** Tasks can share the same execution slot
- **Resource Allocation:** Determines resource requirements for each task

Example optimization:
```
StreamGraph:  Source -> Map -> Filter -> Sink
                ↓
JobGraph:     Source -> [Map+Filter] -> Sink  (Map and Filter chained)
```

Operator chaining reduces serialization overhead and improves performance by executing multiple operators in the same thread.

### Layer 4: ExecutionGraph (Runtime Representation)

The **ExecutionGraph** is the runtime's view of the job:

```java
// Located at: flink-runtime/src/main/java/org/apache/flink/runtime/executiongraph/ExecutionGraph.java
public interface ExecutionGraph extends AccessExecutionGraph {
    void enableCheckpointing(...);
    CheckpointCoordinator getCheckpointCoordinator();
    void transitionToRunning();
    void cancel();
    void failJob(Throwable cause, long timestamp);
    // ... more lifecycle methods
}
```

Reference: [`ExecutionGraph.java:59-80`](https://github.com/apache/flink/blob/7de3392b47096fb0f4163b9217a5d344b7361791/flink-runtime/src/main/java/org/apache/flink/runtime/executiongraph/ExecutionGraph.java#L59-L80)

The ExecutionGraph contains:

- **ExecutionJobVertex:** Represents one operator (e.g., "map") across all parallel instances
- **ExecutionVertex:** Represents one parallel instance of an operator
- **Execution:** Represents one execution attempt of a parallel instance (may have multiple if retries occur)

This three-level hierarchy enables:
- **Parallelism:** Each operator can run with different parallelism
- **Fault Tolerance:** Individual task failures can be recovered
- **Coordination:** The JobMaster coordinates all executions

### Layer 5: Execution Layer

The bottom layer executes the actual computation:

- **Task:** Unit of execution (runs operator code)
- **Network Stack:** Shuffles data between operators
- **State Backend:** Manages operator state (in-memory, RocksDB, custom)
- **Checkpoint Coordinator:** Orchestrates distributed snapshots

---

## Core Abstractions

### 1. DataStream<T>

The fundamental abstraction in Flink is the `DataStream<T>`, representing an immutable stream of elements of type T:

```java
// Located at: flink-runtime/src/main/java/org/apache/flink/streaming/api/datastream/DataStream.java
@Public
public class DataStream<T> {
    protected final StreamExecutionEnvironment environment;
    protected final Transformation<T> transformation;

    public <R> DataStream<R> map(MapFunction<T, R> mapper) { ... }
    public DataStream<T> filter(FilterFunction<T> filter) { ... }
    public <K> KeyedStream<T, K> keyBy(KeySelector<T, K> key) { ... }
    // ... many more transformations
}
```

Reference: [`DataStream.java:100-130`](https://github.com/apache/flink/blob/7de3392b47096fb0f4163b9217a5d344b7361791/flink-runtime/src/main/java/org/apache/flink/streaming/api/datastream/DataStream.java#L100-L130)

Key characteristics:
- **Immutable:** Transformations create new DataStreams
- **Lazy:** No execution until `env.execute()` is called
- **Typed:** Full Java generics support with type inference

### 2. Transformations and Operators

Each DataStream method (map, filter, window, etc.) creates a **Transformation** object that will later be converted into an **Operator**:

```java
public <R> DataStream<R> map(MapFunction<T, R> mapper) {
    TypeInformation<R> outType = TypeExtractor.getMapReturnTypes(
        clean(mapper), getType(), Utils.getCallLocationName(), true);

    return transform("Map", outType,
        new StreamMap<>(clean(mapper)));
}
```

The **Operator** is the runtime implementation that processes data:
- **StreamMap:** Applies a map function
- **StreamFilter:** Filters elements
- **WindowOperator:** Implements windowing logic
- **ProcessOperator:** Runs user-defined process functions

### 3. Keyed State

For stateful operations, Flink provides **Keyed State** that is automatically partitioned and checkpointed:

```java
public class CountFunction extends RichFlatMapFunction<String, Tuple2<String, Long>> {
    private transient ValueState<Long> count;

    @Override
    public void open(Configuration config) {
        ValueStateDescriptor<Long> descriptor =
            new ValueStateDescriptor<>("count", Long.class, 0L);
        count = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void flatMap(String value, Collector<Tuple2<String, Long>> out) {
        long currentCount = count.value();
        currentCount++;
        count.update(currentCount);
        out.collect(new Tuple2<>(value, currentCount));
    }
}
```

State is:
- **Partitioned by key:** Each key has its own state
- **Fault-tolerant:** Automatically checkpointed
- **Scalable:** State is redistributed when parallelism changes

### 4. Event Time and Watermarks

Flink natively supports **event time** processing, where events are processed based on timestamps embedded in the data, not the time they arrive:

```java
DataStream<Event> events = env.addSource(new EventSource())
    .assignTimestampsAndWatermarks(
        WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(5))
            .withTimestampAssigner((event, timestamp) -> event.getTimestamp())
    );
```

**Watermarks** are special markers that flow through the data stream, indicating:
> "All events with timestamp < T have been seen"

This enables Flink to:
- Handle out-of-order events correctly
- Trigger time-based operations (windows, timers)
- Provide deterministic results even with late data

---

## The Execution Model

Let's trace how a Flink job goes from code to execution:

### Step 1: User Program

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.setParallelism(4);

DataStream<String> lines = env.readTextFile("input.txt");
DataStream<Tuple2<String, Integer>> wordCounts = lines
    .flatMap(new Tokenizer())
    .keyBy(t -> t.f0)
    .sum(1);

wordCounts.print();
env.execute("WordCount");
```

### Step 2: StreamGraph Generation

When `execute()` is called, the StreamExecutionEnvironment:
1. Collects all transformations
2. Builds a StreamGraph with nodes and edges
3. Each transformation becomes a StreamNode

### Step 3: JobGraph Optimization

The StreamGraph is optimized:
- **Operator Chaining:** Tokenizer, keyBy, and sum might be chained
- **Task Assignment:** Determines which tasks need separate threads
- **Resource Planning:** Calculates slot requirements

### Step 4: ExecutionGraph Creation

The JobMaster creates an ExecutionGraph:
- Creates parallel instances based on parallelism settings
- Sets up inter-task communication channels
- Initializes checkpoint coordinator

### Step 5: Task Deployment

Tasks are deployed to TaskManagers:
1. JobMaster requests slots from ResourceManager
2. TaskManagers allocate slots
3. Tasks are deployed and start execution
4. Network channels are established between tasks

### Step 6: Execution

Each Task:
- Initializes its operator(s)
- Starts consuming input data
- Processes records through the operator chain
- Sends output to downstream tasks
- Participates in checkpoints when triggered

---

## Cluster Architecture

Flink runs in a distributed cluster with two main process types:

### JobManager

The brain of the cluster:
- **Dispatcher:** Accepts job submissions
- **ResourceManager:** Manages TaskManager slots
- **JobMaster:** Coordinates one job's execution

```
JobManager
├── Dispatcher (receives jobs)
├── ResourceManager (manages resources)
└── JobMaster(s) (one per job)
    ├── CheckpointCoordinator
    ├── ExecutionGraph
    └── Scheduler
```

### TaskManager

The workers of the cluster:
- Run parallel task instances
- Manage task state and memory
- Handle network communication between tasks

```
TaskManager
├── Task Slot 1
│   ├── Task (Operator Chain)
│   ├── State Backend
│   └── Network Buffers
├── Task Slot 2
│   └── ...
└── Task Slot N
```

Each TaskManager provides multiple **slots**, and each slot can run one parallel task.

---

## Fault Tolerance: Chandy-Lamport Snapshots

Flink's fault tolerance is based on distributed snapshots (Chandy-Lamport algorithm):

### Checkpoint Process

1. **CheckpointCoordinator** triggers a checkpoint (e.g., every 60 seconds)
2. **Checkpoint barriers** are injected at sources
3. Barriers flow through the dataflow with regular records
4. When an operator receives barriers from all inputs, it:
   - Snapshots its state
   - Forwards the barrier downstream
5. When all operators complete, the checkpoint is marked as complete

```java
// Located at: flink-runtime/src/main/java/org/apache/flink/runtime/checkpoint/CheckpointCoordinator.java
/**
 * The checkpoint coordinator coordinates the distributed snapshots of operators and state. It
 * triggers the checkpoint by sending the messages to the relevant tasks and collects the checkpoint
 * acknowledgements. It also collects and maintains the overview of the state handles reported by
 * the tasks that acknowledge the checkpoint.
 */
public class CheckpointCoordinator {
    private final Map<Long, PendingCheckpoint> pendingCheckpoints;
    private final CompletedCheckpointStore completedCheckpointStore;
    private final CheckpointIDCounter checkpointIdCounter;
    // ... checkpoint orchestration logic
}
```

Reference: [`CheckpointCoordinator.java:98-103`](https://github.com/apache/flink/blob/7de3392b47096fb0f4163b9217a5d344b7361791/flink-runtime/src/main/java/org/apache/flink/runtime/checkpoint/CheckpointCoordinator.java#L98-L103)

### Recovery Process

On failure:
1. Job is restarted from the latest completed checkpoint
2. State is restored from the checkpoint
3. Source operators rewind to the checkpointed position
4. Processing resumes

This provides **exactly-once** semantics: every record affects the state exactly once, even in the presence of failures.

---

## Key Design Decisions and Trade-offs

### 1. Streaming-First Architecture

**Decision:** Design for streaming first, batch as a special case

**Rationale:**
- Streaming is more general than batch
- Batch is just bounded streams
- Single runtime for both simplifies maintenance

**Trade-off:**
- Some batch-specific optimizations are harder to implement
- But: unified API reduces complexity for users

### 2. Type System

**Decision:** Strong typing with runtime type information

**Rationale:**
- Efficient serialization without reflection
- Better performance than generic serializers
- Type safety catches errors at compilation

**Trade-off:**
- More complex type extraction logic
- But: better performance and user experience

### 3. Operator Chaining

**Decision:** Automatically chain operators when possible

**Rationale:**
- Reduces serialization/deserialization overhead
- Fewer thread context switches
- Better CPU cache utilization

**Trade-off:**
- Less parallelism within chains
- But: massive performance improvement (2-3x in some cases)

### 4. Stateful Processing

**Decision:** Make state a first-class citizen

**Rationale:**
- Most real-world applications need state
- State management is complex to get right
- Providing it in the framework ensures correctness

**Trade-off:**
- Increased framework complexity
- But: enables exactly-once semantics and powerful windowing

### 5. Separate Coordination and Execution

**Decision:** JobManager coordinates, TaskManagers execute

**Rationale:**
- Clear separation of concerns
- JobManager can be lightweight
- TaskManagers handle heavy computation

**Trade-off:**
- Network overhead for coordination
- But: better scalability and fault tolerance

---

## Module Organization

The Flink codebase is organized into 173 Maven modules grouped by functionality:

### Core Modules

- **flink-core:** Common utilities, type system, serialization
- **flink-runtime:** Execution engine, schedulers, network stack
- **flink-streaming-java:** DataStream API and operators

### API Modules

- **flink-datastream-api:** Public DataStream API
- **flink-table:** Table API and SQL
- **flink-python:** PyFlink (Python API)

### State Modules

- **flink-state-backends/flink-statebackend-rocksdb:** RocksDB state backend
- **flink-runtime:** In-memory state backend

### Connector Modules

- **flink-connectors:** Kafka, Elasticsearch, JDBC, etc.
- **flink-formats:** Avro, JSON, Parquet support

### Deployment Modules

- **flink-kubernetes:** Kubernetes integration
- **flink-yarn:** YARN integration
- **flink-container:** Docker image building

This modular structure enables:
- Independent module evolution
- Clear dependency management
- Easy extension via new modules

---

## Technology Stack

### Core Technologies

- **Java 17:** Primary implementation language (source level 11)
- **Scala 2.12:** Used in some modules (being phased out)
- **Python 3.x:** PyFlink API implementation
- **Maven:** Build system with 173 modules

### Key Dependencies

- **Akka (RPC):** Actor-based communication between JobManager and TaskManagers
- **Netty:** High-performance network communication
- **RocksDB:** Embedded database for state storage
- **Apache Calcite:** SQL parsing and optimization
- **Jackson:** JSON serialization
- **Avro:** Binary serialization format

### Build Configuration

From [`pom.xml`](https://github.com/apache/flink/blob/7de3392b47096fb0f4163b9217a5d344b7361791/pom.xml):

```xml
<groupId>org.apache.flink</groupId>
<artifactId>flink-parent</artifactId>
<version>2.3-SNAPSHOT</version>
```

The build uses:
- **Maven Shade Plugin:** Creates uber-JARs with relocated dependencies
- **Spotless:** Code formatting
- **Maven Surefire:** Unit testing
- **Maven Failsafe:** Integration testing

---

## Putting It All Together: A Complete Example

Let's see how all these concepts work together in a realistic example:

```java
public class RealTimeAnalytics {
    public static void main(String[] args) throws Exception {
        // 1. Create execution environment
        StreamExecutionEnvironment env =
            StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4);

        // 2. Configure checkpointing for fault tolerance
        env.enableCheckpointing(60000); // checkpoint every 60 seconds
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);

        // 3. Define data source with event time
        DataStream<UserEvent> events = env
            .addSource(new KafkaSource<>(...))
            .assignTimestampsAndWatermarks(
                WatermarkStrategy
                    .<UserEvent>forBoundedOutOfOrderness(Duration.ofSeconds(10))
                    .withTimestampAssigner((event, ts) -> event.getEventTime())
            );

        // 4. Apply transformations
        DataStream<UserStatistics> statistics = events
            .keyBy(UserEvent::getUserId)
            .window(TumblingEventTimeWindows.of(Duration.ofMinutes(5)))
            .aggregate(new StatisticsAggregator());

        // 5. Write results
        statistics.addSink(new ElasticsearchSink<>(...));

        // 6. Execute
        env.execute("Real-Time Analytics");
    }
}
```

What happens under the hood:

1. **Environment Setup:** StreamExecutionEnvironment is created, configuration is set
2. **Transformation Collection:** Each method call (addSource, keyBy, window, etc.) creates a Transformation
3. **Graph Generation:** When execute() is called:
   - StreamGraph is generated from transformations
   - Optimized into JobGraph (operator chaining applied)
   - Converted to ExecutionGraph with parallel instances
4. **Deployment:** Tasks deployed to TaskManagers
5. **Execution:**
   - Kafka source reads data
   - Timestamps and watermarks assigned
   - Data shuffled by key
   - Windows maintained in keyed state
   - Aggregation computed per window
   - Results written to Elasticsearch
6. **Checkpointing:** Every 60s, state is snapshotted
7. **Fault Recovery:** If failure occurs, restart from last checkpoint

---

## Key Takeaways

1. **Layered Architecture:** Flink separates user APIs from execution details, enabling optimization and evolution

2. **Streaming-First:** Everything is a stream; batch is just bounded streams

3. **Strong Typing:** Comprehensive type system enables efficient serialization and better performance

4. **Stateful Processing:** State is a first-class citizen, automatically managed and fault-tolerant

5. **Event Time:** Native support for event-time processing with watermarks

6. **Exactly-Once Semantics:** Distributed snapshots provide strong fault-tolerance guarantees

7. **Modular Design:** 173 modules organized by functionality enable independent evolution

8. **Production-Ready:** Enterprise-grade features like checkpointing, monitoring, and resource management

---

## What's Next

In the next post, **"Deep Dive: Stream Processing and Execution in Apache Flink"**, we'll trace a record's journey through the Flink runtime:

- How operators process records
- The network stack and data shuffling
- Task scheduling and execution
- Memory management and buffer pools
- Checkpoint mechanism in detail

We'll dive into the actual code and see exactly how Flink achieves its impressive performance and reliability.

---

## References

- [Flink Documentation](https://flink.apache.org/docs/)
- [Flink GitHub Repository](https://github.com/apache/flink)
- StreamExecutionEnvironment: [`flink-runtime/src/main/java/org/apache/flink/streaming/api/environment/StreamExecutionEnvironment.java`](https://github.com/apache/flink/blob/7de3392b47096fb0f4163b9217a5d344b7361791/flink-runtime/src/main/java/org/apache/flink/streaming/api/environment/StreamExecutionEnvironment.java)
- ExecutionGraph: [`flink-runtime/src/main/java/org/apache/flink/runtime/executiongraph/ExecutionGraph.java`](https://github.com/apache/flink/blob/7de3392b47096fb0f4163b9217a5d344b7361791/flink-runtime/src/main/java/org/apache/flink/runtime/executiongraph/ExecutionGraph.java)
- CheckpointCoordinator: [`flink-runtime/src/main/java/org/apache/flink/runtime/checkpoint/CheckpointCoordinator.java`](https://github.com/apache/flink/blob/7de3392b47096fb0f4163b9217a5d344b7361791/flink-runtime/src/main/java/org/apache/flink/runtime/checkpoint/CheckpointCoordinator.java)
- DataStream: [`flink-runtime/src/main/java/org/apache/flink/streaming/api/datastream/DataStream.java`](https://github.com/apache/flink/blob/7de3392b47096fb0f4163b9217a5d344b7361791/flink-runtime/src/main/java/org/apache/flink/streaming/api/datastream/DataStream.java)

**Analysis Base Commit:** [`7de3392b`](https://github.com/apache/flink/tree/7de3392b47096fb0f4163b9217a5d344b7361791)

---

*This blog post is part of a comprehensive analysis of the Apache Flink codebase. All code references are based on commit 7de3392b.*
