# Deep Dive: Stream Processing and Execution in Apache Flink

**Part 2 of 5 in the Apache Flink Deep Dive Series**

**Author:** Technical Analysis Team
**Date:** November 16, 2025
**Based on Commit:** [`7de3392b`](https://github.com/apache/flink/tree/7de3392b47096fb0f4163b9217a5d344b7361791)

---

## Introduction

In Part 1, we explored Flink's high-level architecture and core abstractions. Now, we'll dive deep into the runtime execution model to understand exactly how Flink processes streaming data with such impressive performance and reliability.

We'll trace a record's journey from source to sink, examining:
- Task execution and operator lifecycle
- Network stack and data shuffling
- Scheduling strategies
- Memory management
- Checkpoint mechanisms in detail

By the end, you'll understand why Flink can process millions of events per second while maintaining exactly-once semantics.

### Prerequisites

This post assumes familiarity with:
- Flink's layered architecture (covered in Part 1)
- Basic distributed systems concepts
- Java programming

---

## The Task: Flink's Unit of Execution

### What is a Task?

A **Task** is the fundamental unit of parallel execution in Flink. It's essentially a thread running operator code on a TaskManager.

```
ExecutionJobVertex: "Map Operator"
    Parallelism: 4
    │
    ├── ExecutionVertex[0] ──> Execution[0] ──> Task[0] (running on TM-1, slot-0)
    ├── ExecutionVertex[1] ──> Execution[1] ──> Task[1] (running on TM-1, slot-1)
    ├── ExecutionVertex[2] ──> Execution[2] ──> Task[2] (running on TM-2, slot-0)
    └── ExecutionVertex[3] ──> Execution[3] ──> Task[3] (running on TM-2, slot-1)
```

Key concepts:
- **ExecutionJobVertex:** Logical operator
- **ExecutionVertex:** One parallel instance
- **Execution:** One execution attempt (can have multiple due to failures)
- **Task:** The actual running thread

### Task Lifecycle

A Task goes through several states:

```
CREATED → DEPLOYING → RUNNING → FINISHED/FAILED/CANCELED
```

Each state transition involves coordination between JobManager and TaskManager:

1. **CREATED → DEPLOYING:** JobManager sends TaskDeploymentDescriptor to TaskManager
2. **DEPLOYING → RUNNING:** Task initializes operators and starts processing
3. **RUNNING → FINISHED:** All input exhausted and processing complete
4. **RUNNING → FAILED:** Exception occurred during processing
5. **ANY → CANCELED:** Job was canceled by user

### Operator Chaining

One of Flink's key performance optimizations is **operator chaining**, where multiple operators run in the same task:

```java
// User code
DataStream<String> result = source
    .map(x -> x.toUpperCase())      // Operator 1
    .filter(x -> x.length() > 5)    // Operator 2
    .map(x -> x + "!")              // Operator 3
```

Without chaining, this would require:
- 3 separate tasks
- 2 network shuffles
- 2 serialization/deserialization cycles

With chaining:
- 1 task containing all 3 operators
- 0 network shuffles
- 0 serialization/deserialization within the chain

```java
// Chained execution
public void processElement(StreamRecord<String> record) {
    String value = record.getValue();

    // Operator 1: map
    value = value.toUpperCase();

    // Operator 2: filter
    if (value.length() <= 5) return;

    // Operator 3: map
    value = value + "!";

    // Emit to next operator/task
    output.collect(new StreamRecord<>(value));
}
```

This is a **massive** performance win. Benchmarks show 2-3x throughput improvement from chaining alone.

### When Operators Can Be Chained

Operators can be chained when:
1. They have the same parallelism
2. They use ForwardPartitioner (no shuffle)
3. They are in the same slot-sharing group
4. Chaining is not explicitly disabled

Operators cannot be chained across:
- Shuffles (keyBy, rebalance, broadcast)
- Different parallelism settings
- Different slot-sharing groups

---

## Record Processing Flow

Let's trace how a single record flows through a Flink job:

### Example Job

```java
DataStream<Event> events = env.addSource(new KafkaSource<>())  // Parallelism: 4
    .map(new ParseEvent())                                      // Parallelism: 4
    .keyBy(Event::getUserId)                                    // Repartition
    .window(TumblingEventTimeWindows.of(Duration.ofMinutes(5)))
    .aggregate(new SumAggregator())                             // Parallelism: 8
    .addSink(new ElasticsearchSink<>());                        // Parallelism: 8
```

### Step 1: Source Reads Record

The Kafka source operator:
1. Polls Kafka for new records
2. Deserializes the raw bytes into an Event object
3. Assigns timestamps and generates watermarks
4. Wraps the event in a StreamRecord

```java
// Simplified source logic
public void run(SourceContext<Event> ctx) {
    while (running) {
        ConsumerRecords<byte[], byte[]> records = kafkaConsumer.poll(Duration.ofMillis(100));
        for (ConsumerRecord<byte[], byte[]> record : records) {
            Event event = deserialize(record.value());
            long timestamp = extractTimestamp(event);
            ctx.collectWithTimestamp(event, timestamp);
        }
        maybeEmitWatermark(ctx);
    }
}
```

### Step 2: Operator Chain Processing

If map is chained with the source (which it can be - same parallelism, forward partitioning), the record immediately passes to map:

```java
// Inside the chained operator
public void processElement(StreamRecord<Event> record) {
    Event event = record.getValue();
    Event parsed = parseEvent(event);  // User's map function

    // Pass to next operator in chain
    output.collect(record.replace(parsed));
}
```

### Step 3: Network Shuffle (keyBy)

After the chained operators, we hit `keyBy`, which requires a shuffle:

1. **Key Extraction:** KeySelector extracts the user ID
2. **Partition Calculation:** Hash the key to determine target partition
   ```java
   int partition = (key.hashCode() * (numPartitions - 1)) & Integer.MAX_VALUE % numPartitions;
   ```
3. **Serialization:** Serialize the Event to bytes
4. **Network Buffer:** Write to network buffer for target task
5. **Network Transfer:** Send buffer to downstream TaskManager
6. **Deserialization:** Receiving task deserializes bytes back to Event

This is where Flink's network stack comes into play.

---

## The Network Stack

Flink's network stack is highly optimized for throughput and latency.

### Network Buffers

Flink uses a pool of **network buffers** (default 32 KB each) for data transfer:

```
Source Task ──┐
              ├──> [Network Buffer Pool] ──> Network ──> [Network Buffer Pool] ──> Target Task
Map Task   ──┘
```

Key components:

**LocalBufferPool:**
- Per operator/gate buffer pool
- Requests buffers from NetworkBufferPool
- Configurable min/max buffers

**NetworkBufferPool:**
- Global pool of network buffers
- Allocated at TaskManager startup
- Shared across all tasks

### Buffer Management

```java
// Simplified buffer lifecycle
public void emit(StreamRecord<T> record) {
    // 1. Serialize record
    serializer.serialize(record, dataOutputView);

    // 2. Check if buffer is full
    if (bufferBuilder.isFull()) {
        // 3. Finish buffer and request new one
        Buffer buffer = bufferBuilder.finish();

        // 4. Add to output channel
        resultPartition.add(buffer, targetChannel);

        // 5. Request new buffer
        bufferBuilder = bufferPool.requestBufferBuilder();
    }
}
```

### Credit-Based Flow Control

Flink uses **credit-based flow control** to prevent fast senders from overwhelming slow receivers:

1. **Receiver** announces available buffer credits to sender
2. **Sender** only sends data if receiver has credits
3. **Backpressure** automatically propagates when receiver can't keep up

```
Sender Task                           Receiver Task
    │                                      │
    │  <── Announce 10 credits available ──┤
    │                                      │
    ├─── Send 5 buffers ──>                │
    │                                      │ (consume buffers)
    │  <── Announce 5 more credits ───────┤
    │                                      │
    ├─── Send 5 buffers ──>                │
    │                                      │
    ├─── (blocked, no credits) ────────────┤ (backpressured)
```

This prevents:
- Buffer pool exhaustion
- Out-of-memory errors
- Unnecessary task restarts

### Network Transfer Modes

Flink supports different transfer modes:

**Pipelined (default for streaming):**
- Data sent as soon as buffer is full or timeout occurs
- Low latency
- Enables continuous streaming

**Blocking (for batch):**
- Data buffered until entire partition is complete
- Allows downstream to read at its own pace
- Better for batch processing

---

## Scheduling Strategies

Flink supports multiple scheduling strategies for different workload patterns:

### 1. Eager Scheduling (Default for Streaming)

All tasks are deployed immediately:

```
Time:  0s                  1s                  2s
       │                   │                   │
       ├─ Deploy Source    │                   │
       ├─ Deploy Map       │                   │
       ├─ Deploy KeyBy     │                   │
       └─ Deploy Sink      │                   │
                          All tasks running ──┘
```

**Advantages:**
- Minimal startup latency
- Continuous data flow
- Simple coordination

**Disadvantages:**
- Requires all resources upfront
- May waste resources if some tasks finish early

### 2. Lazy From Sources (For Batch)

Deploy tasks in stages:

```
Stage 1:  Source ──> Map ──> (results to disk)
Stage 2:                     KeyBy ──> Aggregate ──> (results to disk)
Stage 3:                                              Sink
```

**Advantages:**
- Can run with fewer resources
- Failed tasks only affect their stage
- Better resource utilization

**Disadvantages:**
- Higher latency
- Disk I/O overhead

### 3. Region-Based Scheduling

Groups tasks into regions and schedules regions independently:

```
Region 1: Source ──> Map ──┐
                           (shuffle boundary)
Region 2:                  └─> KeyBy ──> Aggregate ──> Sink
```

**Advantages:**
- Balances latency and resource efficiency
- Localized failure recovery
- Flexible resource allocation

---

## Memory Management

Flink carefully manages memory to provide predictable performance and avoid OutOfMemoryErrors.

### TaskManager Memory Model

```
┌─────────────────────────────────────────┐
│       TaskManager Process Memory        │
├─────────────────────────────────────────┤
│  Framework Heap                         │
│  (Flink framework objects)              │
├─────────────────────────────────────────┤
│  Task Heap                              │
│  (User code objects)                    │
├─────────────────────────────────────────┤
│  Managed Memory (off-heap)              │
│  - RocksDB state backend                │
│  - Sorting                              │
│  - Batch operators                      │
├─────────────────────────────────────────┤
│  Network Buffers (off-heap)             │
│  - Data shuffling                       │
│  - Network communication                │
├─────────────────────────────────────────┤
│  JVM Metaspace                          │
│  JVM Overhead                           │
└─────────────────────────────────────────┘
```

### Configuration Example

```yaml
taskmanager.memory.process.size: 4GB
taskmanager.memory.framework.heap.size: 128MB
taskmanager.memory.task.heap.size: 1GB
taskmanager.memory.managed.size: 2GB
taskmanager.memory.network.fraction: 0.1
```

### Memory Manager

Flink's MemoryManager provides:

**Memory Segments:**
- Fixed-size memory chunks (typically 32 KB)
- Can be on-heap or off-heap
- Pooled and reused to avoid GC pressure

**Spillable Memory:**
- For sorting and hashing operations
- Automatically spills to disk when memory is full
- Configurable spill thresholds

```java
// Simplified memory segment usage
public void addRecord(T record) {
    serializer.serialize(record, currentSegment);
    if (currentSegment.isFull()) {
        if (segments.size() < maxSegments) {
            currentSegment = memoryManager.allocateSegment(owner);
        } else {
            // Spill to disk
            spillToDisk(segments);
            segments.clear();
        }
    }
}
```

---

## Checkpoint Mechanism Deep Dive

Let's examine how Flink achieves exactly-once semantics through distributed checkpoints.

### Checkpoint Coordinator

Located in the JobMaster, the CheckpointCoordinator orchestrates the entire checkpoint process:

```java
// Located at: flink-runtime/src/main/java/org/apache/flink/runtime/checkpoint/CheckpointCoordinator.java
public class CheckpointCoordinator {

    public CompletableFuture<CompletedCheckpoint> triggerCheckpoint(boolean isPeriodic) {
        // 1. Generate new checkpoint ID
        long checkpointId = checkpointIdCounter.getAndIncrement();

        // 2. Create pending checkpoint
        PendingCheckpoint checkpoint = new PendingCheckpoint(
            job,
            checkpointId,
            timestamp,
            tasksToTrigger,
            tasksToWaitFor,
            tasksToCommitTo,
            checkpointStorageView.initializeLocationForCheckpoint(checkpointId)
        );

        // 3. Trigger checkpoint at sources
        for (Execution execution : tasksToTrigger) {
            execution.triggerCheckpoint(checkpointId, timestamp, checkpointOptions);
        }

        return checkpoint.getCompletionFuture();
    }
}
```

Reference: [`CheckpointCoordinator.java`](https://github.com/apache/flink/blob/7de3392b47096fb0f4163b9217a5d344b7361791/flink-runtime/src/main/java/org/apache/flink/runtime/checkpoint/CheckpointCoordinator.java)

### Checkpoint Barriers

**Barriers** are special markers injected into the data stream:

```
Source emits:
  Record[1] → Record[2] → Barrier[CP-1] → Record[3] → Record[4] → Barrier[CP-2] → ...
```

When an operator receives a barrier:
1. Aligns barriers from all input channels (for aligned checkpoints)
2. Snapshots its state
3. Forwards barrier to downstream operators

### Aligned vs Unaligned Checkpoints

**Aligned Checkpoints:**
```
Input 1:  R1 ─ R2 ─ B ─|─ R3 ─ R4
Input 2:  R5 ─ R6 ─ R7 ─ R8 ─ B ─|─ R9

Operator:
  - Process R1, R2 from Input 1
  - Block Input 1 when barrier arrives
  - Process R5, R6, R7, R8 from Input 2
  - When barrier arrives from Input 2:
    → Snapshot state
    → Emit barrier downstream
    → Resume processing from both inputs
```

**Unaligned Checkpoints:**
```
Input 1:  R1 ─ R2 ─ B ─|─ R3 ─ R4
Input 2:  R5 ─ R6 ─ R7 ─ R8 ─ B ─|─ R9

Operator:
  - Process R1, R2 from Input 1
  - When barrier arrives:
    → Snapshot in-flight buffers (R3, R4)
    → Snapshot state
    → Emit barrier immediately
    → Continue processing
```

**Trade-offs:**
- **Aligned:** Lower checkpoint size, higher latency during alignment
- **Unaligned:** Higher checkpoint size, no alignment latency

Unaligned checkpoints are particularly useful when:
- Backpressure is present
- Low checkpoint latency is critical
- Storage is cheap

### State Snapshot

When snapshotting state, operators delegate to the StateBackend:

```java
public class KeyedProcessOperator<K, IN, OUT> {

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        // 1. Snapshot keyed state
        for (Map.Entry<String, State> entry : keyedStates.entrySet()) {
            StateSnapshotContextSynchronousImpl snapshotContext =
                new StateSnapshotContextSynchronousImpl(context.getCheckpointId(), timestamp);

            // 2. Delegate to state backend
            RunnableFuture<SnapshotResult<KeyedStateHandle>> snapshot =
                keyedStateBackend.snapshot(
                    checkpointId,
                    timestamp,
                    streamFactory,
                    checkpointOptions
                );

            // 3. Register snapshot for async completion
            context.getRawKeyedOperatorStateOutput();
        }

        // 4. Snapshot operator state (non-keyed)
        for (ListState<?> state : operatorStates) {
            state.snapshotState(context);
        }
    }
}
```

### State Backend Implementations

**MemoryStateBackend:**
- Stores state in Java heap
- Checkpoints to JobManager memory
- Good for: Small state, testing, low latency

**FsStateBackend:**
- Stores state in Java heap
- Checkpoints to filesystem (HDFS, S3, etc.)
- Good for: Medium state, moderate latency

**RocksDBStateBackend:**
- Stores state in RocksDB (off-heap, disk-backed)
- Checkpoints to filesystem
- Supports incremental checkpoints
- Good for: Large state (GBs-TBs), can exceed memory

### Incremental Checkpoints (RocksDB)

Instead of copying entire state each checkpoint, only copy changes:

```
Checkpoint 1: Full snapshot (1 GB)
Checkpoint 2: Delta since CP-1 (50 MB)
Checkpoint 3: Delta since CP-2 (40 MB)
Checkpoint 4: Delta since CP-3 (60 MB)
```

**Advantages:**
- Much faster checkpoints
- Lower I/O load
- More frequent checkpoints possible

**Disadvantages:**
- Recovery may require reading multiple checkpoints
- More complex state management

### Checkpoint Completion

When all operators acknowledge the checkpoint:

```java
public void acknowledgeCheckpoint(
        JobID job,
        ExecutionAttemptID executionAttemptId,
        long checkpointId,
        CheckpointMetrics metrics,
        TaskStateSnapshot subtaskState) {

    PendingCheckpoint checkpoint = pendingCheckpoints.get(checkpointId);

    if (checkpoint.acknowledgeTask(executionAttemptId, subtaskState, metrics)) {
        // All tasks acknowledged
        CompletedCheckpoint completed = checkpoint.finalizeCheckpoint();
        completedCheckpointStore.addCheckpoint(completed);

        // Notify listeners
        for (CheckpointListener listener : listeners) {
            listener.notifyCheckpointComplete(checkpointId);
        }

        // Clean up old checkpoints
        cleanupOldCheckpoints();
    }
}
```

---

## Watermark Processing

Watermarks are crucial for event-time processing. Let's see how they flow through the system.

### Watermark Generation

Sources generate watermarks based on event timestamps:

```java
public class BoundedOutOfOrdernessGenerator<T> implements WatermarkGenerator<T> {
    private long maxTimestamp = Long.MIN_VALUE;
    private final long outOfOrdernessMillis;

    @Override
    public void onEvent(T event, long eventTimestamp, WatermarkOutput output) {
        maxTimestamp = Math.max(maxTimestamp, eventTimestamp);
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
        // Emit watermark = max seen timestamp - allowed lateness
        output.emitWatermark(new Watermark(maxTimestamp - outOfOrdernessMillis));
    }
}
```

### Watermark Propagation

Operators with multiple inputs need to align watermarks:

```java
public class StreamTask {

    private void processWatermark(Watermark mark, int channelIndex) {
        // Update watermark for this input channel
        channelWatermarks[channelIndex] = mark.getTimestamp();

        // Calculate minimum watermark across all inputs
        long minWatermark = Long.MAX_VALUE;
        for (long wm : channelWatermarks) {
            minWatermark = Math.min(minWatermark, wm);
        }

        // If minimum advanced, emit watermark
        if (minWatermark > currentWatermark) {
            currentWatermark = minWatermark;
            output.emitWatermark(new Watermark(minWatermark));

            // Trigger time-based operations (windows, timers)
            timeService.advanceWatermark(minWatermark);
        }
    }
}
```

### Window Triggering

When watermark advances past window end time:

```java
public class InternalTimerService {

    public void advanceWatermark(long time) throws Exception {
        currentWatermark = time;

        // Fire all timers with timestamp <= watermark
        InternalTimer<K, N> timer;
        while ((timer = eventTimeTimers.peek()) != null
                && timer.getTimestamp() <= time) {

            eventTimeTimers.poll();
            keyContext.setCurrentKey(timer.getKey());

            // Trigger window evaluation
            triggerTarget.onEventTime(timer);
        }
    }
}
```

The window operator then:
1. Retrieves all records in the window from state
2. Applies the window function (aggregate, reduce, process)
3. Emits result(s)
4. Clears window state

---

## Performance Optimizations

### 1. Object Reuse

Flink can reuse objects to reduce GC pressure:

```java
env.getConfig().enableObjectReuse();
```

With object reuse:
```java
// Same object instance reused
StreamRecord<Event> record = new StreamRecord<>(null);
while (hasNext()) {
    record.replace(nextEvent());
    processElement(record);
}
```

Without object reuse:
```java
// New object every time
while (hasNext()) {
    StreamRecord<Event> record = new StreamRecord<>(nextEvent());
    processElement(record);
}
```

**Caveat:** Only safe when operators don't store references to records.

### 2. Kryo Serialization Optimization

For types without TypeInformation, Flink uses Kryo. Register types for better performance:

```java
env.getConfig().registerKryoType(MyClass.class);
env.getConfig().registerTypeWithKryoSerializer(MyClass.class, MySerializer.class);
```

### 3. Local Key Aggregation

For reduce/aggregate operations, Flink can pre-aggregate locally:

```java
events
    .keyBy(Event::getUserId)
    .window(TumblingEventTimeWindows.of(Duration.ofMinutes(5)))
    .aggregate(new CountAggregator())
```

Internally:
1. Local aggregation in each task (partial aggregates)
2. Shuffle partial aggregates
3. Final aggregation in keyed tasks

This reduces network traffic significantly.

### 4. Async I/O

For external lookups, use async I/O to avoid blocking:

```java
DataStream<EnrichedEvent> enriched = AsyncDataStream.unorderedWait(
    events,
    new AsyncDatabaseRequest(),
    timeout,
    TimeUnit.MILLISECONDS,
    capacity
);
```

This allows high throughput even with slow external systems.

---

## Putting It All Together: Record Journey

Let's trace a complete record journey through our example job:

```java
// Job definition
env.addSource(new KafkaSource<>())           // Task 1 (parallelism: 4)
    .map(new ParseEvent())                    // Chained with Task 1
    .keyBy(Event::getUserId)                  // Shuffle
    .window(TumblingEventTimeWindows.of(Duration.ofMinutes(5)))
    .aggregate(new SumAggregator())           // Task 2 (parallelism: 8)
    .addSink(new ElasticsearchSink<>());      // Chained with Task 2
```

**Physical execution:**

```
TaskManager 1:
  Task 1.0: [KafkaSource -> ParseEvent]
  Task 1.1: [KafkaSource -> ParseEvent]
  Task 2.0: [Window+Aggregate -> ElasticsearchSink]
  Task 2.1: [Window+Aggregate -> ElasticsearchSink]

TaskManager 2:
  Task 1.2: [KafkaSource -> ParseEvent]
  Task 1.3: [KafkaSource -> ParseEvent]
  Task 2.2: [Window+Aggregate -> ElasticsearchSink]
  Task 2.3: [Window+Aggregate -> ElasticsearchSink]
  ... (more tasks for parallelism 8)
```

**Record flow:**

1. **Kafka Source (Task 1.0):**
   - Polls Kafka, deserializes event
   - Assigns timestamp, generates watermarks
   - Passes to chained map operator

2. **Map Operator (chained):**
   - Parses event
   - Extracts key (user ID)
   - Calculates target partition: `hash(userId) % 8`
   - Serializes to bytes
   - Writes to network buffer for Task 2.X

3. **Network Transfer:**
   - Buffer fills (32 KB or timeout)
   - Sent to TaskManager running Task 2.X
   - Received and deserialized

4. **Window Operator (Task 2.X):**
   - Routes record to window based on timestamp
   - Stores in window state (keyed by userId)
   - When watermark passes window end:
     - Retrieves all records in window
     - Applies aggregate function
     - Passes result to chained sink

5. **Elasticsearch Sink (chained):**
   - Buffers result
   - Bulk writes to Elasticsearch
   - Acknowledges checkpoint when complete

Throughout this process:
- **Checkpoints** snapshot state every 60s
- **Watermarks** flow through to trigger windows
- **Backpressure** propagates if any operator is slow
- **Metrics** are collected at each stage

---

## Key Takeaways

1. **Tasks** are the unit of parallel execution; operator chaining is crucial for performance

2. **Network stack** uses buffer pools, credit-based flow control, and efficient serialization

3. **Scheduling strategies** trade off latency, resource utilization, and fault tolerance

4. **Memory management** is explicit and configurable to avoid OOMs

5. **Checkpoints** use barrier alignment and async state snapshots for exactly-once semantics

6. **Watermarks** enable deterministic event-time processing with out-of-order data

7. **Performance** comes from chaining, object reuse, local aggregation, and async I/O

---

## What's Next

In Part 3, **"Patterns and Practices in Apache Flink"**, we'll explore:

- Design patterns used throughout the codebase
- State management best practices
- Testing strategies
- Error handling and resilience patterns
- Code organization and modularity

We'll see how Flink's architecture enables maintainability and extensibility at scale.

---

## References

- CheckpointCoordinator: [`flink-runtime/src/main/java/org/apache/flink/runtime/checkpoint/CheckpointCoordinator.java`](https://github.com/apache/flink/blob/7de3392b47096fb0f4163b9217a5d344b7361791/flink-runtime/src/main/java/org/apache/flink/runtime/checkpoint/CheckpointCoordinator.java)
- ExecutionGraph: [`flink-runtime/src/main/java/org/apache/flink/runtime/executiongraph/ExecutionGraph.java`](https://github.com/apache/flink/blob/7de3392b47096fb0f4163b9217a5d344b7361791/flink-runtime/src/main/java/org/apache/flink/runtime/executiongraph/ExecutionGraph.java)
- [Flink Documentation - Internals](https://flink.apache.org/docs/)

**Analysis Base Commit:** [`7de3392b`](https://github.com/apache/flink/tree/7de3392b47096fb0f4163b9217a5d344b7361791)

---

*This blog post is part of a comprehensive analysis of the Apache Flink codebase. All code references are based on commit 7de3392b.*
