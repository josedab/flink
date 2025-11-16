# RFC-0001: Enhanced Per-Operator Resource Management

**Status:** Draft
**Author:** Flink Analysis Team
**Created:** November 16, 2025
**Based on Commit:** [`7de3392b`](https://github.com/apache/flink/tree/7de3392b47096fb0f4163b9217a5d344b7361791)

---

## Summary

This RFC proposes enhancing Flink's resource management capabilities to support fine-grained, per-operator resource specification and dynamic resource allocation. Currently, Flink primarily allocates resources at the slot level, which can lead to resource waste and suboptimal performance for heterogeneous workloads. This proposal introduces operator-level resource hints, dynamic resource adjustment, and integration with the scheduler for intelligent resource allocation.

---

## Motivation

### Current Limitations

1. **Coarse-Grained Resource Allocation:** TaskManagers allocate slots with fixed resources. All operators in a slot share these resources regardless of actual needs.

2. **Resource Inefficiency:** CPU-intensive operators (e.g., complex UDFs) and I/O-intensive operators (e.g., async lookups) have different resource profiles but receive identical allocations.

3. **No Dynamic Adjustment:** Resources cannot be adjusted based on runtime metrics like backpressure, processing lag, or load.

4. **Limited Operator Isolation:** Operators chained in the same task compete for resources without explicit management.

### Real-World Example

```java
// Current approach
env.setParallelism(64);

dataStream
    .map(new SimpleParse())          // Needs: 1 CPU, 256MB
    .keyBy(Event::getUserId)
    .window(...)
    .aggregate(new ComplexML())      // Needs: 4 CPU, 4GB, GPU
    .addSink(new AsyncDBSink());     // Needs: 1 CPU, 512MB, high I/O
```

All operators get the same slot resources despite vastly different requirements.

### Benefits of This Proposal

- **Better Resource Utilization:** Match resources to actual operator needs
- **Improved Performance:** CPU-bound operators get more cores, I/O-bound get more bandwidth
- **Cost Reduction:** Avoid over-provisioning; pack tasks more efficiently
- **Flexibility:** Handle heterogeneous workloads in single pipeline

---

## Detailed Design

### 1. Operator Resource Specification API

Extend the DataStream API to accept resource hints:

```java
public class DataStream<T> {

    public DataStream<R> map(
            MapFunction<T, R> function,
            ResourceSpec resourceSpec) {
        // Existing logic + resource spec
    }

    // Convenience methods
    public DataStream<R> map(MapFunction<T, R> function) {
        return map(function, ResourceSpec.DEFAULT);
    }
}

// Usage
dataStream
    .map(
        new SimpleParse(),
        ResourceSpec.newBuilder()
            .setCpuCores(0.5)
            .setTaskHeapMemory(MemorySize.ofMebiBytes(256))
            .build()
    )
    .keyBy(Event::getUserId)
    .window(TumblingEventTimeWindows.of(Duration.ofMinutes(5)))
    .aggregate(
        new MLAggregator(),
        ResourceSpec.newBuilder()
            .setCpuCores(4.0)
            .setTaskHeapMemory(MemorySize.ofMebiBytes(4096))
            .setManagedMemory(MemorySize.ofMebiBytes(2048))
            .setExtendedResources(Map.of("GPU", 1.0))
            .build()
    );
```

### 2. Resource Spec Data Model

```java
public class ResourceSpec {
    private final double cpuCores;
    private final MemorySize taskHeapMemory;
    private final MemorySize taskOffHeapMemory;
    private final MemorySize managedMemory;
    private final MemorySize networkMemory;
    private final Map<String, Double> extendedResources;  // GPU, etc.

    // Default values
    public static final ResourceSpec DEFAULT = new ResourceSpec(
        1.0,  // 1 CPU core
        MemorySize.ofMebiBytes(512),  // 512MB heap
        MemorySize.ZERO,
        MemorySize.ZERO,
        MemorySize.ZERO,
        Collections.emptyMap()
    );

    public static Builder newBuilder() {
        return new Builder();
    }

    // Builder pattern implementation
    public static class Builder {
        public Builder setCpuCores(double cores) { ... }
        public Builder setTaskHeapMemory(MemorySize size) { ... }
        public Builder setExtendedResources(Map<String, Double> resources) { ... }
        public ResourceSpec build() { ... }
    }

    // Merge resources (for operator chains)
    public ResourceSpec merge(ResourceSpec other) {
        return new ResourceSpec(
            this.cpuCores + other.cpuCores,
            this.taskHeapMemory.add(other.taskHeapMemory),
            // ... merge other fields
        );
    }
}
```

### 3. Scheduler Integration

Modify the scheduler to respect operator resource requirements:

```java
public class DefaultScheduler implements SchedulerNG {

    private SlotSelectionStrategy slotSelectionStrategy;

    @Override
    protected void allocateSlotsFor(ExecutionVertexID vertexId) {
        ExecutionVertex vertex = executionGraph.getExecutionVertex(vertexId);

        // Get resource requirements from vertex
        ResourceProfile requiredResources = calculateResourceProfile(vertex);

        // Find suitable slot
        Optional<SlotInfo> slot = slotSelectionStrategy.selectBestSlot(
            requiredResources,
            availableSlots
        );

        if (slot.isPresent()) {
            allocateSlot(vertex, slot.get());
        } else {
            // Request new slot from ResourceManager
            requestNewSlot(requiredResources);
        }
    }

    private ResourceProfile calculateResourceProfile(ExecutionVertex vertex) {
        // Aggregate resources from all operators in the chain
        ResourceSpec aggregated = ResourceSpec.DEFAULT;

        for (StreamOperator<?> operator : vertex.getOperatorChain()) {
            ResourceSpec operatorSpec = operator.getResourceSpec();
            aggregated = aggregated.merge(operatorSpec);
        }

        return ResourceProfile.fromResourceSpec(aggregated);
    }
}
```

### 4. Dynamic Resource Adjustment

Introduce a resource controller that monitors metrics and adjusts allocations:

```java
public class DynamicResourceController {

    private final MetricsReader metricsReader;
    private final ResourceAllocator allocator;
    private final ScheduledExecutorService scheduler;

    public void start() {
        scheduler.scheduleAtFixedRate(
            this::adjustResources,
            0,
            60,  // Every 60 seconds
            TimeUnit.SECONDS
        );
    }

    private void adjustResources() {
        for (ExecutionVertex vertex : getAllVertices()) {
            OperatorMetrics metrics = metricsReader.getMetrics(vertex);

            // Check for resource pressure
            if (metrics.getBackpressureRatio() > 0.8) {
                // Increase resources
                ResourceSpec current = vertex.getResourceSpec();
                ResourceSpec increased = current.multiply(1.2);

                if (canAllocate(increased)) {
                    reallocate(vertex, increased);
                }
            }
            else if (metrics.getCpuUtilization() < 0.3) {
                // Decrease resources
                ResourceSpec current = vertex.getResourceSpec();
                ResourceSpec decreased = current.multiply(0.8);

                reallocate(vertex, decreased);
            }
        }
    }

    private void reallocate(ExecutionVertex vertex, ResourceSpec newSpec) {
        // 1. Trigger checkpoint
        // 2. Stop task
        // 3. Allocate new slot with different resources
        // 4. Restart task from checkpoint
    }
}
```

### 5. Resource-Aware Operator Chaining

Modify chaining logic to consider resource constraints:

```java
public class OperatorChainStrategy {

    public boolean canChain(
            StreamNode upstream,
            StreamNode downstream) {

        // Existing checks (same parallelism, forward partitioning, etc.)
        if (!basicChainingConditions(upstream, downstream)) {
            return false;
        }

        // New: Check if combined resources fit in single slot
        ResourceSpec upstreamRes = upstream.getResourceSpec();
        ResourceSpec downstreamRes = downstream.getResourceSpec();
        ResourceSpec combined = upstreamRes.merge(downstreamRes);

        SlotResourceProfile slotProfile = getSlotProfile();

        return slotProfile.canFit(combined);
    }
}
```

---

## Example Usage

### Example 1: ML Pipeline

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

DataStream<Event> events = env.addSource(new KafkaSource<>());

DataStream<Preprocessed> preprocessed = events
    .map(
        new Preprocessor(),
        ResourceSpec.newBuilder()
            .setCpuCores(1.0)
            .setTaskHeapMemory(MemorySize.ofMebiBytes(512))
            .build()
    );

DataStream<Features> features = preprocessed
    .keyBy(Event::getUserId)
    .map(
        new FeatureExtractor(),  // CPU-intensive
        ResourceSpec.newBuilder()
            .setCpuCores(4.0)
            .setTaskHeapMemory(MemorySize.ofMebiBytes(2048))
            .build()
    );

DataStream<Prediction> predictions = features
    .map(
        new MLModel(),  // GPU-accelerated
        ResourceSpec.newBuilder()
            .setCpuCores(2.0)
            .setTaskHeapMemory(MemorySize.ofMebiBytes(4096))
            .setExtendedResources(Map.of("GPU", 1.0))
            .build()
    );

predictions.addSink(new ResultSink());
```

### Example 2: Dynamic Adjustment

```yaml
# Enable dynamic resource management
scheduler.resource-management.dynamic-allocation: true
scheduler.resource-management.adjustment-interval: 60s
scheduler.resource-management.cpu-threshold-high: 0.8
scheduler.resource-management.cpu-threshold-low: 0.3
```

---

## Implementation Plan

### Phase 1: API and Core Data Structures (2-3 months)

- [ ] Implement `ResourceSpec` class with builder
- [ ] Extend DataStream API to accept resource specs
- [ ] Update JobGraph to carry resource information
- [ ] Extend ExecutionGraph with resource profiles

### Phase 2: Scheduler Integration (3-4 months)

- [ ] Modify `DefaultScheduler` to respect resource requirements
- [ ] Implement resource-aware slot selection strategy
- [ ] Update ResourceManager communication protocol
- [ ] Implement resource-aware operator chaining

### Phase 3: Dynamic Allocation (3-4 months)

- [ ] Implement `DynamicResourceController`
- [ ] Integrate with metrics system
- [ ] Implement safe task reallocation (checkpoint → stop → reallocate → restart)
- [ ] Add configuration options

### Phase 4: Extended Resources (2-3 months)

- [ ] Support GPU resources
- [ ] Support custom resource types
- [ ] Integration with Kubernetes extended resources
- [ ] Integration with YARN node labels

### Phase 5: Testing and Documentation (2-3 months)

- [ ] Unit tests for all components
- [ ] Integration tests with MiniCluster
- [ ] End-to-end tests with real workloads
- [ ] Performance benchmarks
- [ ] Documentation and examples

**Total Estimated Time:** 12-17 months

---

## Backwards Compatibility

### API Compatibility

- All new APIs are additive (new overloads)
- Existing code continues to work with `ResourceSpec.DEFAULT`
- No breaking changes to core interfaces

### Behavioral Compatibility

- Default behavior unchanged (slot-level allocation)
- Opt-in via explicit resource specs or configuration
- Graceful degradation if resources unavailable

### Migration Path

```java
// Old code (continues to work)
dataStream.map(new MyMapper());

// New code (opt-in)
dataStream.map(
    new MyMapper(),
    ResourceSpec.newBuilder().setCpuCores(2.0).build()
);
```

---

## Alternatives Considered

### Alternative 1: Slot-Level Resource Profiles Only

**Approach:** Enhance slot resource profiles without per-operator specs.

**Pros:**
- Simpler implementation
- Less scheduling complexity

**Cons:**
- Doesn't solve heterogeneous operator problem
- Still wastes resources for mixed workloads

**Decision:** Rejected - doesn't address core problem

### Alternative 2: Separate Execution Pools

**Approach:** Create separate task manager pools for different operator types.

**Pros:**
- Clear resource isolation
- Simple to implement

**Cons:**
- Inflexible (static pools)
- Complicated deployment
- Inefficient resource utilization

**Decision:** Rejected - too inflexible

### Alternative 3: Container-per-Operator

**Approach:** Run each operator in its own container with dedicated resources.

**Pros:**
- Perfect isolation
- Kubernetes-native

**Cons:**
- Massive overhead
- Kills operator chaining benefits
- Too granular

**Decision:** Rejected - too expensive

---

## Open Questions

1. **Reallocation Frequency:** How often should we check for reallocation opportunities?
   - Proposed: Configurable, default 60s

2. **Reallocation Cost:** When is reallocation worth the checkpoint/restart overhead?
   - Proposed: Only if resource change > 20% and sustained for > 5 minutes

3. **Resource Oversubscription:** Should we allow oversubscription (e.g., 2x CPU cores)?
   - Proposed: Allow with configuration flag, track actual vs requested

4. **Extended Resource Discovery:** How to discover available GPUs, FPGAs, etc.?
   - Proposed: Integrate with Kubernetes Device Plugins and YARN node labels

5. **Resource Guarantees:** Hard limits vs soft requests?
   - Proposed: Start with soft requests, add hard limits in Phase 6

---

## Success Metrics

- **Resource Utilization:** 20-30% improvement in CPU/memory utilization for heterogeneous workloads
- **Performance:** 15-25% throughput improvement for resource-constrained pipelines
- **Cost:** 20-40% reduction in infrastructure costs for mixed workloads
- **Adoption:** 30%+ of production jobs using resource specs within 6 months of release

---

## References

- YARN Resource Profiles: https://hadoop.apache.org/docs/stable/hadoop-yarn/hadoop-yarn-site/ResourceProfiles.html
- Kubernetes Resource Management: https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/
- Flink Slot Sharing: [`flink-runtime/src/main/java/org/apache/flink/runtime/jobmaster/slotpool/`](https://github.com/apache/flink/blob/7de3392b47096fb0f4163b9217a5d344b7361791/flink-runtime/src/main/java/org/apache/flink/runtime/jobmaster/slotpool/)

**Analysis Base Commit:** [`7de3392b`](https://github.com/apache/flink/tree/7de3392b47096fb0f4163b9217a5d344b7361791)

---

*This RFC is based on comprehensive analysis of the Apache Flink codebase and represents an actionable improvement proposal.*
