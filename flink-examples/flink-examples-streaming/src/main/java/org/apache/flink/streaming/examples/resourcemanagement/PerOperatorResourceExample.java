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

package org.apache.flink.streaming.examples.resourcemanagement;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.operators.ResourceSpec;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.Map;

/**
 * Example demonstrating per-operator resource management in Flink.
 *
 * <p>This example shows how to specify resource requirements for individual operators,
 * enabling fine-grained control over resource allocation.
 *
 * <p>Usage: PerOperatorResourceExample
 *
 * <p>This example demonstrates:
 * <ul>
 *   <li>Using ResourceSpec.newBuilder() to create resource specifications</li>
 *   <li>Setting CPU cores and memory for operators</li>
 *   <li>Specifying extended resources like GPUs</li>
 *   <li>Using both fluent API and direct parameter approaches</li>
 * </ul>
 */
public class PerOperatorResourceExample {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Create a simple data stream
        DataStream<String> text = env.fromElements(
                "event1", "event2", "event3", "event4", "event5"
        );

        // Example 1: Using fluent API with setResources()
        // Simple preprocessing with minimal resources
        DataStream<Event> preprocessed = text
                .map(new ParseEventMapper())
                .setResources(
                        ResourceSpec.newBuilder()
                                .setCpuCores(0.5)
                                .setTaskHeapMemory(MemorySize.ofMebiBytes(256))
                                .build()
                );

        // Example 2: Using direct parameter approach
        // CPU-intensive feature extraction with more resources
        DataStream<Features> features = preprocessed
                .map(
                        new FeatureExtractorMapper(),
                        ResourceSpec.newBuilder()
                                .setCpuCores(2.0)
                                .setTaskHeapMemory(MemorySize.ofMebiBytes(1024))
                                .setManagedMemory(MemorySize.ofMebiBytes(512))
                                .build()
                );

        // Example 3: ML operator with GPU resources
        DataStream<Prediction> predictions = features
                .map(new MLModelMapper())
                .setResources(
                        ResourceSpec.newBuilder()
                                .setCpuCores(4.0)
                                .setTaskHeapMemory(MemorySize.ofMebiBytes(4096))
                                .setExtendedResourcesMap(Map.of("GPU", 1.0))
                                .build()
                );

        // Example 4: Lightweight sink operation
        predictions
                .map(new FormatOutputMapper())
                .setResources(
                        ResourceSpec.newBuilder()
                                .setCpuCores(0.5)
                                .setTaskHeapMemory(MemorySize.ofMebiBytes(256))
                                .build()
                )
                .print();

        // Execute the pipeline
        env.execute("Per-Operator Resource Management Example");
    }

    // -------------------------------------------------------------------------
    //  Example User Functions
    // -------------------------------------------------------------------------

    /** Simple event class. */
    public static class Event {
        public String id;
        public long timestamp;

        public Event() {}

        public Event(String id, long timestamp) {
            this.id = id;
            this.timestamp = timestamp;
        }

        @Override
        public String toString() {
            return "Event{id='" + id + "', timestamp=" + timestamp + '}';
        }
    }

    /** Feature representation. */
    public static class Features {
        public String eventId;
        public double[] features;

        public Features() {}

        public Features(String eventId, double[] features) {
            this.eventId = eventId;
            this.features = features;
        }

        @Override
        public String toString() {
            return "Features{eventId='" + eventId + "', featureCount=" + features.length + '}';
        }
    }

    /** Prediction result. */
    public static class Prediction {
        public String eventId;
        public String prediction;
        public double confidence;

        public Prediction() {}

        public Prediction(String eventId, String prediction, double confidence) {
            this.eventId = eventId;
            this.prediction = prediction;
            this.confidence = confidence;
        }

        @Override
        public String toString() {
            return "Prediction{eventId='" + eventId + "', prediction='" + prediction +
                    "', confidence=" + confidence + '}';
        }
    }

    /** Parses raw events (lightweight operation). */
    public static class ParseEventMapper implements MapFunction<String, Event> {
        @Override
        public Event map(String value) {
            return new Event(value, System.currentTimeMillis());
        }
    }

    /** Extracts features from events (CPU-intensive). */
    public static class FeatureExtractorMapper implements MapFunction<Event, Features> {
        @Override
        public Features map(Event event) {
            // Simulate CPU-intensive feature extraction
            double[] features = new double[100];
            for (int i = 0; i < features.length; i++) {
                features[i] = Math.sin(event.timestamp * i);
            }
            return new Features(event.id, features);
        }
    }

    /** Applies ML model (GPU-accelerated). */
    public static class MLModelMapper implements MapFunction<Features, Prediction> {
        @Override
        public Prediction map(Features features) {
            // Simulate ML inference (would use GPU in real scenario)
            double sum = 0;
            for (double f : features.features) {
                sum += f;
            }
            String prediction = sum > 0 ? "POSITIVE" : "NEGATIVE";
            double confidence = Math.abs(sum) / features.features.length;
            return new Prediction(features.eventId, prediction, confidence);
        }
    }

    /** Formats output (lightweight operation). */
    public static class FormatOutputMapper implements MapFunction<Prediction, String> {
        @Override
        public String map(Prediction prediction) {
            return String.format(
                    "[%s] %s (%.2f%%)",
                    prediction.eventId,
                    prediction.prediction,
                    prediction.confidence * 100
            );
        }
    }
}
