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

import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import io.opentelemetry.context.Context;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for tracing context in {@link StreamRecord}. */
class StreamRecordTracingTest {

    @Test
    void testTracingContextGettersAndSetters() {
        StreamRecord<String> record = new StreamRecord<>("test");

        // Initially null
        assertThat(record.getTracingContext()).isNull();

        // Set context
        Context context = Context.current();
        record.setTracingContext(context);
        assertThat(record.getTracingContext()).isEqualTo(context);

        // Clear context
        record.setTracingContext(null);
        assertThat(record.getTracingContext()).isNull();
    }

    @Test
    void testCopyPreservesTracingContext() {
        StreamRecord<String> original = new StreamRecord<>("test", 12345L);
        Context context = Context.current();
        original.setTracingContext(context);

        StreamRecord<String> copy = original.copy("new value");

        assertThat(copy.getValue()).isEqualTo("new value");
        assertThat(copy.getTimestamp()).isEqualTo(12345L);
        assertThat(copy.getTracingContext()).isEqualTo(context);
    }

    @Test
    void testCopyToPreservesTracingContext() {
        StreamRecord<String> source = new StreamRecord<>("test", 12345L);
        Context context = Context.current();
        source.setTracingContext(context);

        StreamRecord<String> target = new StreamRecord<>("old");
        source.copyTo("new value", target);

        assertThat(target.getValue()).isEqualTo("new value");
        assertThat(target.getTimestamp()).isEqualTo(12345L);
        assertThat(target.getTracingContext()).isEqualTo(context);
    }

    @Test
    void testReplacePreservesOriginalContext() {
        StreamRecord<String> record = new StreamRecord<>("test", 12345L);
        Context context = Context.current();
        record.setTracingContext(context);

        StreamRecord<Integer> replaced = record.replace(42);

        // Replace modifies the same object (casting), so context should still be there
        assertThat(replaced.getTracingContext()).isEqualTo(context);
    }
}
