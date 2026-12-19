# Coroutines Kafka Consumer

`coroutines-kafka-consumer` is an experimental Kotlin library for building coroutine-native Kafka consumers with explicit processing modes, backpressure, metrics, and offset advancement that remains safe when records are processed concurrently.

The project is pre-release. APIs, package names, and configuration names may still change while the library shape is being refined.

## What CKC Is For

CKC targets Kotlin services that need more control than a conventional listener container, but do not want to build a custom Kafka processing runtime from scratch.

The core problem is not just polling Kafka from coroutines. The hard part is allowing useful parallelism while preserving the processing guarantees the application asked for:

- at-least-once processing with no ordering guarantee;
- at-least-once processing with key ordering;
- at-least-once processing with partition ordering;
- freshness-first processing that drops the oldest buffered records;
- freshness-first processing that replaces a pending same-key record with the newer record;
- safe offset advancement when records complete out of order;
- runtime metrics that explain throughput, latency, backpressure, and offset progress.

## Processing Modes

CKC supports tracked at-least-once modes and lossy freshness-first modes.

`AT_LEAST_ONCE_NO_ORDERING`, `AT_LEAST_ONCE_KEY_ORDERING`, and
`AT_LEAST_ONCE_PARTITION_ORDERING` track processed offsets and commit only the
safe contiguous frontier.

`FRESHNESS_FIRST_DROP_OLDEST` and `FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY`
intentionally trade reliability for throughput and freshness. CKC explicitly commits the latest position accepted
from each partition without waiting for processing completion, including records intentionally dropped by the
freshness policy. They do not use processed-offset tracking.

Freshness-first modes can also be configured with `freshnessMaxRecordAge`.
When set, a worker drops records older than that duration before invoking the
handler and reports `stale_age` as the drop reason. This option is rejected for
tracked at-least-once modes because age-based drops would violate their delivery
semantics.

`FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY` is intended for finite-key telemetry
streams, such as sensor, vehicle, courier, or device state updates. The runtime
keeps at most one queued record per deserialized Kafka key. When a newer record
arrives for a key that is already waiting, it replaces the older queued record.
Records with a null Kafka key share one freshness lane.

For `FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY`, `workChannelCapacity` limits the number of
distinct keys that may wait in the runtime queue at the same time. It is not a
total Kafka-record buffer size. Set it at or above the expected concurrently
active key cardinality per consumer instance, with headroom for bursts. If the
capacity is full and a record for a new key arrives, CKC drops that incoming
record instead of applying backpressure.

Drop metrics include a `reason` tag. `replaced_by_newer_key_record` is expected
during same-key bursts in `FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY`; `new_key_queue_full` means
the queued key-lane capacity is saturated and should normally stay near zero.
If `new_key_queue_full` appears regularly, increase `workChannelCapacity`,
reduce active keys per consumer instance, increase worker throughput, or split
the workload.

## Why Offset Tracking Matters

Kafka commits offsets per topic partition. Committing offset `N + 1` means that every record up to offset `N` is safe to skip after a restart.

That becomes non-trivial when processing is concurrent:

```text
offset 10 processed
offset 11 processed
offset 12 processed
offset 8 still running
offset 9 still running
```

A consumer runtime must not commit past offsets `8` and `9` just because later records completed first. CKC tracks processed-but-not-yet-committable offsets and advances the commit frontier only when it is safe for the selected processing mode.

Every mode attempts an explicit commit when the poll loop reaches `commitRecordsThreshold` or
`commitIntervalMs` elapses. At-least-once modes count first-time completions across the poll loop's
partitions and commit the safe contiguous frontier with updated tracker metadata. The metadata can
change while the Kafka offset stays fixed. Freshness-first modes count accepted records and commit
the latest accepted position. Kafka auto-commit is always disabled, and an explicit
`enable.auto.commit=true` property is rejected.

The at-least-once tracker uses a small ring that grows on demand and is bounded by
`maxTrackedOffsetsPerPartition` (1,048,576 bits, or 128 KiB per partition, by default).
When its window fills, CKC pauses that partition without stopping polls or work already accepted from other
partitions, and resumes it after the contiguous processed frontier releases tracker space.

### Replay and Ordering After Failures

CKC does not support Kafka transactions or exactly-once processing. In tracked
at-least-once modes, successful processing and committing its progress are
separate operations. Commit metadata preserves processed offsets beyond the
contiguous frontier so they can be skipped on recovery. Records whose completion
was not included in a successful commit can still be processed again after a
failure, including an abrupt process termination or an interrupted shutdown.
If a new snapshot exceeds the metadata size limit while the Kafka offset is
unchanged, CKC keeps the previously saved snapshot.

Key ordering serializes records of the same key during normal processing; it
does not prevent replay of an already processed tail after recovery. For example,
two records for the same key may produce this sequence of handler invocations:

```text
A -> B -> failure before progress is committed -> A -> B
```

The replay follows the original order, but an application that unconditionally
writes the state carried by each record can temporarily restore an older state.
Replaying through the latest record can restore the latest state for such
handlers; it does not undo repeated external side effects. Partition ordering
has the same replay limitation. Successful graceful draining and committing
preserve completed progress; an incomplete drain or failed commit can leave
records eligible for replay.

This is an intentional at-least-once trade-off. Applications that cannot tolerate
repeated effects or temporary state regression must provide appropriate atomic
deduplication or version-checked updates at the destination. CKC's ordering modes
do not provide that application-level guarantee.

## Modules

- `ckc-core` contains the consumer runtime, public Kotlin DSL, and optional [Micrometer adapter](ckc-core/README.md).
- `ckc-warmup` contains the opt-in traffic warm-up DSL, runtime, and v6 protocol.
- `ckc-spring-boot-starter` wires CKC consumers into Spring Boot applications.
- `demo/ckc-demo-contracts` contains shared demo protobuf contracts and serialization helpers.
- `demo/ckc-demo` is a Spring Boot demo application used for functional checks and implementation comparisons.
- `demo/ckc-demo-load-test` generates reproducible load-test traffic.
- `demo/ckc-demo-stubs` provides local model-service stubs used by demo and load-test flows.
- [`benchmarks/ckc-benchmarks`](benchmarks/ckc-benchmarks/README.md) contains JMH microbenchmarks for offset tracking and commit metadata compression.

## Using CKC

### Standard consumer

```kotlin
// build.gradle.kts
dependencies {
    implementation(project(":ckc-core"))
}
```

```kotlin
import avh.ckc.core.coroutinesKafkaConsumer

val consumer = coroutinesKafkaConsumer<String, String>(kafkaProperties) {
    topics("orders")
    handle { record -> processOrder(record.value()) }
}
```

Supply the main Kafka bootstrap servers, group ID, and deserializers in `kafkaProperties`.
Call `consumer.start()` and use the suspending `consumer.stop()` during shutdown.
The Spring Boot starter ships with optional warm-up configuration, disabled by default.
See the [starter warm-up example](ckc-spring-boot-starter/README.md#traffic-warm-up).

### Consumer with traffic warm-up

```kotlin
// build.gradle.kts
dependencies {
    implementation(project(":ckc-warmup"))
}
```

#### Kotlin

```kotlin
import avh.ckc.core.coroutinesKafkaConsumer
import avh.ckc.warmup.trafficWarmup
import avh.ckc.warmup.trafficWarmupContext
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer

suspend fun main() {
    val kafka = mapOf("bootstrap.servers" to "localhost:9092")
    val context = trafficWarmupContext {
        namespace = "orders-service"
        controlTopic = "warmup.control"
        controlProducerProperties = kafka
        controlConsumerProperties = kafka
        maxInflightDelegations = 4
    }

    val consumer = coroutinesKafkaConsumer<String, String>(kafka + mapOf(
        "group.id" to "orders-service",
        "key.deserializer" to StringDeserializer::class.java,
        "value.deserializer" to StringDeserializer::class.java
    )) {
        topics("orders")
        trafficWarmup(context, "orders") {
            mapTopic("orders", "warmup.orders")
            warmupConsumerProperties = kafka
            forwardingProducerProperties = kafka + mapOf(
                "key.serializer" to StringSerializer::class.java,
                "value.serializer" to StringSerializer::class.java
            )
        }
        handle { record -> println(record.value()) }
    }

    try {
        consumer.start()
        consumer.awaitReady()
        println("Main consumer is ready. Press Enter to stop.")
        readlnOrNull()
    } finally {
        consumer.stop()
    }
}
```

#### Java

```java
import avh.ckc.core.CoroutinesKafkaConsumerBuilder;
import avh.ckc.warmup.TrafficWarmupContextBuilder;
import avh.ckc.warmup.TrafficWarmupParticipantBuilder;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.Map;

public class WarmupExample {
    public static void main(String[] args) throws Exception {
        var contextBuilder = new TrafficWarmupContextBuilder();
        contextBuilder.setNamespace("orders-service");
        contextBuilder.setControlTopic("warmup.control");
        var kafka = Map.of("bootstrap.servers", "localhost:9092");
        contextBuilder.setControlProducerProperties(kafka);
        contextBuilder.setControlConsumerProperties(kafka);
        contextBuilder.setWarmupDuration(Duration.ofSeconds(30));
        contextBuilder.setMaxInflightDelegations(4);
        var context = contextBuilder.build();

        var consumerBuilder = new CoroutinesKafkaConsumerBuilder<String, String>();
        consumerBuilder.topics("orders");
        consumerBuilder.handleSync(record -> System.out.println(record.value()));
        var participant = new TrafficWarmupParticipantBuilder<String, String>();
        participant.mapTopic("orders", "warmup.orders");
        participant.setWarmupConsumerProperties(kafka);
        participant.setForwardingProducerProperties(Map.of(
                "bootstrap.servers", kafka.get("bootstrap.servers"),
                "key.serializer", StringSerializer.class,
                "value.serializer", StringSerializer.class
        ));
        participant.attachTo(consumerBuilder, context, "orders");
        var consumer = consumerBuilder.build(Map.of(
                "bootstrap.servers", kafka.get("bootstrap.servers"),
                "group.id", "orders-service",
                "key.deserializer", StringDeserializer.class,
                "value.deserializer", StringDeserializer.class
        ));

        try {
            consumer.start();
            consumer.awaitReadyAsync().join();
            System.out.println("Main consumer is ready. Press Enter to stop.");
            System.in.read();
        } finally {
            consumer.stopAsync().join();
        }
    }
}
```

Create the main topic `orders` and the single-partition topics `warmup.control` and
`warmup.orders` before running either example. Peers use the same namespace, participant
IDs, and mappings. Build all participants in a local context before starting the first one.
If recipient cleanup is incomplete, main readiness fails. Call `stop()` in Kotlin or
`stopAsync()` in Java again if cleanup remains incomplete.

`context.participantSnapshot("orders")` reports main-consumer readiness.
Use `onAttemptResult` on the context configuration to observe one result per recipient attempt.
For transition diagnostics, set `avh.ckc.warmup.lifecycle` to `DEBUG`. The independent
`avh.ckc.warmup.forwarding` logger emits Kafka coordinates for each confirmed append at `DEBUG`.

A main consumer gets a one-time `overloadStartupGrace` of 15 seconds from its first non-empty
assignment. A backpressure pause still active at the end of that period, or any backpressure pause
after it, triggers overload. The report stays active while any partition remains paused or until
`overloadPauseHold` (five seconds by default) has elapsed since the last qualifying pause.
The detector includes offset-tracker pauses and uses only main runtime poll loops. Reports are
scoped by control namespace, Kafka cluster ID, and main group ID. They expire after ten seconds
without renewal.

An active report skips discovery for that group's new recipients. During warm-up it starts the
normal donor drain and preserves in-flight record processing before the main consumers join.
Participants with the same configured bootstrap endpoints and group ID share a recipient attempt.
The lifecycle DEBUG transitions `OVERLOAD_DECISION` and `OVERLOAD_MAIN_ASSIGNED` mark the decision
and assignment. The accompanying overload logs identify the source, observed queue fill, and decision.
The assignment log includes elapsed time from source detection to the first non-empty main assignment.
Micrometer exposes these through `warmup.overload.signal`,
`warmup.overload.signal.queue.fill`, `warmup.overload.decision.queue.fill`, and
`warmup.overload.assignment.duration` under the consumer's configured prefix.

A donor staggers quota windows for concurrent recipient sessions that use the same
`quotaInterval`. For a one-second interval, the first three recipients get window starts
at 0, 500, and 250 ms within each second of the donor's schedule. The first can delegate
immediately. Each mapping can send its available quota as a batch once its window opens.
Mappings retain their own quota profiles and share a session's phase only when their
intervals match. Unused quota expires at the next window boundary.

The mapping quota limits how many records can be delegated per interval.
`maxInflightDelegations` limits how many delegations the donor can have outstanding at once,
including when it serves a single recipient whose results stop arriving.

`maxInflightDelegations` accepts values from `1` to `Int.MAX_VALUE` and defaults to `Int.MAX_VALUE`.
Each `TrafficWarmupContext` has its own limit shared by all its donor sessions, participants, and source topics.
A delegation holds a place from admission before the Kafka send through the producer ACK, the recipient result,
and any required local fallback. When all places are occupied, the record is processed locally immediately.
Saturation preserves the remaining mapping quota and the session can delegate later records as places become free.
The `warmup.pending` metric counts only sends acknowledged by Kafka that are still awaiting a recipient result.
Use each consumer's `workerConcurrency` when sizing the limit if local processing needs spare workers.
Any participant can use all available places up to its own worker concurrency.

The `coroutines-kafka-consumer-warmup` JAR includes the protocol in `avh.ckc.warmup.protocol`.
When the consumer uses a CKC Micrometer metrics binding, enabling the DSL also registers the
warm-up meters with that binding's prefix and tags.
For custom callbacks, implement `WarmupMetrics<K, V>` and set `metrics` inside the warm-up block.

For a temporary broker configured for coordinated shutdown, point each participating context at its
dedicated lifecycle topic and broker connection.

```kotlin
brokerLifecycle {
    topic = "ckc.traffic-warmup.lifecycle"
    kafkaProperties = warmupKafka
}
```

The broker supervisor publishes a fresh epoch at startup. A context joins that epoch before
serving warm-up and uses the ordinary main consumer path when the broker is draining.
The stop coordinator waits for the contexts present at the first drain request's offset.
Stage the standalone CLI and its dependencies with `./gradlew :ckc-warmup:stageWarmupBrokerCli`.

## Experiments

See the [experiment definitions](demo/infra/experiments/README.md) for
workloads and instructions for running them.

## Current Status

The project currently prioritizes:

- validating processing semantics and offset correctness;
- improving benchmark/demo clarity;
- hardening metrics and observability;
- preparing a stable public API before an initial release.

Expect documentation, packaging, and examples to evolve quickly.
