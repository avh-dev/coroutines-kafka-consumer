# Demo Application

This module contains a Spring Boot demo application for `coroutines-kafka-consumer`.

The demo uses a potion workshop domain:

- business-critical order events track customer-facing order state;
- batch events track reagent preparation, cauldron assignment, brewing steps, and bottling;
- high-frequency cauldron events carry telemetry only for active brewing batches;
- cauldron telemetry triggers an external REST call to an arcane ETA model and a small CPU-bound normalization step;
- order creation triggers an order flavour model whose result is stored separately in Redis;
- completed brewing steps are acknowledged by a legacy brewing registry, and the returned receipt is stored before the record is considered processed.

The application is intended for functional checks and for comparing consumer implementations under the same workload:

- `ckc` profile uses `coroutines-kafka-consumer` with suspend business services;
- `ckc-sync` profile uses `coroutines-kafka-consumer` with blocking business services and a configurable processing dispatcher;
- `ckc-spring-boot` profile uses the CKC Spring Boot starter with suspend business services;
- `spring-kafka` profile uses `@KafkaListener` as a legacy baseline;
- `spring-kafka-coroutines-naive` profile uses Spring Kafka batch listeners that enqueue records into bounded channels drained by coroutine workers;
- `confluent-parallel` profile uses a blocking Confluent Parallel Consumer implementation with key-ordered parallel processing.
- `confluent-parallel-reactor` profile uses the Reactor Parallel Consumer adapter with the suspend business path.

## Runtime Features

- protobuf payloads in Kafka via `:ckc-demo-contracts`
- Redis-backed order and batch state
- external ETA, order flavour, and legacy brewing registry stubs via `:ckc-demo-stubs`
- Prometheus metrics endpoint at `/actuator/prometheus`
- Armeria HTTP server for the query API, health checks, and Prometheus scrapes
- optional reference read API for current order state at `/api/orders/{orderId}` under the `api` profile

External HTTP dependencies use separate base URL settings: `ETA_MODEL_BASE_URL`, `FLAVOUR_MODEL_BASE_URL`, and `REGISTRY_BASE_URL`.
Local development may point all three to one stub process. Internal-lab and AWS experiments use separate headless Service names over the same stub deployment. With `MODEL_DISTRIBUTE_STUB_REQUESTS=true`, Armeria selects a ready stub pod for each request; lab JDK profiles use the existing `ckc-demo-stubs` ClusterIP Service.

## Adaptive Readiness

Thread Stats 0.7.0 provides adaptive readiness for every demo profile, including
CKC and Spring Kafka. Enable it through the demo container environment for a
specific experiment.

| Environment variable | Default | Effect |
| --- | --- | --- |
| `THREAD_STATS_READINESS_ENABLED` | `false` | Include JVM warm-up in the Actuator readiness decision. |
| `THREAD_STATS_READINESS_START_AFTER` | `60s` | Initial delay from Thread Stats monitor startup before intervals can count toward readiness. |
| `THREAD_STATS_READINESS_WINDOW` | `30s` | Continuous measured window in which compiler threads use strictly less than one third of measured thread CPU. |
| `THREAD_STATS_READINESS_TIMEOUT` | `240s` | Deadline from monitor startup. At the deadline the Thread Stats readiness check passes. |

The timeout must be at least the initial delay plus the window. Observation starts
with the Thread Stats monitor and uses its 15-second sampling interval. A share
of one third or more, zero measured CPU activity, or insufficient evidence resets
the stable window.

The demo exports compiler CPU as `c1`, `c2`, and `other-compiler` under
`jit` (`6. jit` in Prometheus). GC remains in `gc` (`7. gc` in
Prometheus), with the `native-gc` group. Readiness identifies compilers from
native thread identities independently of the export grouping.

During the initial delay and observation, `/actuator/health/readiness` returns
HTTP 503. After stabilization or timeout, it reflects the other readiness checks.
`/actuator/health/liveness` and `/actuator/health` continue to report their own
checks throughout. Adaptive readiness operates independently of Kafka consumer
startup, partition assignment, and CKC warm-up. Consumers can process records
while the JVM is warming up.

With `THREAD_STATS_METRICS_ENABLED=false`, observation and the
`/actuator/threadstats` and `/actuator/threadstats/json` endpoints remain available.
With `THREAD_STATS_ENABLED=false`, Actuator uses its standard readiness checks.

The [experiment manifest generator](../infra/shared/experiment_orchestration/README.md#adaptive-readiness)
uses the readiness endpoint for pod readiness and accepts these settings under
the target's `runtime.env`.

## Local Environment

Local Kafka, Redis, demo stubs, Prometheus, and Grafana are defined in `demo/infra/local-dev/README.md`.

Start the local environment:

```bash
docker compose -f demo/infra/local-dev/docker-compose.yml up -d
```

Run the demo with the coroutine-based consumer:

```bash
./gradlew :ckc-demo:bootRun --args='--spring.profiles.active=ckc --demo.kafka.enabled=true'
```

Run the demo with CKC and blocking business services:

```bash
./gradlew :ckc-demo:bootRun --args='--spring.profiles.active=ckc-sync --demo.kafka.enabled=true'
```

Run the demo with CKC and blocking business services on virtual threads:

```bash
PROCESSING_DISPATCHER_TYPE=VIRTUAL \
./gradlew :ckc-demo:bootRun --args='--spring.profiles.active=ckc-sync --demo.kafka.enabled=true'
```

Run the demo with Spring Kafka listeners:

```bash
./gradlew :ckc-demo:bootRun --args='--spring.profiles.active=spring-kafka --demo.kafka.enabled=true'
```

Run the demo with naive Spring Kafka batch listeners and coroutine workers:

```bash
./gradlew :ckc-demo:bootRun --args='--spring.profiles.active=spring-kafka-coroutines-naive --demo.kafka.enabled=true'
```

Run the demo with Confluent Parallel Consumer:

```bash
./gradlew :ckc-demo:bootRun --args='--spring.profiles.active=confluent-parallel --demo.kafka.enabled=true'
```

Run the reference order query API locally:

```bash
./gradlew :ckc-demo:bootRun --args='--spring.profiles.active=api --demo.kafka.enabled=false'
```

If `8080` is already occupied, override the port:

```bash
./gradlew :ckc-demo:bootRun --args='--server.port=8081 --demo.kafka.enabled=true'
```

If you override the app port, update `demo/infra/local-dev/prometheus/prometheus.yml` to match it.

## CKC Experiment Controls

The consumer profiles expose demo-only switches for consumer experiments:

- `TRAFFIC_WARMUP_ENABLED=true` enables traffic warm-up in `ckc`, `ckc-sync`, and `ckc-spring-boot`. The starter profile registers order, batch, and cauldron consumers in one context. It uses the existing `TRAFFIC_WARMUP_*` settings for control and destination Kafka, broker lifecycle, per-topic quotas, and the shared in-flight delegation limit.
- In `ckc-spring-boot`, `CKC_METRICS_ENABLED=false` disables CKC consumer meters. Audit callbacks remain active when `AUDIT_LOG_ENABLED=true`.

- `EXPERIMENT_TARGET_NAME` overrides the human-readable `profile` tag on `ckc.demo.consumer.profile.info`; the active Spring profile remains available as `spring_profile`.
- Shared `KAFKA_CONSUMER_FETCH_MIN_BYTES`, `KAFKA_CONSUMER_FETCH_MAX_WAIT_MS`, `KAFKA_CONSUMER_MAX_POLL_RECORDS`, `KAFKA_CONSUMER_FETCH_MAX_BYTES`, and `KAFKA_CONSUMER_MAX_PARTITION_FETCH_BYTES` settings can be overridden per topic with the `ORDER_`, `BATCH_`, or `TELEMETRY_` prefix.
- Load-test producer `KAFKA_PRODUCER_LINGER_MS`, `KAFKA_PRODUCER_BATCH_SIZE`, `KAFKA_PRODUCER_COMPRESSION_TYPE`, and `KAFKA_PRODUCER_BUFFER_MEMORY` settings use the same optional `ORDER_`, `BATCH_`, and `TELEMETRY_` topic prefixes.

- `DEMO_CONSUMER_PROCESSING_ENABLED=false` keeps consuming and deserializing records, but replaces the demo business handler with a small consumer-layer latency-only delay.
- `SPRING_KAFKA_LIFECYCLE_ACK_MODE=BATCH` makes the `spring-kafka` profile commit order and batch offsets after processing each poll. Set it to `TIME` to reproduce earlier runs with `KAFKA_CONSUMER_COMMIT_INTERVAL_MS` (default 5000 ms). Telemetry uses Kafka auto-commit with that interval in both modes.
- `PROCESSING_DISPATCHER_TYPE=AUTO` selects the dispatcher used by profiles that run work through a coroutine dispatcher. `AUTO` preserves each profile's default: fixed threads for `ckc`, `spring-kafka-coroutines-naive`, and `confluent-parallel-reactor`; `Dispatchers.IO` for `ckc-sync`. Supported explicit values are `DEFAULT`, `FIXED`, `IO`, and `VIRTUAL`, depending on profile.
- `WORKER_DISPATCHER_THREADS=8` limits the shared fixed worker pool when `PROCESSING_DISPATCHER_TYPE=FIXED` or a profile's `AUTO` default resolves to fixed threads. Per-consumer `*_WORKER_CONCURRENCY` settings remain independent upper bounds.
- `TELEMETRY_PROCESSING_MODE=FRESHNESS_FIRST_DROP_OLDEST` selects the CKC telemetry processing mode. `FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY` is available for CKC telemetry runs when only the latest queued cauldron update per key should be retained.
- `TELEMETRY_WORK_CHANNEL_CAPACITY=256` is the telemetry runtime queue capacity. With `FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY`, it limits queued distinct telemetry keys, not total Kafka records. Records for already queued keys can replace older queued values without consuming extra capacity; records for new keys are dropped when the queued key-lane capacity is full.
- `FRESHNESS_FIRST_MAX_RECORD_AGE_SECONDS=10` limits record age for freshness-first handling. CKC telemetry consumers pass it to core `freshnessMaxRecordAge`; external adapter profiles apply the same stale-record check before demo business logic. Stale records are acknowledged without running demo business logic, but still emit dropped audit records and `demo.ckc.record.dropped{reason="stale_age"}` metrics.

The external demo profiles reject `FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY` because Spring Kafka and Confluent Parallel Consumer are not configured here to model CKC's key-coalescing freshness semantics exactly.

For drop monitoring, `demo.ckc.record.dropped` includes a `reason` tag. In `FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY`, `replaced_by_newer_key_record` is expected during same-key telemetry bursts, while `new_key_queue_full` indicates the active key cardinality exceeded `TELEMETRY_WORK_CHANNEL_CAPACITY` and should normally stay near zero.

Example:

```bash
DEMO_CONSUMER_PROCESSING_ENABLED=false \
./gradlew :ckc-demo:bootRun --args='--spring.profiles.active=ckc --demo.kafka.enabled=true'
```

## Confluent Parallel Consumer Metrics

The `confluent-parallel` profile publishes native Parallel Consumer Micrometer metrics instead of CKC-style record metrics.
Parallel Consumer meters use the `pc.*` prefix and include tags such as `consumer_id`, `spring_profile`, `topic`, and `pcinstance`.
Kafka client metrics are also bound for the underlying Kafka consumers.

## Endpoints

- `GET /actuator/prometheus`
- `GET /api/orders/{orderId}` when the `api` profile is active

## Performance-Test Scope

The consumer profiles do not enable the order query API. This repository keeps
the API as a reference implementation for inspecting demo state locally.

In a production layout, consumers and query APIs would normally be separate
deployments. The API would read from a read-only replica of the persistence
layer, so API traffic and blocking query work would not affect consumer
performance measurements.

## Observability

- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000`
- Dashboard: `CKC Overview` is provisioned automatically
- CKC Micrometer record metrics use a shared tag schema. Custom consumer tags must be declared once in the metrics bean and per-consumer bindings only provide values; omitted values fall back to `NONE`.

## Topics

- `order.events.v1`
- `batch.events.v1`
- `cauldron.events.v1`

## Tests

```bash
./gradlew :ckc-demo:test
```
