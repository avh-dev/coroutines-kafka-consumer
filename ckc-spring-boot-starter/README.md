# CKC Spring Boot Starter

Spring Boot starter for wiring CKC consumers from application configuration.

```kotlin
@CkcKafkaConsumer(name = "orders")
class OrdersConsumer(
    private val service: OrderService
) : CkcConsumer<String, OrderEvent> {
    override suspend fun process(record: ConsumerRecord<String, OrderEvent>) {
        service.handle(record.value())
    }

    override suspend fun handleFailure(record: ConsumerRecord<String, OrderEvent>, reason: Throwable) {
        // Publish to a DLT, audit, or intentionally skip the record.
    }
}
```

```yaml
ckc:
  lifecycle:
    phase: 0
    shutdown-timeout: 30s
  health:
    enabled: true
  observability:
    mdc:
      enabled: true
      include-key: false
      max-key-length: 128
  metrics:
    implementation: MICROMETER
    micrometer:
      kafka-client-metrics-enabled: false
      schemas:
        default:
          metric-prefix: myapp
          static-tags:
            - name: app_name
              value: orders-service
          record-driven-tags:
            - name: event_type
              default: UNKNOWN
  default-cluster: main
  default-retry-schema: transient-errors
  default-processing-dispatcher: shared-workers
  dispatchers:
    shared-workers:
      type: FIXED_THREAD_POOL
      threads: 16
      thread-name-prefix: orders-worker-
  retry-schemas:
    transient-errors:
      rules:
        - exceptions:
            - java.io.IOException
            - java.net.SocketTimeoutException
          max-retries: 3
          delay: 100ms
  clusters:
    main:
      kafka-properties:
        bootstrap.servers: localhost:9092
        auto.offset.reset: earliest
  consumers:
    orders:
      auto-startup: false
      cluster: main
      topics:
        - orders.v1
      group-id: orders-service
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: com.example.OrderEventDeserializer
      processing-mode: at-least-once-key-ordering
      worker-concurrency: 64
      processing-dispatcher: shared-workers
      work-channel-capacity: 10000
      kafka-properties:
        enable.auto.commit: false
        max.poll.records: 500
```

Each `@CkcKafkaConsumer` bean is bound to `ckc.consumers.<name>`. The starter keeps runtime
settings in Spring configuration and leaves record handling in a dedicated consumer class instead
of using method-level listener annotations.

For a full runnable configuration, see the demo application's
[`application-ckc-spring-boot.yml`](../demo/ckc-demo/src/main/resources/application-ckc-spring-boot.yml).

Startup validation is strict: every annotated consumer must have matching configuration, every
configured consumer must have a matching annotated bean, consumer names must be unique, and merged
Kafka properties must include `bootstrap.servers`, `group.id`, `key.deserializer`, and
`value.deserializer`.

Kafka client properties are shared through `ckc.clusters.<name>.kafka-properties`. A consumer selects
its cluster with `cluster`. If `cluster` is omitted, the starter uses `ckc.default-cluster`; if that is
also omitted and exactly one cluster is configured, that single cluster is used as the default.

Per-consumer `kafka-properties` override cluster properties. Convenience fields such as `group-id`,
`client-id`, `key-deserializer`, and `value-deserializer` are applied last and therefore override both
cluster and per-consumer raw Kafka properties.

Consumers with `auto-startup: false` can be started explicitly through `CkcConsumerRegistry`:

```kotlin
class OrdersWarmup(
    private val ckcConsumers: CkcConsumerRegistry
) {
    fun startAfterWarmup() {
        ckcConsumers.start("orders")
    }
}
```

Retry schemas are ordered lists of core retry rules. Each rule lists fully qualified exception class
names, `max-retries`, and `delay`; the first matching rule is used. Consumers use
`ckc.default-retry-schema` unless they override it with `ckc.consumers.<name>.retry-schema`.

Processing dispatchers are named definitions under `ckc.dispatchers`. Consumers use
`ckc.default-processing-dispatcher` unless they override it with
`ckc.consumers.<name>.processing-dispatcher`. The reserved names `dispatchers-default` and
`dispatchers-io` always map to Kotlin `Dispatchers.Default` and `Dispatchers.IO`.
Starter-created fixed-thread and virtual-thread dispatchers are closed with the Spring context.

The starter is managed by Spring `SmartLifecycle`. `ckc.lifecycle.phase` controls start/stop order
relative to other lifecycle beans, and `ckc.lifecycle.shutdown-timeout` bounds how long the starter
waits for all CKC consumers to stop gracefully under one shared deadline. Consumer stops are initiated
independently so one failed or slow consumer does not prevent the others from stopping. Completed failures
and consumers still stopping at the deadline are reported together through `CkcConsumersShutdownException`;
unfinished consumers remain visible as running in lifecycle and registry state. If core shutdown finishes
after the Spring deadline, lifecycle and registry state are updated automatically at actual completion.

If Spring Boot Actuator is on the classpath, the starter contributes a `ckcHealthIndicator` bean.
It reports starter lifecycle state and per-consumer configuration/state details: registered
consumers, running consumers, auto-startup flags, subscription, cluster, group, processing mode,
dispatcher, retry schema, metrics mode, core lifecycle flags, processing worker/queue counters,
poll-loop state, assigned partitions, and last local poll/commit observations. Kafka lag and
downstream dependency health require separate probes and are not inferred by this indicator.

Starter-managed consumers add coroutine-safe MDC around `process` and `handleFailure` callbacks by
default. The MDC context includes `ckc.consumer`, `ckc.processing.mode`, `kafka.topic`,
`kafka.partition`, and `kafka.offset`. `kafka.key` is disabled by default to avoid per-record key
string conversion and high-cardinality log context; enable it with `ckc.observability.mdc.include-key`.
Set `ckc.observability.mdc.enabled=false` to keep the record processing path direct.

## Traffic Warm-Up

Enable traffic warm-up with `ckc.warmup.enabled: true`. Each referenced context coordinates a
recipient attempt per main Kafka consumer group. A consumer joins by setting `warmup.context`. Its
`@CkcKafkaConsumer` name is the participant ID. Use explicit `topics` for those consumers.
With warm-up disabled, the starter runs the existing main consumers without creating warm-up contexts.

This example assumes Spring beans implementing `CkcConsumer<String, String>` annotated with
`@CkcKafkaConsumer(name = "orders")` and `@CkcKafkaConsumer(name = "batches")`.
Create the control topic and each warm-up topic with one partition.

```yaml
ckc:
  default-cluster: main
  clusters:
    main:
      kafka-properties:
        bootstrap.servers: localhost:9092
        auto.offset.reset: earliest
    control:
      kafka-properties:
        bootstrap.servers: localhost:9093
    destination:
      kafka-properties:
        bootstrap.servers: localhost:9094
  warmup:
    enabled: true
    contexts:
      ingestion:
        namespace: ingestion-v1
        control-cluster: control
        control-topic: warmup.control
        warmup-duration: 30s
        offer-window: 2s
        participant-start-timeout: 15s
        preparation-timeout: 15s
        completion-timeout: 30s
        delegation-timeout: 10s
        max-donor-sessions: 4
        max-inflight-delegations: 300
  consumers:
    orders:
      topics: [orders]
      group-id: orders-service
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      warmup:
        context: ingestion
        destination-cluster: destination
        key-serializer: org.apache.kafka.common.serialization.StringSerializer
        value-serializer: org.apache.kafka.common.serialization.StringSerializer
        mappings:
          - source-topic: orders
            warmup-topic: warmup.orders
            quota-profile: "100"
            quota-interval: 1s
    batches:
      topics: [batches]
      group-id: batches-service
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      warmup:
        context: ingestion
        destination-cluster: destination
        key-serializer: org.apache.kafka.common.serialization.StringSerializer
        value-serializer: org.apache.kafka.common.serialization.StringSerializer
        mappings:
          - source-topic: batches
            warmup-topic: warmup.batches
            quota-profile: "0 -> (10s, ramp) -> 25"
            quota-interval: 1s
```

Peer replicas use the same namespace, control topic, and mappings. Each context instance gets a
random ID unless you set `instance-id`. Set a distinct ID per live peer if you supply one.
The control connection uses `control-cluster`. Each participant's recipient and forwarding
producer use `destination-cluster` and may set `consumer-properties` or `producer-properties`
for client-specific tuning. The recipient reuses the main deserializers by default. The explicit
forwarding serializers take precedence over producer properties.

Set `broker-lifecycle.topic` in a context to enable the broker supervisor handshake. The journal
uses the control cluster unless `broker-lifecycle.cluster` is set. Set
`broker-lifecycle.operation-timeout` to override the journal I/O timeout.
Omitted tuning parameters, including `donor-liveness-timeout`, `max-aggregate-quota-per-second`,
`service-thread-limit`, and `service-thread-idle-timeout`, inherit the warm-up DSL defaults.

`ckc.warmup.contexts.<name>.overload-startup-grace` defaults to `15s` from the first non-empty
main assignment. A backpressure pause that survives this period, or begins later, activates a
group report. It stays active until every partition resumes and
`ckc.warmup.contexts.<name>.overload-pause-hold` (default `5s`) elapses from the latest
qualifying pause. An active report skips
discovery or starts the normal drain for an existing warm-up. The lifecycle DEBUG log marks
the decision and first main assignment with `OVERLOAD_DECISION` and `OVERLOAD_MAIN_ASSIGNED`.

The starter registers all participants before calling their first `start()`, including consumers
with `auto-startup: false`. Start those consumers through `CkcConsumerRegistry` within the shared
`participant-start-timeout` to join the attempt. If a participant misses the deadline, consumers
that already requested start fall back to their main subscriptions and late starts go directly to
their main subscriptions. Set all participants to manual startup if the application needs to
control when the shared attempt begins.

Spring `@EventListener` methods can receive `CkcWarmupAttemptResultEvent` once per recipient attempt.
It carries the context name, outcome, reason, participant IDs, and any available session ID,
duration, and processed-record count. Keep synchronous listeners thread-safe and non-blocking,
and avoid calling back into lifecycle operations. Consumers use their configured metrics binding,
including `MICROMETER`, `CUSTOM`, and `NONE`.

Set `logging.level.avh.ckc.warmup.lifecycle=DEBUG` to trace transitions. Set
`logging.level.avh.ckc.warmup.forwarding=DEBUG` to trace Kafka coordinates for each confirmed append.

Actuator adds `warmup.context` and `warmup.mainReady` details to each participating consumer.
The main runtime becomes ready after obtaining its Kafka assignment and positions, following either
a successful warm-up or a cold start. Use `mainReady` for startup
readiness and `running` to see whether the starter has requested start. Terminal failures appear
in `failedConsumers` and set health to `DOWN`, including failures before the main runtime starts.
The consumer's `terminalFailure` details contain the exception class and message observed by the starter.

## Configuration Reference

The full starter property structure is:

```yaml
ckc:
  enabled: true

  lifecycle:
    phase: 0
    shutdown-timeout: 30s

  health:
    enabled: true

  observability:
    mdc:
      enabled: true
      include-key: false
      max-key-length: 128

  default-processing-dispatcher: dispatchers-default
  dispatchers:
    shared-workers:
      type: FIXED_THREAD_POOL # DISPATCHERS_DEFAULT | DISPATCHERS_IO | FIXED_THREAD_POOL | VIRTUAL_THREAD_PER_TASK | BEAN
      threads: 16
      thread-name-prefix: ckc-worker-
    loom-workers:
      type: VIRTUAL_THREAD_PER_TASK
      thread-name-prefix: ckc-loom-

  metrics:
    enabled: true
    implementation: MICROMETER # MICROMETER | CUSTOM | NONE
    prefix: app # fallback when no Micrometer schemas are configured
    micrometer:
      default-schema: default
      kafka-client-metrics-enabled: false
      schemas:
        default:
          metric-prefix: app
          static-tags:
            - name: app_name
              value: my-service
          record-driven-tags:
            - name: event_type
              default: NONE

  default-retry-schema: default
  retry-schemas:
    default:
      rules:
        - exceptions:
            - java.io.IOException
          max-retries: 3
          delay: 100ms

  default-cluster: main
  clusters:
    main:
      kafka-properties:
        bootstrap.servers: localhost:9092
        auto.offset.reset: earliest

  consumers:
    orders:
      auto-startup: true
      cluster: main
      topics:
        - orders.v1
      # topic-pattern: orders\..*
      group-id: orders-service
      client-id: orders-service-1
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: com.example.OrderEventDeserializer
      processing-mode: AT_LEAST_ONCE_NO_ORDERING
      worker-concurrency: 1
      consumer-poll-loop-concurrency: 1
      commit-interval: 5s
      commit-records-threshold: 1000
      max-tracked-offsets-per-partition: 1048576
      work-channel-capacity: 1024
      # freshness-max-record-age: 10s
      processing-dispatcher: shared-workers
      metrics:
        schema: default
      retry-schema: default
      kafka-properties:
        max.poll.records: 500
```

Map keys under `clusters`, `dispatchers`, `retry-schemas`, `metrics.micrometer.schemas`, and
`consumers` are application-defined names, except for reserved dispatcher names
`dispatchers-default` and `dispatchers-io`. Per-consumer convenience properties are applied after
raw Kafka properties, so they override values from `kafka-properties`.
`freshness-max-record-age` is supported only for freshness-first processing
modes and causes stale records to be dropped before the user handler runs.
All modes use explicit commits and reject `enable.auto.commit=true`. A commit is attempted when the poll
loop reaches `commit-records-threshold` or `commit-interval` elapses. At-least-once modes count first-time
completions across the poll loop's partitions and can update tracker metadata while the Kafka offset
stays at the safe processed frontier. Freshness-first modes count accepted records and commit the latest
accepted position, including records intentionally dropped by their freshness policy.
At-least-once offset tracking starts with a small ring and grows only as needed, up to
`max-tracked-offsets-per-partition` bits per partition (1,048,576 bits, or 128 KiB, by default).
When a partition reaches that window, CKC pauses only that partition while continuing to poll and
process already accepted work, then resumes it after the safe processed frontier advances.

## Metrics

Set `ckc.metrics.implementation` to `MICROMETER`, `CUSTOM`, or `NONE`. `MICROMETER` uses the
configured `ckc.metrics.micrometer.schemas` entries to create CKC Micrometer metrics. If no schema is
configured, the starter keeps the legacy fallback and creates one schema from `ckc.metrics.prefix`.
Set `ckc.metrics.micrometer.kafka-client-metrics-enabled=true` to also export the native
`kafka.consumer.*` meters for each CKC poll loop. This is disabled by default.

Record-driven Micrometer tag schemas are declared in configuration. The per-record extraction logic
lives in Spring beans annotated with `@CkcMicrometerRecordTags`:

```kotlin
import avh.ckc.core.metrics.micrometer.RecordDrivenTagExtractors
import avh.ckc.core.metrics.micrometer.recordDrivenTagExtractors
import avh.ckc.spring.CkcMicrometerRecordTags

@Bean
@CkcMicrometerRecordTags(consumer = "orders")
fun orderRecordTags(): RecordDrivenTagExtractors<String, OrderEvent> =
    recordDrivenTagExtractors {
        tag("event_type") { record -> record.value()?.type }
    }
```

If an extractor is absent or returns `null`, the tag value falls back to the `default` declared in
the selected schema.

For `CUSTOM`, provide `ConsumerMetrics` beans annotated with `@CkcConsumerMetrics`:

```kotlin
import avh.ckc.core.metrics.ConsumerMetrics
import avh.ckc.spring.CkcConsumerMetrics

@Bean
@CkcConsumerMetrics(consumer = "orders")
fun orderMetrics(): ConsumerMetrics<String, OrderEvent> =
    MyOrderMetrics()
```

Leaving `consumer` blank declares a default bean. For custom metrics, a single unannotated
`ConsumerMetrics` bean is also accepted as the default.

The demo `ckc-spring-boot` profile uses `CUSTOM` metrics to wrap Micrometer metrics with demo audit
side effects while still reading the Micrometer schema section from application configuration.
