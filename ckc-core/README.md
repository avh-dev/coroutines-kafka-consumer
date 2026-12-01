# Micrometer metrics

The adapter in `avh.ckc.core.metrics.micrometer` exports consumer callbacks as Micrometer meters.
The consumer DSL accepts a [`ConsumerMetrics`](src/main/kotlin/avh/ckc/core/metrics/ConsumerMetrics.kt)
implementation and uses a no-op implementation by default.

Add `io.micrometer:micrometer-core` to your application dependencies to use the adapter.
Core and traffic warm-up can run without Micrometer. The Spring Boot starter brings Micrometer
as a runtime dependency.

## Contents

- [Minimal Usage](#minimal-usage)
- [Tags Customization](#tags-customization)
- [Exported Metrics](#exported-metrics)
- [Public API](#public-api)
- [Filtering](#filtering)
- [Percentiles and Histograms](#percentiles-and-histograms)

## Minimal Usage

Create one `MicrometerConsumerMetricsSchema` instance per metric family configuration, create one
`ConsumerMetrics` instance per CKC consumer, and pass that metrics instance to the consumer DSL:

```kotlin
import avh.ckc.core.coroutinesKafkaConsumer
import avh.ckc.core.metrics.micrometer.MicrometerConsumerMetricsSchema
import avh.ckc.core.metrics.micrometer.micrometerConsumerMetrics
import io.micrometer.core.instrument.simple.SimpleMeterRegistry

val meterRegistry = SimpleMeterRegistry()

val ckcMetricsSchema = MicrometerConsumerMetricsSchema(
    meterRegistry = meterRegistry,
    metricPrefix = "myapp",
    kafkaClientMetricsEnabled = true
)

val orderConsumer = coroutinesKafkaConsumer<String, OrderEvent>(
    consumerProperties = orderConsumerProperties
) {
    topics("order.events")
    metrics = micrometerConsumerMetrics<String, OrderEvent>(ckcMetricsSchema)

    handle { record ->
        orderService.apply(record.value())
    }
}
```

Metric names always include the permanent `ckc` namespace after the user-defined prefix. For example,
`metricPrefix = "myapp"` records processed records with
`myapp.ckc.record.process.duration`.

`kafkaClientMetricsEnabled` additionally binds the native `kafka.consumer.*` meters exposed by
each underlying Kafka client. It is disabled by default because the Kafka client publishes a large
meter set. Native meters carry the logical `consumer_id` and the CKC `poll_loop` tags.

## Tags Customization

The key feature of this implementation is record-driven tag customization. It lets an application
keep a stable Micrometer/Prometheus metric schema while adding dashboard slices from Kafka record
data such as event type, tenant class, operation type, or another bounded domain value.

Suppose one Kafka topic contains all order events, but different records represent different event
types: `ORDER_CREATED`, `ORDER_UPDATED`, `ORDER_CANCELLED`, and so on. These event types may run very
different business logic and have very different processing latency. Without a custom tag, a
dashboard for `ckc.record.process.duration` can only show one aggregated latency distribution for
the whole topic. With an `event_type` tag, the same dashboard can split the latency series by event
type and make slow event classes visible.

<table>
  <tr>
    <td width="50%" valign="top">
      <strong>Without custom tags</strong><br>
      One aggregate processing latency series per topic or consumer.
    </td>
    <td width="50%" valign="top">
      <strong>With <code>event_type</code></strong><br>
      Separate latency series for each event type.
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <img src="../docs/images/ckc-micrometer/custom-tags-aggregated.png" alt="Grafana panel with one aggregate processing latency series" width="100%">
    </td>
    <td width="50%" valign="top">
      <img src="../docs/images/ckc-micrometer/custom-tags-split-by-event-type.png" alt="Grafana panel split into processing latency series by event type" width="100%">
    </td>
  </tr>
</table>

Metric identity and tag schema are configured at the `MicrometerConsumerMetricsSchema` level:

- `metricPrefix` is mandatory and is prepended before the permanent `.ckc` segment.
- `consumerId` sets the value of the `consumer_id` tag. The tag is always present on CKC meters;
  if omitted, it uses `default`.
- `recordDrivenTags` declares custom record tag keys and their default values.
- `micrometerConsumerMetrics(...)` creates one `ConsumerMetrics` instance and may provide
  record-driven extractors for declared custom tags.

Why is `metricPrefix` mandatory?

In most deployments Micrometer meters are exported to Prometheus. Prometheus expects one metric
family to have a consistent set of label names. Reusing the same metric name with different custom
tag schemas across applications or metric schemas makes dashboard aggregation fragile and can produce
invalid or dropped series. Use a unique `metricPrefix` for each application, or for each independent
metrics family when one application deliberately hosts consumers with different record-driven tag schemas.

For example, with `metricPrefix = "myapp"` the full name of `ckc.record.process.duration` becomes:

```text
myapp.ckc.record.process.duration
```

Declare custom record tag keys up front on the schema, then provide record-driven extractors when
creating the consumer metrics instance:

```kotlin
val ckcMetricsSchema = MicrometerConsumerMetricsSchema(
    meterRegistry = meterRegistry,
    metricPrefix = "myapp",
    recordDrivenTags = recordDrivenTags {
        tag("event_type", defaultValue = "UNKNOWN")
    }
)

val orderMetrics = micrometerConsumerMetrics<String, OrderEvent>(ckcMetricsSchema) {
    consumerId = "order_events"
    recordDrivenTagExtractors = recordDrivenTagExtractors {
        tag("event_type") { record ->
            record.value()?.type?.name
        }
    }
}
```

The schema is declared once at schema creation time. Every record-level meter created by that
schema has the same custom tag keys, even when different consumers populate different values. If an
extractor is missing or returns `null`, the tag uses the default value from the schema. If a provider
defines an extractor for a tag key that is not declared in the schema, the schema logs a warning
when the `ConsumerMetrics` instance is created and ignores that extractor.

Custom record tags are attached to metrics that observe processing, failure, end-to-end latency, and retry signals:

```text
ckc.record.process.duration
ckc.record.failed.duration
ckc.record.end.to.end.duration
ckc.record.retry
```

They are not attached to poll, commit, pause/resume, runtime gauge, partition gauge, consumer
failure, or dropped-record metrics.

Reserved tag keys are owned by the schema and cannot be used as custom record tags:

```text
consumer_id
topic
error
attempt
success
reason
```

Keep custom tag cardinality bounded. Good candidates are event type, static tenant class, or another
small domain enum. Avoid raw record keys, IDs, user input, exception messages, or other unbounded
values.

## Exported Metrics

The table below shows the permanent CKC metric path. The full meter name always prepends the
user-defined `metricPrefix`; for example, `ckc.record.process.duration` becomes
`<metricPrefix>.ckc.record.process.duration`.

Meter types:

- `Counter` records a monotonically increasing count.
- `Timer` records operation durations and count.
- `Distribution summary` records distributions of numeric amounts that are not necessarily
  operation durations, such as record counts, partition counts, and offset counts.
- `Gauge` samples a current value from a live object.

Record throughput is available from timer counts. For example, successful processing throughput is
derived from the count of `myapp.ckc.record.process.duration`, and failed processing throughput is
derived from the count of `myapp.ckc.record.failed.duration`.

<table>
  <thead>
    <tr>
      <th>Metric</th>
      <th>Type</th>
      <th>Tags</th>
      <th>Description</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th colspan="4" align="left" bgcolor="#f6f8fa">Record metrics</th>
    </tr>
    <tr>
      <td><code>ckc.record.process.duration</code></td>
      <td>Timer</td>
      <td><code>consumer_id</code>, <code>topic</code>, custom record tags</td>
      <td>User handler processing duration for successfully processed records, including configured retries before success.</td>
    </tr>
    <tr>
      <td><code>ckc.record.failed.duration</code></td>
      <td>Timer</td>
      <td><code>consumer_id</code>, <code>topic</code>, <code>error</code>, custom record tags</td>
      <td>Processing duration until a record was reported as failed.</td>
    </tr>
    <tr>
      <td><code>ckc.record.end.to.end.duration</code></td>
      <td>Timer</td>
      <td><code>consumer_id</code>, <code>topic</code>, custom record tags</td>
      <td>Successful record end-to-end latency from the Kafka record timestamp through terminal processing.</td>
    </tr>
    <tr>
      <td><code>ckc.record.dropped</code></td>
      <td>Counter</td>
      <td><code>consumer_id</code>, <code>topic</code>, <code>reason</code></td>
      <td>Count of records intentionally discarded by the selected processing mode.</td>
    </tr>
    <tr>
      <td><code>ckc.record.retry</code></td>
      <td>Counter</td>
      <td><code>consumer_id</code>, <code>topic</code>, <code>attempt</code>, <code>error</code>, custom record tags</td>
      <td>Count of user handler retry attempts. <code>attempt</code> is one-based.</td>
    </tr>
    <tr>
      <th colspan="4" align="left" bgcolor="#f6f8fa">Poll metrics</th>
    </tr>
    <tr>
      <td><code>ckc.poll.duration</code></td>
      <td>Timer</td>
      <td><code>consumer_id</code></td>
      <td>Kafka <code>poll</code> call duration.</td>
    </tr>
    <tr>
      <td><code>ckc.poll.records</code></td>
      <td>Distribution summary</td>
      <td><code>consumer_id</code></td>
      <td>Number of records returned by each Kafka <code>poll</code>.</td>
    </tr>
    <tr>
      <th colspan="4" align="left" bgcolor="#f6f8fa">Commit metrics</th>
    </tr>
    <tr>
      <td><code>ckc.commit.duration</code></td>
      <td>Timer</td>
      <td><code>consumer_id</code>, <code>success</code></td>
      <td>Manual commit attempt duration. The timer count is the commit attempt count.</td>
    </tr>
    <tr>
      <td><code>ckc.commit.partitions</code></td>
      <td>Distribution summary</td>
      <td><code>consumer_id</code>, <code>success</code></td>
      <td>Number of partitions included in each commit attempt.</td>
    </tr>
    <tr>
      <td><code>ckc.commit.offsets</code></td>
      <td>Distribution summary</td>
      <td><code>consumer_id</code>, <code>success</code></td>
      <td>Number of offset positions advanced by each commit attempt.</td>
    </tr>
    <tr>
      <td><code>ckc.commit.metadata.size</code></td>
      <td>Distribution summary</td>
      <td><code>consumer_id</code>, <code>topic</code>, <code>compression</code>, <code>included</code></td>
      <td>Complete encoded offset metadata candidate size in bytes, including its CKC envelope and Base64 expansion.</td>
    </tr>
    <tr>
      <td><code>ckc.commit.metadata.limit.utilization</code></td>
      <td>Distribution summary</td>
      <td><code>consumer_id</code>, <code>topic</code>, <code>compression</code>, <code>included</code></td>
      <td>Encoded candidate size divided by CKC's local metadata size limit of 4096 bytes. Values above <code>1</code> are excluded from the commit.</td>
    </tr>
    <tr>
      <td><code>ckc.commit.metadata.payload.compression.ratio</code></td>
      <td>Distribution summary</td>
      <td><code>consumer_id</code>, <code>topic</code>, <code>compression</code>, <code>included</code></td>
      <td>Encoded bitset body size divided by its raw size. Raw payloads report <code>1</code>; lower zstd values mean better compression.</td>
    </tr>
    <tr>
      <td><code>ckc.commit.metadata.payload.raw.size</code></td>
      <td>Distribution summary</td>
      <td><code>consumer_id</code>, <code>topic</code>, <code>compression</code>, <code>included</code></td>
      <td>Raw offset-tracker bitset payload size in bytes before optional compression.</td>
    </tr>
    <tr>
      <td><code>ckc.commit.metadata.payload.encoded.size</code></td>
      <td>Distribution summary</td>
      <td><code>consumer_id</code>, <code>topic</code>, <code>compression</code>, <code>included</code></td>
      <td>Offset-tracker bitset payload size in bytes after optional compression.</td>
    </tr>
    <tr>
      <th colspan="4" align="left" bgcolor="#f6f8fa">Backpressure and failure metrics</th>
    </tr>
    <tr>
      <td><code>ckc.pause.resume</code></td>
      <td>Counter</td>
      <td><code>consumer_id</code>, <code>action</code></td>
      <td>Count of Kafka consumer pause or resume events caused by downstream backpressure.</td>
    </tr>
    <tr>
      <td><code>ckc.pause.resume.partitions</code></td>
      <td>Distribution summary</td>
      <td><code>consumer_id</code>, <code>action</code></td>
      <td>Number of assigned partitions passed to each pause or resume call.</td>
    </tr>
    <tr>
      <td><code>ckc.failure</code></td>
      <td>Counter</td>
      <td><code>consumer_id</code>, <code>error</code></td>
      <td>Count of unrecoverable consumer-level failures.</td>
    </tr>
    <tr>
      <th colspan="4" align="left" bgcolor="#f6f8fa">Runtime gauges</th>
    </tr>
    <tr>
      <td><code>ckc.workers</code></td>
      <td>Gauge</td>
      <td><code>consumer_id</code></td>
      <td>Configured worker count for the bound consumer runtime.</td>
    </tr>
    <tr>
      <td><code>ckc.workers.active</code></td>
      <td>Gauge</td>
      <td><code>consumer_id</code></td>
      <td>Current number of active workers.</td>
    </tr>
    <tr>
      <td><code>ckc.work.queue.size</code></td>
      <td>Gauge</td>
      <td><code>consumer_id</code></td>
      <td>Current shared work queue size.</td>
    </tr>
    <tr>
      <td><code>ckc.work.queue.capacity</code></td>
      <td>Gauge</td>
      <td><code>consumer_id</code></td>
      <td>Configured shared work queue capacity.</td>
    </tr>
    <tr>
      <td><code>ckc.work.queue.max</code></td>
      <td>Gauge</td>
      <td><code>consumer_id</code></td>
      <td>Maximum observed shared work queue size.</td>
    </tr>
    <tr>
      <td><code>ckc.ordering.queue.size</code></td>
      <td>Gauge</td>
      <td><code>consumer_id</code></td>
      <td>Current ordering queue size for ordered processing modes.</td>
    </tr>
    <tr>
      <td><code>ckc.ordering.queue.max</code></td>
      <td>Gauge</td>
      <td><code>consumer_id</code></td>
      <td>Maximum observed ordering queue size for ordered processing modes.</td>
    </tr>
    <tr>
      <td><code>ckc.offsettracker.capacity</code></td>
      <td>Gauge</td>
      <td><code>consumer_id</code>, <code>topic</code>, <code>partition</code></td>
      <td>Current bit capacity used by the assigned partition offset tracker.</td>
    </tr>
    <tr>
      <td><code>ckc.offsettracker.completed.ahead</code></td>
      <td>Gauge</td>
      <td><code>consumer_id</code>, <code>topic</code>, <code>partition</code></td>
      <td>Marked offset positions ahead of the processed frontier, including Kafka offset gaps the tracker has closed.</td>
    </tr>
    <tr>
      <td><code>ckc.offsettracker.hole.offsets</code></td>
      <td>Gauge</td>
      <td><code>consumer_id</code>, <code>topic</code>, <code>partition</code></td>
      <td>Individual unmarked offsets from the processed frontier plus one through the highest marked offset, inclusive.</td>
    </tr>
  </tbody>
</table>

`consumer_id` is always present. If `micrometerConsumerMetrics(...)` is called without an explicit
value, the schema uses `consumer_id=default`.

The `offsettracker.completed.ahead` and `offsettracker.hole.offsets` gauges are available in
`AT_LEAST_ONCE_*` modes. Both read zero when the window contains no marked offsets.

CKC records one commit metadata observation per encoded partition snapshot. Resending a prepared request
emits no additional encoding event.
`included=true` means the candidate fits CKC's local 4096-byte limit and can be attached to a commit request.
The commit metric reports Kafka acceptance. CKC does not read the broker's metadata limit.
`included=false` means the candidate exceeds the local limit. CKC submits the safe offset without metadata
only when the broker has no saved position or its saved offset is behind the candidate. At the same
offset, CKC omits the partition from the request and preserves its saved metadata for recovery.
`compression=none|zstd` describes only the bitset payload, before the envelope and Base64 encoding.

The `commit.metadata.payload.compression.ratio` summary describes individual encoding events. Its mean
weights each event equally. For a byte-weighted compression ratio across events, divide the sum of
`commit.metadata.payload.encoded.size` by the sum of `commit.metadata.payload.raw.size` over the same
interval and with matching tag filters. A zero raw-byte total has no defined ratio.

## Public API

`MicrometerConsumerMetricsSchema` holds the meter registry, metric name prefix, static tags, and
record-driven tag definitions for a metric family:

```kotlin
MicrometerConsumerMetricsSchema(
    meterRegistry = meterRegistry,
    metricPrefix = "myapp",
    staticTags = listOf(Tag.of("service", "orders")),
    recordDrivenTags = recordDrivenTags("event_type"),
    kafkaClientMetricsEnabled = true
)
```

- `meterRegistry`: Micrometer registry that receives CKC meters.
- `metricPrefix`: required user-defined prefix before the permanent `.ckc` segment.
- `staticTags`: optional tags attached to every meter created by the schema.
- `recordDrivenTags`: optional definitions for record-driven custom tags.
- `kafkaClientMetricsEnabled`: optionally binds native `kafka.consumer.*` meters; defaults to
  `false`.

`micrometerConsumerMetrics(schema) { ... }` creates the `ConsumerMetrics<K, V>` instance passed to a
CKC consumer:

```kotlin
val metrics = micrometerConsumerMetrics<String, OrderEvent>(ckcMetricsSchema) {
    consumerId = "order_events"
    recordDrivenTagExtractors = recordDrivenTagExtractors {
        tag("event_type") { record -> record.value()?.type?.name }
    }
}
```

- `consumerId`: logical CKC consumer id. It sets the value of the `consumer_id` tag and defaults to
  `default`.
- `recordDrivenTagExtractors`: optional per-consumer extractors for record-driven custom tags.

When wrapping `ConsumerMetrics` for audit logging, delegate `unwrap(type)` to the wrapped metrics.
Traffic warm-up uses that lookup to register meters with the same registry, prefix, and consumer tags.

`recordDrivenTags(...)` declares allowed custom record tag keys and defaults:

```kotlin
recordDrivenTags {
    tag("event_type", defaultValue = "UNKNOWN")
    tag("tenant_class", defaultValue = "NONE")
}
```

`recordDrivenTagExtractors { ... }` declares extractor functions by tag key. Each extractor
receives the current Kafka `ConsumerRecord<K, V>` and returns a tag value or `null`.

## Filtering

CKC does not provide its own per-meter filtering mechanism. If some CKC meters are not useful for
your application, filter them with Micrometer or with the application framework that configures
Micrometer.

Micrometer [`MeterFilter`](https://docs.micrometer.io/micrometer/reference/concepts/meter-filters.html):

```kotlin
registry.config().meterFilter(
    MeterFilter.denyNameStartsWith("myapp.ckc.record.retry")
)
```

Spring Boot per-meter properties:

```yaml
management:
  metrics:
    enable:
      myapp:
        ckc:
          record:
            retry: false
```

Spring Boot applies these properties to meter IDs by prefix.

See Spring Boot's
[`management.metrics.enable.*`](https://docs.spring.io/spring-boot/appendix/application-properties/index.html)
property documentation for the exact matching rules.

## Percentiles and Histograms

CKC does not provide its own API for percentiles or histogram buckets. CKC registers duration meters
as Micrometer `Timer`s; percentile and histogram behavior is configured through Micrometer or through
the application framework that configures Micrometer.

With plain Micrometer, add a `MeterFilter` to the registry before creating CKC meters:

```kotlin
import io.micrometer.core.instrument.Meter
import io.micrometer.core.instrument.config.MeterFilter
import io.micrometer.core.instrument.distribution.DistributionStatisticConfig

meterRegistry.config().meterFilter(object : MeterFilter {
    override fun configure(
        id: Meter.Id,
        config: DistributionStatisticConfig
    ): DistributionStatisticConfig {
        if (id.type != Meter.Type.TIMER || !id.name.startsWith("myapp.ckc.")) {
            return config
        }

        return DistributionStatisticConfig.builder()
            .percentilesHistogram(true)
            .build()
            .merge(config)
    }
})
```

Client-side percentile gauges can be configured the same way:

```kotlin
meterRegistry.config().meterFilter(object : MeterFilter {
    override fun configure(
        id: Meter.Id,
        config: DistributionStatisticConfig
    ): DistributionStatisticConfig {
        if (id.name != "myapp.ckc.record.process.duration") {
            return config
        }

        return DistributionStatisticConfig.builder()
            .percentiles(0.5, 0.95, 0.99)
            .build()
            .merge(config)
    }
})
```

For Spring Boot and Prometheus, enable percentile histograms for selected CKC timers:

```yaml
management:
  metrics:
    distribution:
      percentiles-histogram:
        myapp.ckc.record.process.duration: true
        myapp.ckc.record.failed.duration: true
        myapp.ckc.poll.duration: true
        myapp.ckc.commit.duration: true
```

You can also publish client-side percentile gauges:

```yaml
management:
  metrics:
    distribution:
      percentiles:
        myapp.ckc.record.process.duration: 0.5,0.95,0.99
```

Prefer percentile histograms for Prometheus when you need aggregable percentile queries across pods
or tag values. See Micrometer's
[`Histograms and Percentiles`](https://docs.micrometer.io/micrometer/reference/concepts/histogram-quantiles.html)
documentation and Spring Boot's
[`management.metrics.distribution.*`](https://docs.spring.io/spring-boot/appendix/application-properties/index.html)
properties.
