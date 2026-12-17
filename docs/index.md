---
description: Process Kafka records concurrently with Kotlin coroutines. Choose ordering by key or partition, track offsets and manage backpressure with CKC.
hide: [navigation, toc]
---

<div class="ckc-home" markdown="1">
<section class="ckc-hero" markdown="1">
<div markdown="1">

<span class="ckc-badge" data-tone="accent">Pre-release</span>

# <span>Coroutines</span> Kafka Consumer

Process Kafka records in parallel with Kotlin coroutines. Choose ordering by key or partition and let CKC track offsets across concurrent workers.

<div class="ckc-row" markdown="1">

[Get started](#first-consumer){ .md-button .md-button--primary }
[:fontawesome-brands-github: View on GitHub](https://github.com/avh-dev/coroutines-kafka-consumer){ .md-button }

</div>
</div>
<img src="assets/images/stream.svg" alt="" width="450" height="246">
</section>

<div class="ckc-capabilities" markdown="1">
<div markdown="1">

:lucide-git-fork:

## Flexible ordering

Use the customer ID as the key to process orders from different customers in parallel and keep each customer’s updates in sequence.

</div>
<div markdown="1">

:lucide-shield-check:

## Safe offset commits

In at-least-once modes, finishing offset 12 while offset 8 is still pending in the same partition won’t advance the commit past 8.

</div>
<div markdown="1">

:lucide-sliders-horizontal:

## Backpressure

Slow down intake when the queue fills, or choose freshness-first processing for live telemetry.

</div>
</div>

<section class="ckc-example" markdown="1">
<div markdown="1">

## Your first consumer { #first-consumer }

Use the Kotlin DSL or the Java builder from `ckc-core`. This example runs four workers and keeps orders with the same key in sequence.

Supply the broker addresses, group ID and string deserializers in `kafkaProperties`. Replace `processOrder` with your handler.

[Read the setup notes](documentation/index.md#consumer-setup)

</div>
<div markdown="1">

=== "Kotlin"

    ```kotlin
    import avh.ckc.core.ProcessingMode
    import avh.ckc.core.coroutinesKafkaConsumer

    val consumer = coroutinesKafkaConsumer<String, String>(kafkaProperties) {
        topics("orders")
        workerConcurrency = 4
        processingMode = ProcessingMode.AT_LEAST_ONCE_KEY_ORDERING
        handle { record -> processOrder(record.value()) }
    }
    consumer.start()
    ```

=== "Java"

    ```java
    import avh.ckc.core.CoroutinesKafkaConsumerBuilder;
    import avh.ckc.core.ProcessingMode;

    var builder = new CoroutinesKafkaConsumerBuilder<String, String>();
    builder.topics("orders");
    builder.setWorkerConcurrency(4);
    builder.setProcessingMode(ProcessingMode.AT_LEAST_ONCE_KEY_ORDERING);
    builder.handleSync(record -> processOrder(record.value()));
    var consumer = builder.build(kafkaProperties);
    consumer.start();
    ```

</div>
</section>

## Library modules

<div class="ckc-cards" markdown="1">
<div class="ckc-card" markdown="1">

:lucide-box:{ .ckc-icon }

**ckc-core**

Build standalone consumers, choose a processing mode and monitor throughput and latency with Micrometer.

[Core and metrics](documentation/index.md#metrics)

</div>
<div class="ckc-card" markdown="1">

:lucide-activity:{ .ckc-icon }

**ckc-warmup**

Warm up a new instance with delegated traffic before it joins the main consumer group.

[Traffic warm-up](documentation/index.md#traffic-warm-up)

</div>
<div class="ckc-card" markdown="1">

:lucide-layers:{ .ckc-icon }

**ckc-spring-boot-starter**

Configure consumers in application properties and connect their lifecycle to Spring Boot.

[Spring Boot integration](documentation/index.md#spring-boot)

</div>
</div>

<section class="ckc-research" markdown="1">
<div markdown="1">

## Experiments

How does JVM warm-up affect autoscaling? What happens when a worker falls behind? Explore the workloads and benchmarks behind CKC.

</div>

[Explore experiments](experiments/index.md){ .md-button }

</section>
</div>
