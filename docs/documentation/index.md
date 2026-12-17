---
title: Documentation
description: Find CKC examples, delivery guarantees, Spring Boot configuration, traffic warm-up and Micrometer metrics in the project documentation.
---

# Documentation

CKC is a pre-release library. These links open the examples and reference material that ship with the source code on GitHub.

## Consumer setup

Start with the [Kotlin or Java example](../index.md#first-consumer).
The [standard consumer setup](https://github.com/avh-dev/coroutines-kafka-consumer#standard-consumer) shows the Gradle project dependency for a local checkout.

When shutting down, call the suspending `consumer.stop()` in Kotlin or wait for `consumer.stopAsync()` in Java.

## Delivery and ordering

Use the [processing mode comparison](https://github.com/avh-dev/coroutines-kafka-consumer#processing-modes) to choose between tracked delivery and freshness-first processing. The latter can intentionally discard records.

!!! note "Handling replays"

    An offset commit can fail after your handler succeeds. Even ordered consumers can see a record again. Review [replay after failures](https://github.com/avh-dev/coroutines-kafka-consumer#replay-and-ordering-after-failures) before writing to an external system.

## Spring Boot

The [starter example](https://github.com/avh-dev/coroutines-kafka-consumer/tree/master/ckc-spring-boot-starter) connects a consumer to the application lifecycle.
Check the [configuration reference](https://github.com/avh-dev/coroutines-kafka-consumer/tree/master/ckc-spring-boot-starter#configuration-reference) for cluster, dispatcher and retry settings.

## Traffic warm-up

Compare the [Kotlin and Java warm-up examples](https://github.com/avh-dev/coroutines-kafka-consumer#consumer-with-traffic-warm-up) with the [Spring Boot configuration](https://github.com/avh-dev/coroutines-kafka-consumer/tree/master/ckc-spring-boot-starter#traffic-warm-up). Warm-up is opt-in.

## Metrics

[Connect Micrometer](https://github.com/avh-dev/coroutines-kafka-consumer/tree/master/ckc-core#minimal-usage) and inspect the [exported metrics](https://github.com/avh-dev/coroutines-kafka-consumer/tree/master/ckc-core#exported-metrics) to track processing time, queue pressure and offset progress.
