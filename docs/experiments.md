---
title: Experiments
description: Explore CKC workload definitions and benchmarks for Kubernetes autoscaling, queue capacity, recovery and offset tracking.
---

# Experiments

Explore the test definitions and benchmark code in the CKC repository. The links below open the source for each experiment on GitHub.

## Autoscaling

How much of a new replica's CPU usage comes from JIT compilation? The [Thread Stats experiment](https://github.com/avh-dev/coroutines-kafka-consumer/blob/master/demo/infra/experiments/ckc-thread-stats-autoscaling-8k-keda-rate-60s-linear-local.yaml) compares three scaling signals as traffic rises to 8,000 messages per second.

## Backpressure and recovery

- [Queue capacity](https://github.com/avh-dev/coroutines-kafka-consumer/blob/master/demo/infra/experiments/ckc-queue-capacity-comparison.yaml) compares queue and dispatcher sizes under load.
- [Donor loss during warm-up](https://github.com/avh-dev/coroutines-kafka-consumer/blob/master/demo/infra/experiments/ckc-warmup-chaos-donor-loss-20k-local.yaml) stops the oldest pod while a second instance warms up.

## Offset tracking

The [JMH benchmarks](https://github.com/avh-dev/coroutines-kafka-consumer/tree/master/experiments/ckc-experiments) compare offset tracker implementations.
The [metadata compression benchmark](https://github.com/avh-dev/coroutines-kafka-consumer/tree/master/experiments/ckc-experiments#offset-metadata-compression) measures how quickly different codecs encode and decode a snapshot of processed offsets.
