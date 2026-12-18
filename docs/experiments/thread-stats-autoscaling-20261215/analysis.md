## Problem

When horizontally scaling Java applications in Kubernetes, you may encounter an overscaling effect: shortly after a new pod is launched, another one is launched, followed by yet another. As a result, the number of replicas becomes significantly higher than necessary for a period of time.

Once CPU usage has stabilized, the number of replicas may decrease; however, as the load continues to increase, the situation repeats itself, sometimes to the point where the cluster's resources are exhausted.

This issue can be reliably reproduced in the CKC lab when using relatively small pods (CPU request 400m, HPA target 75%).

<figure class="analysis-figure">
  <a href="assets/hpa-throughput.png"><img src="assets/hpa-throughput.png" alt="Total message throughput and replica count with HPA"></a>
  <figcaption>Message throughput with the standard HPA.</figcaption>
</figure>

## Why does this happen?

When traffic begins flowing to a new replica, there is a significant, short-term spike in CPU usage due to the JVM warm-up.

<figure class="analysis-figure">
  <a href="assets/hpa-application-cpu.png"><img src="assets/hpa-application-cpu.png" alt="Application CPU spikes after new replicas start"></a>
  <figcaption>Application CPU during scale-up with HPA.</figcaption>
</figure>

You can understand the nature of these spikes using the metrics provided by the Thread Stats library.

<figure class="analysis-figure">
  <a href="assets/hpa-thread-categories.png"><img src="assets/hpa-thread-categories.png" alt="Thread Stats CPU breakdown during HPA scale-up"></a>
  <figcaption>Thread Stats breaks down CPU usage by category, including JIT compilation.</figcaption>
</figure>

As can be seen in the graph, JIT compilation is the main contributor to these spikes.

A positive feedback loop occurs: launching new replicas leads to increased CPU usage, which, in turn, drives the launch of additional replicas.

## What can be done?

The problem is fairly well known, and there are several approaches to solving it.

For example, increasing the CPU request per pod reduces the relative contribution of JIT compilation to the autoscaling signal. This can increase the amount of CPU reserved for the application.

Another option is to limit the scaling rate by allowing no more than one replica to be launched within one or two minutes. However, this will limit the application's ability to respond to a sudden increase in load.

## How can Thread Stats help?

An analysis of the Thread Stats metrics led to the following hypothesis: if we exclude the CPU consumed by JIT compilation from the scaling signal, the effect of overscaling should disappear or be significantly reduced.

To test this hypothesis, three configurations were tested:

- Standard HPA.
- KEDA using Container CPU.
- KEDA using the CPU metric provided by Thread Stats, excluding JIT compilation.

Both KEDA configurations used the same scaling parameters and differed only in the source of the CPU metric.

In all three cases, the same load profile was used: a linear increase from 0 to 8,000 messages per second over 25 minutes, followed by a 10-minute plateau.

## Results

As expected, excluding JIT compilation from the scaling signal resulted in an increase in the number of replicas that was nearly proportional to the load.

<figure class="analysis-figure">
  <a href="assets/no-jit-throughput.png"><img src="assets/no-jit-throughput.png" alt="Total message throughput and replica count with KEDA.no-jit"></a>
  <figcaption>Message throughput when KEDA excludes JIT compilation from the scaling signal.</figcaption>
</figure>

Peak replica count fell from 12 with either standard HPA or `KEDA.full-cpu` to 8 with `KEDA.no-jit`. Total reserved application CPU fell to 1.2333 vCPU·h with `KEDA.no-jit`, a reduction of 27% compared with standard HPA (1.6883 vCPU·h) and 38.2% compared with `KEDA.full-cpu` (1.9950 vCPU·h).

Overscaling can also affect service quality when compute capacity is limited. In this experiment, all application replicas ran on a single dedicated Kubernetes worker node. With standard HPA, several JVMs warmed up at once and nearly saturated the worker node’s CPU cores.

By using Thread Stats, we were able to avoid this.

<div class="analysis-figures">
<figure class="analysis-figure">
  <a href="assets/hpa-worker-cores.png"><img src="assets/hpa-worker-cores.png" alt="Worker-node CPU utilization by core with HPA"></a>
  <figcaption>Worker-node CPU utilization with standard HPA.</figcaption>
</figure>
<figure class="analysis-figure">
  <a href="assets/no-jit-worker-cores.png"><img src="assets/no-jit-worker-cores.png" alt="Worker-node CPU utilization by core with KEDA.no-jit"></a>
  <figcaption>Worker-node CPU utilization when KEDA excludes JIT compilation.</figcaption>
</figure>
</div>

This has fundamentally changed the quality of service, as can be seen in the table below.

| Target | Messages above the 1 s E2E target, count (% of processed messages) | Maximum end-to-end delay, ms |
| --- | ---: | ---: |
| `HPA` | 111 131 (1.031%) | 47 644 |
| `KEDA.full-cpu` | 102 261 (0.948%) | 38 534 |
| `KEDA.no-jit` | 13 421 (0.124%) | 4 813 |
