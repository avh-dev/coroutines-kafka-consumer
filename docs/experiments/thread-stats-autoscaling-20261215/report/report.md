<style>table.comparison{border-collapse:collapse;width:100%}table.comparison th,table.comparison td{border:1px solid #d0d7de;padding:5px 8px;text-align:right}table.comparison th:first-child{text-align:left}table.comparison tbody th[scope=row]{font-weight:400}table.comparison .topic-breakdown{padding-left:1.25em}table.comparison tbody tr.configuration-difference>td{font-weight:700}table.comparison thead{background:#24292f;color:#fff}table.comparison tr.section th{background:#dbeafe;color:#172554;text-align:left;font-size:1.05em;padding:9px 8px}table.comparison tr.subsection th{background:#eaeef2;color:#24292f;text-align:left;padding:7px 8px;font-weight:650}table.comparison tr.nested-subsection th{background:#f6f8fa;color:#424a53;text-align:left;padding:6px 8px 6px 18px;font-weight:600;font-size:.94em}table.comparison .delta,table.comparison .delay-beyond-target{font-size:.82em;color:#57606a;font-weight:400}table.comparison .no-issues,table.comparison .champion{color:#15803d;font-weight:600}table.comparison .champion .delta{color:#3f6212}table.comparison .freshness-zero-tail{color:#15803d;font-weight:600}table.comparison .audit-anomaly{color:#b42318;font-weight:700}table.comparison .topic-name{font-weight:600}table.comparison .topic-requirements{font-size:.88em;color:#57606a}.report-header .report-label{margin:0;color:#57606a;font-size:1.34em}.report-header h1{margin:.65em 0 .85em;padding:0 0 .85em;border-bottom:1px solid #d0d7de;font-size:clamp(2.04em,4vw,2.52em);line-height:1.25;overflow-wrap:anywhere}.report-header .report-badges{display:flex;flex-wrap:wrap;gap:.65em;margin:0 0 1em}.report-header .report-badge{border:0;padding:.28em .55em}.report-header .report-metadata{margin:0}.report-metadata div{display:grid;grid-template-columns:minmax(8em,25%) minmax(0,1fr);gap:.5em;padding:.65em 0;border-bottom:1px solid #eaeef2}.report-metadata div:last-child{border-bottom:0}.report-metadata dt,.report-metadata dd,.report-header .report-badge{font:inherit}.report-metadata dt{color:#57606a}.report-metadata dd{margin:0;overflow-wrap:anywhere}@media(max-width:480px){.report-metadata div{grid-template-columns:1fr;gap:.15em}}.report-badge{display:inline-block;padding:.12em .65em;border:1px solid #d0d7de;border-radius:1em;background:#f6f8fa;color:#424a53}.report-badge.env-local{background:#e8f2f8;border-color:#c5dce9;color:#244b63}.report-badge.env-aws{background:#f0ecf7;border-color:#dbd1e9;color:#503b6d}.report-badge.execution-complete{background:#e9f4ed;border-color:#c6e1cf;color:#275c3c}.report-badge.execution-problem{background:#faecec;border-color:#edcccc;color:#8b3434}.stub-cards{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px}.stub-card{border:1px solid var(--topic-border);border-radius:8px;padding:12px 14px;background:#f8fafc}.stub-card h4{margin:0 0 4px}.stub-card .downstream-context{margin:0 0 10px;color:#57606a;font-size:.85em}.stub-card .topic-badge{display:inline-block;padding:1px 5px;border:1px solid var(--topic-border);border-radius:4px;background:var(--topic-fill);color:var(--topic-text)}.stub-card dl{margin:0}.stub-card dl div{display:flex;justify-content:space-between;gap:12px;padding:3px 0;border-top:1px solid #e5e7eb}.stub-card dt{font-weight:600}.stub-card dd{margin:0;font-variant-numeric:tabular-nums}.stub-card .stub-errors{margin-top:3px;color:#57606a}.stub-percentile-help{margin:.75em 0 0;color:#57606a;font-size:.9em}@media(max-width:760px){.stub-cards{grid-template-columns:1fr}}.metric-source{display:inline-block;box-sizing:border-box;width:1.45em;height:1.45em;margin-left:.35em;border:1px solid;border-radius:50%;font-size:.68em;font-weight:700;line-height:1.3em;text-align:center;vertical-align:.12em}.source-a{color:#1d4ed8;background:#eff6ff;border-color:#93c5fd}.source-p{color:#c2410c;background:#fff7ed;border-color:#fdba74}.source-c{color:#6d28d9;background:#f5f3ff;border-color:#c4b5fd}.metric-source-legend{margin:.45em 0;color:#57606a}.metric-source-legend div{margin:.18em 0}.metric-source-legend .metric-source{margin-left:0;margin-right:.45em}</style>

<header class="report-header">
<p class="report-label">CKC Lab · Experiment Report</p>
<h1>Improving Java Application Autoscaling with Thread Stats</h1>
<p class="report-badges">
<span class="report-badge env-local">BARE METAL</span>
<span class="report-badge execution-complete">COMPLETED</span>
</p>
<dl class="report-metadata">
<div><dt>Experiment ID</dt><dd>ckc-thread-stats-autoscaling-8k-keda-rate-60s-linear-local</dd></div>
<div><dt>Run ID</dt><dd>20261215T2103Z</dd></div>
<div><dt>Environment</dt><dd>internal-lab</dd></div>
<div><dt>Execution</dt><dd>2026-12-15 21:03–22:58 UTC</dd></div>
<div><dt>Duration</dt><dd>1h 55m 35s</dd></div>
<div><dt>Generated</dt><dd>2026-12-15 23:04:38 UTC</dd></div>
<div><dt>Report generator</dt><dd>v5</dd></div>
</dl>
</header>

## Experiment goal

Compare three Kubernetes HPA configurations using different CPU signals: native Kubernetes container CPU metrics, KEDA-provided container CPU metrics, and KEDA-provided Thread Stats CPU metrics excluding native JIT compilation.
All three configurations use the same replica limits, target CPU utilization, standard Kubernetes scaling rate policies and a 120-second scale-down stabilization window. Both KEDA configurations use a 60-second CPU rate window and a one-minute averaging window.
Ramp linearly from zero to 8,000 TPS over 25 minutes and end the load after the ten-minute peak plateau. Measure the final five minutes of the plateau.

## Experiment conditions

### Run provenance

Experiment commit `17325dfa9bed` (master)

| Lab image | Build commit | Published digest | Kubernetes image ID |
| --- | --- | --- | --- |
| demo | `8d05d30828bb` | `sha256:88019ca532ec` | `sha256:88019ca532ec` |
| demo-stubs | `8d05d30828bb` | `sha256:58dcd0562227` | `sha256:355b15047cd8` |
| kafka-network-exporter | `8d05d30828bb` | `sha256:0733138be016` | `sha256:0733138be016` |
| load-test | `8d05d30828bb` | `sha256:af41744d233a` | `sha256:af41744d233a` |

### Environment

![Resolved environment topology](assets/environment-topology.svg)
Hardware snapshot from `2026-12-02T15:53:59.113639Z`.
Pod placement for this run · Application on optilab2 · stubs on optilab · load generator on optilab
The two nodes are connected by a direct 1 Gbit/s full-duplex Ethernet link.


### Application target configurations

<table class="comparison">
<thead><tr><th></th><th>Baseline<br><span class="target-name">HPA</span></th><th><span class="target-name">KEDA.full-cpu</span></th><th><span class="target-name">KEDA.no-jit</span></th></tr></thead>
<tbody>
<tr class="section"><th colspan="4">Target configuration</th></tr>
<tr><th scope="row">Application</th><td colspan="3">ckc</td></tr>
<tr><th scope="row">Requested application placement</th><td colspan="3">worker</td></tr>
<tr><th scope="row">Consumer execution model</th><td colspan="3">Coroutine dispatcher — 1 fixed platform thread</td></tr>
<tr><th scope="row">Autoscaler</th><td colspan="3">Kubernetes HPA</td></tr>
<tr class="configuration-difference"><th scope="row">HPA configuration</th><td>Direct</td><td>KEDA ScaledObject</td><td>KEDA ScaledObject</td></tr>
<tr><th scope="row">Pods</th><td colspan="3">1–12</td></tr>
<tr><th scope="row">Target CPU</th><td colspan="3">75% of request</td></tr>
<tr class="configuration-difference"><th scope="row">CPU signal</th><td>Kubernetes container CPU</td><td>Container CPU</td><td>Thread Stats CPU, excluding JIT</td></tr>
<tr><th scope="row">Scale-up policy</th><td colspan="3">Kubernetes default</td></tr>
<tr><th scope="row">Scale-down policy</th><td colspan="3">Kubernetes default</td></tr>
<tr><th scope="row">Scale-down stabilization</th><td colspan="3">120s</td></tr>
<tr><th scope="row">CPU request</th><td colspan="3">400m</td></tr>
<tr><th scope="row">Memory request</th><td colspan="3">512Mi</td></tr>
<tr><th scope="row">Memory limit</th><td colspan="3">1280Mi</td></tr>
<tr><th scope="row">Business logic</th><td colspan="3">Non-blocking</td></tr>
<tr><th scope="row">HTTP client</th><td colspan="3">ARMERIA</td></tr>
<tr><th scope="row">Telemetry source</th><td colspan="3">FLEET</td></tr>
<tr><th scope="row">Per-key telemetry interval</th><td colspan="3">1 s</td></tr>
<tr><th scope="row">Peak telemetry fleet</th><td colspan="3">1,600</td></tr>
<tr><th scope="row">Warm-up</th><td colspan="3">Disabled</td></tr>
<tr class="section"><th colspan="4">Topics configuration</th></tr>
<tr class="subsection"><th colspan="4">Shared topic settings</th></tr>
<tr><th scope="row">Consumer fetch.max.wait.ms</th><td colspan="3">170 ms</td></tr>
<tr><th scope="row">Consumer max.poll.records</th><td colspan="3">2,000</td></tr>
<tr><th scope="row">Load producer linger.ms</th><td colspan="3">150 ms</td></tr>
<tr><th scope="row">Load producer batch.size</th><td colspan="3">32 KiB</td></tr>
<tr><th scope="row">Load producer compression.type</th><td colspan="3">lz4</td></tr>
<tr><th scope="row">Load producer buffer.memory</th><td colspan="3">64 MiB</td></tr>
<tr><th scope="row">Warm-up load profile</th><td colspan="3">—</td></tr>
<tr class="subsection"><th colspan="4"><span class="topic-name">order.events.v1</span></th></tr>
<tr><th scope="row">Processing mode</th><td colspan="3">At least once</td></tr>
<tr><th scope="row">Ordering</th><td colspan="3">By key</td></tr>
<tr><th scope="row">Partitions</th><td colspan="3">12</td></tr>
<tr><th scope="row">Poll/listener concurrency</th><td colspan="3">1</td></tr>
<tr><th scope="row">Dedicated processing workers</th><td colspan="3">500</td></tr>
<tr><th scope="row">Processing queue capacity</th><td colspan="3">4,096</td></tr>
<tr><th scope="row">Planned average handling time</th><td colspan="3">8 ms</td></tr>
<tr><th scope="row">Consumer fetch.min.bytes</th><td colspan="3">64 KiB</td></tr>
<tr class="subsection"><th colspan="4"><span class="topic-name">batch.events.v1</span></th></tr>
<tr><th scope="row">Processing mode</th><td colspan="3">At least once</td></tr>
<tr><th scope="row">Ordering</th><td colspan="3">By key</td></tr>
<tr><th scope="row">Partitions</th><td colspan="3">12</td></tr>
<tr><th scope="row">Poll/listener concurrency</th><td colspan="3">1</td></tr>
<tr><th scope="row">Dedicated processing workers</th><td colspan="3">500</td></tr>
<tr><th scope="row">Processing queue capacity</th><td colspan="3">4,096</td></tr>
<tr><th scope="row">Planned average handling time</th><td colspan="3">7 ms</td></tr>
<tr><th scope="row">Consumer fetch.min.bytes</th><td colspan="3">64 KiB</td></tr>
<tr class="subsection"><th colspan="4"><span class="topic-name">cauldron.events.v1</span></th></tr>
<tr><th scope="row">Processing mode</th><td colspan="3">Freshness first · replace pending records by key</td></tr>
<tr><th scope="row">Partitions</th><td colspan="3">12</td></tr>
<tr><th scope="row">Poll/listener concurrency</th><td colspan="3">1</td></tr>
<tr><th scope="row">Dedicated processing workers</th><td colspan="3">500</td></tr>
<tr><th scope="row">Processing queue capacity</th><td colspan="3">4,096</td></tr>
<tr><th scope="row">Planned average handling time</th><td colspan="3">21 ms</td></tr>
<tr><th scope="row">Consumer fetch.min.bytes</th><td colspan="3">16 KiB</td></tr>
</tbody></table>

<details>
<summary>Autoscaling details</summary>
<p><strong>HPA</strong></p>
<p>Autoscaler: Kubernetes HPA<br>HPA configuration: Direct<br>Pods: 1–12<br>Target CPU: 75% of request<br>Signal: Kubernetes container CPU<br>Scale-up policy: Kubernetes default<br>Scale-up stabilization: 0s<br>Scale-up tolerance: Kubernetes default<br>Scale-down policy: Kubernetes default<br>Scale-down stabilization: 120s<br>Scale-down tolerance: Kubernetes default</p>
<p>Metric source type: ContainerResource<br>Metrics API: metrics.k8s.io<br>Metric provider: Metrics Server<br>Source: Kubernetes Resource Metrics API<br>Resource: cpu<br>Container: demo<br>Metric target type: Utilization<br>Target utilization: 75% of request</p>
<p><strong>KEDA.full-cpu</strong></p>
<p>Autoscaler: Kubernetes HPA<br>HPA configuration: KEDA ScaledObject<br>Pods: 1–12<br>Target CPU: 75% of request<br>Signal: Container CPU<br>Built-in CPU trigger: Disabled<br>KEDA polling interval: 15s<br>Scale-up policy: Kubernetes default<br>Scale-up stabilization: 0s<br>Scale-up tolerance: Kubernetes default<br>Scale-down policy: Kubernetes default<br>Scale-down stabilization: 120s<br>Scale-down tolerance: Kubernetes default</p>
<p>Metric source type: External<br>Metrics API: external.metrics.k8s.io<br>Metric provider: KEDA<br>Source: Prometheus<br>Trigger name: total-effective-cpu<br>Metric target type: AverageValue<br>Prometheus threshold: 0.3 CPU (300m per pod)<br>Activation threshold: 0<br>Ignore missing metric values: No<br>Prometheus metrics: container_cpu_usage_seconds_total<br>CPU rate window: 60s<br>Observation window: 1m (avg)<br>Prometheus query step: 15s</p>

```promql
avg_over_time((sum(sum by (pod) (rate(container_cpu_usage_seconds_total{namespace="ckc-perf", container="demo", pod=~"ckc-demo-.+"}[60s]))))[1m:15s])
```

<p><strong>KEDA.no-jit</strong></p>
<p>Autoscaler: Kubernetes HPA<br>HPA configuration: KEDA ScaledObject<br>Pods: 1–12<br>Target CPU: 75% of request<br>Signal: Thread Stats CPU, excluding JIT<br>Built-in CPU trigger: Disabled<br>KEDA polling interval: 15s<br>Scale-up policy: Kubernetes default<br>Scale-up stabilization: 0s<br>Scale-up tolerance: Kubernetes default<br>Scale-down policy: Kubernetes default<br>Scale-down stabilization: 120s<br>Scale-down tolerance: Kubernetes default</p>
<p>Metric source type: External<br>Metrics API: external.metrics.k8s.io<br>Metric provider: KEDA<br>Source: Prometheus<br>Trigger name: total-effective-cpu<br>Metric target type: AverageValue<br>Prometheus threshold: 0.3 CPU (300m per pod)<br>Activation threshold: 0<br>Ignore missing metric values: No<br>Prometheus metrics: thread_stats_cpu_seconds_total<br>CPU rate window: 60s<br>Observation window: 1m (avg)<br>Prometheus query step: 15s</p>

```promql
avg_over_time((sum (rate(thread_stats_cpu_seconds_total{namespace="ckc-perf", pod=~"ckc-demo-.+", group!="native-jit"}[60s])))[1m:15s])
```

</details>

Kafka client settings show effective values after shared defaults and per-topic overrides.

### Initial HTTP stub behavior

<div class="stub-cards">
<article class="stub-card" data-topic="cauldron.events.v1" style="--topic-fill:#ccfbf1;--topic-border:#2dd4bf;--topic-text:#134e4a"><h4>Arcane ETA ML</h4><p class="downstream-context"><code class="topic-badge">cauldron.events.v1</code><br>100% of messages</p><dl><div><dt>p90</dt><dd>10 ms</dd></div><div><dt>p95</dt><dd>20 ms</dd></div><div><dt>p99</dt><dd>40 ms</dd></div><div><dt>p100</dt><dd>60 ms</dd></div><div class="stub-errors"><dt>Errors</dt><dd>0%</dd></div></dl></article>
<article class="stub-card" data-topic="order.events.v1" style="--topic-fill:#bfdbfe;--topic-border:#60a5fa;--topic-text:#1e3a8a"><h4>Order flavour ML</h4><p class="downstream-context"><code class="topic-badge">order.events.v1</code><br>25% of messages</p><dl><div><dt>p90</dt><dd>10 ms</dd></div><div><dt>p95</dt><dd>20 ms</dd></div><div><dt>p99</dt><dd>40 ms</dd></div><div><dt>p100</dt><dd>60 ms</dd></div><div class="stub-errors"><dt>Errors</dt><dd>0%</dd></div></dl></article>
<article class="stub-card" data-topic="batch.events.v1" style="--topic-fill:#ddd6fe;--topic-border:#a78bfa;--topic-text:#4c1d95"><h4>Legacy brewing registry</h4><p class="downstream-context"><code class="topic-badge">batch.events.v1</code><br>≈41.6% of messages</p><dl><div><dt>p90</dt><dd>2 ms</dd></div><div><dt>p95</dt><dd>3 ms</dd></div><div><dt>p99</dt><dd>4 ms</dd></div><div><dt>p100</dt><dd>5 ms</dd></div><div class="stub-errors"><dt>Errors</dt><dd>0%</dd></div></dl></article>
</div>

<p class="stub-percentile-help"><code>pN</code> is a cumulative upper boundary: <code>p50</code> means <code>0.50</code>, <code>p999</code> means <code>0.999</code>, and <code>p100</code> is the required <code>1.0</code> endpoint. Each delay applies from the previous boundary up to the current one. For example, <code>p999 = 80 ms</code> followed by <code>p100 = 60 s</code> gives the final 0.1% of calls a 60-second delay.</p>

Configured demo-stub response delays and error rates; separate from application message-handling time below.
### Planned load and experiment stages

![Load profile](assets/load-profile.svg)

### End-to-end latency targets

<div class="stub-cards">
<article class="stub-card" style="--topic-fill:#bfdbfe;--topic-border:#60a5fa;--topic-text:#1e3a8a"><h4><code class="topic-badge">order.events.v1</code></h4><dl><div><dt>Target</dt><dd>≤ 1,000 ms</dd></div></dl></article>
<article class="stub-card" style="--topic-fill:#ddd6fe;--topic-border:#a78bfa;--topic-text:#4c1d95"><h4><code class="topic-badge">batch.events.v1</code></h4><dl><div><dt>Target</dt><dd>≤ 1,000 ms</dd></div></dl></article>
<article class="stub-card" style="--topic-fill:#ccfbf1;--topic-border:#2dd4bf;--topic-text:#134e4a"><h4><code class="topic-badge">cauldron.events.v1</code></h4><dl><div><dt>Target</dt><dd>≤ 1,000 ms</dd></div></dl></article>
</div>

## Results

<div class="metric-source-legend"><strong>Metric sources</strong><div><span class="metric-source source-a">A</span>Audit records</div><div><span class="metric-source source-p">P</span>Prometheus time series</div></div>

### Highlights

<table class="comparison">
<thead><tr><th></th><th>Baseline<br><span class="target-name">HPA</span></th><th><span class="target-name">KEDA.full-cpu</span></th><th><span class="target-name">KEDA.no-jit</span></th></tr></thead>
<tbody>
<tr class="section"><th colspan="4">Outcome</th></tr>
<tr><th scope="row">Execution status</th><td>COMPLETED</td><td>COMPLETED</td><td>COMPLETED</td></tr>
<tr class="section"><th colspan="4">Delivery</th></tr>
<tr><th scope="row">Published messages<span class="metric-source source-a" title="Audit records">A</span></th><td>10,797,982</td><td>10,798,077</td><td>10,798,039</td></tr>
<tr><th scope="row">Successfully processed<span class="metric-source source-a" title="Audit records">A</span></th><td>10,783,594</td><td>10,786,527</td><td>10,797,712</td></tr>
<tr><th scope="row">Lost messages<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td></tr>
<tr><th scope="row">Duplicate successful processing<span class="metric-source source-a" title="Audit records">A</span></th><td>0</td><td>0</td><td>0</td></tr>
<tr><th scope="row">Processing failures<span class="metric-source source-a" title="Audit records">A</span></th><td>0</td><td>0</td><td>0</td></tr>
<tr><th scope="row"><strong>order.events.v1</strong> · per-key ordering violations<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td></tr>
<tr><th scope="row"><strong>batch.events.v1</strong> · per-key ordering violations<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td></tr>
<tr><th scope="row"><strong>cauldron.events.v1</strong> · freshness-first drops · % of all published<span class="metric-source source-a" title="Audit records">A</span></th><td>14,388 · 0.133%<br><span class="delta">baseline</span></td><td>11,550 · 0.107%<br><span class="delta">1.25× lower</span></td><td><span class="champion">327 · 0.003%<br><span class="delta">44.00× lower</span></span></td></tr>
<tr class="section"><th colspan="4">End-to-end latency</th></tr>
<tr><th scope="row">Messages above E2E target<span class="metric-source source-a" title="Audit records">A</span></th><td>111,131 / 10,783,594 · 1.031%<br><span class="delta">baseline</span></td><td>102,261 / 10,786,527 · 0.948%<br><span class="delta">1.09× lower</span></td><td><span class="champion">13,421 / 10,797,712 · 0.124%<br><span class="delta">8.29× lower</span></span></td></tr>
<tr><th scope="row"><span class="topic-breakdown">order.events.v1</span><span class="metric-source source-a" title="Audit records">A</span></th><td>44,228 / 4,467,022 · 0.990%<br><span class="delta">baseline</span></td><td>39,185 / 4,467,608 · 0.877%<br><span class="delta">1.13× lower</span></td><td><span class="champion">4,337 / 4,466,388 · 0.097%<br><span class="delta">10.20× lower</span></span></td></tr>
<tr><th scope="row"><span class="topic-breakdown">batch.events.v1</span><span class="metric-source source-a" title="Audit records">A</span></th><td>56,066 / 4,170,960 · 1.344%<br><span class="delta">baseline</span></td><td>51,902 / 4,170,469 · 1.245%<br><span class="delta">1.08× lower</span></td><td><span class="champion">6,908 / 4,171,651 · 0.166%<br><span class="delta">8.12× lower</span></span></td></tr>
<tr><th scope="row"><span class="topic-breakdown">cauldron.events.v1</span><span class="metric-source source-a" title="Audit records">A</span></th><td>10,837 / 2,145,612 · 0.505%<br><span class="delta">baseline</span></td><td>11,174 / 2,148,450 · 0.520%<br><span class="delta">1.03× higher</span></td><td><span class="champion">2,176 / 2,159,673 · 0.101%<br><span class="delta">5.01× lower</span></span></td></tr>
<tr class="section"><th colspan="4">Application CPU budget</th></tr>
<tr><th scope="row">Reserved CPU requests · full target including preparation<span class="metric-source source-p" title="Prometheus time series">P</span></th><td>1.6883 vCPU·h<br><span class="delta">baseline</span></td><td>1.9950 vCPU·h<br><span class="delta">1.18× higher</span></td><td><span class="champion">1.2333 vCPU·h<br><span class="delta">1.37× lower</span></span></td></tr>
<tr class="section"><th colspan="4">Broker CPU pressure</th></tr>
<tr><th scope="row">Main Kafka fleet</th><td>3 brokers · 3 cores available</td><td>3 brokers · 3 cores available</td><td>3 brokers · 3 cores available</td></tr>
<tr><th scope="row">Average broker CPU<span class="metric-source source-p" title="Prometheus time series">P</span></th><td>0.330 cores</td><td>0.336 cores</td><td>0.316 cores</td></tr>
<tr><th scope="row">Average broker CPU · % of capacity<span class="metric-source source-p" title="Prometheus time series">P</span></th><td>11.0%</td><td>11.2%</td><td>10.5%</td></tr>
<tr><th scope="row">Peak broker CPU<span class="metric-source source-p" title="Prometheus time series">P</span></th><td>0.428 cores</td><td>0.430 cores</td><td>0.418 cores</td></tr>
<tr><th scope="row">Peak broker CPU · % of capacity<span class="metric-source source-p" title="Prometheus time series">P</span></th><td>14.3%</td><td>14.3%</td><td>13.9%</td></tr>
<tr class="section"><th colspan="4">Kafka network traffic</th></tr>
<tr class="subsection"><th colspan="4">Total traffic</th></tr>
<tr><th scope="row">Producer<span class="metric-source source-p" title="Prometheus counters (nftables via Prometheus)">P</span></th><td><span class="champion">1.03 GiB<br><span class="delta">baseline</span></span></td><td><span class="champion">1.03 GiB<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">1.03 GiB<br><span class="delta">≈ baseline</span></span></td></tr>
<tr><th scope="row">Consumer<span class="metric-source source-p" title="Prometheus counters (nftables via Prometheus)">P</span></th><td>1.16 GiB<br><span class="delta">baseline</span></td><td>1.16 GiB<br><span class="delta">≈ baseline</span></td><td><span class="champion">1.13 GiB<br><span class="delta">1.02× lower</span></span></td></tr>
<tr><th scope="row">Total<span class="metric-source source-p" title="Prometheus counters (nftables via Prometheus)">P</span></th><td>2.19 GiB<br><span class="delta">baseline</span></td><td>2.19 GiB<br><span class="delta">≈ baseline</span></td><td><span class="champion">2.16 GiB<br><span class="delta">1.01× lower</span></span></td></tr>
<tr class="subsection"><th colspan="4">Bytes per message</th></tr>
<tr><th scope="row">Producer<span class="metric-source source-p" title="Prometheus counters (nftables via Prometheus)">P</span></th><td><span class="champion">103 B<br><span class="delta">baseline</span></span></td><td><span class="champion">102 B<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">102 B<br><span class="delta">≈ baseline</span></span></td></tr>
<tr><th scope="row">Consumer<span class="metric-source source-p" title="Prometheus counters (nftables via Prometheus)">P</span></th><td>115 B<br><span class="delta">baseline</span></td><td>116 B<br><span class="delta">≈ baseline</span></td><td><span class="champion">113 B<br><span class="delta">1.02× lower</span></span></td></tr>
<tr><th scope="row">Total<span class="metric-source source-p" title="Prometheus counters (nftables via Prometheus)">P</span></th><td>218 B<br><span class="delta">baseline</span></td><td>218 B<br><span class="delta">≈ baseline</span></td><td><span class="champion">215 B<br><span class="delta">1.01× lower</span></span></td></tr>
</tbody></table>

## Results timeline

### HPA

![Results timeline for HPA](assets/results-timeline-1.svg)

Successful processing continued for about 1 s after the last publication.

### KEDA.full-cpu

![Results timeline for KEDA.full-cpu](assets/results-timeline-2.svg)

Successful processing continued for about 1 s after the last publication.

### KEDA.no-jit

![Results timeline for KEDA.no-jit](assets/results-timeline-3.svg)

Successful processing continued for about 1 s after the last publication.

## Measurement windows

Throughput shows the range and average of observed one-second audit rates. Full-run throughput includes the drain after load. E2E latency follows publications in each window.

### peak-plateau-final-5m window · 1800–2100 s

Final five minutes of the peak load plateau. Replica counts may still change.

<table class="comparison">
<thead><tr><th>Measurement</th><th scope="col">HPA</th><th scope="col">KEDA.full-cpu</th><th scope="col">KEDA.no-jit</th></tr></thead>
<tbody>
<tr><th scope="row">Published throughput<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">7,767–8,878 msg/s<br>avg 7,999 msg/s<br><span class="delta">baseline</span></span></td><td><span class="champion">7,691–9,026 msg/s<br>avg 7,999 msg/s<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">7,708–9,019 msg/s<br>avg 7,999 msg/s<br><span class="delta">≈ baseline</span></span></td></tr>
<tr><th scope="row">Successfully processed throughput<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">7,088–8,832 msg/s<br>avg 8,001 msg/s<br><span class="delta">baseline</span></span></td><td><span class="champion">7,008–9,143 msg/s<br>avg 8,001 msg/s<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">7,274–8,734 msg/s<br>avg 8,000 msg/s<br><span class="delta">≈ baseline</span></span></td></tr>
<tr class="subsection"><th colspan="4">Resource usage</th></tr>
<tr><th scope="row">Application pods · min / avg / max<span class="metric-source source-p" title="Prometheus time series">P</span></th><td>10 / 10.00 / 10</td><td>9 / 9.03 / 10</td><td>8 / 8.00 / 8</td></tr>
<tr><th scope="row">Application CPU average (all pods)<span class="metric-source source-p" title="Prometheus time series">P</span></th><td>2.704 cores<br><span class="delta">baseline</span></td><td>2.578 cores<br><span class="delta">1.05× lower</span></td><td><span class="champion">2.555 cores<br><span class="delta">1.06× lower</span></span></td></tr>
<tr><th scope="row">Application memory average<span class="metric-source source-p" title="Prometheus time series">P</span></th><td>5,176 MiB<br><span class="delta">baseline</span></td><td>4,816 MiB<br><span class="delta">1.07× lower</span></td><td><span class="champion">3,709 MiB<br><span class="delta">1.40× lower</span></span></td></tr>
<tr class="subsection"><th colspan="4"><span class="topic-name">order.events.v1</span></th></tr>
<tr><th scope="row">Published messages<span class="metric-source source-a" title="Audit records">A</span></th><td>992,682</td><td>993,104</td><td>993,408</td></tr>
<tr><th scope="row">Successfully processed<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">992,682 · 100.000% of published<br><span class="delta">baseline</span></span></td><td><span class="champion">993,104 · 100.000% of published<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">993,408 · 100.000% of published<br><span class="delta">≈ baseline</span></span></td></tr>
<tr><th scope="row">Lost messages<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td></tr>
<tr><th scope="row">Duplicate successful processing<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">0</span></td><td><span class="champion">0</span></td><td><span class="champion">0</span></td></tr>
<tr><th scope="row">Processing failures<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">0</span></td><td><span class="champion">0</span></td><td><span class="champion">0</span></td></tr>
<tr><th scope="row">Per-key ordering violations<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td></tr>
<tr><th scope="row">E2E latency p50<span class="metric-source source-a" title="Audit records">A</span></th><td>193 ms<br><span class="delta">baseline</span></td><td>193 ms<br><span class="delta">≈ baseline</span></td><td><span class="champion">192 ms<br><span class="delta">1.01× lower</span></span></td></tr>
<tr><th scope="row">E2E latency p95<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">321 ms<br><span class="delta">baseline</span></span></td><td><span class="champion">321 ms<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">320 ms<br><span class="delta">≈ baseline</span></span></td></tr>
<tr><th scope="row">E2E latency p99<span class="metric-source source-a" title="Audit records">A</span></th><td>341 ms<br><span class="delta">baseline</span></td><td><span class="champion">340 ms<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">339 ms<br><span class="delta">1.01× lower</span></span></td></tr>
<tr><th scope="row">E2E latency p99.9<span class="metric-source source-a" title="Audit records">A</span></th><td>372 ms<br><span class="delta">baseline</span></td><td>372 ms<br><span class="delta">≈ baseline</span></td><td><span class="champion">370 ms<br><span class="delta">1.01× lower</span></span></td></tr>
<tr><th scope="row">E2E latency max<span class="metric-source source-a" title="Audit records">A</span></th><td>449 ms<br><span class="delta">baseline</span></td><td>450 ms<br><span class="delta">≈ baseline</span></td><td><span class="champion">444 ms<br><span class="delta">1.01× lower</span></span></td></tr>
<tr><th scope="row">Messages above E2E target<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion"><span class="no-issues">0</span> / 992,682 · 0%</span></td><td><span class="champion"><span class="no-issues">0</span> / 993,104 · 0%</span></td><td><span class="champion"><span class="no-issues">0</span> / 993,408 · 0%</span></td></tr>
<tr class="subsection"><th colspan="4"><span class="topic-name">batch.events.v1</span></th></tr>
<tr><th scope="row">Published messages<span class="metric-source source-a" title="Audit records">A</span></th><td>926,966</td><td>927,292</td><td>926,573</td></tr>
<tr><th scope="row">Successfully processed<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">926,966 · 100.000% of published<br><span class="delta">baseline</span></span></td><td><span class="champion">927,292 · 100.000% of published<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">926,573 · 100.000% of published<br><span class="delta">≈ baseline</span></span></td></tr>
<tr><th scope="row">Lost messages<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td></tr>
<tr><th scope="row">Duplicate successful processing<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">0</span></td><td><span class="champion">0</span></td><td><span class="champion">0</span></td></tr>
<tr><th scope="row">Processing failures<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">0</span></td><td><span class="champion">0</span></td><td><span class="champion">0</span></td></tr>
<tr><th scope="row">Per-key ordering violations<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td></tr>
<tr><th scope="row">E2E latency p50<span class="metric-source source-a" title="Audit records">A</span></th><td>201 ms<br><span class="delta">baseline</span></td><td><span class="champion">199 ms<br><span class="delta">1.01× lower</span></span></td><td><span class="champion">199 ms<br><span class="delta">1.01× lower</span></span></td></tr>
<tr><th scope="row">E2E latency p95<span class="metric-source source-a" title="Audit records">A</span></th><td>323 ms<br><span class="delta">baseline</span></td><td><span class="champion">321 ms<br><span class="delta">1.01× lower</span></span></td><td><span class="champion">320 ms<br><span class="delta">1.01× lower</span></span></td></tr>
<tr><th scope="row">E2E latency p99<span class="metric-source source-a" title="Audit records">A</span></th><td>357 ms<br><span class="delta">baseline</span></td><td><span class="champion">356 ms<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">355 ms<br><span class="delta">1.01× lower</span></span></td></tr>
<tr><th scope="row">E2E latency p99.9<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">390 ms<br><span class="delta">baseline</span></span></td><td><span class="champion">389 ms<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">389 ms<br><span class="delta">≈ baseline</span></span></td></tr>
<tr><th scope="row">E2E latency max<span class="metric-source source-a" title="Audit records">A</span></th><td>459 ms<br><span class="delta">baseline</span></td><td>507 ms<br><span class="delta">1.10× higher</span></td><td><span class="champion">455 ms<br><span class="delta">1.01× lower</span></span></td></tr>
<tr><th scope="row">Messages above E2E target<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion"><span class="no-issues">0</span> / 926,966 · 0%</span></td><td><span class="champion"><span class="no-issues">0</span> / 927,292 · 0%</span></td><td><span class="champion"><span class="no-issues">0</span> / 926,573 · 0%</span></td></tr>
<tr class="subsection"><th colspan="4"><span class="topic-name">cauldron.events.v1</span></th></tr>
<tr><th scope="row">Published messages<span class="metric-source source-a" title="Audit records">A</span></th><td>480,000</td><td>480,000</td><td>480,000</td></tr>
<tr><th scope="row">Successfully processed<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">480,000 · 100.000% of published<br><span class="delta">baseline</span></span></td><td><span class="champion">480,000 · 100.000% of published<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">480,000 · 100.000% of published<br><span class="delta">≈ baseline</span></span></td></tr>
<tr><th scope="row">Lost messages<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td></tr>
<tr><th scope="row">Duplicate successful processing<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">0</span></td><td><span class="champion">0</span></td><td><span class="champion">0</span></td></tr>
<tr><th scope="row">Processing failures<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">0</span></td><td><span class="champion">0</span></td><td><span class="champion">0</span></td></tr>
<tr><th scope="row">Freshness-first drops · % of topic publications<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td></tr>
<tr><th scope="row">E2E latency p50<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">206 ms<br><span class="delta">baseline</span></span></td><td><span class="champion">207 ms<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">206 ms<br><span class="delta">≈ baseline</span></span></td></tr>
<tr><th scope="row">E2E latency p95<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">323 ms<br><span class="delta">baseline</span></span></td><td><span class="champion">324 ms<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">323 ms<br><span class="delta">≈ baseline</span></span></td></tr>
<tr><th scope="row">E2E latency p99<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">345 ms<br><span class="delta">baseline</span></span></td><td>347 ms<br><span class="delta">1.01× higher</span></td><td><span class="champion">345 ms<br><span class="delta">≈ baseline</span></span></td></tr>
<tr><th scope="row">E2E latency p99.9<span class="metric-source source-a" title="Audit records">A</span></th><td>382 ms<br><span class="delta">baseline</span></td><td>384 ms<br><span class="delta">1.01× higher</span></td><td><span class="champion">380 ms<br><span class="delta">1.01× lower</span></span></td></tr>
<tr><th scope="row">E2E latency max<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">481 ms<br><span class="delta">baseline</span></span></td><td>504 ms<br><span class="delta">1.05× higher</span></td><td>492 ms<br><span class="delta">1.02× higher</span></td></tr>
<tr><th scope="row">Messages above E2E target<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion"><span class="no-issues">0</span> / 480,000 · 0%</span></td><td><span class="champion"><span class="no-issues">0</span> / 480,000 · 0%</span></td><td><span class="champion"><span class="no-issues">0</span> / 480,000 · 0%</span></td></tr>
</tbody></table>

### Full run

<table class="comparison">
<thead><tr><th>Measurement</th><th scope="col">HPA</th><th scope="col">KEDA.full-cpu</th><th scope="col">KEDA.no-jit</th></tr></thead>
<tbody>
<tr><th scope="row">Published throughput<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">0–9,001 msg/s<br>avg 5,139 msg/s<br><span class="delta">baseline</span></span></td><td><span class="champion">0–9,061 msg/s<br>avg 5,139 msg/s<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">0–9,045 msg/s<br>avg 5,139 msg/s<br><span class="delta">≈ baseline</span></span></td></tr>
<tr><th scope="row">Successfully processed throughput<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">0–10,722 msg/s<br>avg 5,133 msg/s<br><span class="delta">baseline</span></span></td><td><span class="champion">0–11,385 msg/s<br>avg 5,134 msg/s<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">0–9,116 msg/s<br>avg 5,139 msg/s<br><span class="delta">≈ baseline</span></span></td></tr>
<tr class="subsection"><th colspan="4">Resource usage</th></tr>
<tr><th scope="row">Application pods · min / avg / max<span class="metric-source source-p" title="Prometheus time series">P</span></th><td>0 / 6.82 / 12</td><td>0 / 8.04 / 12</td><td>0 / 4.96 / 8</td></tr>
<tr><th scope="row">Application CPU average (all pods)<span class="metric-source source-p" title="Prometheus time series">P</span></th><td>2.188 cores<br><span class="delta">baseline</span></td><td>2.442 cores<br><span class="delta">1.12× higher</span></td><td><span class="champion">1.875 cores<br><span class="delta">1.17× lower</span></span></td></tr>
<tr><th scope="row">Application memory average<span class="metric-source source-p" title="Prometheus time series">P</span></th><td>3,314 MiB<br><span class="delta">baseline</span></td><td>4,532 MiB<br><span class="delta">1.37× higher</span></td><td><span class="champion">2,543 MiB<br><span class="delta">1.30× lower</span></span></td></tr>
<tr class="subsection"><th colspan="4"><span class="topic-name">order.events.v1</span></th></tr>
<tr><th scope="row">Published messages<span class="metric-source source-a" title="Audit records">A</span></th><td>4,467,022</td><td>4,467,608</td><td>4,466,388</td></tr>
<tr><th scope="row">Successfully processed<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">4,467,022 · 100.000% of published<br><span class="delta">baseline</span></span></td><td><span class="champion">4,467,608 · 100.000% of published<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">4,466,388 · 100.000% of published<br><span class="delta">≈ baseline</span></span></td></tr>
<tr><th scope="row">Lost messages<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td></tr>
<tr><th scope="row">Duplicate successful processing<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">0</span></td><td><span class="champion">0</span></td><td><span class="champion">0</span></td></tr>
<tr><th scope="row">Processing failures<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">0</span></td><td><span class="champion">0</span></td><td><span class="champion">0</span></td></tr>
<tr><th scope="row">Per-key ordering violations<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td></tr>
<tr><th scope="row">E2E latency p50<span class="metric-source source-a" title="Audit records">A</span></th><td>218 ms<br><span class="delta">baseline</span></td><td>217 ms<br><span class="delta">≈ baseline</span></td><td><span class="champion">214 ms<br><span class="delta">1.02× lower</span></span></td></tr>
<tr><th scope="row">E2E latency p95<span class="metric-source source-a" title="Audit records">A</span></th><td>330 ms<br><span class="delta">baseline</span></td><td>330 ms<br><span class="delta">≈ baseline</span></td><td><span class="champion">325 ms<br><span class="delta">1.02× lower</span></span></td></tr>
<tr><th scope="row">E2E latency p99<span class="metric-source source-a" title="Audit records">A</span></th><td>980 ms<br><span class="delta">baseline</span></td><td>694 ms<br><span class="delta">1.41× lower</span></td><td><span class="champion">346 ms<br><span class="delta">2.83× lower</span></span></td></tr>
<tr><th scope="row">E2E latency p99.9<span class="metric-source source-a" title="Audit records">A</span></th><td>13,329 ms<br><span class="delta">baseline</span><br><span class="delay-beyond-target">+12.33 s above target</span></td><td>11,008 ms<br><span class="delta">1.21× lower</span><br><span class="delay-beyond-target">+10.01 s above target</span></td><td><span class="champion">955 ms<br><span class="delta">13.96× lower</span></span></td></tr>
<tr><th scope="row">E2E latency max<span class="metric-source source-a" title="Audit records">A</span></th><td>15,480 ms<br><span class="delta">baseline</span><br><span class="delay-beyond-target">+14.48 s above target</span></td><td>15,904 ms<br><span class="delta">1.03× higher</span><br><span class="delay-beyond-target">+14.9 s above target</span></td><td><span class="champion">2,664 ms<br><span class="delta">5.81× lower</span></span><br><span class="delay-beyond-target">+1.66 s above target</span></td></tr>
<tr><th scope="row">Messages above E2E target<span class="metric-source source-a" title="Audit records">A</span></th><td>44,228 / 4,467,022 · 0.990%<br><span class="delta">baseline</span></td><td>39,185 / 4,467,608 · 0.877%<br><span class="delta">1.13× lower</span></td><td><span class="champion">4,337 / 4,466,388 · 0.097%<br><span class="delta">10.20× lower</span></span></td></tr>
<tr class="subsection"><th colspan="4"><span class="topic-name">batch.events.v1</span></th></tr>
<tr><th scope="row">Published messages<span class="metric-source source-a" title="Audit records">A</span></th><td>4,170,960</td><td>4,170,469</td><td>4,171,651</td></tr>
<tr><th scope="row">Successfully processed<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">4,170,960 · 100.000% of published<br><span class="delta">baseline</span></span></td><td><span class="champion">4,170,469 · 100.000% of published<br><span class="delta">≈ baseline</span></span></td><td><span class="champion">4,171,651 · 100.000% of published<br><span class="delta">≈ baseline</span></span></td></tr>
<tr><th scope="row">Lost messages<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td></tr>
<tr><th scope="row">Duplicate successful processing<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">0</span></td><td><span class="champion">0</span></td><td><span class="champion">0</span></td></tr>
<tr><th scope="row">Processing failures<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">0</span></td><td><span class="champion">0</span></td><td><span class="champion">0</span></td></tr>
<tr><th scope="row">Per-key ordering violations<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td></tr>
<tr><th scope="row">E2E latency p50<span class="metric-source source-a" title="Audit records">A</span></th><td>211 ms<br><span class="delta">baseline</span></td><td>211 ms<br><span class="delta">≈ baseline</span></td><td><span class="champion">208 ms<br><span class="delta">1.01× lower</span></span></td></tr>
<tr><th scope="row">E2E latency p95<span class="metric-source source-a" title="Audit records">A</span></th><td>342 ms<br><span class="delta">baseline</span></td><td>342 ms<br><span class="delta">≈ baseline</span></td><td><span class="champion">330 ms<br><span class="delta">1.04× lower</span></span></td></tr>
<tr><th scope="row">E2E latency p99<span class="metric-source source-a" title="Audit records">A</span></th><td>2,588 ms<br><span class="delta">baseline</span><br><span class="delay-beyond-target">+1.59 s above target</span></td><td>1,895 ms<br><span class="delta">1.37× lower</span><br><span class="delay-beyond-target">+0.895 s above target</span></td><td><span class="champion">370 ms<br><span class="delta">6.99× lower</span></span></td></tr>
<tr><th scope="row">E2E latency p99.9<span class="metric-source source-a" title="Audit records">A</span></th><td>27,471 ms<br><span class="delta">baseline</span><br><span class="delay-beyond-target">+26.47 s above target</span></td><td>18,052 ms<br><span class="delta">1.52× lower</span><br><span class="delay-beyond-target">+17.05 s above target</span></td><td><span class="champion">1,537 ms<br><span class="delta">17.87× lower</span></span><br><span class="delay-beyond-target">+0.537 s above target</span></td></tr>
<tr><th scope="row">E2E latency max<span class="metric-source source-a" title="Audit records">A</span></th><td>47,644 ms<br><span class="delta">baseline</span><br><span class="delay-beyond-target">+46.64 s above target</span></td><td>38,534 ms<br><span class="delta">1.24× lower</span><br><span class="delay-beyond-target">+37.53 s above target</span></td><td><span class="champion">4,813 ms<br><span class="delta">9.90× lower</span></span><br><span class="delay-beyond-target">+3.81 s above target</span></td></tr>
<tr><th scope="row">Messages above E2E target<span class="metric-source source-a" title="Audit records">A</span></th><td>56,066 / 4,170,960 · 1.344%<br><span class="delta">baseline</span></td><td>51,902 / 4,170,469 · 1.245%<br><span class="delta">1.08× lower</span></td><td><span class="champion">6,908 / 4,171,651 · 0.166%<br><span class="delta">8.12× lower</span></span></td></tr>
<tr class="subsection"><th colspan="4"><span class="topic-name">cauldron.events.v1</span></th></tr>
<tr><th scope="row">Published messages<span class="metric-source source-a" title="Audit records">A</span></th><td>2,160,000</td><td>2,160,000</td><td>2,160,000</td></tr>
<tr><th scope="row">Successfully processed<span class="metric-source source-a" title="Audit records">A</span></th><td>2,145,612 · 99.334% of published<br><span class="delta">baseline</span></td><td>2,148,450 · 99.465% of published<br><span class="delta">≈ baseline</span></td><td><span class="champion">2,159,673 · 99.985% of published<br><span class="delta">1.01× higher</span></span></td></tr>
<tr><th scope="row">Lost messages<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td><td><span class="no-issues">0</span></td></tr>
<tr><th scope="row">Duplicate successful processing<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">0</span></td><td><span class="champion">0</span></td><td><span class="champion">0</span></td></tr>
<tr><th scope="row">Processing failures<span class="metric-source source-a" title="Audit records">A</span></th><td><span class="champion">0</span></td><td><span class="champion">0</span></td><td><span class="champion">0</span></td></tr>
<tr><th scope="row">Freshness-first drops · % of topic publications<span class="metric-source source-a" title="Audit records">A</span></th><td>14,388 · 0.666%<br><span class="delta">baseline</span></td><td>11,550 · 0.535%<br><span class="delta">1.25× lower</span></td><td><span class="champion">327 · 0.015%<br><span class="delta">44.00× lower</span></span></td></tr>
<tr><th scope="row">E2E latency p50<span class="metric-source source-a" title="Audit records">A</span></th><td>208 ms<br><span class="delta">baseline</span></td><td>208 ms<br><span class="delta">≈ baseline</span></td><td><span class="champion">206 ms<br><span class="delta">1.01× lower</span></span></td></tr>
<tr><th scope="row">E2E latency p95<span class="metric-source source-a" title="Audit records">A</span></th><td>332 ms<br><span class="delta">baseline</span></td><td>333 ms<br><span class="delta">≈ baseline</span></td><td><span class="champion">328 ms<br><span class="delta">1.01× lower</span></span></td></tr>
<tr><th scope="row">E2E latency p99<span class="metric-source source-a" title="Audit records">A</span></th><td>390 ms<br><span class="delta">baseline</span></td><td>415 ms<br><span class="delta">1.06× higher</span></td><td><span class="champion">349 ms<br><span class="delta">1.12× lower</span></span></td></tr>
<tr><th scope="row">E2E latency p99.9<span class="metric-source source-a" title="Audit records">A</span></th><td>2,931 ms<br><span class="delta">baseline</span><br><span class="delay-beyond-target">+1.93 s above target</span></td><td>2,714 ms<br><span class="delta">1.08× lower</span><br><span class="delay-beyond-target">+1.71 s above target</span></td><td><span class="champion">1,022 ms<br><span class="delta">2.87× lower</span></span><br><span class="delay-beyond-target">+0.022 s above target</span></td></tr>
<tr><th scope="row">E2E latency max<span class="metric-source source-a" title="Audit records">A</span></th><td>13,205 ms<br><span class="delta">baseline</span><br><span class="delay-beyond-target">+12.21 s above target</span></td><td>11,101 ms<br><span class="delta">1.19× lower</span><br><span class="delay-beyond-target">+10.1 s above target</span></td><td><span class="champion">2,646 ms<br><span class="delta">4.99× lower</span></span><br><span class="delay-beyond-target">+1.65 s above target</span></td></tr>
<tr><th scope="row">Messages above E2E target<span class="metric-source source-a" title="Audit records">A</span></th><td>10,837 / 2,145,612 · 0.505%<br><span class="delta">baseline</span></td><td>11,174 / 2,148,450 · 0.520%<br><span class="delta">1.03× higher</span></td><td><span class="champion">2,176 / 2,159,673 · 0.101%<br><span class="delta">5.01× lower</span></span></td></tr>
<tr class="nested-subsection"><th colspan="4">Temporal freshness</th></tr>
<tr><th scope="row">Publication period</th><td>1 s</td><td>1 s</td><td>1 s</td></tr>
<tr><th scope="row">Total keys<span class="metric-source source-a" title="Audit records">A</span></th><td>1,600</td><td>1,600</td><td>1,600</td></tr>
<tr><th scope="row">Keys with completed gaps<span class="metric-source source-a" title="Audit records">A</span></th><td>1,600</td><td>1,600</td><td>1,600</td></tr>
<tr><th scope="row">Maximum completed gap &gt; 7 s<span class="metric-source source-a" title="Audit records">A</span></th><td>571</td><td>760</td><td>0</td></tr>
<tr><th scope="row">Maximum completed gap &gt; 15 s<span class="metric-source source-a" title="Audit records">A</span></th><td>73</td><td>0</td><td>0</td></tr>
</tbody></table>

Window multipliers compare each metric with the first target in the same window.

## Methodology and artifacts

Audit throughput counts unique Kafka publications and first successful completions by event second. Published, Successfully processed, and the red Above E2E target area use the same trailing 20-second moving average of consecutive one-second counts. The Published and Successfully processed curves then use a centered three-point filter with weights 1:2:1. It reduces one-second noise and has no fixed time shift. The curves omit vertices within one pixel. The red area and pod counts retain their original series. Per-topic P99 is calculated from individual E2E latency measurements in the preceding 60 seconds, including the plotted second. Archived charts show their recorded window size.
The throughput and pod axes each use a shared scale across compared targets.

A message is above target when its E2E latency exceeds the target for its topic. The percentage uses successful completions with a measured latency and an applicable target. The timeline sums these messages across topics by completion second. The red area is the part of the processed rate that finished above target.

The Delayed messages distribution pools delays beyond target across topics for each full run. Each successful completion above its topic's E2E target contributes its measured latency minus that threshold. The largest P99.9 delay beyond target across the compared runs guides the shared histogram intervals. For N ≥ 2 delayed messages, the one-based rank is min(N − 1, ceil(0.999 × N)). Runs with at least two delayed messages contribute a percentile. If every run has fewer than two delayed messages, the smallest available delay beyond target guides the intervals.

Compared targets share interval boundaries and a count axis. Each regular interval includes its upper endpoint. The report chooses the smallest interval from 1, 2, 5, 10, 30 and 60 seconds that gives at most ten columns including the final open-ended interval. For longer ranges, the tail follows nine 60-second intervals. The maximum delay beyond target is shown beside each run's last occupied interval. Timeline smoothing affects only the charts. Full-run counts and percentiles use the underlying audit measurements.

Application pod counts use Prometheus Ready samples with a 30 s lookback, or observed application containers with a 60 s lookback when the Ready series is absent. A measurement window includes its start and excludes its end. Full run spans zero through the last observed chart second, including that endpoint. The average is the arithmetic mean of available samples. Zero is a valid observation, and gaps are left unfilled.

Measurement-window E2E latency follows publication cohorts, including valid completions after the window. Cohort membership uses the publication audit timestamp. Prometheus rates and resource samples cover the corresponding time interval. Reserved CPU integrates configured requests for the application and dedicated Warmup Kafka across the full target, including preparation.

In Measurement windows and Full run, the comparison multiplier uses the absolute E2E latency. The separate 'above target' line shows the delay beyond that topic's target. The report compares latency with the topic threshold before rounding. The histogram and tables show delays in seconds with millisecond precision below one second and up to two decimal places from one second onward.

Temporal freshness groups keys by their longest gap between consecutive successful completions in the publication cohort. The thresholds are shared across targets in the same window.

Application CPU requests combine configured pod requests with replica time from Prometheus. Warmup Kafka requests use configured capacity and target duration. Main broker CPU covers the load interval. Self-managed CPU is summed across brokers, and relative usage uses the configured CPU limit. The peak uses one-minute rates sampled every 15 seconds. MSK percentages describe the busiest broker.

Kafka network totals sum sent and received bytes during the load interval, using nftables counters from Prometheus. Producer bytes per message use acknowledged publications. Consumer bytes per record use Kafka poll counts where available, or processed plus dropped records. Total bytes per message sum the two normalized values. Consumer and total bytes per message are compared when the consumer denominators use the same method.
