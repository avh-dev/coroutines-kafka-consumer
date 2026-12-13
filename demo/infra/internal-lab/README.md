# Internal lab

The internal lab is the persistent k3s execution adapter for canonical CKC
experiments. Kafka, Redis, VictoriaMetrics, Loki, Grafana, and the audit receiver
remain installed between runs; experiment-owned application and stubs resources
are generated and replaced for each target.

## Configure and install

On a clean Ubuntu controller, clone the repository and run the setup wizard from
the checkout. Define the `lab` alias from the repository root.

```bash
alias lab="$PWD/demo/infra/internal-lab/scripts/lab.sh"
lab help
lab setup
lab experiment start smoke.yaml
lab experiment status
lab experiment logs -f
```

Choose the controller's IPv4 address that the pods can reach. This setup
prepares a single-node lab. It uses the current Ubuntu user and stores
configuration, Kubernetes credentials, generated files, logs, and results in
`.demo-infra/internal-lab/`. It installs PyYAML before starting the wizard
when necessary. Help is available before setup. Bootstrap installs the JDK,
Docker, and k3s. The user systemd service stays available after logout.
Use `lab experiment stop` to
cancel the current run and the remaining queue.

On the controller, after `lab setup`, a new interactive Bash session can use
`kubectl -n ckc-perf get pods` as the operator. To enable it in the current
session, run `source ~/.config/ckc-lab/kubectl.sh`. The Bash configuration
uses the private lab kubeconfig when there is no `KUBECONFIG` or
`~/.kube/config`. To select the lab explicitly, pass
`--kubeconfig "$PWD/.demo-infra/internal-lab/config/kubeconfig"` from the
repository root. That file grants administrator access to the lab cluster.

The service reads the scripts, manifests, shared modules, and experiment
catalog from the checkout. The next `lab experiment start smoke.yaml` reads
the current YAML. `lab up` is available for rebuilding images or applying
changes to base services. The same managed launch can be submitted from the
repository root:

```bash
demo/infra/run-experiment.sh smoke.yaml --environment internal-lab
```

For unattended single-host configuration, run
`lab init --checkout --non-interactive --lab-address <controller-ipv4>`, then
`lab setup`. The demo application and Kafka agent both resolve Thread Stats
from Maven Central using `threadStatsVersion` in `gradle.properties`.

Use a clean checkout for `lab up` and every experiment launch. A local Git
commit is sufficient. The checkout lab publishes its own workload images to
the registry at the controller's lab address on port `5000`. Use a private lab
address. Docker and k3s use HTTP for this endpoint, and the registry stores its
data under `.demo-infra/internal-lab/registry/`.

`lab up` compares source inputs, packed distributions, resolved base images,
and system package versions for each workload. Kubernetes manifests use the published digest.
Build records, including the full source SHA, tag, and digest, are in
`.demo-infra/internal-lab/state/images/builds.json`. An update activates its
image set after all required images are available. If a push fails, the next
update reuses the images it already published. Use `lab up --force-rebuild`
to rebuild every workload image.

Submitting a checkout experiment records the Git revision, branch when present,
and resolved definitions. Queued experiments fail before starting if the
checkout revision changes. Submit them again from the desired commit.
The installed queue service lives under `state/experiment/` and checks the
accepted revision even if a branch switch replaces the checkout scripts.
When updating an existing checkout lab, use `lab experiment status` and
`lab experiment stop` to manage any active queue before running `lab up` to
install the new service.

The report shows the experiment commit and each workload image's build commit.
Full SHAs, published tags and digests, and Kubernetes container image IDs are
available in the report model and target `run-metadata.json`. The evidence
archive also includes `deployment/accepted-checkout.json` with the definitions
captured at submission.

### Add a worker to a checkout lab

When the lab has published images and the experiment queue is idle, run
`lab setup` again and choose to add a worker. You can also use
`lab setup --add-worker` to go straight to the worker prompts. Use an Ubuntu
host with SSH key access and an account that can run the bootstrap as root.
Enter its SSH host, lab IPv4 address, Kubernetes node name, link type, and
worker CPU policy. The default worker policy is 2 GHz.

The worker must be able to reach the controller's existing lab address for
k3s, the registry, and NTP. For a direct link, both lab addresses should route
over that link. Setup announces any `k3s.service` restart needed to apply the
controller's Flannel interface.

Setup joins the worker, waits for Kubernetes `Ready`, and runs a probe pod
on the worker using a digest that is already in the registry. The agent
uses the controller's exact k3s release. Setup saves the
split topology after the probe succeeds. If setup is interrupted, run
`lab setup` again to resume. If the registry lost the probe image, run `lab up`
to restore the images, then retry `lab setup`. While worker setup is pending,
`lab up` only publishes images and experiments cannot start. The controller's
volumes and earlier results stay in place.

### Refresh the hardware snapshot

`lab setup` records dated hardware, network interfaces and routes, and Ethernet
link speed and duplex. Run `lab hardware refresh` after replacing a cable or
interface or changing a route. In a split lab, the refresh connects to the
worker over SSH. It checks both bounds of each CPU policy when the worker
has a fixed frequency, and checks carrier at both ends of a direct link.
If a check fails, the last valid snapshot stays available.

A checkout experiment uses a copy of `config/hardware-snapshot.json` in its results and
evidence bundle. The report shows its capture date and the Kubernetes pod
placement observed for the run. The evidence bundle includes clock synchronization,
clock offset and per-CPU frequency limits from Prometheus over the target interval.
The experiment continues to collect live network and workload metrics. A checkout
experiment can run with worker SSH unavailable.
For an existing checkout lab without a snapshot, run `lab hardware refresh`
once before the next experiment.

### Existing installed labs

The existing version-1 configuration continues to use its installed root and
runtime user. Installed labs without a hardware snapshot collect hardware and
link evidence during the run, using the existing worker SSH access. The following
commands configure that installation mode:

```bash
demo/infra/internal-lab/scripts/lab.sh init
demo/infra/internal-lab/scripts/lab.sh bootstrap
demo/infra/internal-lab/scripts/lab.sh up
```

`init` creates the local, untracked
`.demo-infra/internal-lab/lab.yaml`. `bootstrap` is the only normally privileged
phase: it installs the required Ubuntu packages and k3s, creates the `ckc-lab`
system user, installs its SSH key, and prepares `/opt/ckc-lab`. Docker and the
controller toolchain are installed only on the controller. `up` builds and
synchronizes the lab through `ckc-lab`; it does not SSH as root or install
packages.

For automation, configuration can be generated without prompts:

```bash
demo/infra/internal-lab/scripts/lab.sh init --non-interactive \
  --host optilab \
  --admin-user alexey \
  --lab-address 192.168.1.20 \
  --public-key ~/.ssh/id_ed25519.pub
```

The wizard supports `single-host` and `split-application`. In the split topology,
provide the worker SSH host, the address by which the controller reaches it, and
its Kubernetes node name. For example:

```yaml
version: 1
topology: split-application
network:
  application_link: direct
operator:
  public_key: /home/alexey/.ssh/id_ed25519.pub
  telegram_env: /home/alexey/.config/ckc-lab/telegram.env
runtime:
  user: ckc-lab
  root: /opt/ckc-lab
  performance_cpu_khz: 2000000
nodes:
  infra:
    host: optilab
    admin_user: root
    lab_address: 10.10.20.2
    roles: [controller, k3s-server, services]
  application:
    host: optilab2
    admin_user: alexey
    lab_address: 10.10.20.3
    k3s_name: optilab2
    roles: [k3s-agent, application]
```

Set `network.application_link` to `direct` for a dedicated cable or `lan` for
an ordinary switched or routed home network. Interface names, negotiated speed,
duplex, and actual routes are discovered at runtime rather than configured.
For a split topology, bootstrap also derives the interface used to reach the
other node from that route and persists it as k3s `flannel-iface`. This keeps
cross-node pod traffic on the configured lab addresses even when a management
or Wi-Fi interface owns the host's default route.

Set `network.redis_address` to a controller IPv4 address reachable from the
application node to route Redis over a separate link. On OptiLab, set it to
`10.77.0.1` to use USB Ethernet. If omitted, Redis uses the controller's
`lab_address`. Run `lab up` to apply a change to the Kubernetes endpoint.

`bootstrap` prepares the controller first, transfers its k3s join token without
printing it, and then joins the worker. The operator key remains usable on both
hosts, while a dedicated runtime key permits controller-to-worker operations as
the unprivileged `ckc-lab` account.

In `split-application`, only `ckc-demo` is scheduled on the application worker.
Kafka, Redis, Grafana, Loki, Prometheus, stubs, test orchestration, and load
generation remain on the controller. Built images are imported into both k3s
containerd stores; no registry is required.

### Reference node CPU equivalence

The reference two-host lab uses an Intel Core i5-8500 controller and an Intel
Core i5-8500T application worker. Although the processors have different model
names and hardware frequency ranges, experiments cap both hosts at 2 GHz.
At that frequency their single-thread integer throughput is effectively equal.

The comparison used sysbench 1.0.20, with the performance policy active on all
CPU frequency domains. Three paired runs were executed concurrently on the two
otherwise idle hosts:

```bash
sysbench cpu --threads=1 --time=30 run
```

| Host | Processor | Run 1 | Run 2 | Run 3 | Mean |
| --- | --- | ---: | ---: | ---: | ---: |
| `optilab` | Intel Core i5-8500 | 685.41 | 685.25 | 685.41 | 685.36 events/s |
| `optilab2` | Intel Core i5-8500T | 685.58 | 685.73 | 685.76 | 685.69 events/s |

The means differ by approximately 0.05%, so experiment interpretation treats
the nodes as computationally equivalent at the configured frequency. Effects
observed when application placement changes are therefore attributed to the
topology—including the real inter-host network and isolation from controller
workloads—rather than to a meaningful single-core performance mismatch. This
assumption is also sufficient for failure and chaos scenarios, where exercising
the distributed boundary is intentional.

```mermaid
flowchart LR
  operator[Repository checkout / operator] -->|SSH as ckc-lab| controller
  subgraph controller[Controller node]
    lifecycle[Experiment lifecycle]
    services[Docker: Kafka, Redis, Grafana, Loki]
    controlplane[k3s server: Prometheus, log collector]
    controllerworkloads[k3s workloads selected by experiment]
  end
  subgraph worker[Application worker]
    workerworkloads[k3s workloads selected by experiment]
  end
  controlplane <-->|configured IP network| workerworkloads
  controllerworkloads -->|Kafka / Redis / audit| services
  workerworkloads -->|Kafka / Redis / audit| services
```

Generated experiment reports use the observed pod-to-node placement. A split
lab is drawn as separate controller and application-worker hosts, including
their k3s server/agent boundaries and the configured IP network between them;
single-host installations retain the compact combined topology.
Each target may assign `application`, `stubs`, and `generator` to the semantic
`controller` or `worker` role. Load generation uses the same indexed Kubernetes
Job and aggregate-TPS sharding model as AWS.

After repository updates, run `lab.sh up` again (or add `--force-rebuild`). The
installed root defaults to `/opt/ckc-lab`. Configuration is under `config`,
service logs under `logs`, and run results under `results`.

`up` compares one aggregate checkout fingerprint with the installed lab before
it mutates the remote host. An unchanged checkout exits without running Gradle
or transferring files; a changed checkout synchronizes only the affected
artifacts. The demo starter and Java agent use the same `threadStatsVersion`
from `gradle.properties`. Gradle resolves both from Maven Central.

### Optional warm-up Kafka transport

An internal-lab experiment can request an experiment-scoped warm-up Kafka independently of the
main Kafka cluster:

```yaml
environments:
  internal-lab:
    lab: {profile: installed}
    warmup_kafka:
      enabled: true
      placement: application
      topics:
        - ckc.traffic-warmup.v6.control
        - ckc.traffic-warmup.v6.order.events
        - ckc.traffic-warmup.v6.batch.events
        - ckc.traffic-warmup.v6.cauldron.events
```

The lab builds `ckc-perf/warmup-kafka:latest` locally and imports it into every k3s image store.
The generated `ckc-warmup-kafka` Deployment contains one broker/bootstrap container and one stable
Service. Its data is intentionally ephemeral. Every container start creates missing topics with one
partition and replication factor one; incompatible existing partition counts keep the pod unready.
Main, control, and destination Kafka settings remain separate, and the main Kafka is not modified.
Deleting a topic from a live broker requires a container restart; continuous repair is intentionally
outside the internal-lab contract.

Preparation waits up to 120 seconds for the optional transport, then deploys applications even if
it is still unavailable so they can cold-start. Application workloads stop before the transport;
cleanup deletes the labeled Deployment, Service, and pods and independently verifies their absence.
Environment evidence records the image, base version, placement, resources, configured topic list,
current topic metadata, and ready/available replicas. Broker and bootstrap diagnostics are
available in the normal pod log evidence.

Before a lab qualification, build the image using the
[warm-up Kafka build instructions](../shared/warmup-kafka/README.md) and validate it locally:

```bash
demo/infra/shared/warmup-kafka/tests/container-lifecycle-test.sh \
  ckc-perf/warmup-kafka:latest
```

Then update the installed lab and start the selected experiment explicitly:

```bash
lab up
lab experiment start \
  demo/infra/experiments/ckc-shared-partition-warmup-transport-qualification.yaml
```

The lifecycle script verifies initial topic preparation without relying on the external Service
address, the external metadata path, restart with retained data, readiness rejection for an
incompatible topic, automatic topic restoration after full data-volume loss, and container
termination when the broker exits after bootstrap. The application-level donor/recipient recovery after full
loss is additionally covered by CORE-83 real-Kafka integration tests; INFRA-324 supplies repeatable
lab experiment scenarios and comparison analysis.

The runtime user belongs to the Docker group and owns the lab files. Its only
passwordless sudo permissions are three exact no-argument helpers: image import,
CPU performance acquisition, and CPU policy restoration. Arbitrary `docker`,
`k3s`, shell, and wildcard sudo rules are deliberately not granted. Bootstrap
does not change the active CPU policy.

## Manage experiments

Pass one or more YAML files from the `demo/infra/experiments` catalog in launch
order. The CLI validates the whole list, updates the lab, and submits one
request to the controller's user service. You can close the terminal once the
command returns. Each experiment saves its own artifacts and report. The
service launches the next file only after the current experiment finishes
cleanup and returns exit code zero.

```bash
lab experiment start smoke.yaml ckc-spring-boot-smoke.yaml
```

To qualify traffic warm-up through the starter with a controlled one-to-two pod scale-up:

```bash
lab experiment start ckc-spring-boot-warmup-scale-up-local.yaml
```

The target uses PLAINTEXT on the main Kafka, a dedicated warm-up Kafka, and a steady workload
with audit enabled. The scale step verifies that the original pod cold-started all three consumers,
then adds one replica. The new pod must finish a warm recipient session and reach `MAIN_READY`
for all three consumers. The audit analyzer reconciles the source and destination offsets for that
session and fails the target if verification or delivery fails. The evidence bundle contains
`warmup-scale-up.json` alongside the lifecycle logs, metrics, and report. The audit archive also
contains the offset mapping and raw audit log.

For a load comparison through the starter, run:

```bash
lab experiment start ckc-spring-boot-sequential-warmup-scale-up-20k-local.yaml
```

This runs a cold and a warm target for 45 minutes each. Both repeat the sequential
1-to-4 pod autoscaling workload and ramp to 20,000 TPS with stubs on the controller.
The warm target uses the existing 150-second two-stage quota and a dedicated warm-up
Kafka. Both targets use PLAINTEXT on main Kafka, preserve key ordering for orders and batches,
and replace queued telemetry records by key without an age cutoff.

Inspect or control it from any later shell in the same checkout:

```bash
lab experiment status
lab experiment status --json
lab experiment logs --follow
lab experiment stop
```

`start` refuses a second concurrent request, and `lab up` refuses to replace
runtime files while the service is active. Add `--no-update` when the installed
runtime matches the checkout. `stop` cancels the entire queue and asks the
current experiment to stop gracefully. The controller serializes cancellation
with each launch. A failed or cancelled queue keeps all previous results and
leaves the remaining files marked `not_started`. The managed service log
marks the start and exit of each experiment.

If the installed lab predates queue support, run `lab up` to update the
experiment service before using the new control commands.

`status` shows the number of successful experiments, the current experiment
and target positions, and the outcome of each position after completion.
`status --json` includes the ordered `queue.experiments` list. Each entry
includes its state, `exit_code`, and `run_id`, which identifies its directory
under `results/experiments`. Both fields are `null` for entries that never
started. The top-level `result` includes service cleanup failures, while each
entry keeps the experiment runner's outcome.

The orchestrator atomically maintains
`/opt/ckc-lab/state/experiment/progress.json`. Human-readable `status` shows the
current lifecycle step, target number and name, workload elapsed time and ETA,
and the latest consumer lag while draining. Preparation, Kafka warm-up, audit
analysis, report generation, evidence collection, bundle creation, application
shutdown, completion, interruption, and failure are explicit states. The same
document is included under `progress` by `status --json` and remains available
after the service exits.

The experiment runner saves the controller's CPU minimum, maximum, and governor
before warm-up. It applies the configured frequency through load and consumer drain,
then restores the original policy before audit analysis. Each experiment in a queue
gets its own cycle. Cancellation and failures also restore the controller policy.
The managed service retries restoration on shutdown if the runner was killed.

On a dedicated worker, the system service `ckc-worker-cpu.service` applies
the configured frequency at bootstrap and at each boot. The k3s agent starts only
after the CPU service succeeds and stops if the CPU service stops. After fixing a
CPU service failure, run `sudo systemctl start k3s-agent.service` on the worker
to retry the CPU policy and rejoin the cluster.
Single-host labs default to the system policy. Split labs default to 2,000,000 kHz.
Set `runtime.performance_cpu_khz: 0` in `lab.yaml` to use the system policy
on all nodes. The CPU helpers leave turbo settings intact.

To upgrade an existing split lab, wait for the queue to finish and run
`lab bootstrap` followed by `lab up` from the checkout. Bootstrap restarts the
worker's k3s agent to apply the service dependency. Verify the worker service
with `systemctl is-active ckc-worker-cpu.service` on the worker. Compare
`scaling_min_freq`, `scaling_max_freq`, and `scaling_governor` under
`/sys/devices/system/cpu/cpufreq/policy*/` on both hosts before and during load.
At the start of audit analysis, the controller should match its pre-run values
and the worker should still show the configured frequency. For the cancellation
check, start a separate run and use `lab experiment stop` during load, then
compare both hosts again. Follow the run with `lab experiment logs -f`.
If controller restoration fails, the runner records the reason in the run
result. For a managed run, `lab experiment status` shows the final restoration
outcome and the errors from both attempts when applicable. A failed retry marks
the queue as failed.

### Clock synchronization and cross-node E2E evidence

K3s does not synchronize host clocks. In a split lab, the load generator and
Kafka run on the controller while the application runs on the worker; E2E audit
latency therefore depends on their clocks being aligned. `lab.sh bootstrap`
installs `chrony` on both hosts and configures the controller as the worker's
sole local NTP source. The controller follows the Ubuntu NTP pool and permits
NTP only from the configured worker address.

Inspect synchronization before an E2E-sensitive experiment:

```bash
chronyc tracking
chronyc sources -v
ssh alexey@optilab2 'chronyc tracking; chronyc sources -v'
```

The worker's selected source must be the controller address, and `Last offset`
must remain well below the shortest latency being evaluated (use 5 ms as the
operational maximum). A report labels timestamp-invalid samples as unmeasured;
they are not SLA misses. A run with such samples is unsuitable for a cross-node
E2E conclusion and should be repeated after synchronization is healthy.

After the final target drains, the runner deletes the application HPA and scales
the target-owned `ckc-demo` workloads to zero. This cleanup also runs after a
failed or explicitly stopped experiment and before its terminal notification.
The lab-scoped `ckc-demo-stubs` deployment remains running across targets and
experiments. Every target reapplies and verifies its complete REST configuration;
each new stub process is prewarmed once before an application target starts.
Kafka, Redis, Prometheus, Loki, and Grafana likewise stay online for result
analysis and the next run.

Stub preparation calls all three business endpoints with bounded concurrency and
an internal prewarm header that bypasses configured artificial delay and failure
injection. `/status` exposes a process UUID, process start time, the effective
settings, and a normalized SHA-256 content version. Target diagnostics preserve
those values together with the container image digest and measured prewarm rate.
The runner reapplies the full settings document even when the content version is
unchanged, and refuses a second concurrent experiment because the stubs are a
shared mutable lab dependency. Shared stub logs are archived from each target's
own time window.

The shared adapter and lifecycle commands read the local lab configuration and
use bounded non-interactive SSH commands to `ckc-lab` on the configured controller. The scripts under
`assets/bin` and `assets/libexec` consume generated target files internally;
they are not additional workload configuration interfaces.

The optional Telegram environment file defaults to
`~/.config/ckc-lab/telegram.env`. `lab.sh up` transfers it without printing its
contents and installs it as `/opt/ckc-lab/config/telegram.env` with mode `0600`.
The managed notification hook sources this file for experiment progress and
completion messages. Missing Telegram configuration simply disables the hook.

An experiment contains:

- workload, stubs, chaos, and diagnostics;
- acceptance criteria and latency rules;
- inline implementation profiles and target overrides;
- the fixed internal-lab environment configuration.

Changing paid or fixed lab capacity between targets is intentionally unsupported.
Use separate experiment files when Kafka, Redis, or node capacity differs.

## Kafka topology and broker failures

The default `single` topology keeps one combined Apache Kafka KRaft
broker/controller for lightweight tests. Select the three-node quorum as fixed
experiment configuration:

```yaml
environments:
  internal-lab:
    lab:
      profile: installed
      kafka:
        implementation: apache-kafka
        topology: cluster
        brokers: 3
        replication_factor: 3
        min_insync_replicas: 2
        resources:
          cpu_per_broker: 1
          memory_per_broker: 2Gi
          heap_per_broker: 1Gi
```

The cluster exposes host bootstrap addresses `9092`, `9093`, and `9094`. Its
three broker/controller containers have one persistent data volume each; user
topics and broker defaults use the configured replication factor and minimum ISR.
Kafka Thread Stats use dedicated host ports `9414`, `9415`, and `9416`; port
`9405` remains reserved for load-test metrics.
Both Apache Kafka topologies pin G1 at broker launch, including with one CPU.
Record this GC setting when comparing results with historical runs that used
the JVM's automatic collector selection. Apply the launcher and agent
configuration to an installed lab with `lab up`.
The installed lab currently accepts exactly one broker for `single` and three
brokers for `cluster`; replication cannot exceed that broker count, and minimum
ISR cannot exceed replication. Memory and heap values use `Mi` or `Gi`.

The runner records the IDs and actual start times of the selected broker
containers. When Apache Kafka is created, replaced, or found to have restarted
since the previous target, it runs one fixed three-minute warm-up at 10,000
records/s before deploying the measured workload. A normal topic reset between
targets does not repeat the warm-up. Telegram receives one warm-up-start event,
and Grafana receives one start annotation; the following target-start annotation
is the end boundary, so no separate warm-up-end annotation is created. Warm-up
traffic remains visible in the live lab dashboard but is outside the exported
measurement window and is not included in the evidence metrics.

The legacy `kafka_topology: single|cluster` field and the one-off
`--kafka-topology` flag remain available, but canonical experiments should own
the complete fixed Kafka setting above. Use separate experiment files when Kafka
resources differ so all targets within a comparison run against the same lab.

Kafka chaos steps accept `params.broker_id` values 1 through 3. A pause models
an unresponsive process, while a crash stops the container and starts the same
container and data volume after the configured duration:

```yaml
workload:
  chaos:
  - at: 5m
    duration: 45s
    type: service_outage
    target: kafka
    params:
      broker_id: 1
  - at: 7m
    duration: 30s
    type: service_crash
    target: kafka
    params:
      broker_id: 2
```

`service_restart` and `network_degradation` also accept `broker_id`. Do not
overlap failure intervals for the same broker; failures of different brokers
may overlap intentionally when testing loss of quorum.

Application replica changes are instant chaos steps. They use the same
deployment as pod deletion and crash scenarios and deliberately leave rollout
and Kafka consumer-group rebalancing inside the measurement window:

```yaml
workload:
  chaos:
  - at: 30m
    type: deployment_scale
    target: ckc-demo
    params:
      replicas: 3
  - at: 60m
    type: deployment_scale
    target: ckc-demo
    params:
      replicas: 2
```

A `sequence` composes ordinary chaos actions and explicit delays into complete
cycles that repeat inside one time window. Nested actions omit `at`; duration
actions still apply and recover normally. The executor measures completed cycle
times and starts another cycle only while the remaining window can fit the
running average. A cycle is never cut short merely because the window expired.
Deployment-scale steps wait for rollout readiness, and the original replica
count is restored after completion, interruption, or failure:

```yaml
workload:
  chaos:
  - at: 10m
    duration: 30m
    type: sequence
    name: replica-churn
    steps:
    - type: deployment_scale
      target: ckc-demo
      params:
        replicas: 3
    - type: delay
      duration: 30s
    - type: deployment_scale
      target: ckc-demo
      params:
        replicas: 2
    - type: delay
      duration: 30s
  - at: 20m
    type: pod_crash
    target: ckc-demo
    params:
      pod_index: 2
```

The sequence runs independently of the absolute-time scheduler, so the pod
crash above is applied while replica churn continues. Detailed cycle and step
events remain in experiment evidence, while the planned workload diagram shows
the sequence as one interval rather than expanding every repetition.

For `pod_crash` and `pod_delete`, `params.pod_index` selects a pod from the
matches in the requested namespace at execution time. Indices start at 1.
Pods in the `Running` phase are ordered by creation timestamp and then by
name, including NotReady pods and excluding pods being deleted. An index
outside the available range fails the step. When the index is omitted, the
runner selects a Ready running pod at random. The completion event records
`podIndex`, `podName`, `podUid`, and `impactAt` (when the action was sent).

## Warm-up chaos experiments

Each command starts a separate single-target experiment. Run one at a time.

```bash
lab experiment start ckc-warmup-chaos-kafka-loss-20k-local.yaml
lab experiment start ckc-warmup-chaos-donor-loss-20k-local.yaml
lab experiment start ckc-warmup-chaos-recipient-loss-20k-local.yaml
lab experiment start ckc-warmup-chaos-session-isolation-20k-local.yaml
```

All four start with one CKC replica and HPA disabled. They use the same lab,
topic processing modes and 45-minute workload as the INFRA-361 profile
comparison. Load ramps to 20k TPS in 25 minutes, holds for 10 minutes and
ramps down for 10 minutes. Each topic's warm-up quota ramps from 1 to 100/s
over 60 seconds, then to 300/s over 90 seconds.

All four enable coordinated warm-up Kafka shutdown. The `kafka-loss`
scenario exercises broker drain when it deletes the temporary broker pod.

| Scenario | Actions from load start |
| --- | --- |
| Warm-up Kafka loss | 7:00 scale to two, 7:45 delete the warm-up broker pod with coordinated shutdown, 12:30 scale to three. |
| Donor loss | 7:00 scale to two, 7:45 crash app pod #1. |
| Recipient loss | 7:00 scale to two, 7:45 crash app pod #2. |
| Session isolation | 7:00 scale to two, 7:30 scale to three, 8:15 crash app pod #2. |

In reference run `20261122T145548Z`, Prometheus recorded the second and third
container starts at +6:56 and +12:28. Loki recorded the second pod in
`WARMING` from about +7:11 to +9:44. The schedules use these observations
as estimates. Kubernetes handles replacements at the configured replica
counts. A JVM crash normally restarts the container in the same pod, so
distinguish incarnations by container start time and warm-up session ID,
as well as pod name and UID.

For manual verification, use the run's `experiment-events.jsonl`, audit
summary, Prometheus, Loki and generated report.

1. Match the completed chaos event's `podIndex`, `podName`, `podUid` and
   `impactAt` to the intended pod and its observed disruption. In Loki, use
   `run_id` and `pod` with `|= "Warm-up lifecycle"` to follow the session from
   `WARMING` through completion or interruption. A scenario is unconfirmed
   if evidence does not place the disruption inside the intended warm-up.
2. Verify `AT_LEAST_ONCE_NO_ORDERING` for all three topics in the resolved
   target. Check `missing_terminal`, `without_publish` and processing
   failures, and account for duplicates against the at-least-once contract.
   Check latency against the 2-second limits and compare processed TPS and
   lag before the failure, through recovery and on the plateau. Check CPU,
   memory and container restarts for both the application and warm-up Kafka.
3. For Kafka loss, confirm that the new broker pod logged
   `broker_prewarm_completed` and `topics_ready` before the third app pod
   started its session. Confirm that the new session processed warm-up
   records, logged `RECIPIENT_FINISHED` with no fallback reason and reached
   `MAIN_READY`.
4. For donor loss, confirm that pod #1 was serving as donor while pod #2
   was warming, and that processing recovered after the restart. For
   recipient loss, match the interruption to pod #2's active session and
   verify recovery after Kubernetes restarts the workload. For session
   isolation, establish that both original recipient sessions were in
   warm-up at impact, then trace pod #3's original session through
   successful completion while pod #2 restarts.

### Qualify coordinated warm-up Kafka shutdown

Run the two qualification experiments in one queue or start either YAML on its own.
Both define the same 20k workload, resource settings, and scale actions at experiment level.

```bash
lab experiment start ckc-warmup-broker-drain-planned-20k-local.yaml ckc-warmup-broker-drain-abrupt-20k-local.yaml
lab experiment status
```

Each experiment starts with one demo pod, scales to two at 7:00, and scales to three at 7:30.
At 8:15, `warmup_broker_stop` checks for two `WARMING` sessions in the run's Loki lifecycle logs.
The planned experiment deletes the broker pod with its configured grace period. The abrupt
experiment sends `SIGKILL` to the Kafka process. Both set `recovery_timeout_seconds` to 360
and require a ready broker with a new epoch before scaling to four. The scale step is scheduled
at 12:30 and runs when recovery completes if that time has already passed.

Inspect the `warmup_broker_stop` event in each target's `experiment-events.jsonl`.
The planned target requires the old pod UID and its terminating EndpointSlice, the old pod's
advertised address, the new client connection observed after that transition, and the matching
`ContextDrained` offset before `DRAINED`, `KafkaSIGTERM`, and `KafkaStopped`.
The abrupt target checks the killed epoch's exit in Loki and a fresh epoch for the same pod UID,
including when an intermediate restart failed.
Use Loki and the warm-up metrics to verify the interrupted recipients reach `MAIN_READY`,
the fourth pod receives delegated records and finishes warm-up, and the surviving donor
continues to process main-cluster records.

## Results

Every experiment finalizes the same named result layout as AWS:

- `<experiment>-<UTC timestamp>/report/report.md` and `report/assets/`;
- `ckc-experiment-<experiment>-<UTC minute>-evidence.tar.gz`;
- `ckc-experiment-<experiment>-<UTC minute>-audit.tar.gz`.

Evidence contains only the human-readable report, offline restore data, resolved
deployment inputs and commands, generated Kubernetes manifests, and a concise
description of the pre-existing lab. Raw compact audit streams and analyzer
output exist only in the independent audit archive.

Export an older run again with the same contract:

```bash
LAB_ROOT=/opt/ckc-lab /opt/ckc-lab/bin/export-result.sh --run <run-id>
LAB_ROOT=/opt/ckc-lab /opt/ckc-lab/bin/export-result.sh --experiment <experiment-set-id>
```

The default export location is
`/opt/ckc-lab/results/exports/<experiment>-<UTC timestamp>`.

To download only the newest completed Markdown report and its SVG assets across
internal-lab and locally preserved AWS experiments, create a small ZIP without
recollecting Prometheus, Loki, or audit data:

```bash
/opt/ckc-lab/bin/package-latest-report.sh
```

The command prints the resulting archive path,
`/opt/ckc-lab/results/exports/latest-report.zip`.
It ignores experiments that are still finalizing and reports the selected
environment and result directory on stderr. It searches both the installed
lab's results and the configured repository's checkout lab results.
Set `INTERNAL_EXPERIMENTS_ROOT` to search a specific internal-lab result directory.
Override `AWS_EXPERIMENTS_ROOT`
when AWS results are stored outside the repository configured during lab
installation, or `EXPORTS_ROOT` when packaging outside the installed lab's
download directory.

## Offline restore

The evidence archive uses pinned Grafana, Loki, and Prometheus images:

```bash
tar -xzf ckc-experiment-smoke-repeat-20260905T0441Z-evidence.tar.gz
cd ckc-experiment-smoke-repeat-20260905T0441Z
./start-grafana.sh
```

Grafana starts at `http://127.0.0.1:3002`. If that port or the restore Loki
port `3102` is occupied, the launcher selects the next available port and
prints the resolved dashboard URL. Set `CKC_RESTORE_GRAFANA_PORT` or
`CKC_RESTORE_LOKI_PORT` to require a specific port; an occupied explicit port
is reported as an error. The restored stack runs in the background; stop it
explicitly with `./stop-grafana.sh`. Grafana does not ask for a login or
password and permits Explore plus ad-hoc dashboard/query editing through its
bundle-local anonymous Editor session.

## Verification

After shared orchestration, reporting, dashboard, audit, or bundle changes:

1. run the internal-lab unit tests;
2. update the installed lab;
3. run `smoke`;
4. verify every target status and acceptance result;
5. verify application Loki streams and their `app`, `pod`, `profile`, `run_id`,
   and workload labels;
6. verify Kafka exporter metrics and inspect the generated report;
7. open the produced evidence through the shared offline restore kit.

After setup, query Grafana for the provisioned dashboard using the lab's admin
password. Check that the response shows `dashboard.title` as `CKC Overview`
and `meta.provisioned` as `true`.

```bash
curl -fsS --user admin http://127.0.0.1:3000/api/dashboards/uid/ckc-overview
```

To prepare a smoke run without launching it as an installation check:

```bash
demo/infra/internal-lab/scripts/lab.sh experiment start --dry-run \
  demo/infra/experiments/smoke.yaml
```

## Diagnostics

Useful checks:

```bash
kubectl -n ckc-perf get pods
kubectl -n ckc-perf get deploy ckc-demo -o yaml
curl -fsS http://127.0.0.1:30090/health
curl -fsS http://127.0.0.1:3100/ready
find /opt/ckc-lab/results/runs -path '*/audit/summary.yaml' -printf '%h\n' | sort | tail
```

Completed audit data lives under
`/opt/ckc-lab/results/runs/<run-id>/audit`. Interpret delivery correctness using
`missing_terminal`, `duplicates`, and `without_publish`; verify the selected
implementation and processing mode before attributing ordering results to the
consumer library.
