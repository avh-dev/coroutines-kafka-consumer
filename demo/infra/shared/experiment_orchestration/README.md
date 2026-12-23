# Canonical experiment contract

An experiment is the only author-maintained workload document. Schema version 2
keeps the workload, explicit topic traffic and latency limits, target
configurations, and every supported environment together. It does not permit
`test_definition`, `test.extends`, `sla_profile`, consumer-profile files, or
environment overrides outside the document.

See [`experiment.schema.json`](experiment.schema.json) for the structural schema
and [`examples/portable-smoke.yaml`](examples/portable-smoke.yaml) for a complete
example. Validate and render the environment-specific immutable snapshot with:

```bash
python3 demo/infra/shared/validate-experiment.py \
  demo/infra/shared/experiment_orchestration/examples/portable-smoke.yaml \
  --environment internal-lab \
  --output /tmp/resolved-experiment.yaml
```

When more than one environment is declared, selection is mandatory. Resolution
copies only the selected environment into the snapshot and expands every target
workload override. Targets do not inherit experiment defaults: each target names
the application and runtime settings that affect its comparison.
The original source and this `resolved-experiment.yaml` snapshot form the desired
configuration evidence for later execution tasks.

Environment adapters advertise capabilities to the resolver. Diagnostics and
chaos requested by either the base workload or a target override are rejected
before provisioning when the selected adapter does not support them. The built-in
contract currently records internal-lab chaos and packet capture support, while
AWS supports packet capture but not chaos.

The maintained catalog lives under `demo/infra/experiments`. The resolver accepts
only this self-contained schema; historical external definitions and profile
catalogs are not runtime inputs. Implementation-to-Spring-profile mappings and
runtime compatibility checks are orchestration-owned capabilities, not copied
into author-maintained experiment YAML.

Environment configuration contains reproducibility inputs such as region,
service topology, and capacity. Credentials, account tokens, kubeconfigs, and
other operator secrets remain external runtime inputs and must not be committed
to an experiment.

Canonical target materialization also writes `deployment-plan.yaml`. The plan
contains the resolved project workload configuration, the shared planner result,
and any pinned third-party chart releases without temporary checkout paths. For
AWS, `environment/terraform-lab-inputs.json` contains the experiment-owned
Terraform variables; session ids, credentials, expiry, and provisioned endpoints
remain runtime bindings.

Project-owned Kubernetes resources are rendered by `render_project_manifests`
after provisioning supplies image digests and Kafka, Redis, and audit endpoints.
The resulting YAML is deterministic and can be archived as desired-state
evidence. Helm is represented only by explicitly versioned third-party releases;
custom application and load-test resources do not require a chart in this plan.

For KEDA signals using `thread_stats_excluding_jit`, the shared planner filters
`thread_stats_cpu_seconds_total` with `category!~"([0-9]+[.] )?jit"`. The same
matcher applies to total CPU, hottest-pod CPU, and the check for available CPU
samples. Use it when diagnosing the no-JIT signal in Prometheus or Grafana.
Reports recognize both this selector and the historical `group!="native-jit"`
selector in archived manifests.

## Adaptive readiness

The demo deployments in internal-lab and AWS probe
`/actuator/health/readiness` for readiness and `/actuator/health/liveness`
for liveness. The optional startup probe uses `/actuator/health`.
For `ckc-spring-boot`, the readiness group includes `readinessState` and the
`ckc` consumer health indicator by default. Thread Stats adds its own check
to the group when adaptive readiness is enabled.

Set `THREAD_STATS_READINESS_ENABLED` under the target's `runtime.env` to enable
Thread Stats adaptive readiness.

```yaml
runtime:
  env:
    THREAD_STATS_READINESS_ENABLED: true
    THREAD_STATS_READINESS_START_AFTER: 60s
    THREAD_STATS_READINESS_WINDOW: 30s
    THREAD_STATS_READINESS_TIMEOUT: 240s
```

Only the enable flag is required. The durations shown are the demo defaults.
These settings apply to every demo container of the target, including all
three deployments in `per_topic` mode. During JVM observation the pod remains
unready and its Kafka consumers can process records.

Both environments wait for the initial rollout before starting the load
generator. The initial pods complete adaptive readiness without experiment
traffic, and the start of traffic can cause another JIT CPU spike. Pods added
by autoscaling warm up while the experiment load is running.

## Run an experiment

Run the same canonical source through the repository entrypoint:

```bash
demo/infra/run-experiment.sh \
  demo/infra/shared/experiment_orchestration/examples/portable-smoke.yaml \
  --environment internal-lab

demo/infra/run-experiment.sh \
  demo/infra/shared/experiment_orchestration/examples/portable-smoke.yaml \
  --environment aws
```

The shared command validates the selected environment before invoking an
adapter. Internal-lab runs use one bounded non-interactive root SSH command when
the caller is not root; AWS runs retain their disposable provisioning and
verified-cleanup lifecycle. `SIGINT` and `SIGTERM` are forwarded to the adapter
so its existing interruption and cleanup paths remain active during migration.
