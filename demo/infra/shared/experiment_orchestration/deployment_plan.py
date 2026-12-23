from __future__ import annotations

import copy
import hashlib
import json
import math
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

import yaml

from .contract import JIT_CATEGORY_PATTERN, WARMUP_KAFKA_CONTROL_TOPIC, uses_kubernetes_scaling_policy
from .definition import ResolvedExperiment, ResolvedTarget


STUB_SERVICE_PORT = 8085
WARMUP_KAFKA_SERVICE = "ckc-warmup-kafka"
WARMUP_KAFKA_LIFECYCLE_TOPIC = "ckc.traffic-warmup.lifecycle"
WARMUP_KAFKA_PORT = 9092
DEPLOYMENT_PLAN_VERSION = 1
GENERATED_ENV_NAMES = {
    "experimentTargetName": "EXPERIMENT_TARGET_NAME",
    "springProfilesActive": "SPRING_PROFILES_ACTIVE",
    "processingEnabled": "DEMO_CONSUMER_PROCESSING_ENABLED",
    "processingDispatcherType": "PROCESSING_DISPATCHER_TYPE",
    "workerDispatcherThreads": "WORKER_DISPATCHER_THREADS",
    "modelHttpClient": "MODEL_HTTP_CLIENT",
    "modelSyncHttpClient": "MODEL_SYNC_HTTP_CLIENT",
    "jdkHttpClientExecutor": "JDK_HTTP_CLIENT_EXECUTOR",
    "jdkHttpClientVirtualThreadNamePrefix": "JDK_HTTP_CLIENT_VIRTUAL_THREAD_NAME_PREFIX",
    "processingDispatcherVirtualThreadNamePrefix": "PROCESSING_DISPATCHER_VIRTUAL_THREAD_NAME_PREFIX",
    "freshnessFirstMaxRecordAgeSeconds": "FRESHNESS_FIRST_MAX_RECORD_AGE_SECONDS",
    "consumerRetryMaxAttempts": "DEMO_CONSUMER_RETRY_MAX_ATTEMPTS",
    "consumerRetryMaxRetries": "DEMO_CONSUMER_RETRY_MAX_RETRIES",
    "consumerRetryBackoffMs": "DEMO_CONSUMER_RETRY_BACKOFF_MS",
    "kafkaConsumerFetchMinBytes": "KAFKA_CONSUMER_FETCH_MIN_BYTES",
    "kafkaConsumerFetchMaxWaitMs": "KAFKA_CONSUMER_FETCH_MAX_WAIT_MS",
    "kafkaConsumerMaxPollRecords": "KAFKA_CONSUMER_MAX_POLL_RECORDS",
    "kafkaConsumerFetchMaxBytes": "KAFKA_CONSUMER_FETCH_MAX_BYTES",
    "kafkaConsumerMaxPartitionFetchBytes": "KAFKA_CONSUMER_MAX_PARTITION_FETCH_BYTES",
    "javaToolOptions": "JAVA_TOOL_OPTIONS",
    "orderProcessingMode": "ORDER_PROCESSING_MODE",
    "orderWorkerConcurrency": "ORDER_WORKER_CONCURRENCY",
    "orderPollLoopConcurrency": "ORDER_POLL_LOOP_CONCURRENCY",
    "orderWorkChannelCapacity": "ORDER_WORK_CHANNEL_CAPACITY",
    "batchProcessingMode": "BATCH_PROCESSING_MODE",
    "batchWorkerConcurrency": "BATCH_WORKER_CONCURRENCY",
    "batchPollLoopConcurrency": "BATCH_POLL_LOOP_CONCURRENCY",
    "batchWorkChannelCapacity": "BATCH_WORK_CHANNEL_CAPACITY",
    "telemetryProcessingMode": "TELEMETRY_PROCESSING_MODE",
    "telemetryWorkerConcurrency": "TELEMETRY_WORKER_CONCURRENCY",
    "telemetryPollLoopConcurrency": "TELEMETRY_POLL_LOOP_CONCURRENCY",
    "telemetryWorkChannelCapacity": "TELEMETRY_WORK_CHANNEL_CAPACITY",
}
for _topic in ("Order", "Batch", "Telemetry"):
    for _setting in ("FetchMinBytes", "FetchMaxWaitMs", "MaxPollRecords", "FetchMaxBytes", "MaxPartitionFetchBytes"):
        GENERATED_ENV_NAMES[f"{_topic.lower()}{_setting}"] = f"{_topic.upper()}_KAFKA_CONSUMER_{re.sub(r'(?<!^)(?=[A-Z])', '_', _setting).upper()}"
LOAD_ENV_NAMES = {
    "base_tps": "BASE_TPS",
    "order_event_percent": "ORDER_EVENT_PERCENT",
    "batch_event_percent": "BATCH_EVENT_PERCENT",
    "cauldron_telemetry_percent": "CAULDRON_TELEMETRY_PERCENT",
    "load_profile": "LOAD_PROFILE",
    "cauldron_count": "CAULDRON_COUNT",
    "min_orders_per_batch": "MIN_ORDERS_PER_BATCH",
    "max_orders_per_batch": "MAX_ORDERS_PER_BATCH",
    "min_brewing_steps": "MIN_BREWING_STEPS",
    "max_brewing_steps": "MAX_BREWING_STEPS",
    "brewing_step_burst_every": "BREWING_STEP_BURST_EVERY",
    "min_brewing_step_burst": "MIN_BREWING_STEP_BURST",
    "max_brewing_step_burst": "MAX_BREWING_STEP_BURST",
    "max_burst": "MAX_BURST",
    "stats_log_interval_seconds": "STATS_LOG_INTERVAL_SECONDS",
    "diagnostics_blob_size": "DIAGNOSTICS_BLOB_SIZE",
    "telemetry_source_mode": "TELEMETRY_SOURCE_MODE",
    "telemetry_publish_interval_seconds": "TELEMETRY_PUBLISH_INTERVAL_SECONDS",
    "publish_enabled": "PUBLISH_ENABLED",
    "audit_log_enabled": "AUDIT_LOG_ENABLED",
    "workers": "LOAD_TEST_WORKERS",
    "dispatcher_threads": "LOAD_TEST_DISPATCHER_THREADS",
    "java_options": "JAVA_TOOL_OPTIONS",
    "kafka_producer_linger_ms": "KAFKA_PRODUCER_LINGER_MS",
    "kafka_producer_batch_size": "KAFKA_PRODUCER_BATCH_SIZE",
    "kafka_producer_compression_type": "KAFKA_PRODUCER_COMPRESSION_TYPE",
    "kafka_producer_buffer_memory": "KAFKA_PRODUCER_BUFFER_MEMORY",
    "order_kafka_producer_linger_ms": "ORDER_KAFKA_PRODUCER_LINGER_MS",
    "order_kafka_producer_batch_size": "ORDER_KAFKA_PRODUCER_BATCH_SIZE",
    "order_kafka_producer_compression_type": "ORDER_KAFKA_PRODUCER_COMPRESSION_TYPE",
    "order_kafka_producer_buffer_memory": "ORDER_KAFKA_PRODUCER_BUFFER_MEMORY",
    "batch_kafka_producer_linger_ms": "BATCH_KAFKA_PRODUCER_LINGER_MS",
    "batch_kafka_producer_batch_size": "BATCH_KAFKA_PRODUCER_BATCH_SIZE",
    "batch_kafka_producer_compression_type": "BATCH_KAFKA_PRODUCER_COMPRESSION_TYPE",
    "batch_kafka_producer_buffer_memory": "BATCH_KAFKA_PRODUCER_BUFFER_MEMORY",
    "telemetry_kafka_producer_linger_ms": "TELEMETRY_KAFKA_PRODUCER_LINGER_MS",
    "telemetry_kafka_producer_batch_size": "TELEMETRY_KAFKA_PRODUCER_BATCH_SIZE",
    "telemetry_kafka_producer_compression_type": "TELEMETRY_KAFKA_PRODUCER_COMPRESSION_TYPE",
    "telemetry_kafka_producer_buffer_memory": "TELEMETRY_KAFKA_PRODUCER_BUFFER_MEMORY",
}


@dataclass(frozen=True)
class DeploymentBindings:
    run_id: str
    application_image: str
    stubs_image: str
    load_test_image: str
    kafka_bootstrap: str
    redis_host: str
    audit_host: str
    kafka_security_protocol: str = "PLAINTEXT"
    kafka_ssl_truststore_certificates: str = ""
    kafka_ssl_endpoint_identification_algorithm: str | None = None
    audit_port: int = 5170
    kafka_network_exporter_image: str = "ckc-perf/kafka-network-exporter:latest"
    warmup_kafka_image: str = "ckc-perf/warmup-kafka:latest"
    image_pull_policy: str = "Always"
    application_namespace: str = "ckc-app"
    load_test_namespace: str = "ckc-loadtest"
    packet_capture_enabled: bool = False
    network_counters_enabled: bool = False
    active_deadline_seconds: int = 3600
    application_service_type: str = "ClusterIP"
    application_node_port: int | None = None
    test_definition: str = "canonical"
    started_at: str | None = None
    application_node_selector: Mapping[str, str] | None = None
    application_tolerations: tuple[Mapping[str, str], ...] = ()
    support_node_selector: Mapping[str, str] | None = None
    warmup_node_selector: Mapping[str, str] | None = None
    warmup_tolerations: tuple[Mapping[str, str], ...] = ()
    load_test_node_selector: Mapping[str, str] | None = None
    load_test_environment: Mapping[str, Any] | None = None
    autoscaling_metrics_url: str | None = None


def traffic_warmup_enabled(
    profile: str | None, runtime_env: Mapping[str, Any], warmup_kafka: Mapping[str, Any]
) -> bool:
    value = runtime_env.get("TRAFFIC_WARMUP_ENABLED", warmup_kafka.get("enabled", False))
    return profile in {"ckc", "ckc-sync", "ckc-spring-boot"} and str(value).strip().lower() in {"true", "on", "yes", "1"}


def build_deployment_plan(
    experiment: ResolvedExperiment,
    target: ResolvedTarget,
    planner_plan: Mapping[str, Any],
    planner_values: Mapping[str, Any],
) -> dict[str, Any]:
    if experiment.snapshot is None:
        raise ValueError("Canonical deployment plans require a resolved experiment snapshot")
    snapshot_targets = {
        str(item.get("id") or item.get("name")): item
        for item in experiment.snapshot["targets"]
    }
    target_snapshot = snapshot_targets.get(target.id) or snapshot_targets.get(target.name)
    if target_snapshot is None:
        raise ValueError(f"Resolved experiment snapshot does not contain target {target.id!r}")
    stable_planner = copy.deepcopy(dict(planner_plan))
    stable_planner.pop("test_definition", None)
    stable_planner.pop("values_path", None)
    stable_values = copy.deepcopy(dict(planner_values))
    if isinstance(stable_values.get("lab"), dict):
        stable_values["lab"].pop("runPlanPath", None)
    third_party = copy.deepcopy((experiment.environment_definition or {}).get("third_party") or [])
    if not isinstance(third_party, list):
        raise ValueError("Experiment environment third_party must be a list")
    for index, release in enumerate(third_party, start=1):
        if not isinstance(release, dict):
            raise ValueError(f"Experiment environment third_party[{index}] must be an object")
        missing = [key for key in ("name", "chart", "version") if not str(release.get(key) or "").strip()]
        if missing:
            raise ValueError(f"Experiment environment third_party[{index}] must define {', '.join(missing)}")
        if str(release["version"]).lower() == "latest":
            raise ValueError(f"Experiment environment third_party[{index}].version must be pinned")
    environment = copy.deepcopy(experiment.environment_definition or {})
    project_resources = ["application", "stubs", "load-test"]
    warmup_kafka = environment.get("warmup_kafka") or {}
    runtime_env = (target_snapshot.get("runtime") or {}).get("env") or {}
    if warmup_kafka.get("enabled") and traffic_warmup_enabled(target.profile, runtime_env, warmup_kafka):
        project_resources.append("warmup-kafka")
    return {
        "schema_version": DEPLOYMENT_PLAN_VERSION,
        "experiment": {
            "name": experiment.name,
            "environment": experiment.environment,
        },
        "target": {
            "id": target.id,
            "name": target.name,
            "implementation": target.profile,
            "observability": copy.deepcopy(target_snapshot.get("observability") or {}),
        },
        "environment": environment,
        "application": {
            "configuration": copy.deepcopy(target_snapshot.get("application") or {}),
            "runtime": copy.deepcopy(target_snapshot.get("runtime") or {}),
            "planner": stable_planner,
            "generated_values": stable_values,
        },
        "placement": copy.deepcopy(target_snapshot.get("placement") or {}),
        "workload": copy.deepcopy(target_snapshot["workload"]),
        "project_resources": project_resources,
        "third_party": third_party,
    }


def write_deployment_plan(path: Path, plan: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(dict(plan), sort_keys=False, allow_unicode=True), encoding="utf-8")


def aws_terraform_variables(
    environment: Mapping[str, Any],
    *,
    experiment_id: str,
    runtime: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    region = str(environment.get("region") or "").strip()
    if not region:
        raise ValueError("AWS experiment environment must define region")
    lab = environment.get("lab")
    if not isinstance(lab, dict):
        raise ValueError("AWS experiment environment must define lab")
    allowed_lab = {"kubernetes_version", "network", "nodes", "node_groups", "kafka", "redis", "observability"}
    unknown = sorted(set(lab) - allowed_lab)
    if unknown:
        raise ValueError(f"AWS experiment environment.lab contains unknown fields: {', '.join(unknown)}")
    result: dict[str, Any] = {"aws_region": region, "experiment_id": experiment_id}
    if "kubernetes_version" in lab:
        result["kubernetes_version"] = str(lab["kubernetes_version"])
    sections = {
        "network": {
            "vpc_cidr": "vpc_cidr",
            "availability_zones": "availability_zones",
            "private_subnets": "private_subnets",
            "public_subnets": "public_subnets",
        },
        "nodes": {
            "instance_types": "node_instance_types",
            "desired_size": "node_desired_size",
            "min_size": "node_min_size",
            "max_size": "node_max_size",
            "disk_size_gib": "node_disk_size",
        },
        "kafka": {
            "mode": "kafka_mode",
            "transport": "kafka_transport",
            "kubernetes_brokers": "kubernetes_kafka_brokers",
            "msk_version": "msk_kafka_version",
            "msk_brokers": "msk_number_of_broker_nodes",
            "msk_instance_type": "msk_broker_instance_type",
            "msk_volume_size_gib": "msk_ebs_volume_size",
        },
        "redis": {
            "mode": "elasticache_mode",
            "kubernetes_architecture": "kubernetes_redis_architecture",
            "kubernetes_replicas": "kubernetes_redis_replica_count",
            "elasticache_node_type": "elasticache_node_type",
            "elasticache_engine_version": "elasticache_engine_version",
            "elasticache_nodes": "elasticache_num_cache_clusters",
        },
        "observability": {
            "runner_peering": "enable_runner_observability_peering",
            "runner_project": "runner_project",
            "remote_write_port": "runner_remote_write_port",
            "loki_port": "runner_loki_port",
            "audit_port": "runner_audit_port",
        },
    }
    node_groups = lab.get("node_groups")
    if node_groups is not None:
        if "nodes" in lab:
            raise ValueError("AWS experiment environment.lab cannot define both nodes and node_groups")
        if not isinstance(node_groups, dict):
            raise ValueError("AWS experiment environment.lab.node_groups must be an object")
        expected_groups = {"support", "application"}
        unknown_groups = sorted(set(node_groups) - expected_groups)
        missing_groups = sorted(expected_groups - set(node_groups))
        if unknown_groups or missing_groups:
            details = []
            if missing_groups:
                details.append(f"missing: {', '.join(missing_groups)}")
            if unknown_groups:
                details.append(f"unknown: {', '.join(unknown_groups)}")
            raise ValueError(
                "AWS experiment environment.lab.node_groups must define support and application ("
                + "; ".join(details)
                + ")"
            )
        node_group_fields = {
            "instance_types": "instance_types",
            "desired_size": "desired_size",
            "min_size": "min_size",
            "max_size": "max_size",
            "disk_size_gib": "disk_size",
        }
        result["dedicated_node_groups"] = True
        for role in ("support", "application"):
            group = node_groups[role]
            if not isinstance(group, dict):
                raise ValueError(f"AWS experiment environment.lab.node_groups.{role} must be an object")
            unknown_fields = sorted(set(group) - set(node_group_fields))
            if unknown_fields:
                raise ValueError(
                    f"AWS experiment environment.lab.node_groups.{role} contains unknown fields: "
                    + ", ".join(unknown_fields)
                )
            for source, suffix in node_group_fields.items():
                if source in group:
                    result[f"{role}_node_{suffix}"] = copy.deepcopy(group[source])
    for section, mapping in sections.items():
        raw = lab.get(section, {})
        if not isinstance(raw, dict):
            raise ValueError(f"AWS experiment environment.lab.{section} must be an object")
        unknown_fields = sorted(set(raw) - set(mapping))
        if unknown_fields:
            raise ValueError(
                f"AWS experiment environment.lab.{section} contains unknown fields: {', '.join(unknown_fields)}"
            )
        for source, destination in mapping.items():
            if source in raw:
                result[destination] = copy.deepcopy(raw[source])
    if str(result.get("kafka_mode") or "").lower() == "msk":
        result["kafka_transport"] = "TLS_PLAINTEXT"
    if (environment.get("warmup_kafka") or {}).get("enabled"):
        result["warmup_node_group_enabled"] = True
    if runtime:
        result.update(copy.deepcopy(dict(runtime)))
    return result


def write_terraform_variables(path: Path, variables: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(dict(variables), indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _metadata(name: str, namespace: str, labels: Mapping[str, str] | None = None) -> dict[str, Any]:
    result: dict[str, Any] = {"name": name, "namespace": namespace}
    if labels:
        result["labels"] = dict(labels)
    return result


def _environment_entries(environment: Mapping[str, Any]) -> list[dict[str, str]]:
    def text(value: Any) -> str:
        if isinstance(value, bool):
            return str(value).lower()
        return "" if value is None else str(value)

    return [{"name": key, "value": text(value)} for key, value in sorted(environment.items())]


def _hpa_value(values: Mapping[str, Any], snake_name: str, camel_name: str, default: Any) -> Any:
    return values.get(snake_name, values.get(camel_name, default))


def _default_hpa_behavior(values: Mapping[str, Any]) -> dict[str, Any]:
    window = _hpa_value(
        values, "scale_down_stabilization_window_seconds", "scaleDownStabilizationWindowSeconds", 300
    )
    return {"scaleDown": {"stabilizationWindowSeconds": int(window)}}


def _hpa(name: str, namespace: str, values: Mapping[str, Any]) -> dict[str, Any] | None:
    if not values.get("enabled"):
        return None
    uses_kubernetes_scaling_policy(values)
    cpu_metric = _hpa_value(values, "cpu_metric", "cpuMetric", None)
    if cpu_metric is None:
        cpu_metric = {}
    if not isinstance(cpu_metric, Mapping):
        raise ValueError("HPA cpu_metric must be an object")
    metric_type = cpu_metric.get("type", "Resource")
    resource = {
        "name": "cpu",
        "target": {
            "type": "Utilization",
            "averageUtilization": int(_hpa_value(
                values, "target_cpu_utilization_percentage", "targetCPUUtilizationPercentage", 70
            )),
        },
    }
    if metric_type == "ContainerResource":
        container = cpu_metric.get("container")
        if not isinstance(container, str) or not container.strip():
            raise ValueError("HPA ContainerResource cpu_metric requires a container name")
        resource["container"] = container
        metric_key = "containerResource"
    elif metric_type == "Resource":
        metric_key = "resource"
    else:
        raise ValueError(f"Unknown HPA cpu_metric type: {metric_type!r}")
    return {
        "apiVersion": "autoscaling/v2",
        "kind": "HorizontalPodAutoscaler",
        "metadata": _metadata(name, namespace, {"ckc.dev/component": "application"}),
        "spec": {
            "behavior": _default_hpa_behavior(values),
            "scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": name},
            "minReplicas": int(_hpa_value(values, "min_replicas", "minReplicas", 1)),
            "maxReplicas": int(_hpa_value(values, "max_replicas", "maxReplicas", 1)),
            "metrics": [{"type": metric_type, metric_key: resource}],
        },
    }


def _cpu_cores(value: Any) -> float:
    text = str(value or "").strip()
    if re.fullmatch(r"[0-9]+m", text):
        return int(text[:-1]) / 1000.0
    if re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", text):
        return float(text)
    raise ValueError(f"hot-pod CPU autoscaling requires a CPU request in cores or millicores, got {text!r}")


def _prometheus_duration(value: Any, field: str) -> str:
    text = str(value or "").strip()
    if not re.fullmatch(r"[1-9][0-9]*(?:ms|s|m|h)", text):
        raise ValueError(f"hot-pod CPU autoscaling {field} must be a positive Prometheus duration")
    return text


DEFAULT_CPU_STARTUP_GRACE = "90s"


def _thread_stats_cpu_counter(name: str, namespace: str) -> str:
    selector = f'namespace="{namespace}", pod=~"{name}-[a-z0-9]+-[a-z0-9]+"'
    return f'thread_stats_cpu_seconds_total{{{selector}, category!~"{JIT_CATEGORY_PATTERN}"}}'


def _thread_stats_cpu_queries(
    name: str, namespace: str, averaging_window: str, startup_grace: str,
) -> tuple[str, str, str, str, str]:
    selector = f'namespace="{namespace}", pod=~"{name}-[a-z0-9]+-[a-z0-9]+"'
    deployment = f'namespace="{namespace}", deployment="{name}"'
    match = "on (namespace, pod)"
    pod_phases = f'kube_pod_status_phase{{{selector}, phase=~"Pending|Running"}}'
    deployment_created = f'max(kube_deployment_created{{{deployment}}})'
    created = f'max by (namespace, pod) (kube_pod_created{{{selector}}})'
    old_pods = f'({created} < on () group_left {deployment_created})'
    inventory = f'(group by (namespace, pod) ({pod_phases} == 1) unless {match} {old_pods})'
    running = f'(kube_pod_status_phase{{{selector}, phase="Running"}} == 1)'
    started = f'max by (namespace, pod) (container_start_time_seconds{{{selector}, container="demo"}})'
    # Pod creation bounds the wait for cAdvisor's first sample. A container
    # restart in the same pod takes its age from the new cAdvisor start time.
    age = f'(time() - ({started} or {match} {created}))'
    warming = f'({inventory} and {match} ({age} < {startup_grace}))'
    counters = _thread_stats_cpu_counter(name, namespace)
    rates = f'sum by (namespace, pod) (rate({counters}[{averaging_window}]))'
    cpu = (
        f'({rates} and {match} {counters} and {match} {running}'
        f' and {match} {inventory} and {match} (time() - {started} >= {startup_grace}))'
    )
    missing = f'group({inventory} unless {match} {warming} unless {match} {cpu})'
    desired_metric = f'kube_deployment_spec_replicas{{{deployment}}}'
    # Both environments scrape workload state every 15 seconds. Bound the
    # lifetime of cached state during an exporter or remote-write outage.
    replicas = f'max({desired_metric} and (time() - timestamp({desired_metric}) < 45))'
    ready = f'max(kube_deployment_status_replicas_ready{{{deployment}}})'
    bootstrap = (
        f'(group(time() - {deployment_created} < {startup_grace})'
        f' unless on () group({inventory}))'
    )
    creating = f'({replicas} > (count({inventory}) or vector(0)))'
    hold = f'(group({warming}) or {bootstrap} or ({creating} and on () group({inventory})))'
    return cpu, missing, replicas, ready, hold


def _prometheus_cpu_trigger(
    name: str,
    namespace: str,
    hot_pod: Mapping[str, Any],
    resources: Mapping[str, Any],
    metrics_url: str,
    startup_grace: str,
) -> dict[str, Any]:
    strategy = str(_hpa_value(hot_pod, "strategy", "strategy", "hot_pod_percentage")).strip().lower()
    if strategy not in {"hot_pod_percentage", "replica_demand"}:
        raise ValueError("hot-pod CPU autoscaling strategy must be hot_pod_percentage or replica_demand")
    threshold = float(_hpa_value(hot_pod, "threshold_percentage", "thresholdPercentage", 100))
    if not math.isfinite(threshold) or threshold <= 0:
        raise ValueError("hot-pod CPU autoscaling threshold must be positive")
    averaging_window = _prometheus_duration(
        _hpa_value(hot_pod, "averaging_window", "averagingWindow", "30s"), "averaging_window"
    )
    observation_window = _prometheus_duration(
        _hpa_value(hot_pod, "observation_window", "observationWindow", "2m"), "observation_window"
    )
    query_step = _prometheus_duration(
        _hpa_value(hot_pod, "query_step", "queryStep", "15s"), "query_step"
    )
    source = str(_hpa_value(hot_pod, "source", "source", "container_cpu")).strip().lower()
    if source not in {"container_cpu", "thread_stats_excluding_jit"}:
        raise ValueError(
            "hot-pod CPU autoscaling source must be container_cpu or thread_stats_excluding_jit"
        )
    aggregation = str(_hpa_value(hot_pod, "aggregation", "aggregation", "max")).strip().lower()
    if aggregation not in {"max", "average"}:
        raise ValueError("hot-pod CPU autoscaling aggregation must be max or average")
    cpu_request = _cpu_cores(((resources.get("requests") or {}).get("cpu")))
    if cpu_request <= 0:
        raise ValueError("Prometheus CPU autoscaling requires a positive CPU request")
    rate_only = hot_pod.get("query_mode") == "rate_only"
    if "query_mode" in hot_pod and not rate_only:
        raise ValueError(f"Unknown Prometheus CPU query_mode: {hot_pod['query_mode']!r}")
    guarded = source == "thread_stats_excluding_jit" and not rate_only
    if rate_only:
        if strategy != "replica_demand" or source != "thread_stats_excluding_jit":
            raise ValueError("rate_only requires replica_demand with thread_stats_excluding_jit")
        if any(key in hot_pod for key in ("observation_window", "observationWindow", "query_step", "queryStep", "aggregation")):
            raise ValueError("rate_only uses averaging_window without observation_window, query_step or aggregation")
        cpu_signal = f"rate({_thread_stats_cpu_counter(name, namespace)}[{averaging_window}])"
    elif guarded:
        cpu_signal, missing, replicas, ready, hold = _thread_stats_cpu_queries(
            name, namespace, averaging_window, startup_grace,
        )
    else:
        cpu_signal = (
            "sum by (pod) (rate(container_cpu_usage_seconds_total"
            f'{{namespace="{namespace}", container="demo", pod=~"{name}-.+"}}[{averaging_window}]))'
        )
    window_function = "avg_over_time" if aggregation == "average" else "max_over_time"
    if strategy == "replica_demand":
        target_utilization = float(_hpa_value(
            hot_pod, "target_utilization_percentage", "targetUtilizationPercentage", 75
        ))
        if not 0 < target_utilization <= 100:
            raise ValueError("replica-demand CPU autoscaling target utilization must be between 0 and 100")
        requested_cpu_at_target = cpu_request * target_utilization / 100
        # AverageValue distributes total CPU across replicas inside HPA.
        # Sum rates first, then smooth deployment CPU including its real history
        # across replica changes. rate() still runs before aggregation so each
        # underlying counter's resets are handled independently.
        total_cpu = f"sum({cpu_signal})"
        query = total_cpu if rate_only else f"{window_function}(({total_cpu})[{observation_window}:{query_step}])"
        if guarded:
            # At the grace boundary the current instant can precede the first
            # eligible sample on the observation window's subquery grid.
            # Require currently eligible CPU even when the window has history.
            query = f"(({query} or {total_cpu}) and on () group({cpu_signal}))"
        metric_threshold = f"{requested_cpu_at_target:g}"
    else:
        normalized_signal = f"(100 * {cpu_signal} / {cpu_request:g})"
        pod_cpu = f"{window_function}(({normalized_signal})[{observation_window}:{query_step}])"
        if guarded:
            pod_cpu = (
                f"(({pod_cpu} or on (namespace, pod) {normalized_signal})"
                f" and on (namespace, pod) {cpu_signal})"
            )
        query = f"max({pod_cpu})"
        metric_threshold = f"{threshold:g}"
    if guarded:
        if strategy == "replica_demand":
            neutral = f"({replicas} * {metric_threshold})"
            scale_up_floor = neutral
        else:
            neutral = f"vector({metric_threshold})"
            # For Value metrics HPA multiplies the ratio by the ready pod count
            # outside its tolerance. Suppress any result that would scale down.
            scale_up_floor = f"({metric_threshold} * clamp_min({replicas} / ({ready} > 0), 1))"
        floor = f"(({scale_up_floor} and on () {hold}) or (vector(-Inf) unless on () {hold}))"
        query = (
            f"(({query} >= on () {floor}) or ({neutral} and on () {hold}))"
            f" and on () {replicas} unless on () {missing}"
        )
    return {
        "type": "prometheus",
        "name": "total-effective-cpu" if strategy == "replica_demand" else "hot-pod-cpu",
        "metricType": "AverageValue" if strategy == "replica_demand" else "Value",
        "metadata": {
            "serverAddress": metrics_url.rstrip("/"),
            "query": query,
            "threshold": metric_threshold,
            "activationThreshold": "0",
            "ignoreNullValues": "false",
        },
    }


def _cpu_autoscaler(
    name: str,
    namespace: str,
    values: Mapping[str, Any],
    resources: Mapping[str, Any],
    metrics_url: str | None,
) -> dict[str, Any] | None:
    if not values.get("enabled"):
        return None
    legacy = values.get("hot_pod_cpu") or values.get("hotPodCpu") or {}
    signals = values.get("prometheus_cpu")
    if signals is not None and not isinstance(signals, Mapping):
        raise ValueError("HPA prometheus_cpu must be an object")
    if signals is not None and legacy.get("enabled", bool(legacy)):
        raise ValueError("HPA prometheus_cpu conflicts with hot_pod_cpu")
    active = []
    startup_grace = DEFAULT_CPU_STARTUP_GRACE
    if signals is None:
        if legacy and legacy.get("enabled", True):
            active.append(legacy)
    else:
        strategies = ("replica_demand", "hot_pod_percentage")
        startup_grace = _prometheus_duration(
            signals.get("startup_grace_period", startup_grace), "startup_grace_period",
        )
        for strategy, settings in signals.items():
            if strategy == "startup_grace_period":
                continue
            if strategy not in strategies or not isinstance(settings, Mapping):
                raise ValueError(f"Invalid HPA prometheus_cpu signal: {strategy!r}")
        for strategy in strategies:
            settings = signals.get(strategy)
            if settings is not None and settings.get("enabled", True):
                active.append({"source": "thread_stats_excluding_jit", **settings, "strategy": strategy})

    fallback = values.get("fallback")
    replace_cpu = active and _hpa_value(legacy, "replace_cpu_trigger", "replaceCpuTrigger", False)
    cpu_enabled = values.get("cpu_trigger_enabled", not replace_cpu)
    if not active:
        if fallback is not None:
            raise ValueError("KEDA fallback requires an enabled Prometheus CPU signal")
        if not cpu_enabled:
            raise ValueError("Autoscaling requires at least one enabled CPU signal")
        return _hpa(name, namespace, values)
    if not metrics_url:
        raise ValueError("Prometheus CPU autoscaling requires an autoscaling metrics URL")
    hot_pod = legacy if signals is None else values
    behavior = _default_hpa_behavior(values)
    if not uses_kubernetes_scaling_policy(values):
        scale_up = hot_pod.get("scale_up") or hot_pod.get("scaleUp") or {}
        scale_down = hot_pod.get("scale_down") or hot_pod.get("scaleDown") or {}
        behavior["scaleUp"] = {
            # KEDA's CRD models tolerance as an integer/string union; keep
            # fractional tolerances as a string so the manifest is accepted.
            "tolerance": str(_hpa_value(scale_up, "tolerance", "tolerance", 0)),
            "stabilizationWindowSeconds": int(_hpa_value(
                scale_up, "stabilization_window_seconds", "stabilizationWindowSeconds", 0
            )),
            "policies": [{
                "type": "Pods",
                "value": int(_hpa_value(scale_up, "max_pods", "maxPods", 2)),
                "periodSeconds": int(_hpa_value(scale_up, "period_seconds", "periodSeconds", 60)),
            }],
        }
        if scale_down:
            behavior["scaleDown"] = {
                "stabilizationWindowSeconds": int(_hpa_value(
                    scale_down, "stabilization_window_seconds", "stabilizationWindowSeconds",
                    behavior["scaleDown"]["stabilizationWindowSeconds"],
                )),
                "policies": [{
                    "type": "Pods",
                    "value": int(_hpa_value(scale_down, "max_pods", "maxPods", 1)),
                    "periodSeconds": int(_hpa_value(scale_down, "period_seconds", "periodSeconds", 60)),
                }],
            }
    triggers = []
    annotations = {}
    if cpu_enabled:
        cpu = _hpa(name, namespace, values)["spec"]["metrics"][0]
        resource = cpu.get("containerResource") or cpu["resource"]
        metadata = {"value": str(resource["target"]["averageUtilization"])}
        if cpu["type"] == "ContainerResource":
            metadata["containerName"] = resource["container"]
        triggers.append({"type": "cpu", "metricType": "Utilization", "metadata": metadata})
    for settings in active:
        triggers.append(_prometheus_cpu_trigger(name, namespace, settings, resources, metrics_url, startup_grace))
        if (str(settings.get("source", "")).strip().lower() == "thread_stats_excluding_jit"
                and settings.get("query_mode") != "rate_only"):
            annotations["ckc.dev/cpu-startup-grace-period"] = startup_grace
    minimum = int(_hpa_value(values, "min_replicas", "minReplicas", 1))
    maximum = int(_hpa_value(values, "max_replicas", "maxReplicas", 1))
    fallback_spec = {}
    if fallback is not None:
        if not isinstance(fallback, Mapping):
            raise ValueError("KEDA fallback must be an object")
        failures = _hpa_value(fallback, "failure_threshold", "failureThreshold", None)
        replicas = fallback.get("replicas")
        mode = fallback.get("behavior", "static")
        if type(failures) is not int or failures < 0:
            raise ValueError("KEDA fallback failureThreshold must be a non-negative integer")
        if type(replicas) is not int or not max(1, minimum) <= replicas <= maximum:
            raise ValueError("KEDA fallback replicas must be within the configured replica limits")
        if mode not in {"static", "currentReplicas", "currentReplicasIfHigher", "currentReplicasIfLower"}:
            raise ValueError(f"Unknown KEDA fallback behavior: {mode!r}")
        fallback_spec = {"fallback": {"failureThreshold": failures, "replicas": replicas, "behavior": mode}}
    return {
        "apiVersion": "keda.sh/v1alpha1",
        "kind": "ScaledObject",
        "metadata": {
            **_metadata(name, namespace, {
                "ckc.dev/component": "application",
                **({"ckc.dev/thread-stats-autoscaling": "true"} if annotations else {}),
            }),
            **({"annotations": annotations} if annotations else {}),
        },
        "spec": {
            "scaleTargetRef": {"name": name},
            "pollingInterval": int(_hpa_value(hot_pod, "polling_interval_seconds", "pollingIntervalSeconds", 15)),
            "minReplicaCount": minimum,
            "maxReplicaCount": maximum,
            "advanced": {"horizontalPodAutoscalerConfig": {"behavior": behavior}},
            "triggers": triggers,
            **fallback_spec,
        },
    }


def _topic_autoscaler(
    name: str,
    namespace: str,
    values: Mapping[str, Any],
    *,
    topic: str,
    group: str,
    kafka_bootstrap: str,
    kafka_tls: bool,
    resources: Mapping[str, Any],
    metrics_url: str | None,
) -> dict[str, Any] | None:
    autoscaler = _cpu_autoscaler(name, namespace, values, resources, metrics_url)
    if autoscaler is None:
        return None
    kafka_lag = values.get("kafka_lag") or values.get("kafkaLag") or {}
    if not kafka_lag or not kafka_lag.get("enabled", True):
        return autoscaler
    if not kafka_bootstrap:
        raise ValueError("KEDA Kafka lag autoscaling requires Kafka bootstrap servers")
    lag_threshold = int(_hpa_value(kafka_lag, "lag_threshold", "lagThreshold", 1000))
    activation_lag_threshold = int(_hpa_value(
        kafka_lag, "activation_lag_threshold", "activationLagThreshold", 0
    ))
    if lag_threshold < 1:
        raise ValueError("KEDA Kafka lagThreshold must be a positive integer")
    if activation_lag_threshold < 0:
        raise ValueError("KEDA Kafka activationLagThreshold must not be negative")
    offset_reset_policy = str(_hpa_value(
        kafka_lag, "offset_reset_policy", "offsetResetPolicy", "latest"
    ))
    if offset_reset_policy not in {"earliest", "latest"}:
        raise ValueError("KEDA Kafka offsetResetPolicy must be earliest or latest")
    lag_trigger = {
        "type": "kafka",
        "name": "consumer-lag",
        "metricType": "AverageValue",
        "metadata": {
            "bootstrapServers": kafka_bootstrap,
            "consumerGroup": group,
            "topic": topic,
            "lagThreshold": str(lag_threshold),
            "activationLagThreshold": str(activation_lag_threshold),
            "offsetResetPolicy": offset_reset_policy,
            "allowIdleConsumers": "false",
            "fullMetadata": "false",
            **({"tls": "enable"} if kafka_tls else {}),
        },
    }
    if autoscaler["kind"] == "ScaledObject":
        autoscaler["spec"]["triggers"].append(lag_trigger)
        return autoscaler

    # Preserve the original scaling policies for Kafka lag with built-in CPU.
    if uses_kubernetes_scaling_policy(values):
        behavior = _default_hpa_behavior(values)
    else:
        scale_up = values.get("scale_up") or values.get("scaleUp") or {}
        scale_down = values.get("scale_down") or values.get("scaleDown") or {}
        behavior = {
            "scaleUp": {
                "stabilizationWindowSeconds": int(
                    _hpa_value(scale_up, "stabilization_window_seconds", "stabilizationWindowSeconds", 30)
                ),
                "policies": [{
                    "type": "Pods",
                    "value": int(_hpa_value(scale_up, "max_pods", "maxPods", 2)),
                    "periodSeconds": int(_hpa_value(scale_up, "period_seconds", "periodSeconds", 60)),
                }],
            },
            "scaleDown": {
                "stabilizationWindowSeconds": int(_hpa_value(
                    scale_down,
                    "stabilization_window_seconds",
                    "stabilizationWindowSeconds",
                    _hpa_value(values, "scale_down_stabilization_window_seconds", "scaleDownStabilizationWindowSeconds", 600),
                )),
                "policies": [{
                    "type": "Pods",
                    "value": int(_hpa_value(scale_down, "max_pods", "maxPods", 1)),
                    "periodSeconds": int(_hpa_value(scale_down, "period_seconds", "periodSeconds", 300)),
                }],
            },
        }
    return {
        "apiVersion": "keda.sh/v1alpha1",
        "kind": "ScaledObject",
        "metadata": _metadata(name, namespace, {"ckc.dev/component": "application"}),
        "spec": {
            "scaleTargetRef": {"name": name},
            "minReplicaCount": int(_hpa_value(values, "min_replicas", "minReplicas", 1)),
            "maxReplicaCount": int(_hpa_value(values, "max_replicas", "maxReplicas", 1)),
            "advanced": {"horizontalPodAutoscalerConfig": {"behavior": behavior}},
            "triggers": [
                {
                    "type": "cpu",
                    "metricType": "Utilization",
                    "metadata": {"value": str(int(_hpa_value(
                        values, "target_cpu_utilization_percentage", "targetCPUUtilizationPercentage", 70
                    )))},
                },
                lag_trigger,
            ],
        },
    }


def _deployment(
    *,
    name: str,
    namespace: str,
    container_name: str,
    image: str,
    pull_policy: str,
    replicas: int,
    run_id: str,
    profile: str,
    environment: Mapping[str, Any],
    resources: Mapping[str, Any] | None = None,
    packet_capture: bool = False,
    network_counters: bool = False,
    kafka_network_exporter_image: str = "ckc-perf/kafka-network-exporter:latest",
    kafka_ports: tuple[int, ...] = (),
    probes: Mapping[str, Any] | None = None,
    test_definition: str = "canonical",
    node_selector: Mapping[str, str] | None = None,
    tolerations: tuple[Mapping[str, str], ...] = (),
    extra_labels: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    labels = {"app.kubernetes.io/name": name, **dict(extra_labels or {})}
    pod_labels = {
        **labels,
        "ckc.dev/test-run-id": run_id,
        "ckc.dev/profile": profile,
        "ckc_run_id": run_id,
        "ckc_profile": profile,
        "ckc_test_definition": test_definition,
    }
    container: dict[str, Any] = {
        "name": container_name,
        "image": image,
        "imagePullPolicy": pull_policy,
        "ports": [{"containerPort": 8080}],
        "env": _environment_entries(environment),
    }
    if resources:
        container["resources"] = copy.deepcopy(dict(resources))
    if probes:
        for probe_name, health_path in (
            ("readiness", "/actuator/health/readiness"),
            ("liveness", "/actuator/health/liveness"),
            ("startup", "/actuator/health"),
        ):
            probe = probes.get(probe_name)
            if not isinstance(probe, dict) or (probe_name == "startup" and not probe.get("enabled")):
                continue
            container[f"{probe_name}Probe"] = {
                "httpGet": {"path": health_path, "port": 8080},
                **{
                    destination: int(probe[source])
                    for source, destination in (
                        ("initialDelaySeconds", "initialDelaySeconds"),
                        ("periodSeconds", "periodSeconds"),
                        ("timeoutSeconds", "timeoutSeconds"),
                        ("failureThreshold", "failureThreshold"),
                    )
                    if source in probe
                },
            }
    pod_spec: dict[str, Any] = {
        "topologySpreadConstraints": [{
            "maxSkew": 1,
            "topologyKey": "kubernetes.io/hostname",
            "whenUnsatisfiable": "ScheduleAnyway",
            "labelSelector": {"matchLabels": labels},
        }],
        "containers": [container],
    }
    if node_selector:
        pod_spec["nodeSelector"] = dict(node_selector)
    if tolerations:
        pod_spec["tolerations"] = [dict(item) for item in tolerations]
    if packet_capture:
        container["securityContext"] = {
            "allowPrivilegeEscalation": False,
            "capabilities": {"add": ["NET_RAW"], "drop": ["ALL"]},
        }
    if packet_capture:
        container["volumeMounts"] = [{"name": "packet-captures", "mountPath": "/captures"}]
        pod_spec["volumes"] = [{"name": "packet-captures", "emptyDir": {"sizeLimit": "256Mi"}}]
    if network_counters:
        pod_spec["initContainers"] = [_kafka_network_exporter(kafka_network_exporter_image, pull_policy, kafka_ports)]
    return {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": _metadata(name, namespace, labels),
        "spec": {
            "replicas": replicas,
            "selector": {"matchLabels": labels},
            "template": {"metadata": {"labels": pod_labels}, "spec": pod_spec},
        },
    }


def _kafka_network_exporter(image: str, pull_policy: str, ports: tuple[int, ...]) -> dict[str, Any]:
    return {
        "name": "kafka-network-exporter", "image": image, "imagePullPolicy": pull_policy,
        "restartPolicy": "Always", "args": ["--ports", ",".join(str(port) for port in ports), "--redis-ports", "6379", "--http-ports", str(STUB_SERVICE_PORT)],
        "ports": [{"name": "kafka-network", "containerPort": 9406}],
        "resources": {"requests": {"cpu": "5m", "memory": "32Mi"}, "limits": {"cpu": "50m", "memory": "64Mi"}},
        "securityContext": {"allowPrivilegeEscalation": False, "capabilities": {"add": ["NET_ADMIN"], "drop": ["ALL"]}},
        "startupProbe": {"httpGet": {"path": "/healthz", "port": 9406}, "periodSeconds": 1, "failureThreshold": 30},
    }


def _kafka_ports(bootstrap: str) -> tuple[int, ...]:
    ports: set[int] = set()
    for endpoint in bootstrap.split(","):
        candidate = endpoint.strip().rsplit(":", 1)
        if len(candidate) == 2 and candidate[1].isdigit(): ports.add(int(candidate[1]))
    if not ports: raise ValueError("Kafka bootstrap must contain port numbers for network exporter")
    return tuple(sorted(ports))


def _warmup_kafka_manifests(
    configuration: Mapping[str, Any],
    bindings: DeploymentBindings,
) -> list[dict[str, Any]]:
    labels = {
        "app.kubernetes.io/name": WARMUP_KAFKA_SERVICE,
        "ckc.dev/component": "warmup-kafka",
    }
    pod_labels = {
        **labels,
        "ckc.dev/test-run-id": bindings.run_id,
        "ckc.dev/profile": "warmup-kafka",
        "ckc_run_id": bindings.run_id,
        "ckc_profile": "warmup-kafka",
        "ckc_test_definition": bindings.test_definition,
    }
    placement = str(configuration.get("placement") or "application")
    node_selector, tolerations = {
        "application": (bindings.application_node_selector, bindings.application_tolerations),
        "support": (bindings.support_node_selector, ()),
        "warmup": (bindings.warmup_node_selector, bindings.warmup_tolerations),
    }[placement]
    if placement == "warmup" and (not node_selector or not tolerations):
        raise ValueError("Dedicated warm-up placement requires node selector and tolerations")
    heap = str(configuration.get("heap") or "512Mi")
    jvm_heap = heap.removesuffix("Mi") + "m" if heap.endswith("Mi") else heap.removesuffix("Gi") + "g"
    bootstrap_timeout = int(configuration.get("bootstrap_timeout_seconds") or 120)
    bootstrap_backoff = int(configuration.get("bootstrap_backoff_seconds") or 2)
    operation_timeout = int(configuration.get("operation_timeout_seconds") or 10)
    prewarm_timeout = int(configuration.get("prewarm_timeout_seconds") or 180)
    topics = ",".join(str(topic) for topic in (configuration.get("topics") or []))
    container = {
        "name": "kafka",
        "image": bindings.warmup_kafka_image,
        "imagePullPolicy": bindings.image_pull_policy,
        "ports": [
            {"name": "kafka", "containerPort": WARMUP_KAFKA_PORT},
            {"name": "internal", "containerPort": 19092},
            {"name": "controller", "containerPort": 9093},
            {"name": "metrics", "containerPort": 9404},
        ],
        # The shared image adds the GC flags and agent at broker launch, after storage setup.
        "env": _environment_entries({
            "CLUSTER_ID": "M8gW-iVjQkGqC1rH0vM4xA",
            "KAFKA_NODE_ID": 1,
            "KAFKA_PROCESS_ROLES": "broker,controller",
            "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
            "KAFKA_LISTENERS": "INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:9093",
            "KAFKA_ADVERTISED_LISTENERS": (
                f"INTERNAL://localhost:19092,EXTERNAL://{WARMUP_KAFKA_SERVICE}:9092"
            ),
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": (
                "INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT"
            ),
            "KAFKA_INTER_BROKER_LISTENER_NAME": "INTERNAL",
            "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
            "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
            "KAFKA_NUM_PARTITIONS": 1,
            "KAFKA_DEFAULT_REPLICATION_FACTOR": 1,
            "KAFKA_MIN_INSYNC_REPLICAS": 1,
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": 1,
            "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS": 1,
            "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": 1,
            "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": 1,
            "KAFKA_LOG_RETENTION_MS": int(configuration.get("retention_ms") or 600_000),
            "KAFKA_LOG_SEGMENT_MS": 60_000,
            "KAFKA_LOG_DIRS": "/var/lib/kafka/data",
            "KAFKA_HEAP_OPTS": f"-Xms{jvm_heap} -Xmx{jvm_heap}",
            "KAFKA_BOOTSTRAP_TOPICS": topics,
            "KAFKA_BOOTSTRAP_TIMEOUT_SECONDS": bootstrap_timeout,
            "KAFKA_BOOTSTRAP_BACKOFF_SECONDS": bootstrap_backoff,
            "KAFKA_OPERATION_TIMEOUT_SECONDS": operation_timeout,
            "KAFKA_PREWARM_TIMEOUT_SECONDS": prewarm_timeout,
            "KAFKA_READINESS_TIMEOUT_SECONDS": 1,
        }),
        "resources": copy.deepcopy(configuration.get("resources") or {}),
        "readinessProbe": {
            "exec": {"command": ["/opt/ckc-warmup-kafka/bin/readiness.sh"]},
            "periodSeconds": 2,
            "timeoutSeconds": 2,
            "failureThreshold": 2,
        },
        "volumeMounts": [{"name": "data", "mountPath": "/var/lib/kafka/data"}],
    }
    pod_spec: dict[str, Any] = {
        "securityContext": {"fsGroup": 1000, "fsGroupChangePolicy": "OnRootMismatch"},
        "containers": [container],
        "volumes": [{"name": "data", "emptyDir": {}}],
    }
    shutdown = configuration.get("coordinated_shutdown")
    if shutdown is not None:
        container["env"].append({
            "name": "CKC_WARMUP_POD_IP",
            "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}},
        })
        container["env"].extend(_environment_entries({
            "KAFKA_BROKER_LIFECYCLE_TOPIC": WARMUP_KAFKA_LIFECYCLE_TOPIC,
            "KAFKA_DRAIN_TIMEOUT_SECONDS": shutdown["drain_timeout_seconds"],
            "KAFKA_SHUTDOWN_TIMEOUT_SECONDS": shutdown["kafka_shutdown_timeout_seconds"],
            "KAFKA_TERMINATION_GRACE_PERIOD_SECONDS": shutdown["termination_grace_period_seconds"],
        }))
        pod_spec["terminationGracePeriodSeconds"] = shutdown["termination_grace_period_seconds"]
    if node_selector:
        pod_spec["nodeSelector"] = dict(node_selector)
    if tolerations:
        pod_spec["tolerations"] = [dict(item) for item in tolerations]
    deployment = {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": _metadata(WARMUP_KAFKA_SERVICE, bindings.application_namespace, labels),
        "spec": {
            "replicas": 1,
            "strategy": {"type": "Recreate"},
            "selector": {"matchLabels": labels},
            "template": {"metadata": {"labels": pod_labels}, "spec": pod_spec},
        },
    }
    service = {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": _metadata(WARMUP_KAFKA_SERVICE, bindings.application_namespace, labels),
        "spec": {
            "selector": {"app.kubernetes.io/name": WARMUP_KAFKA_SERVICE},
            "ports": [{"name": "kafka", "port": WARMUP_KAFKA_PORT, "targetPort": WARMUP_KAFKA_PORT}],
        },
    }
    if shutdown is not None:
        service["spec"]["publishNotReadyAddresses"] = True
    return [deployment, service]


def render_project_manifests(plan: Mapping[str, Any], bindings: DeploymentBindings) -> list[dict[str, Any]]:
    application = plan["application"]
    values = application.get("generated_values") or {}
    configuration = application.get("configuration") or {}
    runtime = application.get("runtime") or {}
    profile = str(plan["target"]["implementation"])
    network_counters_enabled = bool(((plan["target"].get("observability") or {}).get("kafka_network_counters") or {}).get("enabled", True))
    kafka_ports = _kafka_ports(bindings.kafka_bootstrap) if network_counters_enabled else ()
    computed_env = {
        GENERATED_ENV_NAMES[key]: value
        for key, value in (values.get("env") or {}).items()
        if key in GENERATED_ENV_NAMES and value not in (None, "")
    }
    workload_load = (plan.get("workload") or {}).get("load") or {}
    workload_stubs = (plan.get("workload") or {}).get("stubs") or {}
    stub_deployment = workload_stubs.get("deployment") or {}
    computed_env.setdefault(
        "KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS",
        str(workload_load.get("kafka_consumer_max_poll_interval_ms", 1_800_000)),
    )
    computed_env.update({
        "EXPERIMENT_TARGET_NAME": str(plan["target"]["name"]),
        "KAFKA_ENABLED": "true",
        "DEMO_KAFKA_ENABLED": "true",
        "DEMO_KAFKA_BOOTSTRAP_SERVERS": bindings.kafka_bootstrap,
        "DEMO_KAFKA_SECURITY_PROTOCOL": bindings.kafka_security_protocol,
        "DEMO_KAFKA_SSL_TRUSTSTORE_CERTIFICATES": bindings.kafka_ssl_truststore_certificates,
        "KAFKA_BOOTSTRAP_SERVERS": bindings.kafka_bootstrap,
        "GROUP_ID": "ckc-demo",
        "SPRING_DATA_REDIS_HOST": bindings.redis_host,
        "SPRING_DATA_REDIS_PORT": 6379,
        "AUDIT_TCP_HOST": bindings.audit_host,
        "AUDIT_TCP_PORT": bindings.audit_port,
        "AUDIT_RUN_ID": bindings.run_id,
        "MODEL_BASE_URL": f"http://ckc-demo-stubs:{STUB_SERVICE_PORT}",
        "ETA_MODEL_BASE_URL": f"http://ckc-eta-stub:{STUB_SERVICE_PORT}",
        "FLAVOUR_MODEL_BASE_URL": f"http://ckc-flavour-stub:{STUB_SERVICE_PORT}",
        "REGISTRY_BASE_URL": f"http://ckc-registry-stub:{STUB_SERVICE_PORT}",
        "MODEL_HTTP_CLIENT": computed_env.get("MODEL_HTTP_CLIENT", "ARMERIA"),
        "MODEL_SYNC_HTTP_CLIENT": computed_env.get("MODEL_SYNC_HTTP_CLIENT", "ARMERIA"),
        "MODEL_DISTRIBUTE_STUB_REQUESTS": "true",
    })
    runtime_env = copy.deepcopy(runtime.get("env") or {})
    computed_env.update(runtime_env)
    if profile == "ckc-spring-boot" and all(
        str(computed_env.get(key, True)).lower() == "true" for key in ("CKC_ENABLED", "CKC_HEALTH_ENABLED")
    ):
        computed_env.setdefault("MANAGEMENT_ENDPOINT_HEALTH_GROUP_READINESS_INCLUDE", "readinessState,ckc")
    sync_profiles = {
        "spring-kafka", "spring-kafka-thread-pool", "spring-kafka-virtual-thread-pool",
        "confluent-parallel", "ckc-sync",
    }
    active_client_setting = "MODEL_SYNC_HTTP_CLIENT" if profile in sync_profiles else "MODEL_HTTP_CLIENT"
    if str(computed_env[active_client_setting]).upper() == "JDK":
        # The JDK client does not select a headless Service endpoint per request.
        # Preserve the ClusterIP balancer for profiles using that client.
        for url_name in ("ETA_MODEL_BASE_URL", "FLAVOUR_MODEL_BASE_URL", "REGISTRY_BASE_URL"):
            if url_name not in runtime_env:
                computed_env[url_name] = computed_env["MODEL_BASE_URL"]
        computed_env["MODEL_DISTRIBUTE_STUB_REQUESTS"] = "false"
    warmup_kafka = ((plan.get("environment") or {}).get("warmup_kafka") or {})
    warmup_enabled = traffic_warmup_enabled(profile, runtime_env, warmup_kafka)
    dedicated_transport = warmup_kafka.get("enabled") and warmup_enabled
    if warmup_kafka.get("enabled") or "TRAFFIC_WARMUP_ENABLED" in runtime_env:
        computed_env["TRAFFIC_WARMUP_ENABLED"] = str(warmup_enabled).lower()
    aws_warmup = warmup_enabled and (plan.get("experiment") or {}).get("environment") == "aws"
    if aws_warmup:
        computed_env.setdefault("TRAFFIC_WARMUP_NAMESPACE", bindings.run_id)
        computed_env.setdefault("TRAFFIC_WARMUP_CONTROL_TOPIC", WARMUP_KAFKA_CONTROL_TOPIC)
    if dedicated_transport:
        warmup_bootstrap = f"{WARMUP_KAFKA_SERVICE}:{WARMUP_KAFKA_PORT}"
        computed_env.update({
            "TRAFFIC_WARMUP_CONTROL_KAFKA_BOOTSTRAP_SERVERS": warmup_bootstrap,
            "TRAFFIC_WARMUP_CONTROL_KAFKA_SECURITY_PROTOCOL": "PLAINTEXT",
            "TRAFFIC_WARMUP_DESTINATION_KAFKA_BOOTSTRAP_SERVERS": warmup_bootstrap,
            "TRAFFIC_WARMUP_DESTINATION_KAFKA_SECURITY_PROTOCOL": "PLAINTEXT",
        })
        if warmup_kafka.get("coordinated_shutdown") is not None:
            computed_env["TRAFFIC_WARMUP_BROKER_LIFECYCLE_TOPIC"] = WARMUP_KAFKA_LIFECYCLE_TOPIC
    elif aws_warmup:
        endpoint_algorithm = bindings.kafka_ssl_endpoint_identification_algorithm
        for connection in ("CONTROL", "DESTINATION"):
            prefix = f"TRAFFIC_WARMUP_{connection}_KAFKA_"
            computed_env.update({
                f"{prefix}BOOTSTRAP_SERVERS": bindings.kafka_bootstrap,
                f"{prefix}SECURITY_PROTOCOL": bindings.kafka_security_protocol,
                f"{prefix}SSL_TRUSTSTORE_CERTIFICATES": bindings.kafka_ssl_truststore_certificates,
                f"{prefix}SSL_ENDPOINT_IDENTIFICATION_ALGORITHM": (
                    "https" if endpoint_algorithm is None else endpoint_algorithm
                ),
            })
    if bindings.kafka_ssl_endpoint_identification_algorithm is not None:
        computed_env["DEMO_KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM"] = bindings.kafka_ssl_endpoint_identification_algorithm
    replicas = int(values.get("replicaCount", configuration.get("replicas", 1)))
    resources = values.get("resources") or configuration.get("resources") or {}
    persistent_stubs = _deployment(
        name="ckc-demo-stubs",
        namespace=bindings.application_namespace,
        container_name="demo-stubs",
        image=bindings.stubs_image,
        pull_policy=bindings.image_pull_policy,
        replicas=int(stub_deployment.get("replicas", 1)),
        # Stubs are lab-scoped dependencies. Target identifiers in their pod
        # template would force a rollout before every target.
        run_id="shared",
        profile="stubs",
        environment={
            "PORT": STUB_SERVICE_PORT,
            "REDIS_HOST": bindings.redis_host,
            "REDIS_PORT": 6379,
            "STUB_WORKERS": int(stub_deployment.get("workers", 4)),
        },
        resources=stub_deployment.get("resources") or {},
        test_definition="shared",
        node_selector=bindings.support_node_selector,
    )
    # Do not add this label to the Deployment selector: older lab deployments
    # use only app.kubernetes.io/name and Kubernetes selectors are immutable.
    persistent_stubs["metadata"]["labels"]["ckc.dev/component"] = "stubs"
    persistent_stubs["spec"]["template"]["metadata"]["labels"]["ckc.dev/component"] = "stubs"
    stub_container = persistent_stubs["spec"]["template"]["spec"]["containers"][0]
    stub_container["ports"] = [{"name": "http", "containerPort": STUB_SERVICE_PORT}]
    stub_container["startupProbe"] = {
        "httpGet": {"path": "/health", "port": STUB_SERVICE_PORT},
        "periodSeconds": 1,
        "timeoutSeconds": 1,
        "failureThreshold": 60,
    }
    stub_container["readinessProbe"] = {
        "httpGet": {"path": "/health", "port": STUB_SERVICE_PORT},
        "periodSeconds": 2,
        "timeoutSeconds": 1,
        "failureThreshold": 3,
    }
    manifests: list[dict[str, Any]] = [
        persistent_stubs,
        {
            "apiVersion": "v1", "kind": "Service",
            "metadata": _metadata("ckc-demo-stubs", bindings.application_namespace, {"ckc.dev/component": "stubs"}),
            "spec": {"selector": {"app.kubernetes.io/name": "ckc-demo-stubs"}, "ports": [{"name": "http", "port": STUB_SERVICE_PORT, "targetPort": STUB_SERVICE_PORT}]},
        },
    ]
    for service_name in ("ckc-eta-stub", "ckc-flavour-stub", "ckc-registry-stub"):
        manifests.append({
            "apiVersion": "v1", "kind": "Service",
            "metadata": _metadata(service_name, bindings.application_namespace, {"ckc.dev/component": "stubs"}),
            "spec": {
                "clusterIP": "None",
                "selector": {"app.kubernetes.io/name": "ckc-demo-stubs"},
                "ports": [{"name": "http", "port": STUB_SERVICE_PORT, "targetPort": STUB_SERVICE_PORT}],
            },
        })
    if dedicated_transport:
        manifests[0:0] = _warmup_kafka_manifests(warmup_kafka, bindings)
    probes = values.get("probes") or {
        "readiness": {"initialDelaySeconds": 15, "periodSeconds": 10, "timeoutSeconds": 1, "failureThreshold": 3},
        "liveness": {"initialDelaySeconds": 30, "periodSeconds": 15, "timeoutSeconds": 1, "failureThreshold": 3},
    }
    if "readiness_initial_delay_seconds" in configuration:
        probes = copy.deepcopy(probes)
        probes.setdefault("readiness", {})["initialDelaySeconds"] = configuration["readiness_initial_delay_seconds"]
    deployment_mode = str(configuration.get("deployment_mode") or "combined")
    if deployment_mode == "combined":
        manifests.extend([
            _deployment(
                name="ckc-demo", namespace=bindings.application_namespace, container_name="demo",
                image=bindings.application_image, pull_policy=bindings.image_pull_policy, replicas=replicas,
                run_id=bindings.run_id, profile=profile, environment=computed_env, resources=resources,
                packet_capture=bindings.packet_capture_enabled, network_counters=network_counters_enabled, kafka_network_exporter_image=bindings.kafka_network_exporter_image, kafka_ports=kafka_ports, probes=probes,
                test_definition=bindings.test_definition, node_selector=bindings.application_node_selector,
                tolerations=bindings.application_tolerations,
                extra_labels={"ckc.dev/component": "application", "ckc.dev/workload": "combined"},
            ),
            {
                "apiVersion": "v1", "kind": "Service",
                "metadata": _metadata("ckc-demo", bindings.application_namespace, {"ckc.dev/component": "application"}),
                "spec": {
                    "selector": {"app.kubernetes.io/name": "ckc-demo"},
                    "type": bindings.application_service_type,
                    "ports": [{"name": "http", "port": 8080, "targetPort": 8080,
                               **({"nodePort": bindings.application_node_port} if bindings.application_node_port else {})}],
                },
            },
        ])
        hpa_values = copy.deepcopy(configuration.get("hpa") or {})
        hpa_values.update(values.get("hpa") or {})
        application_hpa = _cpu_autoscaler(
            "ckc-demo",
            bindings.application_namespace,
            hpa_values,
            resources,
            bindings.autoscaling_metrics_url,
        )
        if application_hpa:
            manifests.append(application_hpa)
    else:
        topics = {
            str(topic.get("name")): str(topic.get("kafka_topic") or topic.get("topic") or "")
            for topic in ((application.get("planner") or {}).get("topics") or [])
        }
        workloads = configuration.get("workloads") or {}
        consumer_switches = {
            "order": "ORDER_CONSUMER",
            "batch": "BATCH_CONSUMER",
            "telemetry": "TELEMETRY_CONSUMER",
        }
        for workload_name in ("order", "batch", "telemetry"):
            workload = workloads[workload_name]
            deployment_name = f"ckc-demo-{workload_name}"
            group_id = str(workload.get("group_id") or deployment_name)
            workload_environment = dict(computed_env)
            for candidate, prefix in consumer_switches.items():
                workload_environment[f"{prefix}_ENABLED"] = candidate == workload_name
                workload_environment[f"{prefix}_GROUP_ID"] = (
                    group_id if candidate == workload_name else f"disabled-{deployment_name}-{candidate}"
                )
            workload_environment["GROUP_ID"] = group_id
            workload_labels = {"ckc.dev/component": "application", "ckc.dev/workload": workload_name}
            manifests.extend([
                _deployment(
                    name=deployment_name, namespace=bindings.application_namespace, container_name="demo",
                    image=bindings.application_image, pull_policy=bindings.image_pull_policy,
                    replicas=int(workload.get("replicas", 1)), run_id=bindings.run_id, profile=profile,
                    environment=workload_environment, resources=workload.get("resources") or resources,
                    packet_capture=bindings.packet_capture_enabled, network_counters=network_counters_enabled, kafka_network_exporter_image=bindings.kafka_network_exporter_image, kafka_ports=kafka_ports, probes=probes,
                    test_definition=bindings.test_definition, node_selector=bindings.application_node_selector,
                    tolerations=bindings.application_tolerations, extra_labels=workload_labels,
                ),
                {
                    "apiVersion": "v1", "kind": "Service",
                    "metadata": _metadata(deployment_name, bindings.application_namespace, workload_labels),
                    "spec": {"selector": {"app.kubernetes.io/name": deployment_name},
                             "ports": [{"name": "http", "port": 8080, "targetPort": 8080}]},
                },
            ])
            topic = topics.get(workload_name)
            if not topic:
                raise ValueError(f"Deployment plan does not contain the Kafka topic for {workload_name}")
            autoscaler = _topic_autoscaler(
                deployment_name, bindings.application_namespace, workload.get("hpa") or {},
                topic=topic,
                group=group_id,
                resources=workload.get("resources") or resources,
                metrics_url=bindings.autoscaling_metrics_url,
                kafka_bootstrap=bindings.kafka_bootstrap,
                kafka_tls=bindings.kafka_security_protocol.strip().upper() in {"SSL", "SASL_SSL"},
            )
            if autoscaler:
                manifests.append(autoscaler)
        manifests.append({
            "apiVersion": "v1", "kind": "Service",
            "metadata": _metadata("ckc-demo", bindings.application_namespace, {"ckc.dev/component": "application"}),
            "spec": {
                "selector": {"app.kubernetes.io/name": "ckc-demo-order"},
                "type": bindings.application_service_type,
                "ports": [{"name": "http", "port": 8080, "targetPort": 8080,
                           **({"nodePort": bindings.application_node_port} if bindings.application_node_port else {})}],
            },
        })
    workload = plan["workload"]
    manifests.extend([
        {
            "apiVersion": "v1", "kind": "ConfigMap",
            "metadata": _metadata("ckc-experiment-workload", bindings.load_test_namespace),
            "data": {"workload.yaml": yaml.safe_dump(workload, sort_keys=False)},
        },
        _load_test_job(plan, bindings),
    ])
    return manifests


def _load_test_job(plan: Mapping[str, Any], bindings: DeploymentBindings) -> dict[str, Any]:
    load = plan["workload"]["load"]
    network_counters_enabled = bool(((plan["target"].get("observability") or {}).get("kafka_network_counters") or {}).get("enabled", True))
    kafka_ports = _kafka_ports(bindings.kafka_bootstrap) if network_counters_enabled else ()
    shards = int(load.get("shards", 1))
    defaults = {
        "base_tps": 10000,
        "order_event_percent": 40,
        "batch_event_percent": 20,
        "cauldron_telemetry_percent": 40,
        "load_profile": "0 -> (60s, warmup) -> 100 -> (120s, maximum) -> 100 -> (30s, cool-down) -> 0",
        "cauldron_count": 32,
        "min_orders_per_batch": 3,
        "max_orders_per_batch": 8,
        "min_brewing_steps": 5,
        "max_brewing_steps": 10,
        "brewing_step_burst_every": 1,
        "min_brewing_step_burst": 5,
        "max_brewing_step_burst": 10,
        "max_burst": 1000,
        "stats_log_interval_seconds": 30,
        "diagnostics_blob_size": 512,
        "telemetry_source_mode": "ACTIVE_BATCHES",
        "telemetry_publish_interval_seconds": 5,
        "publish_enabled": True,
        "audit_log_enabled": True,
        "workers": "",
    }
    for key in LOAD_ENV_NAMES:
        defaults.setdefault(key, "")
    environment = {
        **{
            environment_name: load.get(key, defaults[key])
            for key, environment_name in LOAD_ENV_NAMES.items()
            if key in load or key in defaults
        },
        "BOOTSTRAP_SERVERS": bindings.kafka_bootstrap,
        "KAFKA_SECURITY_PROTOCOL": bindings.kafka_security_protocol,
        "KAFKA_SSL_TRUSTSTORE_CERTIFICATES": bindings.kafka_ssl_truststore_certificates,
        "TOTAL_SHARDS": shards,
        "TEST_RUN_ID": bindings.run_id,
        "AUDIT_TCP_HOST": bindings.audit_host,
        "AUDIT_TCP_PORT": bindings.audit_port,
    }
    producer_capacity = load.get("producer_capacity_tps") or {}
    environment.update({
        "ORDER_TPS_PER_PRODUCER": producer_capacity.get("order", 1000),
        "BATCH_TPS_PER_PRODUCER": producer_capacity.get("batch", 1000),
        "CAULDRON_TELEMETRY_TPS_PER_PRODUCER": producer_capacity.get("telemetry", 1000),
    })
    environment.update(copy.deepcopy(dict(bindings.load_test_environment or {})))
    if bindings.kafka_ssl_endpoint_identification_algorithm is not None:
        environment["KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM"] = bindings.kafka_ssl_endpoint_identification_algorithm
    if bindings.started_at:
        environment["TEST_RUN_STARTED_AT"] = bindings.started_at
    container: dict[str, Any] = {
        "name": "load-test",
        "image": bindings.load_test_image,
        "imagePullPolicy": bindings.image_pull_policy,
        "ports": [{"name": "metrics", "containerPort": 9405}],
        "env": _environment_entries(environment),
    }
    # Each indexed-Job retry receives a distinct pod UID. The load generator
    # uses it as its attempt identity when emitting lifecycle evidence.
    container["env"].append({
        "name": "POD_UID",
        "valueFrom": {"fieldRef": {"fieldPath": "metadata.uid"}},
    })
    resource_values: dict[str, dict[str, Any]] = {}
    if any(load.get(key) is not None for key in ("cpu_request", "memory_request", "cpu_limit", "memory_limit")):
        resource_values = {
            "requests": {
                "cpu": load.get("cpu_request"),
                "memory": load.get("memory_request"),
            },
            "limits": {
                "cpu": load.get("cpu_limit"),
                "memory": load.get("memory_limit"),
            },
        }
    resources = {
        group: {key: value for key, value in entries.items() if value not in (None, "")}
        for group, entries in resource_values.items()
    }
    resources = {group: entries for group, entries in resources.items() if entries}
    if resources:
        container["resources"] = resources
    if bindings.packet_capture_enabled:
        container["securityContext"] = {
            "allowPrivilegeEscalation": False,
            "capabilities": {"add": ["NET_RAW"], "drop": ["ALL"]},
        }
    if bindings.packet_capture_enabled:
        container["volumeMounts"] = [{"name": "packet-captures", "mountPath": "/captures"}]
    if network_counters_enabled:
        container["lifecycle"] = {"preStop": {"exec": {"command": ["sh", "-c", "sleep 12"]}}}
    workload_labels = {
        "app.kubernetes.io/name": "ckc-load-test",
        "ckc.dev/test-run-id": bindings.run_id,
        "ckc.dev/profile": str(plan["target"]["implementation"]),
    }
    pod_spec: dict[str, Any] = {
        "restartPolicy": "Never",
        "topologySpreadConstraints": [{
            "maxSkew": 1,
            "topologyKey": "kubernetes.io/hostname",
            "whenUnsatisfiable": "ScheduleAnyway",
            "labelSelector": {"matchLabels": workload_labels},
        }],
        "containers": [container],
    }
    if bindings.load_test_node_selector:
        pod_spec["nodeSelector"] = dict(bindings.load_test_node_selector)
    if bindings.packet_capture_enabled:
        pod_spec["volumes"] = [{"name": "packet-captures", "emptyDir": {"sizeLimit": "256Mi"}}]
    if network_counters_enabled:
        pod_spec["initContainers"] = [_kafka_network_exporter(bindings.kafka_network_exporter_image, bindings.image_pull_policy, kafka_ports)]
    # Indexed Jobs append ``-<completion-index>`` to the Job name when they
    # derive each Pod hostname. Leave room for that suffix as well as keeping
    # the Job name itself within the DNS-label limit.
    completion_index_width = len(str(max(shards - 1, 0)))
    name = _bounded_dns_label(
        f"ckc-load-test-{bindings.run_id}",
        max_length=63 - completion_index_width - 1,
    )
    return {
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": _metadata(name, bindings.load_test_namespace),
        "spec": {
            "activeDeadlineSeconds": bindings.active_deadline_seconds,
            "completions": shards,
            "parallelism": shards,
            "completionMode": "Indexed",
            "backoffLimit": 0,
            "template": {
                "metadata": {"labels": workload_labels},
                "spec": pod_spec,
            },
        },
    }


def _bounded_dns_label(value: str, *, max_length: int) -> str:
    normalized = re.sub(r"[^a-z0-9-]+", "-", value.lower()).strip("-")
    if not normalized:
        raise ValueError(f"Kubernetes name is empty after normalization: {value!r}")
    if len(normalized) <= max_length:
        return normalized
    digest = hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:8]
    prefix = normalized[:max_length - len(digest) - 1].rstrip("-")
    return f"{prefix}-{digest}"


def write_project_manifests(path: Path, plan: Mapping[str, Any], bindings: DeploymentBindings) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        yaml.safe_dump_all(render_project_manifests(plan, bindings), sort_keys=False, allow_unicode=True),
        encoding="utf-8",
    )
