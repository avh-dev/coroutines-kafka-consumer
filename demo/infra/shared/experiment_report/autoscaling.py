from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from experiment_orchestration.contract import JIT_CATEGORY_PATTERN

from .model import TargetReport
from .warmup import cpu_cores


@dataclass
class Autoscaler:
    workload: str
    kind: str
    pods: str
    targets: dict[str, str]
    signal: str
    settings: dict[str, str]
    prometheus_metric: str | None = None
    resource_metric: dict[str, Any] | None = None
    external_metric: dict[str, Any] | None = None
    evidence: dict[str, Any] = field(default_factory=dict)

    @property
    def configuration_kind(self) -> str:
        return self.evidence.get("kind") or self.kind

    @property
    def configuration_label(self) -> str:
        return "HPA + KEDA" if self.configuration_kind == "KEDA" else "HPA"

    @property
    def resource_metrics(self) -> list[dict[str, Any]]:
        if not self.evidence:
            return [self.resource_metric] if self.resource_metric else []
        if self.configuration_kind == "HPA":
            return self.evidence.get("resource_metrics", [])
        if "cpu_trigger" in self.evidence:
            cpu_trigger = self.evidence["cpu_trigger"]
            return [cpu_trigger] if cpu_trigger else []
        if self.evidence.get("built_in_cpu"):
            return [{"type": "Resource", "resource": "cpu", "target_type": "Utilization"}]
        return []


# These scrape jobs provide the CPU series used by the deployment planner.
CPU_METRIC_JOBS = {
    "container_cpu_usage_seconds_total": ("kubernetes-cadvisor", "kubernetes_cadvisor"),
    "thread_stats_cpu_seconds_total": ("ckc-demo", "ckc_demo"),
    "container_start_time_seconds": ("kubernetes-cadvisor", "kubernetes_cadvisor"),
    **dict.fromkeys((
        "kube_pod_status_phase", "kube_pod_created", "kube_deployment_created",
        "kube_deployment_spec_replicas", "kube_deployment_status_replicas_ready",
    ), ("ckc-warmup-kafka-state", "ckc-workload-state")),
}
PROMQL_STRING = re.compile(r"""(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`[^`]*`)""")
PROMQL_DURATION = r"(?:[0-9]+(?:ms|[smhdwy]))+"
JIT_EXCLUSION = re.compile(
    rf'\bcategory\s*!~\s*"{re.escape(JIT_CATEGORY_PATTERN)}"|\bgroup\s*!=\s*"native-jit"'
)


def promql_settings(query: str, scrape_config: dict[str, Any]) -> dict[str, str]:
    # Mask selectors and modifiers to distinguish metric names from functions and labels.
    expression = PROMQL_STRING.sub('""', query)
    expression = re.sub(r"#[^\n]*", "", expression)
    metric_expression = re.sub(r"\{[^}]*\}|\[[^]]*\]", " ", expression)
    metric_expression = re.sub(
        r"\b(?:by|without|on|ignoring|group_left|group_right)\s*\([^)]*\)", " ", metric_expression,
    )
    metrics = sorted({
        token.group() for token in re.finditer(r"(?<![\w.:])[a-zA-Z_:][\w:]*", metric_expression)
        if token.group() not in {"and", "or", "unless", "bool", "offset", "NaN", "Inf", "group_left", "group_right"}
        and not metric_expression[token.end():].lstrip().startswith("(")
    })
    settings = {}
    if metrics:
        settings["Prometheus metrics"] = ", ".join(metrics)
    jobs = {job["job_name"]: job for job in scrape_config.get("scrape_configs", []) if job.get("job_name")}
    explicit_jobs = set(re.findall(r'\bjob\s*=\s*"([^"]+)"', query))
    if re.search(r"\bjob\s*(?:=|!=|!~)", query):
        expected_jobs = explicit_jobs if len(metrics) == 1 and len(explicit_jobs) == 1 else set()
    else:
        expected_jobs = {
            job for metric in metrics for job in CPU_METRIC_JOBS.get(metric, ()) if job in jobs
        } if metrics and all(
            any(job in jobs for job in CPU_METRIC_JOBS.get(metric, ())) for metric in metrics
        ) else set()
    default_interval = (scrape_config.get("global") or {}).get("scrape_interval")
    intervals = {
        job: jobs.get(job, {}).get("scrape_interval", default_interval) if job in jobs else None
        for job in sorted(expected_jobs)
    }
    if intervals and all(intervals.values()):
        settings["Scrape interval"] = " · ".join(f"{interval} ({job})" for job, interval in intervals.items())

    rate_windows = dict.fromkeys(re.findall(
        rf"\brate\s*\(\s*[^()]+?\[\s*({PROMQL_DURATION})\s*\]\s*\)", expression,
    ))
    if rate_windows:
        label = "CPU rate window" if metrics and all(metric in CPU_METRIC_JOBS for metric in metrics) else "Rate window"
        settings[label] = " / ".join(rate_windows)
    subqueries = re.findall(rf"\[\s*({PROMQL_DURATION})\s*:\s*({PROMQL_DURATION})?\s*\]", expression)
    if subqueries:
        windows, steps = zip(*subqueries)
        window = " / ".join(dict.fromkeys(windows))
        aggregations = set(re.findall(r"\b(\w+)_over_time\s*\(", expression))
        if len(aggregations) == 1:
            window += f" ({next(iter(aggregations))})"
        settings["Observation window"] = window
        settings["Prometheus query step"] = " / ".join(dict.fromkeys(step or "Default" for step in steps))
    return settings


def prometheus_cpu_signal(triggers: list[dict[str, Any]]) -> str | None:
    signal = None
    for trigger in triggers:
        query = trigger.get("query")
        if not query:
            continue
        metrics = promql_settings(query, {}).get("Prometheus metrics", "").split(", ")
        if "thread_stats_cpu_seconds_total" in metrics:
            if JIT_EXCLUSION.search(query):
                return "Thread Stats CPU, excluding JIT"
            return "Thread Stats CPU"
        if "container_cpu_usage_seconds_total" in metrics:
            signal = "Container CPU"
    return signal


def read_autoscaling_evidence(manifest: Path, scrape_config: dict[str, Any] | None = None) -> dict[str, Any]:
    """Keep only the autoscaling fields needed to render the saved deployment offline."""
    if not manifest.is_file():
        return {}
    result = {}
    for document in yaml.safe_load_all(manifest.read_text(encoding="utf-8")):
        if not isinstance(document, dict) or document.get("kind") not in {"HorizontalPodAutoscaler", "ScaledObject"}:
            continue
        spec = document.get("spec") or {}
        deployment = (spec.get("scaleTargetRef") or {}).get("name")
        if not deployment:
            continue
        if document["kind"] == "HorizontalPodAutoscaler":
            metrics = []
            for metric in spec.get("metrics", []):
                metric_type = metric.get("type")
                if metric_type not in {"Resource", "ContainerResource"}:
                    continue
                resource = metric.get("resource" if metric_type == "Resource" else "containerResource") or {}
                target = resource.get("target") or {}
                metrics.append({
                    "type": metric_type,
                    "resource": resource.get("name"),
                    "target_type": target.get("type"),
                    **({"container": resource.get("container")} if metric_type == "ContainerResource" else {}),
                    "utilization": target.get("averageUtilization"),
                })
            result[deployment] = {
                "kind": "HPA",
                "resource_metrics": metrics,
                "behavior": spec.get("behavior") or {},
                "min_replicas": spec.get("minReplicas"),
                "max_replicas": spec.get("maxReplicas"),
            }
        else:
            triggers = spec.get("triggers") or []
            object_metadata = document.get("metadata") or {}
            annotations = object_metadata.get("annotations") or {}
            hpa_config = (spec.get("advanced") or {}).get("horizontalPodAutoscalerConfig") or {}
            prometheus = []
            kafka = []
            cpu = None
            for index, trigger in enumerate(triggers):
                trigger_type = trigger.get("type")
                metric_type = trigger.get("metricType")
                metadata = trigger.get("metadata") or {}
                if trigger_type == "cpu":
                    cpu = {
                        "type": "ContainerResource" if metadata.get("containerName") else "Resource",
                        "resource": "cpu",
                        "target_type": metric_type,
                    }
                    if metadata.get("containerName"):
                        cpu["container"] = metadata["containerName"]
                    if metric_type == "Utilization":
                        cpu["utilization"] = metadata.get("value")
                    continue
                if trigger_type == "kafka":
                    kafka.append({
                        "name": trigger.get("name"),
                        "metric_type": metric_type or "AverageValue",
                        "threshold": metadata.get("lagThreshold"),
                        "activation_threshold": metadata.get("activationLagThreshold"),
                        "offset_reset_policy": metadata.get("offsetResetPolicy"),
                    })
                    continue
                if trigger_type != "prometheus":
                    continue
                query = metadata.get("query")
                query = query if isinstance(query, str) and query.strip() else None
                prometheus.append({
                    "name": trigger.get("name"),
                    "metric_type": metric_type or "AverageValue",
                    "hpa_metric_name": f"s{index}-prometheus",
                    "threshold": metadata.get("threshold"),
                    "activation_threshold": metadata.get("activationThreshold"),
                    "ignore_null_values": metadata.get("ignoreNullValues"),
                    "query": query,
                    "container_fallback_query": annotations.get(
                        f"ckc.dev/{trigger.get('name')}-container-fallback-query"
                    ),
                    "settings": promql_settings(query, scrape_config or {}) if query else {},
                })
            result[deployment] = {
                "kind": "KEDA",
                "behavior": hpa_config.get("behavior") or {},
                "min_replicas": spec.get("minReplicaCount"),
                "max_replicas": spec.get("maxReplicaCount"),
                "polling_interval": spec.get("pollingInterval"),
                "cpu_startup_grace_period": annotations.get("ckc.dev/cpu-startup-grace-period"),
                "fallback": spec.get("fallback"),
                "hpa_name": hpa_config.get("name") or f"keda-hpa-{object_metadata.get('name', deployment)}",
                "built_in_cpu": cpu is not None,
                "cpu_trigger": cpu,
                "prometheus_triggers": prometheus,
                "kafka_triggers": kafka,
            }
    return result


def deployment_autoscaling_evidence(run_dir: Path, test_path: Path, result_dir: Path) -> dict[str, Any]:
    scrape_config = {}
    for config_path in (run_dir / "generated/prometheus.yml", result_dir / "config/prometheus.yml"):
        if config_path.is_file():
            try:
                config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
            except (OSError, yaml.YAMLError):
                continue
            if isinstance(config, dict):
                scrape_config = config
                break
    for manifest in (run_dir / "generated/project-deployment.yaml", test_path.with_name("project-deployment.yaml")):
        if manifest.is_file():
            try:
                return read_autoscaling_evidence(manifest, scrape_config)
            except (OSError, yaml.YAMLError):
                continue
    return {}


def value(settings: dict[str, Any], snake: str, camel: str, default: Any = None) -> Any:
    return settings.get(snake, settings.get(camel, default))


def autoscalers(target: TargetReport) -> list[Autoscaler]:
    configuration = target.configuration
    workloads = configuration.get("workloads")
    if configuration.get("deployment_mode") != "per_topic" or not isinstance(workloads, dict):
        workloads = {"": configuration}
    result = []
    for name, workload in workloads.items():
        hpa = (workload or {}).get("hpa") or {}
        deployment = f"ckc-demo-{name}" if name else "ckc-demo"
        evidence = target.autoscaling_evidence.get(deployment) or {}
        if evidence or hpa.get("enabled"):
            resources = (workload or {}).get("resources") or configuration.get("resources") or {}
            requests = resources.get("requests") or {}
            result.append(describe_autoscaler(name, hpa, cpu_cores(requests.get("cpu")), evidence))
    return result


def describe_autoscaler(
    name: str, hpa: dict[str, Any], cpu_request_cores: float | None, evidence: dict[str, Any],
) -> Autoscaler:
    cpu = value(hpa, "hot_pod_cpu", "hotPodCpu") or {}
    lag = value(hpa, "kafka_lag", "kafkaLag") or {}
    cpu = cpu if cpu.get("enabled", True) else {}
    lag = lag if lag.get("enabled", True) else {}
    # Older per-topic manifests could ignore Prometheus settings. Trust saved triggers.
    use_prometheus = evidence.get("kind") != "HPA" and (
        not name or not evidence or bool(evidence.get("prometheus_triggers"))
    )
    cpu = cpu if use_prometheus else {}
    lag = lag if name and evidence.get("kind") != "HPA" else {}
    signals = {
        strategy: settings
        for strategy, settings in (hpa.get("prometheus_cpu") or {}).items()
        if isinstance(settings, dict) and settings.get("enabled", True)
    } if use_prometheus else {}
    kind = evidence.get("kind") or ("KEDA" if cpu or signals or lag else "HPA")
    settings: dict[str, str] = {}

    def add(label: str, setting: Any, suffix: str = "") -> None:
        if setting is not None:
            settings[label] = f"{setting}{suffix}"

    minimum = evidence.get("min_replicas")
    maximum = evidence.get("max_replicas")
    if minimum is None:
        minimum = value(hpa, "min_replicas", "minReplicas")
    if maximum is None:
        maximum = value(hpa, "max_replicas", "maxReplicas")
    pods = f"{minimum}–{maximum}" if minimum is not None and maximum is not None else "—"
    cpu_target = value(hpa, "target_cpu_utilization_percentage", "targetCPUUtilizationPercentage", 70)
    cpu_metric = value(hpa, "cpu_metric", "cpuMetric") or {}
    resource_metric = {
        "type": cpu_metric.get("type", "Resource"),
        "resource": "cpu",
        "target_type": "Utilization",
        "utilization": cpu_target,
        "container": cpu_metric.get("container"),
    }
    external_metric = None
    targets = {"Target CPU": f"{cpu_target}% of request"}
    signal = "Kubernetes CPU"
    prometheus_metric = None
    scale_down_window = value(hpa, "scale_down_stabilization_window_seconds", "scaleDownStabilizationWindowSeconds")

    if signals:
        if not hpa.get("cpu_trigger_enabled", True):
            resource_metric = None
            targets.clear()
        labels = ["Kubernetes CPU"] if resource_metric else []
        for strategy, config in signals.items():
            total = strategy == "replica_demand"
            label = "Total CPU" if total else "Hottest-pod CPU"
            if config.get("source", "thread_stats_excluding_jit") == "thread_stats_excluding_jit":
                label += " excluding JIT"
            labels.append(label)
            threshold = value(config, "target_utilization_percentage", "targetUtilizationPercentage", 75) if total else (
                value(config, "threshold_percentage", "thresholdPercentage", 100)
            )
            targets[label] = f"{threshold}% of request"
            if not evidence:
                add(f"{label} rate window", value(config, "averaging_window", "averagingWindow", "30s"))
                if config.get("query_mode") == "rate_only":
                    continue
                window = value(config, "observation_window", "observationWindow", "2m")
                add(f"{label} observation window", f"{window} ({config.get('aggregation', 'max')})")
                add(f"{label} query step", value(config, "query_step", "queryStep", "15s"))
        signal = " + ".join(labels)
        add("KEDA polling interval", value(hpa, "polling_interval_seconds", "pollingIntervalSeconds", 15), "s")
    elif cpu:
        replace = value(cpu, "replace_cpu_trigger", "replaceCpuTrigger", False)
        replica_demand = cpu.get("strategy") == "replica_demand"
        thread_stats = cpu.get("source") == "thread_stats_excluding_jit"
        signal = "Thread Stats CPU, excluding JIT" if thread_stats else "Container CPU"
        prometheus_metric = "thread_stats_cpu_seconds_total" if thread_stats else "container_cpu_usage_seconds_total"
        if replace:
            targets.clear()
            resource_metric = None
        else:
            signal = f"Kubernetes CPU + {signal}"
        external_metric = {
            "source": "Prometheus",
            "name": "total-effective-cpu" if replica_demand else "hot-pod-cpu",
            "metric_type": "AverageValue" if replica_demand else "Value",
        }
        if replica_demand:
            utilization = value(cpu, "target_utilization_percentage", "targetUtilizationPercentage", 75)
            targets["Target CPU" if replace else "Prometheus target CPU"] = f"{utilization}% of request"
            add("Trigger", "Prometheus (total-effective-cpu, AverageValue)")
            if cpu_request_cores is not None:
                threshold_cores = cpu_request_cores * float(utilization) / 100
                add("Prometheus threshold", f"{threshold_cores * 1000:g}m per pod")
        else:
            threshold = value(cpu, "threshold_percentage", "thresholdPercentage", 100)
            targets["Hot-pod threshold"] = f"{threshold}% of request"
            add("Trigger", "Prometheus (hot-pod-cpu, Value)")
        add("Built-in CPU trigger", "Disabled" if replace else "Enabled")
        add("CPU rate window", value(cpu, "averaging_window", "averagingWindow", "30s"))
        window = value(cpu, "observation_window", "observationWindow", "2m")
        add("Observation window", f"{window} ({cpu.get('aggregation', 'max')})")
        add("Prometheus query step", value(cpu, "query_step", "queryStep", "15s"))
        add("KEDA polling interval", value(cpu, "polling_interval_seconds", "pollingIntervalSeconds", 15), "s")
        add("Activation threshold", 0)
        add("Ignore missing metric values", "No")
    if lag:
        signal += " + Kafka lag"
        threshold = value(lag, "lag_threshold", "lagThreshold", 1000)
        targets["Target lag"] = f"{threshold} messages"
        add("Trigger", "Kafka (consumer-lag, AverageValue)")
        add("Activation lag", value(lag, "activation_lag_threshold", "activationLagThreshold", 0), " messages")
        add("Offset reset policy", value(lag, "offset_reset_policy", "offsetResetPolicy", "latest"))
        external_metric = {"source": "Kafka", "name": "consumer-lag", "metric_type": "AverageValue"}

    kubernetes_default = value(hpa, "scaling_policy", "scalingPolicy") == "kubernetes_default"
    behavior = evidence.get("behavior")
    for label, snake, camel, default_window in (
        ("Scale-up", "scale_up", "scaleUp", 0), ("Scale-down", "scale_down", "scaleDown", 300),
    ):
        policy_label = "Kubernetes default"
        tolerance = None
        if behavior is not None:
            rules = behavior.get(camel) or {}
            stabilization = rules.get("stabilizationWindowSeconds", default_window)
            policies = rules.get("policies") or []
            selection = rules.get("selectPolicy", "Max")
            if selection == "Disabled":
                policy_label = "Disabled"
            elif policies:
                limits = []
                for policy in policies:
                    amount = policy["value"]
                    unit = "%" if policy["type"] == "Percent" else (" pod" if amount == 1 else " pods")
                    limits.append(f"{amount}{unit} / {policy['periodSeconds']}s")
                policy_label = ", ".join(limits)
                if len(limits) > 1:
                    policy_label += f" ({selection})"
            tolerance = rules.get("tolerance")
        else:
            stabilization = default_window if snake == "scale_up" or scale_down_window is None else scale_down_window
            if kind == "KEDA" and not kubernetes_default:
                policy = value(cpu or hpa, snake, camel) or {}
                if cpu or signals:
                    defaults = (2, 60, 0) if snake == "scale_up" else (1, 60, stabilization)
                else:
                    down_window = 600 if scale_down_window is None else scale_down_window
                    defaults = (2, 60, 30) if snake == "scale_up" else (1, 300, down_window)
                if not (cpu or signals) or snake == "scale_up" or policy:
                    pods_limit = value(policy, "max_pods", "maxPods", defaults[0])
                    period = value(policy, "period_seconds", "periodSeconds", defaults[1])
                    unit = "pod" if pods_limit == 1 else "pods"
                    policy_label = f"{pods_limit} {unit} / {period}s"
                stabilization = value(policy, "stabilization_window_seconds", "stabilizationWindowSeconds", defaults[2])
                if (cpu or signals) and snake == "scale_up":
                    tolerance = policy.get("tolerance", 0)
        add(f"{label} policy", policy_label)
        add(f"{label} stabilization", stabilization, "s")
        fraction = cpu_cores(str(tolerance)) if tolerance is not None else None
        add(f"{label} tolerance", f"{100 * fraction:g}%" if fraction is not None else "Kubernetes default")

    autoscaler = Autoscaler(
        name, kind, pods, targets, signal, settings, prometheus_metric, resource_metric, external_metric, evidence,
    )
    resource_metrics = autoscaler.resource_metrics
    if autoscaler.configuration_kind == "HPA":
        autoscaler.signal = (
            "Kubernetes container CPU"
            if any(metric.get("type") == "ContainerResource" for metric in resource_metrics)
            else "Kubernetes CPU"
        )
    for metric in resource_metrics:
        if metric.get("resource") == "cpu" and (utilization := metric.get("utilization")) is not None:
            targets["Target CPU"] = f"{utilization}% of request"
    prometheus_triggers = evidence.get("prometheus_triggers") or []
    has_resource_cpu = any(metric.get("resource") == "cpu" for metric in resource_metrics)
    if not signals and (cpu_signal := prometheus_cpu_signal(prometheus_triggers)):
        autoscaler.signal = f"Kubernetes CPU + {cpu_signal}" if has_resource_cpu else cpu_signal
        if lag:
            autoscaler.signal += " + Kafka lag"
    for trigger in prometheus_triggers:
        threshold = trigger.get("threshold")
        if signals:
            continue
        if trigger.get("name") == "total-effective-cpu" and cpu_request_cores:
            if (cores := cpu_cores(str(threshold))) is not None:
                label = "Prometheus target CPU" if has_resource_cpu else "Target CPU"
                targets[label] = f"{100 * cores / cpu_request_cores:g}% of request"
        elif trigger.get("name") == "hot-pod-cpu" and threshold is not None:
            targets["Hot-pod threshold"] = f"{threshold}% of request"
    kafka_triggers = evidence.get("kafka_triggers") or []
    if len(kafka_triggers) == 1 and (threshold := kafka_triggers[0].get("threshold")) is not None:
        targets["Target lag"] = f"{threshold} messages"
    startup_grace = evidence.get("cpu_startup_grace_period") if evidence else None
    if not evidence and signals:
        startup_grace = (hpa.get("prometheus_cpu") or {}).get("startup_grace_period")
    add("CPU startup grace period", startup_grace)
    add("KEDA polling interval", evidence.get("polling_interval"), "s")
    fallback = evidence.get("fallback") if evidence else hpa.get("fallback")
    if fallback:
        add("KEDA fallback failure threshold", value(fallback, "failure_threshold", "failureThreshold"))
        add("KEDA fallback replicas", fallback.get("replicas"))
        add("KEDA fallback behavior", fallback.get("behavior", "static"))
        add("KEDA fallback condition metric", 'ckc_scaledobject_condition{condition="Fallback"}')
    return autoscaler


def differing_settings(autoscaler: Autoscaler, peers: list[Autoscaler]) -> dict[str, str]:
    comparable = [
        peer.settings for peer in peers
        if peer.kind == autoscaler.kind and peer.workload == autoscaler.workload
    ]
    return {
        label: setting for label, setting in autoscaler.settings.items()
        if all(label in settings for settings in comparable)
        and any(settings[label] != setting for settings in comparable)
    }
