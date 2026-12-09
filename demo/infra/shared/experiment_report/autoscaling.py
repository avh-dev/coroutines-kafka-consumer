from __future__ import annotations

from dataclasses import dataclass
from typing import Any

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
        if hpa.get("enabled"):
            requests = (workload.get("resources") or {}).get("requests") or {}
            result.append(describe_autoscaler(name, hpa, cpu_cores(requests.get("cpu"))))
    return result


def describe_autoscaler(name: str, hpa: dict[str, Any], cpu_request_cores: float | None) -> Autoscaler:
    cpu = value(hpa, "hot_pod_cpu", "hotPodCpu") or {}
    lag = value(hpa, "kafka_lag", "kafkaLag") or {}
    cpu = cpu if cpu.get("enabled", True) else {}
    lag = lag if lag.get("enabled", True) else {}
    # Deployment planning uses Kafka lag for per-topic workloads and Prometheus for a shared deployment.
    cpu = cpu if not name else {}
    lag = lag if name else {}
    kind = "KEDA" if cpu or lag else "HPA"
    settings: dict[str, str] = {}

    def add(label: str, setting: Any, suffix: str = "") -> None:
        if setting is not None:
            settings[label] = f"{setting}{suffix}"

    minimum = value(hpa, "min_replicas", "minReplicas")
    maximum = value(hpa, "max_replicas", "maxReplicas")
    pods = f"{minimum}–{maximum}" if minimum is not None and maximum is not None else "—"
    cpu_target = value(hpa, "target_cpu_utilization_percentage", "targetCPUUtilizationPercentage", 70)
    targets = {"Target CPU": f"{cpu_target}% of request"}
    signal = "Kubernetes CPU"
    scale_down_window = value(hpa, "scale_down_stabilization_window_seconds", "scaleDownStabilizationWindowSeconds")

    if cpu:
        replace = value(cpu, "replace_cpu_trigger", "replaceCpuTrigger", False)
        replica_demand = cpu.get("strategy") == "replica_demand"
        signal = "Thread Stats CPU, excluding JIT" if cpu.get("source") == "thread_stats_excluding_jit" else "Container CPU"
        if replace:
            targets.clear()
        else:
            signal = f"Kubernetes CPU + {signal}"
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
    elif lag:
        signal = "Kubernetes CPU + Kafka lag"
        threshold = value(lag, "lag_threshold", "lagThreshold", 1000)
        targets["Target lag"] = f"{threshold} messages"
        add("Trigger", "Kafka (consumer-lag, AverageValue)")
        add("Activation lag", value(lag, "activation_lag_threshold", "activationLagThreshold", 0), " messages")
        add("Offset reset policy", value(lag, "offset_reset_policy", "offsetResetPolicy", "latest"))

    for label, snake, camel in (("Scale-up", "scale_up", "scaleUp"), ("Scale-down", "scale_down", "scaleDown")):
        policy = value(cpu or hpa, snake, camel) or {}
        if kind == "KEDA":
            if cpu:
                down_window = 300 if scale_down_window is None else scale_down_window
                defaults = (2, 60, 0) if snake == "scale_up" else (1, 60, down_window)
            else:
                down_window = 600 if scale_down_window is None else scale_down_window
                defaults = (2, 60, 30) if snake == "scale_up" else (1, 300, down_window)
            pods_limit = value(policy, "max_pods", "maxPods", defaults[0])
            period = value(policy, "period_seconds", "periodSeconds", defaults[1])
            if not cpu or snake == "scale_up" or policy:
                add(f"{label} limit", f"{pods_limit} {'pod' if pods_limit == 1 else 'pods'} per {period}s")
            else:
                add(f"{label} limit", "Kubernetes default")
            stabilization = value(policy, "stabilization_window_seconds", "stabilizationWindowSeconds", defaults[2])
            if cpu and snake == "scale_up":
                add("Scale-up tolerance", f"{100 * float(policy.get('tolerance', 0)):g}%")
        else:
            add(f"{label} policy", "Kubernetes default")
            down_window = 300 if scale_down_window is None else scale_down_window
            stabilization = down_window if snake == "scale_down" else None
        add(f"{label} stabilization", stabilization, "s")

    return Autoscaler(name, kind, pods, targets, signal, settings)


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
