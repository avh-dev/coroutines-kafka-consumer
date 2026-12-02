#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import math
import os
import platform
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from checkout_imports import add_shared_import_path

add_shared_import_path()

from experiment_report.prometheus import PrometheusClient
from hardware_snapshot import (
    COMMAND_TIMEOUT_SECONDS,
    command_json,
    command_text,
    frequency_values,
    hardware_evidence,
    inter_host_link,
    on_host,
    read_hardware_snapshot,
)


def docker_resource_limits(
    container: str,
    *,
    fallback_cpu: float,
    fallback_memory_gib: float,
) -> dict[str, float]:
    host_config = command_json([
        "docker",
        "inspect",
        "--format={{json .HostConfig}}",
        container,
    ])
    nano_cpus = host_config.get("NanoCpus")
    memory_bytes = host_config.get("Memory")
    cpu_limit = (
        float(nano_cpus) / 1_000_000_000
        if isinstance(nano_cpus, (int, float))
        and not isinstance(nano_cpus, bool)
        and nano_cpus > 0
        else fallback_cpu
    )
    memory_limit_gib = (
        float(memory_bytes) / (1024 ** 3)
        if isinstance(memory_bytes, (int, float))
        and not isinstance(memory_bytes, bool)
        and memory_bytes > 0
        else fallback_memory_gib
    )
    return {
        "cpu_limit": cpu_limit,
        "memory_limit_gib": memory_limit_gib,
    }


def java_version(arguments: list[str]) -> str | None:
    try:
        result = subprocess.run(
            arguments,
            text=True,
            capture_output=True,
            check=False,
            timeout=COMMAND_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired:
        return None
    output = "\n".join((result.stdout, result.stderr))
    match = re.search(r'(?:openjdk|java) version "([^"]+)"', output)
    return match.group(1) if match else None


def application_java_version() -> str | None:
    for deployment in ("ckc-demo", "ckc-demo-order", "ckc-demo-batch", "ckc-demo-telemetry"):
        version = java_version([
            "kubectl", "-n", "ckc-perf", "exec", f"deployment/{deployment}", "--", "java", "-version",
        ])
        if version:
            return version
    return None


def memory_gib(value: str) -> float:
    match = re.fullmatch(r"([1-9][0-9]*)(Mi|Gi)", value)
    if not match:
        return 0
    amount = float(match.group(1))
    return amount if match.group(2) == "Gi" else amount / 1024


def pod_nodes(selector: str, *, minimum_pods: int = 1) -> list[str]:
    pods = command_json(["kubectl", "-n", "ckc-perf", "get", "pods", "-l", selector, "-o", "json"])
    locations = [
        item["spec"]["nodeName"]
        for item in pods.get("items", [])
        if isinstance(item, dict) and item.get("spec", {}).get("nodeName") and not item.get("metadata", {}).get("deletionTimestamp")
    ]
    return sorted(set(locations)) if len(locations) >= minimum_pods else []


def kubernetes_evidence(run_id: str) -> tuple[dict[str, Any], list[dict[str, Any]], dict[str, list[str]]]:
    version = command_json(["kubectl", "version", "--output=json"])
    server = version.get("serverVersion") if isinstance(version.get("serverVersion"), dict) else {}
    node_document = command_json(["kubectl", "get", "nodes", "-o", "json"])
    nodes = []
    for item in node_document.get("items", []):
        if not isinstance(item, dict):
            continue
        metadata = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}
        labels = metadata.get("labels") if isinstance(metadata.get("labels"), dict) else {}
        status = item.get("status") if isinstance(item.get("status"), dict) else {}
        capacity = status.get("capacity") if isinstance(status.get("capacity"), dict) else {}
        allocatable = status.get("allocatable") if isinstance(status.get("allocatable"), dict) else {}
        info = status.get("nodeInfo") if isinstance(status.get("nodeInfo"), dict) else {}
        nodes.append(
            {
                "name": metadata.get("name"),
                "lab_role": labels.get("ckc.dev/role"),
                "instance_type": labels.get("node.kubernetes.io/instance-type"),
                "cpu": capacity.get("cpu"),
                "memory": capacity.get("memory"),
                "allocatable_cpu": allocatable.get("cpu"),
                "allocatable_memory": allocatable.get("memory"),
                "architecture": info.get("architecture"),
                "os_image": info.get("osImage"),
                "kernel_version": info.get("kernelVersion"),
                "kubelet_version": info.get("kubeletVersion"),
            }
        )
    workloads: dict[str, list[str]] = {}
    for role, selector in {
        "application": f"ckc.dev/component=application,ckc.dev/test-run-id={run_id}",
        "stubs": "app.kubernetes.io/name=ckc-demo-stubs",
        "warmup_kafka": "ckc.dev/component=warmup-kafka",
    }.items():
        locations = pod_nodes(selector)
        if locations:
            workloads[role] = locations
    return {"platform": "k3s", "version": server.get("gitVersion")}, nodes, workloads


def warmup_kafka_evidence(
    deployment: dict[str, Any],
    workloads: dict[str, list[str]],
) -> dict[str, Any]:
    spec = deployment.get("spec") if isinstance(deployment.get("spec"), dict) else {}
    template = spec.get("template") if isinstance(spec.get("template"), dict) else {}
    pod_spec = template.get("spec") if isinstance(template.get("spec"), dict) else {}
    containers = pod_spec.get("containers") if isinstance(pod_spec.get("containers"), list) else []
    broker = next(
        (item for item in containers if isinstance(item, dict) and item.get("name") == "kafka"),
        None,
    )
    if broker is None:
        return {"enabled": False}
    environment = {
        str(item.get("name")): item.get("value")
        for item in broker.get("env", [])
        if isinstance(item, dict) and item.get("name")
    }
    status = deployment.get("status") if isinstance(deployment.get("status"), dict) else {}
    metadata = command_text([
        "kubectl", "-n", "ckc-perf", "exec", "deployment/ckc-warmup-kafka", "--",
        "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--describe",
    ])
    return {
        "enabled": True,
        "image": broker.get("image"),
        "base_image": "docker.io/apache/kafka:4.3.1",
        "nodes": workloads.get("warmup_kafka", []),
        "resources": broker.get("resources") if isinstance(broker.get("resources"), dict) else {},
        "heap": environment.get("KAFKA_HEAP_OPTS"),
        "topics": [
            topic.strip()
            for topic in str(environment.get("KAFKA_BOOTSTRAP_TOPICS") or "").split(",")
            if topic.strip()
        ],
        "topic_metadata": metadata.splitlines(),
        "ready_replicas": status.get("readyReplicas", 0),
        "available_replicas": status.get("availableReplicas", 0),
        "storage": "ephemeral",
    }


def node_runtime_metrics() -> dict[str, dict[str, Any]]:
    selector = ('{job="ckc-node-exporter",__name__=~"node_timex_sync_status|node_timex_offset_seconds|'
                'node_cpu_scaling_frequency_max_hertz"}')
    try:
        series = PrometheusClient("http://127.0.0.1:30090", timeout_seconds=5).query_vector(
            f"last_over_time({selector}[30s])", datetime.now(timezone.utc),
        )
    except (OSError, ValueError):
        return {}
    observations: dict[str, dict[str, Any]] = {}
    for sample in series:
        labels = sample.get("metric", {})
        node = labels.get("node")
        try:
            value = float(sample["value"][1])
        except (KeyError, IndexError, TypeError, ValueError):
            continue
        if not node or not math.isfinite(value):
            continue
        observation = observations.setdefault(node, {})
        metric = labels.get("__name__")
        if metric == "node_timex_sync_status":
            observation["synchronized"] = value == 1
        elif metric == "node_timex_offset_seconds":
            observation["offset_seconds"] = value
        elif metric == "node_cpu_scaling_frequency_max_hertz":
            observation["configured_max_mhz"] = max(observation.get("configured_max_mhz", 0), round(value / 1_000_000))
    return observations


def resolved_hosts(
    controller: str, nodes: list[dict[str, Any]], snapshot: dict[str, Any], runtime: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    by_name = {node["name"]: node for node in nodes if node.get("name")}
    inventory = {host["name"]: host for host in snapshot.get("hosts", [])}
    workers = {name for name, host in inventory.items() if host["role"] == "application-worker"}
    workers.update(name for name, node in by_name.items() if node.get("lab_role") == "application")
    local_limits = frequency_values("scaling_max_freq")
    hosts = []
    for name in [controller, *sorted(workers - {controller})]:
        hardware = dict(inventory.get(name, {}).get("hardware", {}))
        frequency = dict(hardware.get("frequency", {}))
        live = runtime.get(name, {})
        cap = round(max(local_limits) / 1000) if name == controller and local_limits else live.get("configured_max_mhz")
        if cap is not None:
            frequency["configured_max_mhz"] = cap
        if frequency:
            hardware["frequency"] = frequency
        hosts.append({
            "name": name,
            "role": "controller" if name == controller else "application-worker",
            "node": by_name.get(name, {}),
            "hardware": hardware,
            "clock": {key: live[key] for key in ("synchronized", "offset_seconds") if key in live},
        })
    return hosts


def legacy_hardware_evidence(controller: str, nodes: list[dict[str, Any]]) -> dict[str, Any]:
    hosts = [{"name": controller, "role": "controller", "hardware": hardware_evidence(include_governors=True)}]
    target = os.environ.get("LAB_APPLICATION_TARGET")
    link = {}
    if target:
        worker = next((node["name"] for node in nodes if node.get("name") and node.get("lab_role") == "application"), "")
        if not worker:
            worker = command_text(on_host(target, "hostname")).strip()
        if not worker or worker == controller:
            raise ValueError(f"Could not identify the legacy application worker at {target}.")
        hardware = hardware_evidence(target, include_governors=True)
        if not hardware.get("cpu_model"):
            raise ValueError(f"Could not collect hardware from the legacy application worker at {target}.")
        limits = frequency_values("scaling_max_freq", target)
        if limits:
            hardware["frequency"]["configured_max_mhz"] = round(max(limits) / 1000)
        hosts.append({"name": worker, "role": "application-worker", "hardware": hardware})
        link = inter_host_link(os.environ["LAB_NODE_IP"], os.environ["LAB_APPLICATION_HOST"],
                               target, os.environ.get("LAB_APPLICATION_LINK", "lan"), require_carrier=False)
    return {"hosts": hosts, "inter_host_link": link}


def main() -> int:
    parser = argparse.ArgumentParser(description="Add resolved internal-lab environment evidence to run metadata")
    parser.add_argument("--metadata", type=Path, required=True)
    hardware = parser.add_mutually_exclusive_group()
    hardware.add_argument("--hardware-snapshot", type=Path)
    hardware.add_argument("--legacy-hardware", action="store_true")
    parser.add_argument("--load-job")
    parser.add_argument("--load-job-pods", type=int, default=1)
    args = parser.parse_args()

    metadata = json.loads(args.metadata.read_text(encoding="utf-8"))
    if args.load_job:
        for attempt in range(3):
            if attempt:
                time.sleep(1)
            nodes = pod_nodes(f"job-name={args.load_job}", minimum_pods=args.load_job_pods)
            if nodes:
                metadata["environment_evidence"]["workloads"]["producer"] = nodes
                args.metadata.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
                return 0
        print(f"Could not determine placement for {args.load_job}: expected {args.load_job_pods} scheduled pod(s).", file=sys.stderr)
        return 1

    snapshot = read_hardware_snapshot(args.hardware_snapshot) if args.hardware_snapshot else {}
    kubernetes, nodes, workloads = kubernetes_evidence(metadata["run_id"])
    host = next((entry["name"] for entry in snapshot.get("hosts", []) if entry["role"] == "controller"),
                next((node["name"] for node in nodes if node.get("lab_role") == "controller"), platform.node()))
    if args.legacy_hardware:
        snapshot = legacy_hardware_evidence(host, nodes)
    workloads.update({"kafka": [host], "redis": [host]})
    implementation = str((metadata.get("kafka") or {}).get("implementation") or "apache-kafka")
    topology = str((metadata.get("kafka") or {}).get("topology") or "single")
    kafka_metadata = metadata.get("kafka") or {}
    broker_count = int(kafka_metadata.get("brokers") or (3 if topology == "cluster" else 1))
    resources = kafka_metadata.get("resources") or {}
    memory_per_broker = str(resources.get("memory_per_broker") or ("2Gi" if topology == "cluster" else "4Gi"))
    memory_per_broker_gib = memory_gib(memory_per_broker)
    kafka_containers = (
        ["ckc-perf-kafka-1", "ckc-perf-kafka-2", "ckc-perf-kafka-3"]
        if implementation == "apache-kafka" and topology == "cluster"
        else ["ckc-perf-kafka"]
    )
    java = {
        "application": application_java_version(),
        "stubs": java_version(["kubectl", "-n", "ckc-perf", "exec", "deployment/ckc-demo-stubs", "--", "java", "-version"]),
        "load_generator": java_version(["java", "-version"]),
        "kafka": (
            java_version(["docker", "exec", kafka_containers[0], "/opt/java/openjdk/bin/java", "-version"])
            if implementation == "apache-kafka" else None
        ),
    }
    hosts = resolved_hosts(host, nodes, snapshot, node_runtime_metrics())
    redis_resources = docker_resource_limits(
        "ckc-perf-redis",
        fallback_cpu=1,
        fallback_memory_gib=2,
    )
    metadata["environment_evidence"] = {
        "captured_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "provider": "bare metal",
        "environment": "internal-lab",
        "cluster_name": host,
        "kubernetes": kubernetes,
        "nodes": nodes,
        "hardware": hosts[0]["hardware"],
        "hosts": hosts,
        "inter_host_link": snapshot.get("inter_host_link", {}),
        "java": {key: value for key, value in java.items() if value},
        "workloads": workloads,
        "kafka": {
            "mode": "docker",
            "brokers": broker_count,
            "topology": topology,
            "containers": kafka_containers if implementation == "apache-kafka" else ["ckc-perf-redpanda"],
            "implementation": implementation,
            "kafka_version": "4.3.1" if implementation == "apache-kafka" else "25.1.3",
            "replication_factor": kafka_metadata.get("replication_factor"),
            "min_insync_replicas": kafka_metadata.get("min_insync_replicas"),
            "cpu_limit": float(resources.get("cpu_per_broker") or (1 if topology == "cluster" else 2)) * broker_count,
            "memory_limit_gib": memory_per_broker_gib * broker_count,
            "heap_per_broker": resources.get("heap_per_broker") or ("1Gi" if topology == "cluster" else "2Gi"),
            "cpu_limit_per_broker": resources.get("cpu_per_broker") or (1 if topology == "cluster" else 2),
            "memory_limit_gib_per_broker": memory_per_broker_gib,
        },
        "warmup_kafka": warmup_kafka_evidence(
            command_json([
                "kubectl", "-n", "ckc-perf", "get", "deployment/ckc-warmup-kafka", "-o", "json",
            ]),
            workloads,
        ),
        "redis": {
            "mode": "Docker container",
            "version": "7.4",
            **redis_resources,
        },
        "observability": {
            "kubernetes": [
                {"name": "Prometheus", "version": "3.3.1", "role": "metrics"},
                {"name": "Grafana Alloy", "version": "1.5.1", "role": "pod logs"},
            ],
            "docker": [
                {"name": "Fluent Bit", "version": "4.2.3", "role": "audit transport"},
                {"name": "Loki", "version": "3.3.2", "role": "log storage"},
                {"name": "Grafana", "version": "11.6.0", "role": "visualization"},
                {"name": "Kafka exporter", "version": "1.8.0", "role": "broker metrics"},
                {"name": "process-exporter", "version": "0.8.7", "role": "host-process metrics"},
            ],
        },
    }
    if "captured_at" in snapshot:
        metadata["environment_evidence"]["hardware_snapshot_at"] = snapshot["captured_at"]
    args.metadata.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
