from __future__ import annotations

import base64
import html
import math
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .model import ExperimentReport
from .theme import (
    ACTION_COLORS, PALETTE, PANEL_BACKGROUND, PANEL_BORDER, PANEL_BORDER_WIDTH, PANEL_RADIUS, PLOT_BACKGROUND, PLOT_GRID,
    TEXT_PRIMARY, themed_svg, topic_palette,
)


ICON_ROOT = Path(__file__).resolve().parent / "icons" / "services"
ACTION_LABELS = {
    "scale": "Scaling",
    "sequence": "Repeating sequence",
    "delay": "Wait",
    "delete": "Pod deletion",
    "crash": "Pod crash",
    "restart": "Service restart",
    "degradation": "Downstream degradation",
    "network": "Network degradation",
    "outage": "Service outage",
    "measurement": "Measurement window",
    "diagnostic": "Diagnostic capture",
    "network-counters": "Kafka network counters",
    "chaos": "Chaos action",
}
SERVICE_BADGES = {
    "ckc-demo": ("kubernetes", "K8S", "#326ce5"),
    "demo-stubs": ("demo-stubs", "STB", "#475569"),
    "redis": ("redis", "R", "#dc382d"),
    "kafka": ("kafka", "K", "#231f20"),
    "audit": ("audit", "AUD", "#0f766e"),
    "environment-kubernetes": ("kubernetes-brand", "K8S", "#326ce5"),
    "environment-docker": ("docker", "D", "#2496ed"),
    "environment-aws": ("aws", "AWS", "#232f3e"),
    "environment-ec2": ("aws-ec2", "EC2", "#ed7100"),
    "application": ("ckc-demo-app", "APP", "#7c3aed"),
    "load-generator": ("load-generator", "TPS", "#2563eb"),
    "apache-kafka": ("apache-kafka", "K", "#231f20"),
    "redis-service": ("redis-brand", "R", "#ff4438"),
    "prometheus": ("prometheus", "P", "#e6522c"),
    "alloy": ("alloy", "A", "#f46800"),
    "fluent-bit": ("fluent-bit", "FB", "#49bda5"),
    "loki": ("loki", "L", "#fbbf24"),
    "grafana": ("grafana", "G", "#f46800"),
    "kafka-exporter": ("kafka-exporter", "KE", "#e6522c"),
    "process-exporter": ("process-exporter", "PE", "#e6522c"),
    "victoriametrics": ("prometheus", "VM", "#e6522c"),
    "cloudwatch": ("prometheus", "CW", "#e6522c"),
    "vmagent": ("prometheus", "VMA", "#e6522c"),
}
def esc(value: Any) -> str:
    return html.escape(str(value), quote=True)


def svg_document(
    width: int,
    height: int,
    body: list[str],
    title: str,
    view_box: tuple[int, int, int, int] | None = None,
) -> str:
    view_box = view_box or (0, 0, width, height)
    return themed_svg("\n".join(
        [
            f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="{" ".join(str(value) for value in view_box)}" role="img" aria-label="{esc(title)}">',
            "<style>",
            f"text{{font-family:-apple-system,BlinkMacSystemFont,Segoe UI,sans-serif;fill:{TEXT_PRIMARY}}}",
            ".title{font-size:22px;font-weight:600}.label{font-size:16px}.muted{font-size:18px;font-weight:500;fill:#6b7280}.detail{font-size:18px;font-weight:400;font-style:normal;fill:#6b7280}",
            ".axis-label{font-size:11px;font-weight:500;fill:#374151}",
            ".card-title{font-size:18px;font-weight:500;fill:#374151}.emphasis{font-size:18px;font-weight:500;fill:#374151}.card-time{font-size:13px;fill:#4b5563}.icon-letter{font-size:10px;font-weight:700;fill:white}",
            ".legend-title{font-size:13px;font-weight:600}.legend-label{font-size:12px;fill:#4b5563}",
            ".table-head{font-size:10px;font-weight:600;fill:#4b5563}.table-cell{font-size:10px;fill:#374151}",
            ".table-base{fill:#6b7280}.table-arrow{font-weight:600}.table-new{font-weight:700}",
            "</style>",
            *body,
            "</svg>",
            "",
        ]
    ))


def format_duration(seconds: float) -> str:
    rounded = max(0, int(round(seconds)))
    if rounded == 0:
        return "0m"
    hours, remainder = divmod(rounded, 3600)
    minutes, seconds_remainder = divmod(remainder, 60)
    parts = []
    if hours:
        parts.append(f"{hours}h")
    if minutes:
        parts.append(f"{minutes}m")
    if seconds_remainder or not parts:
        parts.append(f"{seconds_remainder}s")
    return " ".join(parts)


def format_phase_duration(seconds: float) -> str:
    return format_duration(seconds)


def nice_step(maximum: float, target_ticks: int = 5) -> float:
    rough = maximum / max(1, target_ticks)
    if rough <= 0:
        return 1
    exponent = 10 ** math.floor(math.log10(rough))
    fraction = rough / exponent
    nice_fraction = next(value for value in (1, 2, 5, 10) if fraction <= value)
    return nice_fraction * exponent


def horizontal_tick_seconds(total_seconds: float, plot_width: float = 885, minimum_spacing: float = 78) -> int:
    maximum_intervals = max(1, int(plot_width // minimum_spacing))
    target = total_seconds / maximum_intervals
    for candidate in (10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 14400, 21600):
        if candidate >= target:
            return candidate
    return 43200


def format_tps(value: float) -> str:
    return f"{int(round(value)):,}"


def environment_topology_svg(
    report: ExperimentReport,
    environment_override: dict[str, Any] | None = None,
    target_names: list[str] | None = None,
) -> str:
    environment = (
        environment_override
        if isinstance(environment_override, dict)
        else report.environment if isinstance(report.environment, dict) else {}
    )
    width, height = 1000, 900
    provider = str(environment.get("provider") or environment.get("environment") or "Environment")
    region = str(environment.get("region") or "")
    kubernetes = environment.get("kubernetes") if isinstance(environment.get("kubernetes"), dict) else {}
    platform = str(kubernetes.get("platform") or environment.get("platform") or "Kubernetes")
    version = str(kubernetes.get("version") or "")
    nodes = [node for node in environment.get("nodes", []) if isinstance(node, dict)]
    worker_group = environment.get("worker_group") if isinstance(environment.get("worker_group"), dict) else {}
    node_groups = environment.get("node_groups") if isinstance(environment.get("node_groups"), dict) else {}
    node_types = [str(value) for value in worker_group.get("instance_types", []) if value]
    if not node_types:
        node_types = sorted({str(node.get("instance_type")) for node in nodes if node.get("instance_type")})
    def cpu_cores(value: Any) -> float:
        text = str(value or "0")
        if text.endswith("m") and text[:-1].isdigit():
            return int(text[:-1]) / 1000
        try:
            return float(text)
        except ValueError:
            return 0.0

    total_cpu = sum(cpu_cores(node.get("allocatable_cpu") or node.get("cpu")) for node in nodes)
    total_memory_kib = sum(
        int(match.group(1)) * {"Ki": 1, "Mi": 1024, "Gi": 1024 * 1024}.get(match.group(2), 0)
        for node in nodes
        if (match := re.fullmatch(r"(\d+)(Ki|Mi|Gi)", str(node.get("allocatable_memory") or node.get("memory") or "")))
    )
    node_count = len(nodes) or int(worker_group.get("desired_nodes") or 0)
    node_line = " · ".join(part for part in [
        (f"{node_count} worker node" if node_count == 1 else f"{node_count} worker nodes") if node_count else "worker nodes unavailable",
        "/".join(node_types),
        f"{total_cpu:g} allocatable CPU" if total_cpu else "",
        f"{total_memory_kib / (1024 * 1024):.0f} GiB allocatable" if total_memory_kib else "",
    ] if part)
    disk = worker_group.get("disk_gib")
    if disk:
        node_line += f" · {disk} GiB/node disk"
    kafka = environment.get("kafka") if isinstance(environment.get("kafka"), dict) else {}
    kafka_mode = str(kafka.get("mode") or "Kafka")
    kafka_title = {
        "msk": "Amazon MSK",
        "docker": "Apache Kafka host container",
    }.get(kafka_mode, "Kafka in Kubernetes")
    if kafka_mode == "docker" and kafka.get("kafka_version"):
        kafka_title = f"Apache Kafka {kafka.get('kafka_version')} · host container"
    broker_count = kafka.get("brokers")
    kafka_limits = f"limits {kafka.get('cpu_limit') or '—'} CPU / {kafka.get('memory_limit_gib') or '—'} GiB"
    kafka_line = " · ".join(str(value) for value in [
        (f"{broker_count} broker" if str(broker_count) == "1" else f"{broker_count} brokers") if broker_count else "",
        kafka.get("instance_type"),
        f"{kafka.get('disk_gib')} GiB/broker" if kafka.get("disk_gib") else "",
        f"{kafka.get('cpu_limit')} CPU limit" if kafka.get("cpu_limit") else "",
        f"{kafka.get('memory_limit_gib')} GiB limit" if kafka.get("memory_limit_gib") else "",
        kafka.get("kafka_version") if kafka_mode != "docker" else "",
    ] if value)
    redis = environment.get("redis") if isinstance(environment.get("redis"), dict) else {}
    workloads = environment.get("workloads") if isinstance(environment.get("workloads"), dict) else {}
    hardware = environment.get("hardware") if isinstance(environment.get("hardware"), dict) else {}
    max_mhz = hardware.get("max_mhz")
    formatted_mhz = f"{float(max_mhz):,.0f}" if max_mhz else ""
    frequency = hardware.get("frequency") if isinstance(hardware.get("frequency"), dict) else {}
    configured_max_mhz = frequency.get("configured_max_mhz")
    hardware_max_mhz = frequency.get("hardware_max_mhz") or max_mhz
    frequency_line = " · ".join(part for part in [
        f"CPU capped at {float(configured_max_mhz) / 1000:g} GHz" if configured_max_mhz else "",
        f"{float(hardware_max_mhz) / 1000:g} GHz hardware max" if hardware_max_mhz else "",
        f"governor {', '.join(str(value) for value in frequency.get('governors', []))}" if frequency.get("governors") else "",
    ] if part)
    hardware_line = " · ".join(str(value) for value in [
        hardware.get("cpu_model"),
        f"{hardware.get('logical_cpus')} logical CPUs" if hardware.get("logical_cpus") else "",
        f"up to {formatted_mhz} MHz" if formatted_mhz and not frequency_line else "",
        f"{int(hardware.get('memory_bytes')) / (1024 ** 3):.0f} GiB RAM" if hardware.get("memory_bytes") else "",
    ] if value)

    first_node = nodes[0] if nodes else {}
    os_line = " · ".join(str(value) for value in [first_node.get("os_image"), first_node.get("kernel_version")] if value)
    selected_targets = [
        target for target in report.targets
        if target_names is None or target.name in target_names
    ]
    resources = [target.configuration.get("resources") for target in selected_targets]
    shared_resources = resources[0] if resources and all(value == resources[0] for value in resources) else {}
    requests = shared_resources.get("requests", {}) if isinstance(shared_resources, dict) else {}

    def compact_resources(value: dict[str, Any]) -> str:
        resource_requests = value.get("requests") if isinstance(value.get("requests"), dict) else {}
        resource_limits = value.get("limits") if isinstance(value.get("limits"), dict) else {}
        if not any(resource_requests.get(key) or resource_limits.get(key) for key in ("cpu", "memory")):
            return "no CPU/RAM requests or limits"
        request_pair = f"{resource_requests.get('cpu') or '—'}/{resource_requests.get('memory') or '—'}"
        limit_pair = f"{resource_limits.get('cpu') or '—'}/{resource_limits.get('memory') or '—'}"
        return f"req {request_pair} · lim {limit_pair} CPU/RAM"

    load_test = report.test_definition.get("load_test") if isinstance(report.test_definition.get("load_test"), dict) else {}
    target_load_tests = [
        target.configuration.get("load_test", {})
        for target in selected_targets
        if isinstance(target.configuration, dict)
        and isinstance(target.configuration.get("load_test"), dict)
    ]

    def common_load_value(key: str) -> Any:
        values = [value.get(key) for value in target_load_tests if value.get(key) is not None]
        return values[0] if values and all(value == values[0] for value in values) else load_test.get(key)

    generator_pods = int(common_load_value("shards") or 1)
    generator_workers = common_load_value("workers")
    generator_tps = common_load_value("base_tps") or report.test_definition.get("base_tps")
    generator_pod_label = "pod" if generator_pods == 1 else "pods"
    generator_worker_label = "worker" if generator_workers == 1 else "workers"
    generator_deployment = " · ".join(part for part in [
        f"{generator_pods} {generator_pod_label}",
        "indexed Job",
        f"{generator_tps} aggregate TPS" if generator_tps is not None else "",
    ] if part)
    load_resources = {
        "requests": {"cpu": load_test.get("cpu_request"), "memory": load_test.get("memory_request")},
        "limits": {"cpu": load_test.get("cpu_limit"), "memory": load_test.get("memory_limit")},
    }
    stubs = report.test_definition.get("stubs") if isinstance(report.test_definition.get("stubs"), dict) else {}
    stub_deployment = stubs.get("deployment") if isinstance(stubs.get("deployment"), dict) else {}
    configured_stub_replicas = [
        target.configuration.get("stub_replicas")
        for target in selected_targets
        if isinstance(target.configuration, dict) and target.configuration.get("stub_replicas") is not None
    ]
    stub_replicas = int(
        configured_stub_replicas[0]
        if configured_stub_replicas and all(value == configured_stub_replicas[0] for value in configured_stub_replicas)
        else stub_deployment.get("replicas") or 1
    )
    stub_pod_label = "pod" if stub_replicas == 1 else "pods"
    stub_resources = stub_deployment.get("resources") if isinstance(stub_deployment.get("resources"), dict) else {}
    redis_title = f"Redis {redis.get('version')} · host container" if redis.get("version") else "Redis host container"
    redis_line = " · ".join(str(value) for value in [
        redis.get("mode"),
        f"{redis.get('cpu_limit')} CPU limit" if redis.get("cpu_limit") else "",
        f"{redis.get('memory_limit_gib')} GiB limit" if redis.get("memory_limit_gib") else "",
    ] if value)
    observability = environment.get("observability") if isinstance(environment.get("observability"), dict) else {}
    runner = environment.get("runner") if isinstance(environment.get("runner"), dict) else {}
    java = environment.get("java") if isinstance(environment.get("java"), dict) else {}

    def java_label(role: str) -> str:
        version_value = java.get(role)
        return f"Java {version_value}" if version_value else "Java version unavailable"

    generator_worker_runtime = (
        f"{generator_workers} {generator_worker_label}/pod"
        if generator_workers is not None else "worker count unavailable"
    )
    generator_runtime = " · ".join(part for part in [
        generator_worker_runtime,
        java_label("load_generator"),
    ] if part)
    stub_runtime = f"{stub_replicas} {stub_pod_label} · {java_label('stubs')}"
    observability_components = [
        value
        for components in observability.values()
        if isinstance(components, list)
        for value in components
        if isinstance(value, dict)
    ]

    def component(name: str) -> dict[str, Any]:
        return next((value for value in observability_components if value.get("name") == name), {})

    def component_title(name: str) -> str:
        component_value = component(name)
        version_value = component_value.get("version")
        return f"{name} {version_value}" if version_value else name

    def component_deployment(name: str) -> str:
        component_value = component(name)
        replicas = int(component_value.get("replicas") or 1)
        resources_value = component_value.get("resources") if isinstance(component_value.get("resources"), dict) else {}
        pod_label = "pod" if replicas == 1 else "pods"
        details = compact_resources(resources_value) if resources_value else "resources not captured"
        return f"{replicas} {pod_label} · {details}"

    def placement(role: str) -> str:
        names = workloads.get(role)
        return f"nodes: {', '.join(names)}" if isinstance(names, list) and names else "placement captured with run"

    controller_name = str(environment.get("cluster_name") or (nodes[0].get("name") if nodes else "controller"))
    application_nodes = [str(value) for value in workloads.get("application", []) if value]
    worker_names = [name for name in application_nodes if name != controller_name]
    split_internal_lab = kafka_mode == "docker" and bool(worker_names)
    hosts = {
        str(value.get("name")): value
        for value in environment.get("hosts", [])
        if isinstance(value, dict) and value.get("name")
    }
    nodes_by_name = {str(node.get("name")): node for node in nodes if node.get("name")}

    def host_summary(
        name: str,
        fallback_hardware: dict[str, Any] | None = None,
    ) -> tuple[str, str]:
        host = hosts.get(name, {})
        node = host.get("node") if isinstance(host.get("node"), dict) else nodes_by_name.get(name, {})
        host_hardware = host.get("hardware") if isinstance(host.get("hardware"), dict) else (fallback_hardware or {})
        cpu = host_hardware.get("logical_cpus") or node.get("cpu") or node.get("allocatable_cpu")
        host_frequency = host_hardware.get("frequency") if isinstance(host_hardware.get("frequency"), dict) else {}
        configured_max_mhz = host_frequency.get("configured_max_mhz")
        memory_bytes = host_hardware.get("memory_bytes")
        memory_label = ""
        if memory_bytes:
            memory_label = f"{int(memory_bytes) / (1024 ** 3):.0f} GiB RAM"
        elif match := re.fullmatch(r"(\d+)(Ki|Mi|Gi)", str(node.get("memory") or node.get("allocatable_memory") or "")):
            memory_gib = int(match.group(1)) * {"Ki": 1 / (1024 * 1024), "Mi": 1 / 1024, "Gi": 1}[match.group(2)]
            memory_label = f"{memory_gib:.1f} GiB RAM"
        model = str(host_hardware.get("cpu_model") or "")
        details = " · ".join(part for part in [
            f"{cpu} logical CPUs" if cpu else "",
            memory_label,
            f"CPU capped at {float(configured_max_mhz) / 1000:g} GHz" if configured_max_mhz else "",
        ] if part)
        return model, details

    def resource_display_lines(value: dict[str, Any]) -> tuple[str, str]:
        request_values = value.get("requests") if isinstance(value.get("requests"), dict) else {}
        limit_values = value.get("limits") if isinstance(value.get("limits"), dict) else {}
        request_line = " / ".join(str(request_values.get(key) or "—") for key in ("cpu", "memory"))
        limit_line = " / ".join(str(limit_values.get(key) or "—") for key in ("cpu", "memory"))
        return f"requests {request_line}", f"limits {limit_line}"

    def wrap_words(value: str, maximum_chars: int) -> list[str]:
        words = value.split()
        if not words:
            return []
        lines = [words[0]]
        for word in words[1:]:
            candidate = f"{lines[-1]} {word}"
            if len(candidate) <= maximum_chars:
                lines[-1] = candidate
            else:
                lines.append(word)
        return lines

    def wrap_detail_parts(value: str, maximum_chars: int) -> list[str]:
        parts = value.split(" · ")
        if not parts or not parts[0]:
            return []
        lines = [parts[0]]
        for part in parts[1:]:
            candidate = f"{lines[-1]} · {part}"
            if len(candidate) <= maximum_chars:
                lines[-1] = candidate
            else:
                lines.append(part)
        return lines

    def text_block(css_class: str, x: int, y: int, lines: list[str], line_height: int = 23) -> list[str]:
        return [
            f'<text class="{css_class}" x="{x}" y="{y + index * line_height}">{esc(line)}</text>'
            for index, line in enumerate(lines)
            if line
        ]

    broker_targets = [
        target for target in selected_targets if target.warmup.get("broker_enabled")
    ]
    worker_broker_count = sum(
        (target.warmup.get("broker_config") or {}).get("placement", "application") == "application"
        for target in broker_targets
    )
    controller_broker_count = len(broker_targets) - worker_broker_count

    def warmup_kafka_card(x: int, y: int, width: int, target_count: int, connection: str) -> list[str]:
        if not target_count:
            return []
        optional = target_count < len(selected_targets)
        dash = ' stroke-dasharray="6 4"' if optional else ""
        description = "Enabled for selected targets" if optional else "Dedicated warm-up broker"
        return [
            f'<rect data-service-card="warmup-kafka" x="{x}" y="{y}" width="{width}" height="90" rx="8" fill="#fef3c7" stroke="#d97706" stroke-width="2"{dash}/>',
            service_icon("apache-kafka", x + 18, y + 18, 30),
            f'<text class="card-title" x="{x + 60}" y="{y + 37}">Warmup Kafka</text>',
            f'<text class="detail" x="{x + 18}" y="{y + 67}">{esc(description)}</text>',
            f'<path data-flow="application-to-warmup-kafka" d="{connection}" fill="none" stroke="#475569" stroke-width="2" stroke-dasharray="6 4" marker-end="url(#arrow)"/>',
        ]

    application_runtime = [java_label("application")] if java.get("application") else []

    displaced_workloads = environment.get("hardware_snapshot_at") and (
        len(application_nodes) > 1
        or any(node != controller_name for role in ("producer", "stubs") for node in workloads.get(role, []))
        or (not worker_names and any(node != controller_name for node in workloads.get("warmup_kafka", [])))
    )
    if kafka_mode == "docker" and displaced_workloads:
        names = [controller_name, *sorted(set(hosts) - {controller_name})]
        width, height = 1000, 360
        body = ['<text class="title" x="30" y="34">Resolved environment topology</text>']
        for index, name in enumerate(names):
            x = 30 + index * 480
            model, detail = host_summary(name)
            body.extend([
                f'<rect x="{x}" y="55" width="460" height="270" rx="12" fill="#eff6ff" stroke="#326ce5"/>',
                f'<text class="card-title" x="{x + 20}" y="90">{esc(name)}</text>',
                *text_block("detail", x + 20, 118, wrap_words(model, 50) + wrap_detail_parts(detail, 50)),
                *text_block("detail", x + 20, 205, [
                    label for role, label in (
                        ("application", "Measured application"), ("producer", "Load generator"),
                        ("stubs", "HTTP downstream stubs"), ("warmup_kafka", "Warm-up Kafka"),
                        ("kafka", "Kafka host containers"), ("redis", "Redis host container"),
                    ) if name in workloads.get(role, [])
                ]),
            ])
    elif kafka_mode != "docker":
        # AWS keeps measured workloads in EKS, stateful dependencies in managed
        # services, and durable experiment telemetry on the runner instance.
        width, height = 1280, 945
        def application_scale_label(target: Any) -> str:
            configuration = target.configuration if isinstance(target.configuration, dict) else {}
            hpa = configuration.get("hpa") if isinstance(configuration.get("hpa"), dict) else {}
            if hpa.get("enabled"):
                minimum = hpa.get("min_replicas")
                maximum = hpa.get("max_replicas")
                if minimum is not None and maximum is not None:
                    return f"HPA {minimum}–{maximum} pods"
                return "HPA-managed pods"
            return f"{int(configuration.get('replicas') or 0)} pods"

        application_scale_labels = [application_scale_label(target) for target in selected_targets]
        app_replica_label = (
            application_scale_labels[0]
            if application_scale_labels and all(value == application_scale_labels[0] for value in application_scale_labels)
            else "pod scaling varies by target"
        )
        redis_service_title = "Amazon ElastiCache for Redis" if redis.get("mode") == "elasticache" else "Redis in Kubernetes"
        redis_nodes = len(redis.get("member_clusters", [])) or int(redis.get("nodes") or 0)
        redis_deployment = " · ".join(part for part in [
            f"{redis_nodes} nodes" if redis_nodes else "node count unavailable",
            redis.get("node_type"),
        ] if part)
        redis_version = redis.get("engine_version") or redis.get("version")
        runner_roles = runner.get("host_roles") if isinstance(runner.get("host_roles"), list) else []
        runner_configuration = " · ".join(part for part in [
            runner.get("instance_type"),
            f"{runner.get('root_volume_gib')} GiB root EBS" if runner.get("root_volume_gib") else "",
        ] if part)
        runner_purpose = " · ".join(str(value) for value in runner_roles)
        runner_components = observability.get("runner") if isinstance(observability.get("runner"), list) else []
        cloudwatch_exporter_version = component("CloudWatch exporter").get("version")
        if node_groups:
            group_parts = []
            for role in ("support", "application"):
                group = node_groups.get(role) if isinstance(node_groups.get(role), dict) else {}
                types = "/".join(str(value) for value in group.get("instance_types", []) if value)
                minimum = group.get("min_size")
                maximum = group.get("max_size")
                if not group:
                    continue
                size = f"{minimum}–{maximum}" if minimum != maximum else str(minimum)
                scaling = "autoscaled" if group.get("autoscaling") else "fixed"
                group_parts.append(f"{role} {size} × {types} {scaling}")
            eks_configuration = " · ".join(group_parts)
        else:
            eks_configuration = " · ".join(part for part in [
                f"{node_count} × {'/'.join(node_types)} workers" if node_count and node_types else "",
                f"{disk} GiB EBS/node" if disk else "",
            ] if part)

        def node_group_label(role: str) -> str:
            group = node_groups.get(role) if isinstance(node_groups.get(role), dict) else {}
            if not group:
                return "node-group details unavailable"
            types = "/".join(str(value) for value in group.get("instance_types", []) if value)
            minimum, maximum = group.get("min_size"), group.get("max_size")
            size = f"{minimum}–{maximum} nodes" if minimum != maximum else f"{minimum} node"
            scaling = "autoscaling" if group.get("autoscaling") else "fixed capacity"
            return " · ".join(part for part in [types, size, scaling] if part)

        load_request_line = f"requests {load_resources['requests'].get('cpu') or '—'} / {load_resources['requests'].get('memory') or '—'}"
        application_request_line = f"requests {requests.get('cpu') or '—'} / {requests.get('memory') or '—'}"
        stub_request_values = stub_resources.get("requests") if isinstance(stub_resources.get("requests"), dict) else {}
        stub_request_line = f"requests {stub_request_values.get('cpu') or '—'} / {stub_request_values.get('memory') or '—'}"
        kafka_broker_details = " · ".join(part for part in (
            f"{broker_count} brokers" if broker_count else "broker count unavailable",
            f"Kafka {kafka['kafka_version']}" if kafka.get("kafka_version") else "",
        ) if part)
        kafka_card_colors = 'fill="#fef3c7" stroke="#d97706"'
        warmup_workloads = []
        if broker_targets:
            optional = len(broker_targets) < len(selected_targets)
            dash = ' stroke-dasharray="6 4"' if optional else ""
            broker_configs = [target.warmup.get("broker_config") or {} for target in broker_targets]
            resource_lines = {resource_display_lines(config.get("resources") or {}) for config in broker_configs}
            broker_resources = next(iter(resource_lines)) if len(resource_lines) == 1 else ("Resources vary by target",)
            heaps = {f"JVM heap {config['heap']}" if config.get("heap") else "" for config in broker_configs}
            broker_heap = next(iter(heaps)) if len(heaps) == 1 else "JVM heap varies by target"
            versions = {target.warmup.get("broker_version") for target in broker_targets}
            kafka_version = next(iter(versions)) if len(versions) == 1 else None
            broker_runtime = f"1 pod · Kafka {kafka_version}" if kafka_version else "1 pod · Kafka version unavailable"
            if len(versions - {None}) > 1:
                broker_runtime = "1 pod · Kafka version varies by target"
            warmup_group = node_groups.get("warmup")
            warmup_disk = warmup_group.get("disk_size_gib") if isinstance(warmup_group, dict) else None
            warmup_group_details = " · ".join(part for part in (
                f"{warmup_disk} GiB EBS" if warmup_disk else "",
                "Enabled for selected targets" if optional else "",
            ) if part)
            warmup_workloads = [
                '<rect data-boundary="warmup-workloads" x="405" y="550" width="370" height="300" rx="14" fill="#ffffff" stroke="#94a3b8" stroke-width="2" stroke-dasharray="7 5"/>',
                '<text class="card-title" x="425" y="580">EKS workloads: Warmup</text>',
                *text_block("detail", 425, 605, [node_group_label("warmup"), warmup_group_details]),
                f'<rect data-service-card="warmup-kafka" x="425" y="650" width="330" height="175" rx="8" {kafka_card_colors}{dash}/>',
                service_icon("apache-kafka", 443, 666, 32),
                '<text class="card-title" x="487" y="688">Warmup Kafka</text>',
                *text_block("detail", 443, 721, [broker_runtime, *broker_resources, broker_heap], line_height=24),
                f'<path data-flow="application-to-warmup-kafka" d="M590 473.3 V537 H392 V737.5 H425" fill="none" stroke="#475569" stroke-width="2"{dash} marker-end="url(#arrow)"/>',
            ]
        body = [
            '<rect data-boundary="aws" x="8" y="45" width="1264" height="925" rx="14" fill="#ffffff" stroke="#232f3e" stroke-width="2"/>',
            service_icon("environment-aws", 28, 61, 34),
            f'<text class="title" x="76" y="82">AWS environment · {esc(region or "region unavailable")}</text>',
            '<g data-aws-content="true" transform="translate(0 75)">',
            '<rect data-boundary="eks" x="20" y="55" width="775" height="815" rx="12" fill="#f8fafc" stroke="#326ce5" stroke-width="2"/>',
            service_icon("environment-kubernetes", 42, 72, 32),
            f'<text class="card-title" x="85" y="91">{esc(platform)}{(" " + esc(version)) if version else ""}</text>',

            '<rect data-boundary="support-workloads" x="38" y="130" width="340" height="620" rx="14" fill="#ffffff" stroke="#94a3b8" stroke-width="2" stroke-dasharray="7 5"/>',
            '<text class="card-title" x="55" y="160">EKS workloads: Support</text>',
            f'<text class="detail" x="55" y="184">{esc(node_group_label("support"))}</text>',
            '<rect data-boundary="application-workloads" x="405" y="130" width="370" height="395" rx="14" fill="#ffffff" stroke="#16a34a" stroke-width="2" stroke-dasharray="7 5"/>',
            '<text class="card-title" x="425" y="160">EKS workloads: Application</text>',
            f'<text class="detail" x="425" y="184">{esc(node_group_label("application"))}</text>',
            '<text class="detail" x="425" y="207">Target-dependent workload settings</text>',

            '<rect data-service-card="load-generator" x="60" y="210" width="295" height="185" rx="8" fill="#ede9fe" stroke="#7c3aed"/>',
            service_icon("load-generator", 78, 228, 32),
            '<text class="card-title" x="122" y="249">Load generator</text>',
            f'<text class="muted" x="78" y="285">{generator_pods} {generator_pod_label} · indexed Job</text>',
            f'<text class="muted" x="78" y="310">{esc(load_request_line)}</text>',
            f'<text class="muted" x="78" y="335">{esc(generator_worker_runtime)}</text>',
            f'<text class="muted" x="78" y="358">{esc(java_label("load_generator"))}</text>',
            f'<text class="detail" x="78" y="381">{esc(str(generator_tps) + " aggregate TPS") if generator_tps is not None else "configured load profile"}</text>',

            '<rect data-service-card="application" x="425" y="283.3" width="330" height="190" rx="8" fill="#dcfce7" stroke="#16a34a"/>',
            service_icon("application", 443, 301, 32),
            '<text class="card-title" x="487" y="322">Measured application</text>',
            f'<text class="muted" x="443" y="358">{esc(app_replica_label)}</text>',
            f'<text class="muted" x="443" y="385">{esc(application_request_line if shared_resources else "resources vary by target")}</text>',
            f'<text class="muted" x="443" y="412">{esc(java_label("application"))}</text>',
            '<text class="detail" x="443" y="448">Target-specific configuration</text>',

            '<rect data-service-card="stubs" x="60" y="420" width="295" height="145" rx="8" fill="#e0f2fe" stroke="#0284c7"/>',
            service_icon("demo-stubs", 78, 438, 32),
            '<text class="card-title" x="122" y="459">HTTP downstream stubs</text>',
            f'<text class="muted" x="78" y="492">{esc(stub_runtime)}</text>',
            f'<text class="muted" x="78" y="516">{esc(stub_request_line)}</text>',
            '<text class="detail" x="78" y="540">Behavior defined by the test</text>',

            '<text class="detail" x="60" y="598">Telemetry collection inside EKS</text>',
            service_icon("alloy", 78, 626, 24),
            f'<text class="muted" x="114" y="636">{esc(component_title("Grafana Alloy"))}</text>',
            '<text class="detail" x="114" y="656">Metrics and pod logs</text>',
            service_icon("kafka-exporter", 78, 691, 24),
            f'<text class="muted" x="114" y="701">{esc(component_title("Kafka exporter"))}</text>',
            '<text class="detail" x="114" y="721">Offsets and consumer lag</text>',

            *warmup_workloads,

            f'<rect data-service-card="msk" x="855" y="120" width="370" height="150" rx="8" {kafka_card_colors}/>',
            service_icon("apache-kafka", 875, 140, 34),
            f'<text class="card-title" x="921" y="161">{esc(kafka_title)}</text>',
            f'<text class="muted" x="875" y="197">{esc(kafka_broker_details)}</text>',
            f'<text class="emphasis" x="875" y="223">{esc(" / ".join(str(value) for value in environment.get("target_msk_instance_types", []) if value) or str(kafka.get("instance_type") or "broker type unavailable"))}</text>',
            '<text class="detail" x="875" y="248">Target-dependent broker type</text>',
            '<rect data-service-card="redis" x="855" y="345" width="370" height="130" rx="8" fill="#fee2e2" stroke="#dc2626"/>',
            service_icon("redis-service", 875, 363, 34),
            f'<text class="card-title" x="921" y="384">{esc(redis_service_title)}</text>',
            f'<text class="muted" x="875" y="419">{esc(redis_deployment)}</text>',
            f'<text class="muted" x="875" y="440">{esc("Redis " + str(redis_version)) if redis_version else esc(redis_line)}</text>',

            '<rect data-boundary="runner" x="825" y="500" width="430" height="370" rx="12" fill="#f0f9ff" stroke="#2496ed" stroke-width="2"/>',
            service_icon("environment-ec2", 847, 517, 30),
            '<text class="card-title" x="889" y="536">EC2 · Runner</text>',
            f'<text class="muted" x="847" y="570">{esc(runner_configuration or "instance configuration unavailable")}</text>',
            f'<text class="detail" x="847" y="595">{esc(runner_purpose or "SSM agent · orchestration · artifact staging")}</text>',
            '<rect data-boundary="runner-docker" x="845" y="615" width="390" height="230" rx="10" fill="#ffffff" stroke="#2496ed" stroke-dasharray="5 4"/>',
            service_icon("environment-docker", 858, 630, 26),
            f'<text class="card-title" x="896" y="650">Docker · {len(runner_components) or 6} containers</text>',
            service_icon("victoriametrics", 870, 675, 24),
            '<text class="muted" x="902" y="692">VictoriaMetrics</text>',
            f'<text class="detail" x="902" y="714">{esc(component("VictoriaMetrics").get("version") or "metrics store")}</text>',
            service_icon("loki", 1060, 675, 24),
            '<text class="muted" x="1092" y="692">Loki</text>',
            f'<text class="detail" x="1092" y="714">{esc(component("Loki").get("version") or "log store")}</text>',
            service_icon("grafana", 870, 730, 24),
            '<text class="muted" x="902" y="747">Grafana</text>',
            f'<text class="detail" x="902" y="767">{esc(component("Grafana").get("version") or "dashboards")}</text>',
            service_icon("fluent-bit", 1060, 730, 24),
            '<text class="muted" x="1092" y="747">Fluent Bit</text>',
            f'<text class="detail" x="1092" y="767">{esc(component("Fluent Bit").get("version") or "log transport")}</text>',
            service_icon("cloudwatch", 870, 785, 24),
            '<text class="muted" x="902" y="802">CloudWatch</text>',
            f'<text class="muted" x="902" y="822">exporter <tspan class="detail">{esc(str(cloudwatch_exporter_version or ""))}</tspan></text>',
            service_icon("vmagent", 1060, 785, 24),
            '<text class="muted" x="1092" y="802">vmagent</text>',
            f'<text class="detail" x="1092" y="822">{esc(component("vmagent").get("version") or "metrics transport")}</text>',

            '<path data-flow="load-to-kafka" d="M355 302.5 H390 V245 H820 V195 H855" fill="none" stroke="#475569" stroke-width="2" marker-end="url(#arrow)"/>',
            '<path data-flow="kafka-to-application" d="M1040 270 V300 H810 V346.6 H755" fill="none" stroke="#475569" stroke-width="2" marker-end="url(#arrow)"/>',
            '<path data-flow="application-to-redis" d="M755 410 H855" fill="none" stroke="#475569" stroke-width="2" marker-end="url(#arrow)"/>',
            '<path data-flow="application-to-stubs" d="M425 378.3 H390 V492.5 H355" fill="none" stroke="#475569" stroke-width="2" marker-end="url(#arrow)"/>',
            '</g>',
        ]
    elif split_internal_lab:
        controller_extra = 100 if controller_broker_count else 0
        width, height = 1280, 1040 + controller_extra
        worker_name = worker_names[0]
        controller_model, controller_summary = host_summary(controller_name, hardware)
        worker_model, worker_summary = host_summary(worker_name)
        load_request_line, load_limit_line = resource_display_lines(load_resources)
        stub_request_line, stub_limit_line = resource_display_lines(stub_resources)
        controller_header_lines = wrap_words(controller_model, 74) + wrap_detail_parts(controller_summary, 74)
        worker_header_lines = wrap_words(worker_model, 38) + wrap_detail_parts(worker_summary, 38)
        body = [
            f'<text class="title" x="30" y="32">Resolved two-host environment · {esc(provider)}</text>',
            f'<rect x="20" y="55" width="820" height="{970 + controller_extra}" rx="12" fill="{PANEL_BACKGROUND}" stroke="{PANEL_BORDER}" stroke-width="2"/>',
            f'<text class="card-title" x="42" y="87">Controller host · {esc(controller_name)}</text>',
            *text_block("detail", 42, 116, controller_header_lines),
            f'<rect x="870" y="55" width="390" height="{970 + controller_extra}" rx="12" fill="#fafafa" stroke="#64748b" stroke-width="2"/>',
            f'<text class="card-title" x="895" y="87">Application worker · {esc(worker_name)}</text>',
            *text_block("detail", 895, 116, worker_header_lines),

            f'<rect data-boundary="controller-kubernetes" x="45" y="205" width="350" height="{780 + controller_extra}" rx="10" fill="#eff6ff" stroke="#326ce5" stroke-width="2"/>',
            service_icon("environment-kubernetes", 65, 222, 32),
            '<text class="card-title" x="108" y="242">Kubernetes server</text>',
            f'<text class="detail" x="108" y="270">{esc(platform)} {esc(version)}</text>',
            '<text class="detail" x="108" y="298">Control plane and support</text>',
            '<text class="detail" x="108" y="326">workloads</text>',
            '<rect data-service-card="load-generator" x="65" y="345" width="310" height="220" rx="8" fill="#ede9fe" stroke="#7c3aed"/>',
            service_icon("load-generator", 83, 363, 30),
            '<text class="card-title" x="125" y="382">Load generator</text>',
            f'<text class="muted" x="83" y="414">{esc(f"{generator_pods} {generator_pod_label} · indexed Job")}</text>',
            f'<text class="muted" x="83" y="438">{esc(generator_worker_runtime)}</text>',
            f'<text class="detail" x="83" y="462">{esc(java_label("load_generator"))}</text>',
            f'<text class="detail" x="83" y="486">{esc(load_request_line)}</text>',
            f'<text class="detail" x="83" y="510">{esc(load_limit_line)}</text>',
            f'<text class="detail" x="83" y="540">{esc(f"{generator_tps} aggregate TPS")}</text>',
            '<rect data-service-card="stubs" x="65" y="585" width="310" height="165" rx="8" fill="#e0f2fe" stroke="#0284c7"/>',
            service_icon("demo-stubs", 83, 603, 30),
            '<text class="card-title" x="125" y="622">HTTP downstream stubs</text>',
            f'<text class="muted" x="83" y="654">{esc(stub_runtime)}</text>',
            f'<text class="detail" x="83" y="678">{esc(stub_request_line)}</text>',
            f'<text class="detail" x="83" y="702">{esc(stub_limit_line)}</text>',
            '<rect x="65" y="770" width="310" height="190" rx="8" fill="#ffffff" stroke="#94a3b8" stroke-dasharray="5 4"/>',
            '<text class="card-title" x="83" y="798">Telemetry inside Kubernetes</text>',
            service_icon("prometheus", 83, 817, 26),
            '<text class="muted" x="117" y="834">Prometheus</text>',
            f'<text class="detail" x="117" y="857">{esc(component("Prometheus").get("version") or "version unavailable")} · metrics store</text>',
            service_icon("alloy", 83, 883, 26),
            '<text class="muted" x="117" y="900">Grafana Alloy</text>',
            f'<text class="detail" x="117" y="923">{esc(component("Grafana Alloy").get("version") or "version unavailable")} · pod logs</text>',

            '<rect data-boundary="controller-docker" x="420" y="205" width="395" height="780" rx="10" fill="#f0f9ff" stroke="#2496ed" stroke-width="2"/>',
            service_icon("environment-docker", 440, 222, 32),
            '<text class="card-title" x="483" y="242">Docker host services</text>',
            f'<text class="detail" x="483" y="270">Runs on controller · {esc(controller_name)}</text>',
            '<rect data-service-card="kafka" x="440" y="325" width="355" height="190" rx="8" fill="#fef3c7" stroke="#d97706"/>',
            service_icon("apache-kafka", 458, 343, 30),
            '<text class="card-title" x="500" y="362">Apache Kafka</text>',
            f'<text class="muted" x="458" y="394">{esc((f"{broker_count} brokers") if broker_count else "broker count unavailable")} · Kafka {esc(str(kafka.get("kafka_version") or "version unavailable"))}</text>',
            f'<text class="detail" x="458" y="418">{esc(kafka_limits)}</text>',
            '<text class="detail" x="458" y="442">per broker</text>',
            f'<text class="detail" x="458" y="466">{esc(java_label("kafka"))}</text>',
            '<rect data-service-card="redis" x="440" y="545" width="355" height="130" rx="8" fill="#fee2e2" stroke="#dc2626"/>',
            service_icon("redis-service", 458, 563, 30),
            f'<text class="card-title" x="500" y="582">{esc(redis_title.replace(" · host container", ""))}</text>',
            f'<text class="detail" x="458" y="620">{esc(redis_line.replace("Docker container · ", ""))}</text>',
            '<rect x="440" y="700" width="355" height="260" rx="8" fill="#ffffff" stroke="#94a3b8" stroke-dasharray="5 4"/>',
            '<text class="card-title" x="458" y="728">Telemetry inside Docker</text>',
            service_icon("kafka-exporter", 458, 747, 24),
            '<text class="muted" x="490" y="764">Kafka exporter</text>',
            f'<text class="detail" x="490" y="787">{esc(component("Kafka exporter").get("version") or "version unavailable")}</text>',
            service_icon("process-exporter", 615, 747, 24),
            '<text class="muted" x="647" y="764">process-exporter</text>',
            f'<text class="detail" x="647" y="787">{esc(component("process-exporter").get("version") or "version unavailable")}</text>',
            service_icon("fluent-bit", 458, 815, 24),
            '<text class="muted" x="490" y="832">Fluent Bit</text>',
            f'<text class="detail" x="490" y="855">{esc(component("Fluent Bit").get("version") or "version unavailable")}</text>',
            service_icon("loki", 615, 815, 24),
            '<text class="muted" x="647" y="832">Loki</text>',
            f'<text class="detail" x="647" y="855">{esc(component("Loki").get("version") or "version unavailable")}</text>',
            service_icon("grafana", 458, 883, 24),
            '<text class="muted" x="490" y="900">Grafana</text>',
            f'<text class="detail" x="490" y="923">{esc(component("Grafana").get("version") or "version unavailable")}</text>',

            '<rect data-boundary="application-kubernetes" x="895" y="205" width="340" height="780" rx="10" fill="#eff6ff" stroke="#326ce5" stroke-width="2"/>',
            service_icon("environment-kubernetes", 915, 222, 32),
            '<text class="card-title" x="958" y="242">Kubernetes agent</text>',
            f'<text class="detail" x="958" y="270">{esc(platform)} {esc(version)}</text>',
            '<text class="detail" x="958" y="298">Application workloads</text>',
            '<rect data-service-card="application" x="920" y="350" width="290" height="220" rx="8" fill="#dcfce7" stroke="#16a34a"/>',
            service_icon("application", 938, 368, 30),
            '<text class="card-title" x="980" y="387">Measured application</text>',
            *text_block("detail", 938, 422, application_runtime),
            *warmup_kafka_card(920, 725, 290, worker_broker_count, "M1065 570 V725"),
            *warmup_kafka_card(65, 970, 310, controller_broker_count, "M1210 550 H1223 V995 H405 V1015 H375"),

            '<path data-flow="load-to-kafka" d="M375 455 H405 V420 H440" fill="none" stroke="#475569" stroke-width="2" marker-end="url(#arrow)"/>',
            '<path data-flow="kafka-to-application" d="M795 420 H855 V450 H920" fill="none" stroke="#475569" stroke-width="2" marker-end="url(#arrow)"/>',
            '<path data-flow="application-to-redis" d="M920 550 H855 V610 H795" fill="none" stroke="#475569" stroke-width="2" marker-end="url(#arrow)"/>',
            f'<path data-flow="application-to-stubs" d="M{980 if worker_broker_count else 1065} 570 V687.5 H410 V667.5 H375" fill="none" stroke="#475569" stroke-width="2" marker-end="url(#arrow)"/>',
            f'<text class="detail" x="42" y="{1012 + controller_extra}">Controller: orchestration, load generation, dependencies and observability</text>',
            f'<text class="detail" x="1235" y="{1012 + controller_extra}" text-anchor="end">Worker: {"app and Warmup Kafka" if worker_broker_count else "measured application only"}</text>',
        ]
    else:
        broker_extra = 100 if broker_targets else 0
        width, height = 1280, 1080 + broker_extra
        controller_model, controller_summary = host_summary(controller_name, hardware)
        host_header_lines = (
            wrap_words(controller_model, 105)
            + wrap_detail_parts(controller_summary, 105)
            + wrap_detail_parts(os_line, 105)
        )
        controller_node = nodes_by_name.get(controller_name, first_node)
        controller_allocatable_cpu = controller_node.get("allocatable_cpu") or controller_node.get("cpu")
        controller_memory_match = re.fullmatch(
            r"(\d+)(Ki|Mi|Gi)",
            str(controller_node.get("allocatable_memory") or controller_node.get("memory") or ""),
        )
        controller_allocatable_memory = ""
        if controller_memory_match:
            memory_gib = int(controller_memory_match.group(1)) * {
                "Ki": 1 / (1024 * 1024),
                "Mi": 1 / 1024,
                "Gi": 1,
            }[controller_memory_match.group(2)]
            controller_allocatable_memory = f"{memory_gib:.0f} GiB allocatable"
        single_node_line = " · ".join(part for part in [
            f"{controller_node.get('instance_type') or 'Kubernetes'} node",
            f"{controller_allocatable_cpu} allocatable CPU" if controller_allocatable_cpu else "",
            controller_allocatable_memory,
        ] if part)
        kubernetes_detail_lines = wrap_detail_parts(single_node_line, 68)
        load_request_line, load_limit_line = resource_display_lines(load_resources)
        stub_request_line, stub_limit_line = resource_display_lines(stub_resources)
        body = [
            f'<text class="title" x="30" y="32">Resolved single-host environment · {esc(provider)}</text>',
            f'<rect x="20" y="55" width="1240" height="{1010 + broker_extra}" rx="12" fill="{PANEL_BACKGROUND}" stroke="{PANEL_BORDER}" stroke-width="2"/>',
            f'<text class="card-title" x="42" y="87">Physical host · {esc(controller_name)}</text>',
            *text_block("detail", 42, 116, host_header_lines),

            f'<rect data-boundary="kubernetes" x="45" y="200" width="750" height="{820 + broker_extra}" rx="10" fill="#eff6ff" stroke="#326ce5" stroke-width="2"/>',
            service_icon("environment-kubernetes", 65, 217, 32),
            '<text class="card-title" x="108" y="237">Kubernetes server</text>',
            f'<text class="detail" x="108" y="265">{esc(platform)} {esc(version)}</text>',
            *text_block("detail", 108, 293, kubernetes_detail_lines, 28),

            f'<path data-boundary="support-workloads" d="M69 345 H411 Q425 345 425 359 V711 Q425 725 439 725 H761 Q775 725 775 739 V{986 + broker_extra} Q775 {1000 + broker_extra} 761 {1000 + broker_extra} H69 Q55 {1000 + broker_extra} 55 {986 + broker_extra} V359 Q55 345 69 345 Z" fill="#ffffff" stroke="#94a3b8" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" stroke-dasharray="7 5"/>',
            '<text class="card-title" x="75" y="375">Kubernetes workloads: Support</text>',
            '<text class="detail" x="75" y="399">Load generation, stubs and telemetry</text>',
            '<rect data-boundary="application-workloads" x="435" y="345" width="340" height="370" rx="14" fill="#ffffff" stroke="#16a34a" stroke-width="2" stroke-dasharray="7 5"/>',
            '<text class="card-title" x="455" y="375">Kubernetes workloads: Application</text>',
            '<text class="detail" x="455" y="399">Measured target workload</text>',

            '<rect data-service-card="load-generator" x="75" y="425" width="320" height="245" rx="8" fill="#ede9fe" stroke="#7c3aed"/>',
            service_icon("load-generator", 93, 443, 30),
            '<text class="card-title" x="135" y="462">Load generator</text>',
            f'<text class="muted" x="93" y="494">{esc(f"{generator_pods} {generator_pod_label} · indexed Job")}</text>',
            f'<text class="muted" x="93" y="518">{esc(generator_worker_runtime)}</text>',
            f'<text class="detail" x="93" y="542">{esc(java_label("load_generator"))}</text>',
            f'<text class="detail" x="93" y="566">{esc(load_request_line)}</text>',
            f'<text class="detail" x="93" y="590">{esc(load_limit_line)}</text>',
            f'<text class="detail" x="93" y="638">{esc(f"{generator_tps} aggregate TPS")}</text>',

            '<rect data-service-card="application" x="455" y="425" width="300" height="225" rx="8" fill="#dcfce7" stroke="#16a34a"/>',
            service_icon("application", 473, 443, 30),
            '<text class="card-title" x="515" y="462">Measured application</text>',
            *text_block("detail", 473, 497, application_runtime),
            *warmup_kafka_card(445, 990, 310, len(broker_targets), "M755 625 H765 V1035 H755"),

            '<rect data-service-card="stubs" x="75" y="755" width="320" height="165" rx="8" fill="#e0f2fe" stroke="#0284c7"/>',
            service_icon("demo-stubs", 93, 773, 30),
            '<text class="card-title" x="135" y="792">HTTP downstream stubs</text>',
            f'<text class="muted" x="93" y="824">{esc(stub_runtime)}</text>',
            f'<text class="detail" x="93" y="848">{esc(stub_request_line)}</text>',
            f'<text class="detail" x="93" y="872">{esc(stub_limit_line)}</text>',

            '<rect x="445" y="755" width="310" height="220" rx="8" fill="#ffffff" stroke="#94a3b8" stroke-dasharray="5 4"/>',
            '<text class="card-title" x="463" y="783">Telemetry inside Kubernetes</text>',
            service_icon("prometheus", 463, 802, 26),
            '<text class="muted" x="497" y="819">Metrics store</text>',
            '<text class="muted" x="497" y="843">Prometheus</text>',
            f'<text class="detail" x="497" y="867">{esc(component("Prometheus").get("version") or "version unavailable")}</text>',
            service_icon("alloy", 463, 891, 26),
            '<text class="muted" x="497" y="908">Pod logs</text>',
            '<text class="muted" x="497" y="932">Grafana Alloy</text>',
            f'<text class="detail" x="497" y="956">{esc(component("Grafana Alloy").get("version") or "version unavailable")}</text>',

            '<rect data-boundary="docker" x="825" y="200" width="410" height="820" rx="10" fill="#f0f9ff" stroke="#2496ed" stroke-width="2"/>',
            service_icon("environment-docker", 845, 217, 32),
            '<text class="card-title" x="888" y="237">Docker host services</text>',
            f'<text class="detail" x="888" y="265">Runs on physical host · {esc(controller_name)}</text>',

            '<rect data-service-card="kafka" x="845" y="345" width="370" height="190" rx="8" fill="#fef3c7" stroke="#d97706"/>',
            service_icon("apache-kafka", 863, 363, 30),
            '<text class="card-title" x="905" y="382">Apache Kafka</text>',
            f'<text class="muted" x="863" y="414">{esc((f"{broker_count} brokers") if str(broker_count) != "1" else "1 broker")} · Kafka {esc(str(kafka.get("kafka_version") or "version unavailable"))}</text>',
            f'<text class="detail" x="863" y="438">{esc(kafka_limits)}</text>',
            '<text class="detail" x="863" y="462">per broker</text>',
            f'<text class="detail" x="863" y="486">{esc(java_label("kafka"))}</text>',

            '<rect data-service-card="redis" x="845" y="565" width="370" height="130" rx="8" fill="#fee2e2" stroke="#dc2626"/>',
            service_icon("redis-service", 863, 583, 30),
            f'<text class="card-title" x="905" y="602">{esc(redis_title.replace(" · host container", ""))}</text>',
            f'<text class="detail" x="863" y="640">{esc(redis_line.replace("Docker container · ", ""))}</text>',

            '<rect x="845" y="725" width="370" height="250" rx="8" fill="#ffffff" stroke="#94a3b8" stroke-dasharray="5 4"/>',
            '<text class="card-title" x="863" y="753">Telemetry inside Docker</text>',
            service_icon("kafka-exporter", 863, 772, 24),
            '<text class="muted" x="895" y="789">Kafka exporter</text>',
            f'<text class="detail" x="895" y="812">{esc(component("Kafka exporter").get("version") or "version unavailable")}</text>',
            service_icon("process-exporter", 1035, 772, 24),
            '<text class="muted" x="1067" y="789">process-exporter</text>',
            f'<text class="detail" x="1067" y="812">{esc(component("process-exporter").get("version") or "version unavailable")}</text>',
            service_icon("fluent-bit", 863, 840, 24),
            '<text class="muted" x="895" y="857">Fluent Bit</text>',
            f'<text class="detail" x="895" y="880">{esc(component("Fluent Bit").get("version") or "version unavailable")}</text>',
            service_icon("loki", 1035, 840, 24),
            '<text class="muted" x="1067" y="857">Loki</text>',
            f'<text class="detail" x="1067" y="880">{esc(component("Loki").get("version") or "version unavailable")}</text>',
            service_icon("grafana", 863, 908, 24),
            '<text class="muted" x="895" y="925">Grafana</text>',
            f'<text class="detail" x="895" y="948">{esc(component("Grafana").get("version") or "version unavailable")}</text>',

            '<path data-flow="load-to-kafka" d="M395 547.5 H410 V330 H1030 V345" fill="none" stroke="#475569" stroke-width="2" marker-end="url(#arrow)"/>',
            '<path data-flow="kafka-to-application" d="M845 440 H810 V535 H755" fill="none" stroke="#475569" stroke-width="2" marker-end="url(#arrow)"/>',
            '<path data-flow="application-to-stubs" d="M455 560 H410 V837.5 H395" fill="none" stroke="#475569" stroke-width="2" marker-end="url(#arrow)"/>',
            '<path data-flow="application-to-redis" d="M755 590 H810 V630 H845" fill="none" stroke="#475569" stroke-width="2" marker-end="url(#arrow)"/>',
            f'<text class="detail" x="42" y="{1048 + broker_extra}">All shown workloads and services run on this physical host</text>',
        ]
    body.append('<defs><marker id="arrow" markerWidth="8" markerHeight="8" refX="6" refY="3" orient="auto"><path d="M0,0 L0,6 L6,3 z" fill="#475569"/></marker></defs>')
    view_box = (0, 35, 1280, 945) if kafka_mode != "docker" else None
    return svg_document(width, height, body, "Resolved environment topology", view_box=view_box)


def smoothed_line_path(points: list[tuple[float, float]], radius: float = 10) -> str:
    unique = []
    for point in points:
        if not unique or point != unique[-1]:
            unique.append(point)
    if not unique:
        return ""
    if len(unique) == 1:
        return f"M {unique[0][0]:.1f} {unique[0][1]:.1f}"
    commands = [f"M {unique[0][0]:.1f} {unique[0][1]:.1f}"]
    for index in range(1, len(unique) - 1):
        previous = unique[index - 1]
        current = unique[index]
        following = unique[index + 1]
        before_distance = math.hypot(current[0] - previous[0], current[1] - previous[1])
        after_distance = math.hypot(following[0] - current[0], following[1] - current[1])
        trim = min(radius, before_distance / 3, after_distance / 3)
        before = (
            current[0] + (previous[0] - current[0]) * trim / before_distance,
            current[1] + (previous[1] - current[1]) * trim / before_distance,
        )
        after = (
            current[0] + (following[0] - current[0]) * trim / after_distance,
            current[1] + (following[1] - current[1]) * trim / after_distance,
        )
        commands.append(f"L {before[0]:.1f} {before[1]:.1f}")
        commands.append(f"Q {current[0]:.1f} {current[1]:.1f} {after[0]:.1f} {after[1]:.1f}")
    commands.append(f"L {unique[-1][0]:.1f} {unique[-1][1]:.1f}")
    return " ".join(commands)


def action_icon(action: str, x: float, y: float, size: float = 28, role: str = "action") -> str:
    color = ACTION_COLORS.get(action, ACTION_COLORS["chaos"])
    center_x = x + size / 2
    center_y = y + size / 2
    common = 'stroke="white" stroke-width="1.8" fill="none" stroke-linecap="round" stroke-linejoin="round"'
    if action == "delete":
        symbol = (
            f'<path d="M {x+9:.1f} {y+10:.1f} L {x+10:.1f} {y+22:.1f} L {x+18:.1f} {y+22:.1f} L {x+19:.1f} {y+10:.1f}" {common}/>'
            f'<line x1="{x+7:.1f}" y1="{y+8:.1f}" x2="{x+21:.1f}" y2="{y+8:.1f}" {common}/>'
            f'<line x1="{x+11:.1f}" y1="{y+5:.1f}" x2="{x+17:.1f}" y2="{y+5:.1f}" {common}/>'
        )
    elif action == "scale":
        symbol = (
            f'<path d="M {x+9:.1f} {y+13:.1f} L {x+14:.1f} {y+8:.1f} L {x+19:.1f} {y+13:.1f}" {common}/>'
            f'<line x1="{x+14:.1f}" y1="{y+8:.1f}" x2="{x+14:.1f}" y2="{y+20:.1f}" {common}/>'
            f'<path d="M {x+8:.1f} {y+22:.1f} H {x+20:.1f}" {common}/>'
        )
    elif action == "sequence":
        symbol = (
            f'<path d="M {x+20:.1f} {y+9:.1f} A 8 8 0 0 0 {x+7:.1f} {y+14:.1f}" {common}/>'
            f'<path d="M {x+8:.1f} {y+10:.1f} L {x+7:.1f} {y+15:.1f} L {x+12:.1f} {y+14:.1f}" {common}/>'
            f'<path d="M {x+8:.1f} {y+19:.1f} A 8 8 0 0 0 {x+21:.1f} {y+14:.1f}" {common}/>'
            f'<path d="M {x+20:.1f} {y+18:.1f} L {x+21:.1f} {y+13:.1f} L {x+16:.1f} {y+14:.1f}" {common}/>'
        )
    elif action == "delay":
        symbol = (
            f'<circle cx="{center_x:.1f}" cy="{center_y:.1f}" r="8" {common}/>'
            f'<line x1="{center_x:.1f}" y1="{center_y:.1f}" x2="{center_x:.1f}" y2="{y+9:.1f}" {common}/>'
            f'<line x1="{center_x:.1f}" y1="{center_y:.1f}" x2="{x+19:.1f}" y2="{y+17:.1f}" {common}/>'
        )
    elif action == "crash":
        symbol = f'<path d="M {x+16:.1f} {y+4:.1f} L {x+8:.1f} {y+16:.1f} H {x+14:.1f} L {x+12:.1f} {y+24:.1f} L {x+21:.1f} {y+12:.1f} H {x+15:.1f} Z" fill="white"/>'
    elif action == "restart":
        symbol = (
            f'<path d="M {x+21:.1f} {y+10:.1f} A 9 9 0 1 0 {x+21:.1f} {y+19:.1f}" {common}/>'
            f'<path d="M {x+18:.1f} {y+6:.1f} L {x+22:.1f} {y+10:.1f} L {x+17:.1f} {y+11:.1f}" {common}/>'
        )
    elif action == "degradation":
        symbol = (
            f'<path d="M {x+7:.1f} {y+19:.1f} A 8 8 0 0 1 {x+21:.1f} {y+19:.1f}" {common}/>'
            f'<line x1="{center_x:.1f}" y1="{y+18:.1f}" x2="{x+10:.1f}" y2="{y+13:.1f}" {common}/>'
            f'<circle cx="{center_x:.1f}" cy="{y+18:.1f}" r="1.5" fill="white"/>'
        )
    elif action == "network":
        symbol = (
            f'<circle cx="{x+8:.1f}" cy="{y+9:.1f}" r="2.5" {common}/>'
            f'<circle cx="{x+20:.1f}" cy="{y+19:.1f}" r="2.5" {common}/>'
            f'<line x1="{x+10:.1f}" y1="{y+11:.1f}" x2="{x+18:.1f}" y2="{y+17:.1f}" {common}/>'
            f'<line x1="{x+7:.1f}" y1="{y+22:.1f}" x2="{x+21:.1f}" y2="{y+6:.1f}" {common}/>'
        )
    elif action == "outage":
        symbol = (
            f'<path d="M {x+9:.1f} {y+9:.1f} A 9 9 0 1 0 {x+19:.1f} {y+9:.1f}" {common}/>'
            f'<line x1="{center_x:.1f}" y1="{y+4:.1f}" x2="{center_x:.1f}" y2="{y+14:.1f}" {common}/>'
        )
    elif action == "measurement":
        symbol = (
            f'<circle cx="{center_x:.1f}" cy="{y+16:.1f}" r="7" {common}/>'
            f'<line x1="{center_x:.1f}" y1="{y+16:.1f}" x2="{center_x:.1f}" y2="{y+11:.1f}" {common}/>'
            f'<line x1="{center_x:.1f}" y1="{y+16:.1f}" x2="{x+19:.1f}" y2="{y+19:.1f}" {common}/>'
            f'<line x1="{x+12:.1f}" y1="{y+5:.1f}" x2="{x+16:.1f}" y2="{y+5:.1f}" {common}/>'
        )
    elif action == "diagnostic":
        symbol = (
            f'<rect x="{x+7:.1f}" y="{y+10:.1f}" width="14" height="10" rx="2" {common}/>'
            f'<circle cx="{x+14:.1f}" cy="{y+15:.1f}" r="2.5" {common}/>'
            f'<path d="M {x+10:.1f} {y+10:.1f} L {x+12:.1f} {y+7:.1f} H {x+16:.1f} L {x+18:.1f} {y+10:.1f}" {common}/>'
        )
    elif action == "network-counters":
        symbol = (
            f'<path d="M {x+7:.1f} {y+10:.1f} H {x+20:.1f}" {common}/>'
            f'<path d="M {x+17:.1f} {y+7:.1f} L {x+21:.1f} {y+10:.1f} L {x+17:.1f} {y+13:.1f}" {common}/>'
            f'<path d="M {x+21:.1f} {y+18:.1f} H {x+8:.1f}" {common}/>'
            f'<path d="M {x+11:.1f} {y+15:.1f} L {x+7:.1f} {y+18:.1f} L {x+11:.1f} {y+21:.1f}" {common}/>'
        )
    else:
        symbol = f'<text class="icon-letter" x="{center_x:.1f}" y="{center_y+3:.1f}" text-anchor="middle">!</text>'
    return (
        f'<g data-icon-role="{esc(role)}" data-action="{esc(action)}">'
        f'<rect x="{x:.1f}" y="{y:.1f}" width="{size}" height="{size}" rx="6" fill="{color}"/>'
        f'{symbol}</g>'
    )


def service_icon_data(target: str) -> tuple[str, str, str, str | None]:
    asset_name, fallback, color = SERVICE_BADGES.get(
        target,
        (target or "unknown", (target[:3] or "?").upper(), "#64748b"),
    )
    for extension, mime_type in (("svg", "image/svg+xml"), ("png", "image/png"), ("webp", "image/webp")):
        path = ICON_ROOT / f"{asset_name}.{extension}"
        if path.is_file():
            encoded = base64.b64encode(path.read_bytes()).decode("ascii")
            return fallback, color, asset_name, f"data:{mime_type};base64,{encoded}"
    return fallback, color, asset_name, None


def service_icon(target: str, x: float, y: float, size: float = 28) -> str:
    fallback, color, asset_name, data_uri = service_icon_data(target)
    badge = "" if data_uri else f'<rect x="{x:.1f}" y="{y:.1f}" width="{size}" height="{size}" rx="6" fill="{color}"/>'
    content = (
        f'<image x="{x+1:.1f}" y="{y+1:.1f}" width="{size-2:.1f}" height="{size-2:.1f}" '
        f'href="{data_uri}" preserveAspectRatio="xMidYMid meet"/>'
        if data_uri
        else f'<text class="icon-letter" x="{x+size/2:.1f}" y="{y+size/2+3:.1f}" text-anchor="middle">{esc(fallback)}</text>'
    )
    return (
        f'<g data-icon-role="service" data-service="{esc(target)}" data-asset="{esc(asset_name)}">'
        f'{badge}'
        f'{content}</g>'
    )


def stubs_table_rows(scenario: dict[str, Any]) -> list[dict[str, Any]]:
    table = scenario.get("stubs_changes")
    if not isinstance(table, dict) or not isinstance(table.get("rows"), list):
        return []
    return [row for row in table["rows"] if isinstance(row, dict)]


def chaos_card_title(scenario: dict[str, Any]) -> str:
    title = str(scenario.get("title") or scenario.get("type") or "Chaos")
    for prefix in (
        "Measurement window • ",
        "Repeating chaos sequence • ",
        "Kafka network packet capture • ",
    ):
        if title.startswith(prefix):
            compact = title.removeprefix(prefix).strip()
            return compact[:1].upper() + compact[1:]
    return title


def chaos_card_time_label(scenario: dict[str, Any]) -> str:
    at = float(scenario.get("at_seconds") or 0)
    duration = scenario.get("duration_seconds")
    if duration is None:
        return format_duration(at)
    end = float(scenario.get("end_seconds") or at)
    return f"{format_duration(at)}–{format_duration(end)}"


CARD_TEXT_MARGIN = 8
CARD_TEXT_GAP = CARD_TEXT_MARGIN * 2
CARD_RIGHT_PADDING = 16
LOAD_AXIS_FONT_SIZE = 14
LOAD_CARD_TITLE_FONT_SIZE = 15
LOAD_CARD_TIME_FONT_SIZE = 14
LOAD_TITLE_LINE_HEIGHT = 19
LOAD_LEGEND_FONT_SIZE = 14
LOAD_CARD_ROW_GAP = 10
LOAD_FRAME_INSET = 8
LOAD_FRAME_PADDING = 10


def estimated_text_width(value: str, font_size: float) -> float:
    width = 0.0
    for character in value:
        if character in " ilIjtfr1.,:;|'":
            factor = 0.32
        elif character in "MW@":
            factor = 1.00
        elif character in "mw%":
            factor = 0.88
        elif character in "–—":
            factor = 0.70
        elif character.isupper():
            factor = 0.62
        else:
            factor = 0.55
        width += factor * font_size
    return width * 1.12


def wrap_svg_label(text: str, width: float, font_size: float) -> list[str]:
    lines = []
    current = ""
    for word in text.split():
        candidate = f"{current} {word}" if current else word
        if estimated_text_width(candidate, font_size) <= width:
            current = candidate
            continue
        if current:
            lines.append(current)
        current = ""
        for character in word:
            if current and estimated_text_width(current + character, font_size) > width:
                lines.append(current)
                current = ""
            current += character
    if current:
        lines.append(current)
    return lines


@dataclass(frozen=True)
class LoadCardHeader:
    title_offset: int
    title_lines: list[str]
    time: str
    inline_time: bool

    @property
    def height(self) -> int:
        extra_lines = len(self.title_lines) - 1 + bool(self.time and not self.inline_time)
        return 36 + LOAD_TITLE_LINE_HEIGHT * extra_lines


def load_card_header(scenario: dict[str, Any], width: float, *, sequence_step: bool = False) -> LoadCardHeader:
    title = chaos_card_title(scenario)
    target = scenario.get("target") if sequence_step or scenario.get("type") != "sequence" else None
    title_offset = 75 if target else 41
    duration = scenario.get("duration_seconds")
    time = (
        format_duration(float(duration)) if duration is not None else ""
    ) if sequence_step else chaos_card_time_label(scenario)
    available = width - title_offset - CARD_RIGHT_PADDING
    title_width = estimated_text_width(title, LOAD_CARD_TITLE_FONT_SIZE)
    inline_time = bool(
        time and title_width + CARD_TEXT_GAP + estimated_text_width(time, LOAD_CARD_TIME_FONT_SIZE) <= available + 0.01
    )
    lines = wrap_svg_label(title, available, LOAD_CARD_TITLE_FONT_SIZE) or [""]
    return LoadCardHeader(title_offset, lines, time, inline_time)


def load_card_header_svg(header: LoadCardHeader, x: float, y: float) -> list[str]:
    title_x = x + header.title_offset
    result = [
        f'<text class="card-title" x="{title_x:.1f}" y="{y+23+index*LOAD_TITLE_LINE_HEIGHT:.1f}">{esc(line)}</text>'
        for index, line in enumerate(header.title_lines)
    ]
    if header.inline_time:
        title_end = title_x + estimated_text_width(header.title_lines[0], LOAD_CARD_TITLE_FONT_SIZE)
        result.extend([
            f'<text class="card-time" x="{title_end+CARD_TEXT_MARGIN:.1f}" y="{y+23:.1f}" text-anchor="middle">·</text>',
            f'<text class="card-time" x="{title_end+CARD_TEXT_GAP:.1f}" y="{y+23:.1f}">{esc(header.time)}</text>',
        ])
    elif header.time:
        time_y = y + 23 + len(header.title_lines) * LOAD_TITLE_LINE_HEIGHT
        result.append(f'<text class="card-time" x="{title_x:.1f}" y="{time_y:.1f}">{esc(header.time)}</text>')
    return result


def chaos_card_dimensions(
    scenario: dict[str, Any], *, width_limit: float | None = None, sequence_step: bool = False,
) -> tuple[float, float]:
    sequence = scenario.get("type") == "sequence" and not sequence_step
    rows = stubs_table_rows(scenario)
    width_limit = width_limit or (900 if sequence or rows else 680)
    header = load_card_header(scenario, width_limit, sequence_step=sequence_step)
    title_width = estimated_text_width(chaos_card_title(scenario), LOAD_CARD_TITLE_FONT_SIZE)
    time_width = CARD_TEXT_GAP + estimated_text_width(header.time, LOAD_CARD_TIME_FONT_SIZE) if header.time else 0
    width = header.title_offset + title_width + time_width + CARD_RIGHT_PADDING
    steps = [step for step in scenario.get("steps", []) if isinstance(step, dict)] if sequence else []
    if sequence:
        step_widths = [
            chaos_card_dimensions(step, width_limit=width_limit - 16, sequence_step=True)[0] + 16
            for step in steps
        ]
        width = max(300, width, *step_widths)
    if rows:
        width = max(width, 280, 20 + len(rows) * 220)
    width = min(width_limit, width)
    header_height = load_card_header(scenario, width, sequence_step=sequence_step).height
    if sequence:
        return width, header_height + 18 + sum(
            chaos_card_dimensions(step, width_limit=width - 16, sequence_step=True)[1] for step in steps
        )
    if rows:
        table = scenario.get("stubs_changes")
        columns = table.get("columns") if isinstance(table, dict) else []
        return width, header_height + 40 + max(1, len(columns)) * 25
    return width, header_height


def chaos_card_frame(x: float, y: float, width: float, height: float, color: str) -> str:
    return f'<rect x="{x:.1f}" y="{y:.1f}" width="{width:.1f}" height="{height}" rx="8" fill="white" stroke="{color}" stroke-opacity="0.72"/>'


def compact_chaos_card(action: str, title: str, x: float, y: float, width: float) -> list[str]:
    header = LoadCardHeader(41, [title], "", False)
    return [
        chaos_card_frame(x, y, width, header.height, ACTION_COLORS[action]),
        action_icon(action, x + 5, y + 4),
        # Fix the rendered advance to the same width used by card packing.
        # Browser font substitution must not push the title outside its frame.
        f'<text class="card-title" x="{x + header.title_offset:.1f}" y="{y + 23:.1f}" '
        f'textLength="{width - header.title_offset - CARD_RIGHT_PADDING:.1f}" '
        f'lengthAdjust="spacingAndGlyphs">{esc(title)}</text>',
    ]


def duration_arrow(start: float, end: float, y: float, color: str) -> str:
    width = max(0.3, min(6.0, (end - start) / 3))
    height = max(0.5, min(4.0, width * 2 / 3))
    return (
        f'<line data-duration-range="line" x1="{start:.1f}" y1="{y:.1f}" x2="{end:.1f}" y2="{y:.1f}" stroke="{color}" stroke-width="1.4" stroke-opacity="0.86"/>'
        f'<circle data-duration-start="dot" cx="{start:.1f}" cy="{y:.1f}" r="{min(2.8, width):.1f}" fill="{color}"/>'
        f'<path data-duration-arrow="end" d="M {end-width:.1f} {y-height:.1f} L {end:.1f} {y:.1f} L {end-width:.1f} {y+height:.1f}" fill="none" stroke="{color}" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>'
    )


def pack_load_rows(
    spans: list[tuple[int, float, float]], *, gap: float = 0,
) -> list[list[int]]:
    """Place spans in event order, using the highest row with space."""
    rows: list[list[tuple[int, float, float]]] = []
    for span in spans:
        _index, left, right = span
        for row in rows:
            if all(end + gap < left or right + gap < start for _, start, end in row):
                row.append(span)
                break
        else:
            rows.append([span])
    return [[index for index, _, _ in row] for row in rows]


def sequence_steps_svg(
    scenario: dict[str, Any], card_x: float, card_y: float, card_width: float, header_height: float,
) -> list[str]:
    steps = [step for step in scenario.get("steps", []) if isinstance(step, dict)]
    if not steps:
        return []
    separator_y = card_y + header_height + 6
    result = [
        '<g data-sequence-layout="vertical">',
        f'<line x1="{card_x+10:.1f}" y1="{separator_y:.1f}" x2="{card_x+card_width-10:.1f}" '
        f'y2="{separator_y:.1f}" stroke="#ddd6fe"/>',
    ]
    row_x = card_x + 8
    row_width = card_width - 16
    row_y = separator_y + 6
    for index, step in enumerate(steps, start=1):
        _step_width, step_height = chaos_card_dimensions(step, width_limit=row_width, sequence_step=True)
        header = load_card_header(step, row_width, sequence_step=True)
        action = str(step.get("action") or "chaos")
        target = str(step.get("target") or "")
        step_color = ACTION_COLORS.get(action, ACTION_COLORS["chaos"])
        background = "#fafafa" if index % 2 else "#f8fafc"
        result.extend([
            f'<g data-sequence-step="{index}" data-scenario-type="{esc(step.get("type"))}">',
            f'<rect x="{row_x:.1f}" y="{row_y:.1f}" width="{row_width:.1f}" '
            f'height="{step_height:.1f}" rx="6" fill="{background}"/>',
            action_icon(action, row_x + 5, row_y + 4),
            *([service_icon(target, row_x + 38, row_y + 4)] if target else []),
            *load_card_header_svg(header, row_x, row_y),
            *stubs_table_svg(step, row_x, row_y, row_width, step_color, header.height),
            "</g>",
        ])
        row_y += step_height
    result.append("</g>")
    return result


def stubs_table_svg(
    scenario: dict[str, Any],
    card_x: float,
    card_y: float,
    card_width: float,
    color: str,
    header_height: float,
) -> list[str]:
    rows = stubs_table_rows(scenario)
    if not rows:
        return []
    table = scenario.get("stubs_changes")
    raw_columns = table.get("columns") if isinstance(table, dict) else None
    columns = tuple(str(column) for column in raw_columns) if isinstance(raw_columns, list) else ("errors",)
    table_x = card_x + 10
    table_y = card_y + header_height + 6
    table_width = card_width - 20
    stream_width = table_width / len(rows)
    row_height = 25
    result = [
        '<g data-stubs-layout="vertical">',
        f'<line x1="{table_x:.1f}" y1="{table_y-5:.1f}" x2="{table_x+table_width:.1f}" y2="{table_y-5:.1f}" stroke="#e5e7eb"/>',
    ]
    for row_index, row in enumerate(rows):
        stream_x = table_x + row_index * stream_width
        content_x = stream_x + 8
        content_right = stream_x + stream_width - 8
        if row_index % 2 == 0:
            result.append(
                f'<rect x="{stream_x+2:.1f}" y="{table_y:.1f}" width="{stream_width-4:.1f}" '
                f'height="{24+len(columns)*row_height:.1f}" rx="4" fill="#f8fafc"/>'
            )
        result.append(
            f'<text class="table-head" data-stubs-stream="{esc(row.get("id") or "downstream")}" '
            f'x="{stream_x+stream_width/2:.1f}" y="{table_y+15:.1f}" text-anchor="middle">'
            f'{esc(row.get("name") or row.get("id") or "downstream")}</text>'
        )
        values = row.get("values") if isinstance(row.get("values"), dict) else {}
        for column_index, column in enumerate(columns):
            value = values.get(column) if isinstance(values.get(column), dict) else {}
            base = value.get("base")
            new = value.get("new")
            changed = bool(value.get("changed"))
            row_y = table_y + 40 + column_index * row_height
            label = f"{column}, ms" if column != "errors" else "errors, %"
            if changed:
                result.append(
                    f'<rect data-stubs-cell="changed" x="{stream_x+4:.1f}" y="{row_y-16:.1f}" '
                    f'width="{stream_width-8:.1f}" height="{row_height-3:.1f}" rx="4" fill="{color}" fill-opacity="0.10"/>'
                )
            result.append(
                f'<text class="table-head" x="{content_x:.1f}" y="{row_y:.1f}">{label}</text>'
            )
            if changed:
                result.append(
                    f'<text class="table-cell" x="{content_right:.1f}" y="{row_y:.1f}" text-anchor="end">'
                    f'<tspan class="table-base">{esc(base)}</tspan>'
                    f'<tspan class="table-arrow" fill="{color}"> → </tspan>'
                    f'<tspan class="table-new" fill="{color}">{esc(new)}</tspan></text>'
                )
            else:
                result.append(
                    f'<text class="table-cell" x="{content_right:.1f}" y="{row_y:.1f}" text-anchor="end">{esc(new)}</text>'
                )
    result.append("</g>")
    return result


def load_profile_svg(report: ExperimentReport) -> str:
    width = 1000
    phases = report.test_definition.get("load_phases", [])
    load_topics = [
        topic
        for topic in report.test_definition.get("load_topics", [])
        if isinstance(topic, dict) and float(topic.get("percent") or 0) > 0
    ]
    base_tps = float(report.test_definition.get("base_tps") or 0)
    maximum_percent = max(
        [
            100.0,
            *[float(phase["start_percent"]) for phase in phases],
            *[float(phase["end_percent"]) for phase in phases],
        ]
    )
    maximum_tps = max(1.0, base_tps * maximum_percent / 100)
    tps_step = nice_step(maximum_tps)
    axis_max_tps = math.ceil(maximum_tps / tps_step) * tps_step
    tick_width = estimated_text_width(format_tps(axis_max_tps), LOAD_AXIS_FONT_SIZE)
    left, right = max(94, math.ceil(48 + tick_width)), 34
    plot_width = width - left - right
    topic_legend = []
    legend_y = 44
    if load_topics:
        columns = min(len(load_topics), max(1, plot_width // 265))
        slot_width = plot_width / columns
        text_width = slot_width - 27
        for offset in range(0, len(load_topics), columns):
            topic_labels = []
            for topic in load_topics[offset:offset + columns]:
                percent = float(topic.get("percent") or 0)
                rate = maximum_tps * percent / 100
                name = str(topic.get("topic") or "")
                detail = f"{format_tps(percent)}% · max {format_tps(rate)} TPS"
                topic_labels.append((name, detail))
            multiline = any(
                estimated_text_width(f"{name} · {detail}", LOAD_AXIS_FONT_SIZE) > text_width
                for name, detail in topic_labels
            )
            line_count = 1
            for column, (name, detail) in enumerate(topic_labels):
                labels = (
                    wrap_svg_label(name, text_width, LOAD_AXIS_FONT_SIZE)
                    + wrap_svg_label(detail, text_width, LOAD_AXIS_FONT_SIZE)
                    if multiline else [f"{name} · {detail}"]
                )
                item_x = left + column * slot_width
                fill, border, _text = topic_palette(name)
                topic_legend.append(
                    f'<rect data-topic-legend="{esc(name)}" x="{item_x:.1f}" y="{legend_y-10}" width="12" height="12" '
                    f'rx="2" fill="{fill}" stroke="{border}" stroke-width="0.8"/>'
                )
                topic_legend.extend(
                    f'<text class="axis-label" x="{item_x+19:.1f}" y="{legend_y+index*18}">{esc(label)}</text>'
                    for index, label in enumerate(labels)
                )
                line_count = max(line_count, len(labels))
            legend_y += line_count * 18 + 8
    top = max(92, legend_y + 12) if load_topics else 36
    plot_height = 220
    axis_y = top + plot_height
    planned_chaos_scenarios = [
        scenario
        for scenario in report.test_definition.get("chaos_scenarios", [])
        if isinstance(scenario, dict)
    ]
    chaos_scenarios = list(planned_chaos_scenarios)
    measurement_windows = report.test_definition.get("measurement_windows")
    if not isinstance(measurement_windows, list):
        measurement_windows = []
    for measurement_window in measurement_windows:
        if not isinstance(measurement_window, dict) or float(measurement_window.get("duration_seconds") or 0) <= 0:
            continue
        start = float(measurement_window.get("start_seconds") or 0)
        window_name = str(measurement_window.get("name") or "steady state").replace("-", " ").strip()
        chaos_scenarios.append({
            "type": "measurement", "action": "measurement", "title": f"Measurement window • {window_name}",
            "target": "", "at_seconds": start, "duration_seconds": float(measurement_window["duration_seconds"]),
            "end_seconds": start + float(measurement_window["duration_seconds"]),
        })
    for step in report.test_definition.get("diagnostic_steps", []):
        if not isinstance(step, dict):
            continue
        at_match = re.fullmatch(r"(\d+)([hms])", str(step.get("at") or "").strip())
        duration_match = re.fullmatch(r"(\d+)([hms])", str(step.get("duration") or "").strip())
        if not at_match or not duration_match:
            continue
        factor = {"h": 3600, "m": 60, "s": 1}
        at = int(at_match.group(1)) * factor[at_match.group(2)]
        duration = int(duration_match.group(1)) * factor[duration_match.group(2)]
        step_type = str(step.get("type") or "")
        if step_type == "tcpdump":
            title, action = "TCP dump", "diagnostic"
        elif step_type == "kafka-network-counters":
            step_title = str(step.get("name") or "Diagnostic capture").replace("-", " ").replace("_", " ").strip().capitalize()
            title, action = step_title, "network-counters"
        else:
            step_title = str(step.get("name") or "Diagnostic capture").replace("-", " ").replace("_", " ").strip().capitalize()
            title, action = step_title, "diagnostic"
        chaos_scenarios.append({
            "type": step_type or "diagnostic", "action": action, "title": title,
            "target": "", "at_seconds": at, "duration_seconds": duration, "end_seconds": at + duration,
        })
    chaos_scenarios.sort(key=lambda scenario: float(scenario.get("at_seconds") or 0))
    card_dimensions = [chaos_card_dimensions(scenario) for scenario in chaos_scenarios]
    legend_actions = []
    for scenario in chaos_scenarios:
        nested_steps = scenario.get("steps")
        candidates = [scenario, *(nested_steps if isinstance(nested_steps, list) else [])]
        for candidate in candidates:
            if not isinstance(candidate, dict):
                continue
            action = str(candidate.get("action") or "chaos")
            if action not in legend_actions:
                legend_actions.append(action)
    interval_rows = pack_load_rows([
        (index, float(scenario.get("at_seconds") or 0), float(scenario.get("end_seconds") or scenario.get("at_seconds") or 0))
        for index, scenario in enumerate(chaos_scenarios)
        if scenario.get("duration_seconds") is not None
    ])
    range_y_positions = {
        index: axis_y + 62 + row * 17
        for row, indexes in enumerate(interval_rows)
        for index in indexes
    }
    cards_top = max(range_y_positions.values(), default=axis_y + 43) + 17
    load_total = sum(float(phase["duration_seconds"]) for phase in phases)
    chaos_total = max(
        [
            float(scenario.get("end_seconds") or scenario.get("at_seconds") or 0)
            for scenario in chaos_scenarios
        ],
        default=0,
    )
    total = max(1, load_total, chaos_total)
    x_tick = horizontal_tick_seconds(total, plot_width)
    x_ticks = []
    elapsed = 0
    while elapsed <= total:
        x_ticks.append((elapsed, left + plot_width * elapsed / total))
        elapsed += x_tick

    def x(seconds: float) -> float:
        return left + plot_width * seconds / total

    card_inset = LOAD_FRAME_INSET + LOAD_FRAME_PADDING
    card_x_positions = [
        min(max(card_inset, x(float(scenario.get("at_seconds") or 0)) - 19), width - card_width - card_inset)
        for scenario, (card_width, _card_height) in zip(chaos_scenarios, card_dimensions, strict=True)
    ]
    card_rows = pack_load_rows([
        (index, card_x, card_x + card_width)
        for index, (card_x, (card_width, _card_height)) in enumerate(zip(card_x_positions, card_dimensions, strict=True))
    ], gap=LOAD_CARD_ROW_GAP)
    card_y_positions = {}
    cards_bottom = cards_top
    for indexes in card_rows:
        for index in indexes:
            card_y_positions[index] = cards_bottom
        cards_bottom += max(card_dimensions[index][1] for index in indexes) + LOAD_CARD_ROW_GAP
    if card_rows:
        cards_bottom -= LOAD_CARD_ROW_GAP
    frame_bottom = math.ceil(cards_bottom + 16)
    legend_title = "Experiment events and stages"
    legend_padding = 12
    legend_title_width = estimated_text_width(legend_title, 15)
    legend_entries = []
    for action in legend_actions:
        label = ACTION_LABELS.get(action, ACTION_LABELS["chaos"])
        item_width = 35 + estimated_text_width(label, LOAD_LEGEND_FONT_SIZE) + 18
        legend_entries.append((action, label, item_width))
    legend_rows: list[list[tuple[str, str, float]]] = []
    legend_bottom = frame_bottom
    if legend_entries:
        legend_x = LOAD_FRAME_INSET
        available_width = width - 2 * (LOAD_FRAME_INSET + legend_padding)
        for entry in legend_entries:
            if not legend_rows or sum(item[2] for item in legend_rows[-1]) + entry[2] > available_width + 0.01:
                legend_rows.append([])
            legend_rows[-1].append(entry)
        legend_width = max(legend_title_width, *(sum(item[2] for item in row) for row in legend_rows)) + 2 * legend_padding
        legend_top = frame_bottom + 12
        legend_height = 40 + len(legend_rows) * 34
        legend_bottom = legend_top + legend_height
    height = legend_bottom + LOAD_FRAME_INSET

    def y(tps: float) -> float:
        return top + plot_height * (1 - tps / axis_max_tps)

    def phase_tps(percent: Any) -> float:
        return base_tps * float(percent) / 100

    def load_at(seconds: float) -> float:
        for phase in phases:
            start = float(phase["start_seconds"])
            duration = float(phase["duration_seconds"])
            end = start + duration
            if seconds <= end:
                progress = min(1.0, max(0.0, (seconds - start) / duration))
                start_tps = phase_tps(phase["start_percent"])
                end_tps = phase_tps(phase["end_percent"])
                return start_tps + (end_tps - start_tps) * progress
        return phase_tps(phases[-1]["end_percent"]) if phases else 0

    body = [
        "<style>"
        f".axis-label{{font-size:{LOAD_AXIS_FONT_SIZE}px}}"
        ".plot-unit{font-size:15px;font-weight:600}"
        f".card-title{{font-size:{LOAD_CARD_TITLE_FONT_SIZE}px;font-weight:600}}"
        f".card-time{{font-size:{LOAD_CARD_TIME_FONT_SIZE}px}}"
        f".legend-label{{font-size:{LOAD_LEGEND_FONT_SIZE}px}}"
        ".legend-title{font-size:15px}.table-head,.table-cell{font-size:13px}"
        "</style>",
        f'<rect data-boundary="load-profile" x="{LOAD_FRAME_INSET}" y="{LOAD_FRAME_INSET}" '
        f'width="{width-2*LOAD_FRAME_INSET}" height="{frame_bottom-LOAD_FRAME_INSET}" '
        f'rx="{PANEL_RADIUS}" fill="{PANEL_BACKGROUND}" stroke="{PANEL_BORDER}" stroke-width="{PANEL_BORDER_WIDTH}"/>',
        f'<rect data-load-plot="background" x="{left}" y="{top}" '
        f'width="{plot_width}" height="{plot_height}" fill="{PLOT_BACKGROUND}"/>',
    ]
    body.extend(topic_legend)
    grid_lines = []
    tick = 0.0
    while tick <= axis_max_tps + tps_step / 2:
        py = y(tick)
        grid_lines.append(
            f'<line x1="{left}" y1="{py:.1f}" x2="{width-right}" y2="{py:.1f}" stroke="{PLOT_GRID}"/>'
        )
        body.append(
            f'<text class="axis-label" x="{left-10}" y="{py+4:.1f}" text-anchor="end">{format_tps(tick)}</text>'
        )
        tick += tps_step
    for _elapsed, px in x_ticks:
        grid_lines.append(
            f'<line data-grid-axis="x" x1="{px:.1f}" y1="{top}" x2="{px:.1f}" y2="{axis_y}" stroke="{PLOT_GRID}"/>'
        )
    body.append(
        f'<text class="plot-unit" x="29" y="{top+plot_height/2:.1f}" text-anchor="middle" '
        f'transform="rotate(-90 29 {top+plot_height/2:.1f})">TPS</text>'
    )
    body.extend(grid_lines)
    points = []
    load_vertices = []
    for phase in phases:
        start = float(phase["start_seconds"])
        end = start + float(phase["duration_seconds"])
        start_point = (x(start), y(phase_tps(phase["start_percent"])))
        end_point = (x(end), y(phase_tps(phase["end_percent"])))
        points.extend([start_point, end_point])
        load_vertices.extend(
            [
                (start, phase_tps(phase["start_percent"])),
                (end, phase_tps(phase["end_percent"])),
            ]
        )
    if points:
        area = " ".join(f"{px:.1f},{py:.1f}" for px, py in points)
        polygon = f"{left},{axis_y} {area} {width-right},{axis_y}"
        normal_ranges = [(0.0, total)]
        clip_paths = [f'<clipPath id="load-profile-area"><polygon points="{polygon}"/></clipPath>']
        for index, (range_start, range_end) in enumerate(normal_ranges):
            clip_paths.append(
                f'<clipPath id="load-fill-{index}"><rect x="{x(range_start):.1f}" y="{top}" '
                f'width="{max(0, x(range_end)-x(range_start)):.1f}" height="{plot_height}"/></clipPath>'
            )
        if clip_paths:
            body.append(f'<defs>{"".join(clip_paths)}</defs>')
        if len(load_topics) > 1:
            total_topic_percent = sum(float(topic.get("percent") or 0) for topic in load_topics)
            cumulative_percent = 0.0
            topic_polygons = []
            topic_boundaries = []
            for topic_index, topic in enumerate(load_topics):
                lower_percent = cumulative_percent / total_topic_percent
                cumulative_percent += float(topic.get("percent") or 0)
                upper_percent = cumulative_percent / total_topic_percent
                upper = [(x(seconds), y(tps * upper_percent)) for seconds, tps in load_vertices]
                lower = [(x(seconds), y(tps * lower_percent)) for seconds, tps in reversed(load_vertices)]
                topic_polygon = " ".join(f"{px:.1f},{py:.1f}" for px, py in [*upper, *lower])
                fill_color, boundary_color, _text_color = topic_palette(topic.get("topic"))
                topic_polygons.append((topic, fill_color, topic_polygon))
                if topic_index < len(load_topics) - 1:
                    topic_boundaries.append(
                        (
                            topic,
                            boundary_color,
                            smoothed_line_path(upper, radius=7),
                        )
                    )
            for range_index, _normal_range in enumerate(normal_ranges):
                for topic, color, topic_polygon in topic_polygons:
                    body.append(
                        f'<polygon data-profile-fill="topic" data-topic="{esc(topic.get("topic"))}" '
                        f'points="{topic_polygon}" fill="{color}" opacity="0.46" '
                        f'clip-path="url(#load-fill-{range_index})"/>'
                    )
                for topic, color, boundary_path in topic_boundaries:
                    body.append(
                        f'<path data-topic-boundary="{esc(topic.get("topic"))}" d="{boundary_path}" '
                        f'fill="none" stroke="{color}" stroke-width="1" stroke-opacity="0.72" '
                        f'clip-path="url(#load-fill-{range_index})"/>'
                    )
        else:
            for index, _normal_range in enumerate(normal_ranges):
                body.append(
                    f'<polygon data-profile-fill="normal" points="{polygon}" fill="#dbeafe" opacity="0.42" '
                    f'clip-path="url(#load-fill-{index})"/>'
                )
        load_path = smoothed_line_path(points)

    chaos_overlays = []
    duration_markers = []
    chaos_markers = []
    chaos_cards = []
    for index, scenario in enumerate(chaos_scenarios):
        at = float(scenario.get("at_seconds") or 0)
        duration = scenario.get("duration_seconds")
        end = float(scenario.get("end_seconds") or at)
        action = str(scenario.get("action") or "chaos")
        target = str(scenario.get("target") or "")
        header_target = "" if scenario.get("type") == "sequence" else target
        title = chaos_card_title(scenario)
        color = ACTION_COLORS.get(action, ACTION_COLORS["chaos"])
        start_x = x(at)
        end_x = x(end)
        card_width, card_height = card_dimensions[index]
        card_x = card_x_positions[index]
        card_y = card_y_positions[index]
        header = load_card_header(scenario, card_width)
        icon_y = card_y + 4
        if duration is not None:
            range_y = range_y_positions[index]
            chaos_overlays.extend(
                [
                    f'<line data-chaos-boundary="start" data-scenario-type="{esc(scenario.get("type"))}" x1="{start_x:.1f}" y1="{top}" x2="{start_x:.1f}" y2="{axis_y}" stroke="{color}" stroke-width="0.8" stroke-opacity="0.72" stroke-dasharray="4 4" clip-path="url(#load-profile-area)"/>',
                    f'<line data-chaos-boundary="end" data-scenario-type="{esc(scenario.get("type"))}" x1="{end_x:.1f}" y1="{top}" x2="{end_x:.1f}" y2="{axis_y}" stroke="{color}" stroke-width="0.8" stroke-opacity="0.72" stroke-dasharray="4 4" clip-path="url(#load-profile-area)"/>',
                    f'<line data-chaos-connector="interval-start" data-scenario-type="{esc(scenario.get("type"))}" x1="{start_x:.1f}" y1="{axis_y}" x2="{start_x:.1f}" y2="{card_y:.1f}" stroke="{color}" stroke-width="1.2" stroke-opacity="0.76" stroke-dasharray="4 4"/>',
                    f'<line data-chaos-connector="interval-end" data-scenario-type="{esc(scenario.get("type"))}" x1="{end_x:.1f}" y1="{axis_y}" x2="{end_x:.1f}" y2="{range_y:.1f}" stroke="{color}" stroke-width="1.2" stroke-opacity="0.76" stroke-dasharray="4 4"/>',
                ]
            )
            duration_markers.append(duration_arrow(start_x, end_x, range_y, color).replace('<line ', f'<line data-scenario-type="{esc(scenario.get("type"))}" ').replace('<circle ', f'<circle data-scenario-type="{esc(scenario.get("type"))}" ').replace('<path ', f'<path data-scenario-type="{esc(scenario.get("type"))}" '))
        else:
            point_y = y(load_at(at))
            chaos_overlays.extend([
                f'<line data-chaos-kind="instant" data-scenario-type="{esc(scenario.get("type"))}" '
                f'x1="{start_x:.1f}" y1="{top}" x2="{start_x:.1f}" y2="{axis_y:.1f}" '
                f'stroke="{color}" stroke-width="0.8" stroke-opacity="0.72" stroke-dasharray="4 4" '
                f'clip-path="url(#load-profile-area)"/>',
                f'<line data-chaos-connector="instant" data-scenario-type="{esc(scenario.get("type"))}" '
                f'x1="{start_x:.1f}" y1="{axis_y:.1f}" x2="{start_x:.1f}" y2="{card_y:.1f}" '
                f'stroke="{color}" stroke-width="1.2" stroke-opacity="0.76" stroke-dasharray="4 4"/>',
            ])
            chaos_markers.append(f'<circle cx="{start_x:.1f}" cy="{point_y:.1f}" r="4.5" fill="{color}" stroke="white" stroke-width="1.5"/>')
        chaos_cards.extend(
            [
                f'<g data-chaos-card="{esc(scenario.get("type"))}"><title>{esc(title)} at {esc(header.time)}</title>',
                chaos_card_frame(card_x, card_y, card_width, card_height, color),
                action_icon(action, card_x + 5, icon_y),
                *([service_icon(header_target, card_x + 38, icon_y, 30)] if header_target else []),
                *load_card_header_svg(header, card_x, card_y),
                *sequence_steps_svg(scenario, card_x, card_y, card_width, header.height),
                *stubs_table_svg(scenario, card_x, card_y, card_width, color, header.height),
                "</g>",
            ]
        )

    body.extend(chaos_overlays)
    body.extend(duration_markers)
    if points:
        body.append(
            f'<path data-load-profile="smoothed" d="{load_path}" fill="none" stroke="#2563eb" '
            'stroke-width="3" stroke-linecap="round" stroke-linejoin="round"/>'
        )
    body.extend(chaos_markers)
    body.append(f'<line x1="{left}" y1="{axis_y}" x2="{width-right}" y2="{axis_y}" stroke="#374151"/>')

    time_labels = []
    for elapsed, px in x_ticks:
        label = format_duration(elapsed)
        label_width = max(34, estimated_text_width(label, LOAD_AXIS_FONT_SIZE) + 8)
        center = min(max(px, card_inset + label_width / 2), width - card_inset - label_width / 2)
        time_labels.extend(
            [
                f'<rect data-time-label-background="true" x="{center-label_width/2:.1f}" y="{axis_y+7}" width="{label_width:.1f}" height="18" rx="3" fill="white" fill-opacity="0.82"/>',
                f'<text class="axis-label" x="{px:.1f}" y="{axis_y+20}" text-anchor="middle">{label}</text>',
            ]
        )
    body.extend(time_labels)
    body.extend(chaos_cards)
    if legend_rows:
        body.extend([
            '<g data-event-legend="true">',
            f'<rect x="{legend_x:.1f}" y="{legend_top:.1f}" width="{legend_width:.1f}" height="{legend_height}" '
            'rx="8" fill="#fffbeb" stroke="#64748b"/>',
            f'<text class="legend-title" x="{legend_x+legend_padding:.1f}" y="{legend_top+23:.1f}">{legend_title}</text>',
        ])
        for row_index, row in enumerate(legend_rows):
            item_x = legend_x + legend_padding
            item_y = legend_top + 34 + row_index * 34
            for action, label, item_width in row:
                body.extend([
                    action_icon(action, item_x, item_y, role="action-legend"),
                    f'<text class="legend-label" x="{item_x+35:.1f}" y="{item_y+18:.1f}">{esc(label)}</text>',
                ])
                item_x += item_width
        body.append("</g>")
    return svg_document(width, height, body, "Load profile and planned chaos scenarios")


def comparison_values_svg(
    values: list[tuple[str, float | None]],
    title: str,
    unit: str,
) -> str:
    available = [float(value) for _, value in values if value is not None]
    width = 1000
    row_height = 38
    height = max(180, 90 + len(values) * row_height)
    left, right, top = 260, 80, 58
    plot_width = width - left - right
    maximum = max(available, default=1.0)
    if maximum <= 0:
        maximum = 1.0
    body = [f'<text class="title" x="24" y="30">{esc(title)}</text>']
    for index, (name, value) in enumerate(values):
        py = top + index * row_height
        body.append(f'<text class="label" x="{left-12}" y="{py+18}" text-anchor="end">{esc(name)}</text>')
        body.append(f'<rect x="{left}" y="{py}" width="{plot_width}" height="24" rx="3" fill="#f3f4f6"/>')
        if value is None:
            body.append(f'<text class="muted" x="{left+8}" y="{py+17}">unavailable</text>')
            continue
        bar_width = plot_width * float(value) / maximum
        color = PALETTE[index % len(PALETTE)]
        body.append(f'<rect x="{left}" y="{py}" width="{bar_width:.1f}" height="24" rx="3" fill="{color}"/>')
        body.append(f'<text class="label" x="{min(left+bar_width+8, width-right+5):.1f}" y="{py+17}">{float(value):.2f} {esc(unit)}</text>')
    return svg_document(width, height, body, title)


def comparison_bar_svg(report: ExperimentReport, measurement: str, title: str, unit: str) -> str:
    values = [(target.name, target.measurements.get(measurement)) for target in report.targets]
    return comparison_values_svg(values, title, unit)


def runtime_time_series_svg(report: ExperimentReport) -> str:
    def uses_hpa(target: Any) -> bool:
        if target.configuration.get("deployment_mode") == "per_topic":
            workloads = target.configuration.get("workloads") or {}
            return any(
                bool((workload.get("hpa") or {}).get("enabled"))
                for workload in workloads.values()
                if isinstance(workload, dict)
            )
        return bool((target.configuration.get("hpa") or {}).get("enabled"))

    panels = [
        ("Input and processed throughput", "records/s", ("published_rps", "processed_rps")),
        ("End-to-end latency p99", "ms", ("latency_p99_ms",)),
        ("Consumer lag", "records", ("consumer_lag_records",)),
        ("Processing queue utilization", "%", ("queue_utilization_percent",)),
    ]
    if any(uses_hpa(target) for target in report.targets):
        panels.append(("Application replicas", "pods", ("application_replicas",)))
    width, left, right, top, panel_height = 1100, 74, 26, 70, 190
    available_panels = [
        panel for panel in panels
        if any(target.time_series.get(name) for target in report.targets for name in panel[2])
    ]
    height = max(180, top + len(available_panels) * panel_height + 30)
    body = [f'<text class="title" x="24" y="30">Runtime time series</text>']
    if not available_panels:
        body.append('<text class="muted" x="24" y="88">Time-series evidence is unavailable.</text>')
        return svg_document(width, height, body, "Runtime time series")
    legend_x = 24
    for index, target in enumerate(report.targets):
        color = PALETTE[index % len(PALETTE)]
        body.extend([
            f'<line x1="{legend_x}" y1="50" x2="{legend_x+20}" y2="50" stroke="{color}" stroke-width="3"/>',
            f'<text class="muted" x="{legend_x+26}" y="54">{esc(target.name)}</text>',
        ])
        legend_x += 54 + len(target.name) * 7
    plot_width = width - left - right
    for panel_index, (title, unit, names) in enumerate(available_panels):
        y = top + panel_index * panel_height
        series = [
            (target_index, name_index, target.time_series.get(name, []))
            for target_index, target in enumerate(report.targets)
            for name_index, name in enumerate(names)
            if target.time_series.get(name)
        ]
        max_time = max((point["at_seconds"] for _, _, points in series for point in points), default=1.0) or 1.0
        max_value = max((point["value"] for _, _, points in series for point in points), default=1.0) or 1.0
        plot_top, plot_height = y + 30, 120
        body.extend([
            f'<text class="label" x="24" y="{y+18}">{esc(title)}</text>',
            f'<line x1="{left}" y1="{plot_top}" x2="{left}" y2="{plot_top+plot_height}" stroke="#cbd5e1"/>',
            f'<line x1="{left}" y1="{plot_top+plot_height}" x2="{left+plot_width}" y2="{plot_top+plot_height}" stroke="#cbd5e1"/>',
            f'<text class="muted" x="{left-8}" y="{plot_top+5}" text-anchor="end">{max_value:,.1f} {esc(unit)}</text>',
            f'<text class="muted" x="{left-8}" y="{plot_top+plot_height+4}" text-anchor="end">0</text>',
            f'<text class="muted" x="{left+plot_width}" y="{plot_top+plot_height+18}" text-anchor="end">{max_time:,.0f} s</text>',
        ])
        for target_index, name_index, points in series:
            color = PALETTE[target_index % len(PALETTE)]
            coordinates = " ".join(
                f'{left + plot_width * point["at_seconds"] / max_time:.1f},'
                f'{plot_top + plot_height * (1 - point["value"] / max_value):.1f}'
                for point in points
            )
            dash = ' stroke-dasharray="7 5"' if name_index else ""
            body.append(
                f'<polyline points="{coordinates}" fill="none" stroke="{color}" stroke-width="2.2"{dash}/>'
            )
        if len(names) > 1:
            body.append(
                f'<text class="muted" x="{left+8}" y="{plot_top+16}">solid: input · dashed: processed</text>'
            )
    return svg_document(width, height, body, "Runtime time series")


def kafka_wire_breakdown_svg(report: ExperimentReport) -> str:
    segments = [
        ("Network headers", "#64748b"),
        ("Other TCP payload", "#cbd5e1"),
        ("Kafka protocol", "#8b5cf6"),
        ("Batch headers", "#f59e0b"),
        ("Compressed records", "#10b981"),
    ]
    rows = []
    for target in report.targets:
        roles = target.pcap_analysis.get("roles", {})
        for role in ("producer", "consumer"):
            data = roles.get(role, {}) if isinstance(roles, dict) else {}
            network = data.get("network", {}) if isinstance(data, dict) else {}
            protocol = data.get("protocol", {}) if isinstance(data, dict) else {}
            batches = protocol.get("record_batches", {}) if isinstance(protocol, dict) else {}
            kafka = int(protocol.get("kafka_pdu_bytes") or 0)
            batch_wire = int(batches.get("batch_wire_bytes") or 0)
            batch_headers = int(batches.get("batch_header_bytes") or 0)
            compressed = int(batches.get("compressed_record_bytes") or 0)
            tcp_payload = int(network.get("tcp_payload_bytes") or 0)
            values = [
                int(network.get("network_header_bytes") or 0),
                max(0, tcp_payload - kafka),
                max(0, kafka - batch_wire),
                batch_headers,
                compressed,
            ]
            rows.append((target.name, role, values, int(network.get("captured_wire_bytes") or 0)))
    width, left, right, top, row_height = 1100, 285, 100, 96, 34
    height = max(210, top + len(rows) * row_height + 38)
    plot_width = width - left - right
    maximum = max((total for _, _, _, total in rows), default=1) or 1
    body = [f'<text class="title" x="24" y="30">Kafka captured-wire breakdown</text>']
    legend_x = 24
    for label, color in segments:
        body.extend([
            f'<rect x="{legend_x}" y="48" width="12" height="12" rx="2" fill="{color}"/>',
            f'<text class="muted" x="{legend_x+18}" y="59">{esc(label)}</text>',
        ])
        legend_x += 42 + len(label) * 7
    for index, (name, role, values, total) in enumerate(rows):
        py = top + index * row_height
        body.append(f'<text class="label" x="{left-12}" y="{py+17}" text-anchor="end">{esc(name)} · {role}</text>')
        body.append(f'<rect x="{left}" y="{py}" width="{plot_width}" height="22" rx="3" fill="#f3f4f6"/>')
        offset = left
        for value, (_, color) in zip(values, segments):
            segment_width = plot_width * value / maximum
            if segment_width > 0:
                body.append(f'<rect x="{offset:.1f}" y="{py}" width="{segment_width:.1f}" height="22" fill="{color}"/>')
            offset += segment_width
        label = f"{total / 1024:.1f} KiB" if total else "unavailable"
        body.append(f'<text class="label" x="{min(offset+8, width-right+5):.1f}" y="{py+16}">{label}</text>')
    return svg_document(width, height, body, "Kafka captured-wire breakdown")
