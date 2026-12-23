from __future__ import annotations

import copy
import json
import re
from pathlib import Path
from typing import Any, Collection, Mapping

import yaml

from .diagnostic_steps import normalize as normalize_diagnostic_steps
from .definition_environment import normalized_chaos_steps, stub_settings_from_definition
from .definition_environment import parse_duration_seconds
from .implementation_catalog import profile_catalog
from .workload import deep_merge, load_yaml, validate_resolved_test


SCHEMA_VERSION = 2
JIT_CATEGORY_PATTERN = r"([0-9]+[.] )?jit"
WARMUP_KAFKA_CONTROL_TOPIC = "ckc.traffic-warmup.v6.control"
WARMUP_KAFKA_DESTINATION_TOPICS = (
    "ckc.traffic-warmup.v6.order.events",
    "ckc.traffic-warmup.v6.batch.events",
    "ckc.traffic-warmup.v6.cauldron.events",
)
ENVIRONMENT_ID = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")
DEFAULT_LOAD_TEST_RESOURCES = {
    "cpu_request": "500m",
    "memory_request": "512Mi",
    "memory_limit": "1Gi",
    "java_options": "-XX:+UseSerialGC",
}
DEFAULT_APPLICATION_JAVA_OPTIONS = "-XX:+UseSerialGC"
DEFAULT_STUB_DEPLOYMENT = {
    "replicas": 1,
    "workers": 4,
    "resources": {
        "requests": {"cpu": "250m", "memory": "256Mi"},
        "limits": {"memory": "512Mi"},
    },
}
KNOWN_ENVIRONMENT_CAPABILITIES: dict[str, frozenset[str]] = {
    "internal-lab": frozenset({
        "diagnostics.tcpdump",
        "observability.kafka-network-counters",
        "chaos.network_degradation",
        "chaos.deployment_scale",
        "chaos.pod_crash",
        "chaos.pod_delete",
        "chaos.warmup_broker_stop",
        "chaos.service_outage",
        "chaos.service_crash",
        "chaos.service_restart",
        "chaos.stubs_degradation",
        "chaos.sequence",
    }),
    "aws": frozenset({"diagnostics.tcpdump", "observability.kafka-network-counters"}),
}


def normalize_measurement_window(
    value: Any,
    context: str,
) -> dict[str, Any]:
    window = require_mapping(value, context)
    unknown = sorted(set(window) - {"name", "start", "duration", "description"})
    if unknown:
        raise ValueError(f"{context} contains unknown fields: {', '.join(unknown)}")
    if not {"start", "duration"} <= set(window):
        raise ValueError(f"{context} must define start and duration")
    def seconds(name: str, positive: bool) -> int:
        text = str(window[name]).strip()
        matches = list(re.finditer(r"(\d+)\s*([hms])", text))
        result = sum(int(match.group(1)) * {"h": 3600, "m": 60, "s": 1}[match.group(2)] for match in matches)
        if not matches or "".join(match.group(0) for match in matches) != text.replace(" ", "") or (positive and result <= 0):
            raise ValueError(f"{context}.{name} must be a {'positive' if positive else 'non-negative'} duration")
        return result
    result = {"name": str(window.get("name") or "steady-state"), "start_seconds": seconds("start", False), "duration_seconds": seconds("duration", True)}
    if "description" in window:
        if not isinstance(window["description"], str) or not window["description"].strip():
            raise ValueError(f"{context}.description must be non-empty text")
        result["description"] = window["description"].strip()
    return result


def measurement_windows(value: Any) -> list[dict[str, Any]]:
    windows = require_list(value, "Experiment workload.measurement_windows", non_empty=True)
    normalized: list[dict[str, Any]] = []
    names: set[str] = set()
    for index, value in enumerate(windows):
        context = f"Experiment workload.measurement_windows[{index}]"
        item = require_mapping(value, context)
        name = str(item.get("name") or "").strip()
        if not name:
            raise ValueError(f"{context}.name must not be empty")
        if name in names:
            raise ValueError(f"Experiment workload.measurement_windows contains duplicate name: {name}")
        names.add(name)
        normalized.append(normalize_measurement_window(item, context))
    return normalized


def validate_stub_deployment(stubs: Mapping[str, Any], context: str) -> None:
    if "deployment" not in stubs:
        return
    deployment = require_mapping(stubs["deployment"], f"{context}.deployment", non_empty=True)
    unknown = sorted(set(deployment) - {"replicas", "workers", "resources"})
    if unknown:
        raise ValueError(f"{context}.deployment contains unknown fields: {', '.join(unknown)}")
    for key in ("replicas", "workers"):
        value = deployment.get(key)
        if value is not None and (
            not isinstance(value, int) or isinstance(value, bool) or value < 1
        ):
            raise ValueError(f"{context}.deployment.{key} must be a positive integer")
    if "resources" in deployment:
        resources = require_mapping(deployment["resources"], f"{context}.deployment.resources", non_empty=True)
        unknown_resources = sorted(set(resources) - {"requests", "limits"})
        if unknown_resources:
            raise ValueError(
                f"{context}.deployment.resources contains unknown fields: {', '.join(unknown_resources)}"
            )
        for resource_kind, values in resources.items():
            settings = require_mapping(values, f"{context}.deployment.resources.{resource_kind}", non_empty=True)
            unknown_settings = sorted(set(settings) - {"cpu", "memory"})
            if unknown_settings:
                raise ValueError(
                    f"{context}.deployment.resources.{resource_kind} contains unknown fields: "
                    f"{', '.join(unknown_settings)}"
                )
            for resource_name, value in settings.items():
                if not isinstance(value, (str, int, float)) or isinstance(value, bool) or not str(value).strip():
                    raise ValueError(
                        f"{context}.deployment.resources.{resource_kind}.{resource_name} must be a scalar"
                    )


def is_canonical_experiment(value: Mapping[str, Any]) -> bool:
    return any(key in value for key in ("schema_version", "workload", "environments"))


def require_mapping(value: Any, context: str, *, non_empty: bool = False) -> dict[str, Any]:
    if not isinstance(value, dict) or (non_empty and not value):
        qualifier = "a non-empty object" if non_empty else "an object"
        raise ValueError(f"{context} must be {qualifier}")
    return value


def require_list(value: Any, context: str, *, non_empty: bool = False) -> list[Any]:
    if not isinstance(value, list) or (non_empty and not value):
        qualifier = "a non-empty list" if non_empty else "a list"
        raise ValueError(f"{context} must be {qualifier}")
    return value


def normalize_internal_lab_kafka(value: Any) -> dict[str, Any]:
    context = "Experiment environments.internal-lab.lab.kafka"
    kafka = require_mapping(value, context)
    unknown = sorted(set(kafka) - {
        "implementation", "topology", "brokers", "replication_factor", "min_insync_replicas", "resources", "transport"
    })
    if unknown:
        raise ValueError(f"{context} contains unknown fields: {', '.join(unknown)}")

    implementation = str(kafka.get("implementation") or "apache-kafka")
    if implementation != "apache-kafka":
        raise ValueError(f"{context}.implementation must be apache-kafka")
    transport = str(kafka.get("transport") or "plaintext").lower()
    if transport not in {"plaintext", "tls"}:
        raise ValueError(f"{context}.transport must be plaintext or tls")
    kafka["transport"] = transport
    topology = str(kafka.get("topology") or "single")
    if topology not in {"single", "cluster"}:
        raise ValueError(f"{context}.topology must be single or cluster")

    expected_brokers = 3 if topology == "cluster" else 1
    brokers = kafka.get("brokers", expected_brokers)
    if isinstance(brokers, bool) or not isinstance(brokers, int) or brokers != expected_brokers:
        raise ValueError(f"{context}.brokers must be {expected_brokers} for topology {topology}")

    default_replication = 3 if topology == "cluster" else 1
    default_min_isr = 2 if topology == "cluster" else 1
    replication_factor = kafka.get("replication_factor", default_replication)
    min_insync_replicas = kafka.get("min_insync_replicas", default_min_isr)
    for name, setting in (("replication_factor", replication_factor), ("min_insync_replicas", min_insync_replicas)):
        if isinstance(setting, bool) or not isinstance(setting, int) or setting < 1:
            raise ValueError(f"{context}.{name} must be a positive integer")
    if replication_factor > brokers:
        raise ValueError(f"{context}.replication_factor must not exceed brokers")
    if min_insync_replicas > replication_factor:
        raise ValueError(f"{context}.min_insync_replicas must not exceed replication_factor")

    resource_defaults = (
        {"cpu_per_broker": 1, "memory_per_broker": "2Gi", "heap_per_broker": "1Gi"}
        if topology == "cluster"
        else {"cpu_per_broker": 2, "memory_per_broker": "4Gi", "heap_per_broker": "2Gi"}
    )
    resources = require_mapping(kafka.get("resources") or {}, f"{context}.resources")
    unknown_resources = sorted(set(resources) - set(resource_defaults))
    if unknown_resources:
        raise ValueError(f"{context}.resources contains unknown fields: {', '.join(unknown_resources)}")
    cpu = resources.get("cpu_per_broker", resource_defaults["cpu_per_broker"])
    if isinstance(cpu, bool) or not isinstance(cpu, (int, float)) or cpu <= 0:
        raise ValueError(f"{context}.resources.cpu_per_broker must be a positive number")

    def memory(name: str) -> tuple[str, int]:
        setting = str(resources.get(name, resource_defaults[name]))
        match = re.fullmatch(r"([1-9][0-9]*)(Mi|Gi)", setting)
        if not match:
            raise ValueError(f"{context}.resources.{name} must use Mi or Gi, for example 1024Mi or 2Gi")
        multiplier = 1024 if match.group(2) == "Gi" else 1
        return setting, int(match.group(1)) * multiplier

    memory_per_broker, memory_mib = memory("memory_per_broker")
    heap_per_broker, heap_mib = memory("heap_per_broker")
    if heap_mib > memory_mib:
        raise ValueError(f"{context}.resources.heap_per_broker must not exceed memory_per_broker")

    return {
        "implementation": implementation,
        "topology": topology,
        "transport": transport,
        "brokers": brokers,
        "replication_factor": replication_factor,
        "min_insync_replicas": min_insync_replicas,
        "resources": {
            "cpu_per_broker": cpu,
            "memory_per_broker": memory_per_broker,
            "heap_per_broker": heap_per_broker,
        },
    }


def normalize_warmup_kafka(value: Any, *, environment: str = "internal-lab") -> dict[str, Any]:
    context = "Experiment environment.warmup_kafka"
    warmup = require_mapping(value, context)
    allowed = {
        "enabled", "placement", "heap", "resources", "topics", "retention_ms",
        "bootstrap_timeout_seconds", "bootstrap_backoff_seconds", "operation_timeout_seconds",
        "prewarm_timeout_seconds", "coordinated_shutdown",
    }
    unknown = sorted(set(warmup) - allowed)
    if unknown:
        raise ValueError(f"{context} contains unknown fields: {', '.join(unknown)}")

    enabled = warmup.get("enabled", True)
    if not isinstance(enabled, bool):
        raise ValueError(f"{context}.enabled must be boolean")
    aws = environment == "aws"
    default_topics = [WARMUP_KAFKA_CONTROL_TOPIC, *WARMUP_KAFKA_DESTINATION_TOPICS] if aws and enabled else []
    configured_topics = warmup.get("topics", default_topics)
    if not isinstance(configured_topics, list) or (enabled and not configured_topics):
        raise ValueError(f"{context}.topics must be a non-empty list when enabled")
    topics: list[str] = []
    seen: set[str] = set()
    for configured in configured_topics:
        if not isinstance(configured, str):
            raise ValueError(f"{context}.topics entries must be strings")
        topic = configured.strip()
        if (
            len(topic) > 249
            or not re.fullmatch(r"ckc\.traffic-warmup\.v6\.[a-zA-Z0-9._-]+", topic)
        ):
            raise ValueError(f"{context}.topics names must use the ckc.traffic-warmup.v6 namespace")
        if topic not in seen:
            topics.append(topic)
            seen.add(topic)

    placement = str(warmup.get("placement") or "application").strip()
    placements = {"application", "support"}
    if aws:
        placements = {"warmup"} if enabled else {"application", "warmup"}
    if placement not in placements:
        raise ValueError(f"{context}.placement must be one of {', '.join(sorted(placements))}")
    memory_pattern = re.compile(r"([1-9][0-9]*)(Mi|Gi)")
    heap = str(warmup.get("heap") or "512Mi")
    if not memory_pattern.fullmatch(heap):
        raise ValueError(f"{context}.heap must use Mi or Gi, for example 512Mi")
    defaults = {
        "requests": {"cpu": "300m" if aws else "500m", "memory": "768Mi"},
        "limits": {"cpu": "1", "memory": "1Gi"},
    }
    resources = require_mapping(warmup.get("resources") or {}, f"{context}.resources")
    unknown_resources = sorted(set(resources) - set(defaults))
    if unknown_resources:
        raise ValueError(f"{context}.resources contains unknown fields: {', '.join(unknown_resources)}")
    normalized_resources: dict[str, dict[str, str]] = {}
    for group, group_defaults in defaults.items():
        settings = require_mapping(resources.get(group) or {}, f"{context}.resources.{group}")
        unknown_settings = sorted(set(settings) - {"cpu", "memory"})
        if unknown_settings:
            raise ValueError(
                f"{context}.resources.{group} contains unknown fields: {', '.join(unknown_settings)}"
            )
        cpu = str(settings.get("cpu") or group_defaults["cpu"])
        if not re.fullmatch(r"(?:[1-9][0-9]*m|[1-9][0-9]*(?:\.[0-9]+)?)", cpu):
            raise ValueError(f"{context}.resources.{group}.cpu must be a positive Kubernetes CPU quantity")
        memory = str(settings.get("memory") or group_defaults["memory"])
        if not memory_pattern.fullmatch(memory):
            raise ValueError(f"{context}.resources.{group}.memory must use Mi or Gi")
        normalized_resources[group] = {"cpu": cpu, "memory": memory}

    def memory_mib(quantity: str) -> int:
        match = memory_pattern.fullmatch(quantity)
        assert match is not None
        return int(match.group(1)) * (1024 if match.group(2) == "Gi" else 1)

    if memory_mib(heap) > memory_mib(normalized_resources["limits"]["memory"]):
        raise ValueError(f"{context}.heap must not exceed the memory limit")

    bounded_defaults = {
        "retention_ms": 600_000,
        "bootstrap_timeout_seconds": 120,
        "bootstrap_backoff_seconds": 2,
        "operation_timeout_seconds": 10,
        "prewarm_timeout_seconds": 180,
    }
    bounded: dict[str, int] = {}
    for name, default in bounded_defaults.items():
        setting = warmup.get(name, default)
        if isinstance(setting, bool) or not isinstance(setting, int) or setting < 1:
            raise ValueError(f"{context}.{name} must be a positive integer")
        bounded[name] = setting
    result = {
        "enabled": enabled,
        "placement": placement,
        "heap": heap,
        "resources": normalized_resources,
        "topics": topics,
        **bounded,
    }
    if "coordinated_shutdown" in warmup:
        if not enabled:
            raise ValueError(f"{context}.coordinated_shutdown requires an enabled temporary broker")
        shutdown_context = f"{context}.coordinated_shutdown"
        requested = require_mapping(warmup["coordinated_shutdown"], shutdown_context)
        defaults = {
            "drain_timeout_seconds": 50,
            "kafka_shutdown_timeout_seconds": 30,
            "termination_grace_period_seconds": 90,
        }
        if set(requested) - defaults.keys():
            raise ValueError(f"{shutdown_context} contains unknown fields")
        shutdown: dict[str, int] = {}
        for name, default in defaults.items():
            setting = requested.get(name, default)
            minimum = 3 if name == "drain_timeout_seconds" else 1
            if isinstance(setting, bool) or not isinstance(setting, int) or not minimum <= setting <= 999_999:
                raise ValueError(f"{shutdown_context}.{name} must be an integer between {minimum} and 999999")
            shutdown[name] = setting
        required = shutdown["drain_timeout_seconds"] + shutdown["kafka_shutdown_timeout_seconds"] + 5
        if shutdown["termination_grace_period_seconds"] < required:
            raise ValueError(f"{shutdown_context}.termination_grace_period_seconds must be at least {required}")
        result["coordinated_shutdown"] = shutdown
    return result


def canonical_workload(experiment: Mapping[str, Any], source: Path) -> dict[str, Any]:
    workload = require_mapping(experiment.get("workload"), "Experiment workload", non_empty=True)
    allowed = {
        "stubs", "load", "topics", "chaos", "diagnostics",
        "measurement_windows",
    }
    unknown = sorted(set(workload) - allowed)
    if unknown:
        raise ValueError(f"Experiment workload contains unknown fields: {', '.join(unknown)}")
    topics = require_mapping(workload.get("topics"), "Experiment workload.topics", non_empty=True)
    expected_topics = {"order", "batch", "telemetry"}
    if set(topics) != expected_topics:
        missing = sorted(expected_topics - set(topics))
        unknown_topics = sorted(set(topics) - expected_topics)
        details = [*(f"missing {item}" for item in missing), *(f"unknown {item}" for item in unknown_topics)]
        raise ValueError(f"Experiment workload.topics must define order, batch, and telemetry ({', '.join(details)})")
    normalized_topics: dict[str, dict[str, Any]] = {}
    load = require_mapping(workload.get("load"), "Experiment workload.load")
    for topic, settings in topics.items():
        item = require_mapping(settings, f"Experiment workload.topics.{topic}")
        unknown_topic_fields = sorted(set(item) - {"kafka_topic", "traffic_percent", "max_e2e_latency_ms", "contract"})
        if unknown_topic_fields:
            raise ValueError(f"Experiment workload.topics.{topic} contains unknown fields: {', '.join(unknown_topic_fields)}")
        kafka_topic = str(item.get("kafka_topic") or "").strip()
        if not kafka_topic:
            raise ValueError(f"Experiment workload.topics.{topic}.kafka_topic must not be empty")
        traffic_percent = item.get("traffic_percent")
        max_e2e_latency_ms = item.get("max_e2e_latency_ms")
        if not isinstance(traffic_percent, (int, float)) or isinstance(traffic_percent, bool) or not 0 <= traffic_percent <= 100:
            raise ValueError(f"Experiment workload.topics.{topic}.traffic_percent must be between 0 and 100")
        if not isinstance(max_e2e_latency_ms, (int, float)) or isinstance(max_e2e_latency_ms, bool) or max_e2e_latency_ms < 0:
            raise ValueError(f"Experiment workload.topics.{topic}.max_e2e_latency_ms must be non-negative")
        normalized_topic = {
            "kafka_topic": kafka_topic,
            "traffic_percent": traffic_percent,
            "max_e2e_latency_ms": max_e2e_latency_ms,
        }
        if "contract" in item:
            contract = require_mapping(item.get("contract"), f"Experiment workload.topics.{topic}.contract", non_empty=True)
            unknown_contract_fields = sorted(set(contract) - {"delivery", "ordering", "semantics"})
            if unknown_contract_fields:
                raise ValueError(
                    f"Experiment workload.topics.{topic}.contract contains unknown fields: "
                    f"{', '.join(unknown_contract_fields)}"
                )
            allowed_contract_values = {
                "delivery": {"at_least_once", "not_guaranteed"},
                "ordering": {"per_key", "per_partition", "not_guaranteed"},
                "semantics": {"freshness_first"},
            }
            for field_name, allowed_values in allowed_contract_values.items():
                if field_name not in contract:
                    continue
                value = str(contract[field_name])
                if value not in allowed_values:
                    raise ValueError(
                        f"Experiment workload.topics.{topic}.contract.{field_name} must be one of: "
                        f"{', '.join(sorted(allowed_values))}"
                    )
            normalized_topic["contract"] = copy.deepcopy(contract)
        normalized_topics[topic] = normalized_topic
    if sum(float(item["traffic_percent"]) for item in normalized_topics.values()) != 100:
        raise ValueError("Experiment workload topic traffic_percent values must total 100")
    load = deep_merge(DEFAULT_LOAD_TEST_RESOURCES, copy.deepcopy(load))
    load.update({
        "order_event_percent": normalized_topics["order"]["traffic_percent"],
        "batch_event_percent": normalized_topics["batch"]["traffic_percent"],
        "cauldron_telemetry_percent": normalized_topics["telemetry"]["traffic_percent"],
    })
    stubs = copy.deepcopy(workload.get("stubs"))
    if isinstance(stubs, dict):
        stubs["deployment"] = deep_merge(
            DEFAULT_STUB_DEPLOYMENT,
            stubs.get("deployment") or {},
        )
    definition: dict[str, Any] = {
        "stubs": stubs,
        "load_test": load,
    }
    if "measurement_windows" in workload:
        definition["load_test"]["measurement_windows"] = measurement_windows(
            workload["measurement_windows"]
        )
    if "chaos" in workload:
        definition["chaos_steps"] = copy.deepcopy(workload["chaos"])
    if "diagnostics" in workload:
        definition["diagnostic_steps"] = copy.deepcopy(workload["diagnostics"])
    validate_resolved_test(definition)
    stub_settings_from_definition(definition["stubs"], source)
    validate_stub_deployment(definition["stubs"], "Experiment workload.stubs")
    if "chaos_steps" in definition:
        normalized_chaos_steps(definition, definition["stubs"], source)
    if "diagnostic_steps" in definition:
        normalize_diagnostic_steps(definition, source)
    definition["topics"] = normalized_topics
    return definition


def validate_acceptance(value: Any) -> dict[str, Any]:
    acceptance = require_mapping(value, "Experiment acceptance")
    allowed = {"criteria", "latency"}
    unknown = sorted(set(acceptance) - allowed)
    if unknown:
        raise ValueError(f"Experiment acceptance contains unknown fields: {', '.join(unknown)}")
    criteria = acceptance.get("criteria", [])
    require_list(criteria, "Experiment acceptance.criteria")
    seen: set[str] = set()
    for index, criterion in enumerate(criteria, start=1):
        item = require_mapping(criterion, f"Experiment acceptance.criteria[{index}]")
        criterion_id = str(item.get("id") or "").strip()
        if not criterion_id:
            raise ValueError(f"Experiment acceptance.criteria[{index}].id must not be empty")
        if criterion_id in seen:
            raise ValueError(f"Experiment acceptance criterion id is duplicated: {criterion_id}")
        seen.add(criterion_id)
        source = str(item.get("source") or "audit")
        if source == "audit":
            path = item.get("path")
            if not isinstance(path, list) or not path:
                raise ValueError(f"Audit acceptance criterion {criterion_id!r} must define a non-empty path")
        elif source == "measurement":
            if not str(item.get("measurement") or "").strip():
                raise ValueError(f"Measurement acceptance criterion {criterion_id!r} must define measurement")
        else:
            raise ValueError(f"Acceptance criterion {criterion_id!r} has unknown source {source!r}")
        operator = str(item.get("operator") or "lte")
        if operator not in {"eq", "lte", "lt", "gte", "gt"}:
            raise ValueError(f"Acceptance criterion {criterion_id!r} has unknown operator {operator!r}")
        if "threshold" not in item:
            raise ValueError(f"Acceptance criterion {criterion_id!r} must define threshold")
    if "latency" in acceptance:
        latency = require_mapping(acceptance["latency"], "Experiment acceptance.latency")
        rules = require_list(latency.get("rules"), "Experiment acceptance.latency.rules", non_empty=True)
        latency_ids: set[str] = set()
        supported_topics = {"order.events.v1", "batch.events.v1", "cauldron.events.v1"}
        for index, rule in enumerate(rules, start=1):
            item = require_mapping(rule, f"Experiment acceptance.latency.rules[{index}]")
            rule_id = str(item.get("id") or "").strip()
            if not rule_id or rule_id in latency_ids:
                raise ValueError("Experiment acceptance latency rule ids must be non-empty and unique")
            latency_ids.add(rule_id)
            topics = require_list(item.get("topics"), f"Latency rule {rule_id!r}.topics", non_empty=True)
            unknown_topics = sorted(set(map(str, topics)) - supported_topics)
            if unknown_topics:
                raise ValueError(f"Latency rule {rule_id!r} contains unknown topics: {', '.join(unknown_topics)}")
            max_ms = item.get("max_ms")
            allowed_percent = item.get("allowed_exceed_percent")
            if not isinstance(max_ms, (int, float)) or isinstance(max_ms, bool) or max_ms < 0:
                raise ValueError(f"Latency rule {rule_id!r}.max_ms must be a non-negative number")
            if (
                not isinstance(allowed_percent, (int, float))
                or isinstance(allowed_percent, bool)
                or not 0 <= allowed_percent <= 100
            ):
                raise ValueError(f"Latency rule {rule_id!r}.allowed_exceed_percent must be between 0 and 100")
    return copy.deepcopy(acceptance)


def validate_runtime(value: Any, context: str) -> dict[str, Any]:
    runtime = require_mapping(value, context)
    allowed = {"env", "planning_latency", "planning_headroom_percent", "parallelism", "topics"}
    unknown = sorted(set(runtime) - allowed)
    if unknown:
        raise ValueError(f"{context} contains unknown fields: {', '.join(unknown)}")
    if "env" in runtime:
        environment = require_mapping(runtime["env"], f"{context}.env")
        if "PROCESSING_ENABLED" in environment:
            raise ValueError(
                f"{context}.env.PROCESSING_ENABLED is not an application environment variable; "
                "use DEMO_CONSUMER_PROCESSING_ENABLED"
            )
        invalid = [key for key, item in environment.items() if not isinstance(key, str) or isinstance(item, (dict, list))]
        if invalid:
            raise ValueError(f"{context}.env values must be scalars: {', '.join(map(str, invalid))}")
    if "planning_latency" in runtime:
        latency = require_mapping(runtime["planning_latency"], f"{context}.planning_latency")
        unknown_latency = sorted(set(latency) - {"order_ms", "batch_ms", "telemetry_ms"})
        if unknown_latency:
            raise ValueError(f"{context}.planning_latency contains unknown fields: {', '.join(unknown_latency)}")
        for key, item in latency.items():
            if not isinstance(item, (int, float)) or isinstance(item, bool) or item < 0:
                raise ValueError(f"{context}.planning_latency.{key} must be a non-negative number")
    if "planning_headroom_percent" in runtime:
        headroom = runtime["planning_headroom_percent"]
        if (
            not isinstance(headroom, (int, float))
            or isinstance(headroom, bool)
            or not 0 <= headroom <= 100
        ):
            raise ValueError(f"{context}.planning_headroom_percent must be between 0 and 100")
    if "parallelism" in runtime:
        parallelism = require_list(runtime["parallelism"], f"{context}.parallelism", non_empty=True)
        if len(parallelism) != len(set(map(str, parallelism))):
            raise ValueError(f"{context}.parallelism must not contain duplicates")
        unsupported = sorted(set(map(str, parallelism)) - {"partitions", "workers", "pollers"})
        if unsupported:
            raise ValueError(f"{context}.parallelism contains unsupported values: {', '.join(unsupported)}")
    if "topics" in runtime:
        topics = require_mapping(runtime["topics"], f"{context}.topics")
        unknown_topics = sorted(set(topics) - {"order", "batch", "telemetry"})
        if unknown_topics:
            raise ValueError(f"{context}.topics contains unknown topics: {', '.join(unknown_topics)}")
        for topic, settings in topics.items():
            topic_settings = require_mapping(settings, f"{context}.topics.{topic}")
            unknown_settings = sorted(
                set(topic_settings) - {"partitions", "workers", "pollers", "queue_capacity", "processing_mode"}
            )
            if unknown_settings:
                raise ValueError(
                    f"{context}.topics.{topic} contains unknown fields: {', '.join(unknown_settings)}"
                )
            for key, item in topic_settings.items():
                if key == "processing_mode":
                    if not str(item).strip():
                        raise ValueError(f"{context}.topics.{topic}.processing_mode must not be empty")
                elif not isinstance(item, int) or isinstance(item, bool) or item < 1:
                    raise ValueError(f"{context}.topics.{topic}.{key} must be a positive integer")
    return copy.deepcopy(runtime)


def validate_target_workload(value: Any, context: str) -> dict[str, Any]:
    workload = require_mapping(value, context)
    allowed = {"stubs", "load", "chaos", "diagnostics"}
    unknown = sorted(set(workload) - allowed)
    if unknown:
        raise ValueError(f"{context} contains unknown fields: {', '.join(unknown)}")
    for key in ("stubs", "load"):
        if key in workload:
            require_mapping(workload[key], f"{context}.{key}")
    for key in ("chaos", "diagnostics"):
        if key in workload:
            require_list(workload[key], f"{context}.{key}")
    return copy.deepcopy(workload)


def uses_kubernetes_scaling_policy(values: Mapping[str, Any]) -> bool:
    policy = values.get("scaling_policy", values.get("scalingPolicy"))
    if policy is None:
        return False
    if policy != "kubernetes_default":
        raise ValueError(f"Unknown HPA scaling_policy: {policy!r}")
    hot_pod = values.get("hot_pod_cpu") or values.get("hotPodCpu") or {}
    for settings in (values, hot_pod):
        if any(settings.get(key) for key in ("scale_up", "scaleUp", "scale_down", "scaleDown")):
            raise ValueError("HPA scaling_policy kubernetes_default conflicts with custom scale_up or scale_down")
    return True


def validate_target_configuration(value: Mapping[str, Any], context: str, *, defaults: bool = False) -> None:
    allowed = {"application", "placement", "runtime", "observability"}
    if not defaults:
        allowed |= {"id", "name", "implementation", "annotation_label", "workload", "lab", "scheduling"}
    unknown = sorted(set(value) - allowed)
    if unknown:
        raise ValueError(f"{context} contains unknown fields: {', '.join(unknown)}")
    if "application" in value:
        application = require_mapping(value["application"], f"{context}.application")
        unknown_application = sorted(
            set(application) - {
                "replicas", "resources", "hpa", "java_options", "placement",
                "deployment_mode", "workloads", "readiness_initial_delay_seconds",
            }
        )
        if unknown_application:
            raise ValueError(f"{context}.application contains unknown fields: {', '.join(unknown_application)}")
        for key in ("resources", "hpa"):
            if key in application:
                settings = require_mapping(application[key], f"{context}.application.{key}")
                if key == "hpa":
                    uses_kubernetes_scaling_policy(settings)
        if "replicas" in application and (
            not isinstance(application["replicas"], int)
            or isinstance(application["replicas"], bool)
            or application["replicas"] < 1
        ):
            raise ValueError(f"{context}.application.replicas must be a positive integer")
        if "java_options" in application and not isinstance(application["java_options"], str):
            raise ValueError(f"{context}.application.java_options must be a string")
        if "readiness_initial_delay_seconds" in application:
            delay = application["readiness_initial_delay_seconds"]
            if type(delay) is not int or delay < 0:
                raise ValueError(f"{context}.application.readiness_initial_delay_seconds must be a non-negative integer")
        if "placement" in application and application["placement"] not in {"controller", "worker"}:
            raise ValueError(f"{context}.application.placement must be controller or worker")
        deployment_mode = application.get("deployment_mode", "combined")
        if deployment_mode not in {"combined", "per_topic"}:
            raise ValueError(f"{context}.application.deployment_mode must be combined or per_topic")
        if deployment_mode == "per_topic":
            workloads = require_mapping(application.get("workloads"), f"{context}.application.workloads")
            expected_workloads = {"order", "batch", "telemetry"}
            if set(workloads) != expected_workloads:
                raise ValueError(
                    f"{context}.application.workloads must define exactly: "
                    + ", ".join(sorted(expected_workloads))
                )
            if "hpa" in application:
                raise ValueError(f"{context}.application.hpa must be configured per workload in per_topic mode")
            for workload_name, raw_workload in workloads.items():
                workload = require_mapping(raw_workload, f"{context}.application.workloads.{workload_name}")
                unknown_workload = sorted(set(workload) - {"replicas", "resources", "hpa", "group_id"})
                if unknown_workload:
                    raise ValueError(
                        f"{context}.application.workloads.{workload_name} contains unknown fields: "
                        + ", ".join(unknown_workload)
                    )
                replicas = workload.get("replicas", 1)
                if not isinstance(replicas, int) or isinstance(replicas, bool) or replicas < 1:
                    raise ValueError(
                        f"{context}.application.workloads.{workload_name}.replicas must be a positive integer"
                    )
                for key in ("resources", "hpa"):
                    if key in workload:
                        settings = require_mapping(workload[key], f"{context}.application.workloads.{workload_name}.{key}")
                        if key == "hpa":
                            uses_kubernetes_scaling_policy(settings)
                if "group_id" in workload and not str(workload["group_id"]).strip():
                    raise ValueError(
                        f"{context}.application.workloads.{workload_name}.group_id must not be empty"
                    )
        elif "workloads" in application:
            raise ValueError(f"{context}.application.workloads requires deployment_mode per_topic")
    if "placement" in value:
        placement = require_mapping(value["placement"], f"{context}.placement")
        unknown_placement = sorted(set(placement) - {"application", "stubs", "generator"})
        if unknown_placement:
            raise ValueError(f"{context}.placement contains unknown fields: {', '.join(unknown_placement)}")
        for component, role in placement.items():
            if role not in {"controller", "worker"}:
                raise ValueError(f"{context}.placement.{component} must be controller or worker")
        legacy_application_placement = (value.get("application") or {}).get("placement")
        if legacy_application_placement and placement.get("application") not in (None, legacy_application_placement):
            raise ValueError(
                f"{context}.placement.application conflicts with {context}.application.placement"
            )
    if "runtime" in value:
        validate_runtime(value["runtime"], f"{context}.runtime")
    if "observability" in value:
        observability = require_mapping(value["observability"], f"{context}.observability")
        if set(observability) != {"kafka_network_counters"}:
            raise ValueError(f"{context}.observability only supports kafka_network_counters")
        counters = require_mapping(observability["kafka_network_counters"], f"{context}.observability.kafka_network_counters")
        if set(counters) != {"enabled"} or not isinstance(counters["enabled"], bool):
            raise ValueError(f"{context}.observability.kafka_network_counters.enabled must be boolean")
    if "workload" in value:
        validate_target_workload(value["workload"], f"{context}.workload")
    if "lab" in value:
        lab = require_mapping(value["lab"], f"{context}.lab")
        unknown_lab = sorted(set(lab) - {"kafka"})
        if unknown_lab:
            raise ValueError(f"{context}.lab contains unknown fields: {', '.join(unknown_lab)}")
        kafka = require_mapping(lab.get("kafka"), f"{context}.lab.kafka")
        unknown_kafka = sorted(set(kafka) - {"msk_instance_type", "transport"})
        if unknown_kafka:
            raise ValueError(f"{context}.lab.kafka contains unknown fields: {', '.join(unknown_kafka)}")
        if "msk_instance_type" in kafka:
            instance_type = str(kafka["msk_instance_type"] or "").strip()
            if not re.fullmatch(r"kafka\.[a-z0-9]+\.[a-z0-9]+", instance_type):
                raise ValueError(f"{context}.lab.kafka.msk_instance_type must be an MSK broker instance type")
        if "transport" in kafka:
            transport = str(kafka["transport"]).lower()
            if transport not in {"plaintext", "tls"}:
                raise ValueError(f"{context}.lab.kafka.transport must be plaintext or tls")
            kafka["transport"] = transport
    if "scheduling" in value:
        scheduling = require_mapping(value["scheduling"], f"{context}.scheduling")
        unknown_scheduling = sorted(set(scheduling) - {"alignment", "minimum_lead_time"})
        if unknown_scheduling:
            raise ValueError(f"{context}.scheduling contains unknown fields: {', '.join(unknown_scheduling)}")
        if scheduling.get("alignment") not in {"utc_hour", "none"}:
            raise ValueError(f"{context}.scheduling.alignment must be utc_hour or none")
        if parse_duration_seconds(scheduling.get("minimum_lead_time"), f"{context}.scheduling.minimum_lead_time") <= 0:
            raise ValueError(f"{context}.scheduling.minimum_lead_time must be positive")


def target_to_runner(target: Mapping[str, Any]) -> dict[str, Any]:
    result = {
        key: copy.deepcopy(target[key])
        for key in ("id", "name", "annotation_label", "application", "placement", "lab", "scheduling")
        if key in target
    }
    if "implementation" in target:
        result["profile"] = str(target["implementation"])
    application = result.get("application")
    if isinstance(application, dict) and "java_options" in application:
        application["java_tool_options"] = application.pop("java_options")
    runtime = target.get("runtime") or {}
    if "env" in runtime:
        result["env"] = copy.deepcopy(runtime["env"])
    if "planning_latency" in runtime:
        result["planning_latency"] = copy.deepcopy(runtime["planning_latency"])
    if "planning_headroom_percent" in runtime:
        result["planning_headroom_percent"] = runtime["planning_headroom_percent"]
    if "parallelism" in runtime:
        result["parallelism"] = copy.deepcopy(runtime["parallelism"])
    for topic, settings in (runtime.get("topics") or {}).items():
        for key, value in settings.items():
            legacy_key = {
                "queue_capacity": f"{topic}_queue_capacity",
                "processing_mode": f"{topic}_processing_mode",
            }.get(key, f"{topic}_{key}")
            result[legacy_key] = copy.deepcopy(value)
    return result


def canonical_targets(experiment: Mapping[str, Any]) -> list[dict[str, Any]]:
    raw_targets = require_list(experiment.get("targets"), "Experiment targets", non_empty=True)
    targets: list[dict[str, Any]] = []
    for index, raw_target in enumerate(raw_targets, start=1):
        target = require_mapping(raw_target, f"Experiment targets[{index}]")
        validate_target_configuration(target, f"Experiment targets[{index}]")
        implementation = str(target.get("implementation") or "").strip()
        if not implementation:
            raise ValueError(f"Experiment targets[{index}].implementation must not be empty")
        if not str(target.get("name") or "").strip():
            raise ValueError(f"Experiment targets[{index}].name must not be empty")
        for required in ("application", "runtime"):
            if required not in target:
                raise ValueError(f"Experiment targets[{index}] must define {required} explicitly")
        normalized_target = copy.deepcopy(target)
        application = normalized_target["application"]
        application.setdefault("java_options", DEFAULT_APPLICATION_JAVA_OPTIONS)
        targets.append(normalized_target)
    return targets


def required_capabilities(workload: Mapping[str, Any]) -> frozenset[str]:
    result: set[str] = set()
    def add_chaos_capabilities(step: Any, context: str) -> None:
        item = require_mapping(step, context)
        step_type = str(item.get("type") or "").strip()
        if not step_type:
            raise ValueError(f"{context}.type must not be empty")
        if step_type == "delay":
            return
        result.add(f"chaos.{step_type}")
        if step_type == "sequence":
            for nested_index, nested_step in enumerate(item.get("steps") or [], start=1):
                add_chaos_capabilities(nested_step, f"{context}.steps[{nested_index}]")

    for index, step in enumerate(workload.get("chaos") or [], start=1):
        add_chaos_capabilities(step, f"Experiment workload.chaos[{index}]")
    for index, step in enumerate(workload.get("diagnostics") or [], start=1):
        item = require_mapping(step, f"Experiment workload.diagnostics[{index}]")
        step_type = str(item.get("type") or "").strip()
        if not step_type:
            raise ValueError(f"Experiment workload.diagnostics[{index}].type must not be empty")
        result.add(f"diagnostics.{step_type}")
    return frozenset(result)


def select_environment(
    experiment: Mapping[str, Any],
    selected: str | None,
    capabilities: Mapping[str, Collection[str]] | None,
    required: Collection[str] | None = None,
) -> tuple[str, dict[str, Any], frozenset[str]]:
    environments = require_mapping(experiment.get("environments"), "Experiment environments", non_empty=True)
    for name, definition in environments.items():
        if not ENVIRONMENT_ID.fullmatch(str(name)):
            raise ValueError(f"Experiment environment id is invalid: {name!r}")
        require_mapping(definition, f"Experiment environments.{name}")
    if selected:
        name = selected
    elif len(environments) == 1:
        name = str(next(iter(environments)))
    else:
        raise ValueError(
            "Experiment defines multiple environments; select one explicitly with the environment option"
        )
    if name not in environments:
        raise ValueError(f"Experiment does not define environment {name!r}")
    available_by_environment = capabilities if capabilities is not None else KNOWN_ENVIRONMENT_CAPABILITIES
    available = frozenset(available_by_environment.get(name, ()))
    needed = frozenset(
        required
        if required is not None
        else required_capabilities(require_mapping(experiment["workload"], "Experiment workload"))
    )
    missing = sorted(needed - available)
    if missing:
        raise ValueError(f"Experiment environment {name!r} does not support: {', '.join(missing)}")
    return name, copy.deepcopy(environments[name]), available


def validate_canonical_experiment(
    experiment: Mapping[str, Any],
    source: Path,
    *,
    environment: str | None = None,
    capabilities: Mapping[str, Collection[str]] | None = None,
) -> dict[str, Any]:
    version = experiment.get("schema_version")
    if version != SCHEMA_VERSION:
        raise ValueError(f"Experiment schema_version must be {SCHEMA_VERSION}, got {version!r}")
    allowed = {"schema_version", "name", "full-name", "description", "workload", "targets", "environments"}
    unknown = sorted(set(experiment) - allowed)
    if unknown:
        raise ValueError(f"Experiment contains unknown fields: {', '.join(unknown)}")
    name = str(experiment.get("name") or "").strip()
    if not name:
        raise ValueError("Experiment name must not be empty")
    title = {}
    if "full-name" in experiment:
        full_name = experiment["full-name"]
        if not isinstance(full_name, str) or not full_name.strip():
            raise ValueError("Experiment full-name must be non-empty text")
        title["full-name"] = full_name.strip()
    workload = canonical_workload(experiment, source)
    targets = canonical_targets(experiment)
    implementations = profile_catalog(workload["topics"])
    missing = sorted({str(target["implementation"]) for target in targets} - set(implementations["profiles"]))
    if missing:
        raise ValueError(f"Unknown target implementations: {', '.join(missing)}")
    resolved_targets = [
        {
            **{key: copy.deepcopy(value) for key, value in target.items() if key != "workload"},
            "workload": deep_merge(
                {
                    "stubs": copy.deepcopy(workload["stubs"]),
                    "load": copy.deepcopy(workload["load_test"]),
                    **({"chaos": copy.deepcopy(workload["chaos_steps"])} if "chaos_steps" in workload else {}),
                    **({"diagnostics": copy.deepcopy(workload["diagnostic_steps"])} if "diagnostic_steps" in workload else {}),
                },
                target.get("workload") or {},
            ),
        }
        for target in targets
    ]
    needed: set[str] = set(required_capabilities(experiment["workload"]))
    for index, target in enumerate(resolved_targets, start=1):
        target_workload = target["workload"]
        target_definition = {
            "stubs": target_workload["stubs"],
            "load_test": target_workload["load"],
            **({"chaos_steps": target_workload["chaos"]} if "chaos" in target_workload else {}),
            **({"diagnostic_steps": target_workload["diagnostics"]} if "diagnostics" in target_workload else {}),
        }
        validate_resolved_test(target_definition)
        stub_settings_from_definition(target_definition["stubs"], source)
        validate_stub_deployment(target_definition["stubs"], f"Experiment targets[{index}].workload.stubs")
        if "chaos_steps" in target_definition:
            normalized_chaos_steps(target_definition, target_definition["stubs"], source)
        if "diagnostic_steps" in target_definition:
            normalize_diagnostic_steps(target_definition, source)
        needed.update(required_capabilities(target_workload))
        counters = ((target.get("observability") or {}).get("kafka_network_counters") or {})
        if counters.get("enabled", True):
            needed.add("observability.kafka-network-counters")
    environment_name, environment_definition, available = select_environment(
        experiment, environment, capabilities, needed
    )
    if "warmup_kafka" in environment_definition:
        warmup = normalize_warmup_kafka(
            environment_definition["warmup_kafka"], environment=environment_name
        )
        environment_definition["warmup_kafka"] = warmup
        if warmup["enabled"] and environment_name == "aws":
            kafka = (environment_definition.get("lab") or {}).get("kafka") or {}
            if kafka.get("mode") != "msk" or kafka.get("transport", "tls") != "tls":
                raise ValueError("AWS warmup_kafka requires lab.kafka.mode msk and TLS transport")
            if any(
                ((target.get("lab") or {}).get("kafka") or {}).get("transport", "tls") != "tls"
                for target in resolved_targets
            ):
                raise ValueError("AWS warmup_kafka requires TLS transport for all targets")
        elif warmup["enabled"] and environment_name != "internal-lab":
            raise ValueError("Dedicated warmup_kafka is supported by AWS and internal-lab")
    if "chaos.warmup_broker_stop" in needed and "coordinated_shutdown" not in environment_definition.get("warmup_kafka", {}):
        raise ValueError("chaos.warmup_broker_stop requires warmup_kafka.coordinated_shutdown")
    if environment_name != "internal-lab" and any(
        "placement" in (target.get("application") or {}) or target.get("placement")
        for target in resolved_targets
    ):
        raise ValueError("Experiment target placement is only supported by internal-lab")
    if environment_name == "internal-lab":
        lab = require_mapping(environment_definition.get("lab"), "Experiment environments.internal-lab.lab")
        unknown_lab = sorted(set(lab) - {"profile", "kafka_topology", "kafka"})
        if unknown_lab:
            raise ValueError(
                "Experiment environments.internal-lab.lab contains unknown fields: " + ", ".join(unknown_lab)
            )
        if "kafka" in lab and "kafka_topology" in lab:
            raise ValueError("Experiment environments.internal-lab.lab must not combine kafka and kafka_topology")
        if "kafka" in lab:
            lab["kafka"] = normalize_internal_lab_kafka(lab["kafka"])
        else:
            topology = str(lab.get("kafka_topology") or "single")
            if topology not in {"single", "cluster"}:
                raise ValueError("Experiment environments.internal-lab.lab.kafka_topology must be single or cluster")
            lab["kafka_topology"] = topology
    return {
        "schema_version": SCHEMA_VERSION,
        "name": name,
        **title,
        "description": str(experiment.get("description") or ""),
        "environment": {
            "name": environment_name,
            "configuration": environment_definition,
            "capabilities": sorted(available),
        },
        "workload": {
            "stubs": copy.deepcopy(workload["stubs"]),
            "load": copy.deepcopy(workload["load_test"]),
            "topics": copy.deepcopy(workload["topics"]),
            **({"chaos": copy.deepcopy(workload["chaos_steps"])} if "chaos_steps" in workload else {}),
            **({"diagnostics": copy.deepcopy(workload["diagnostic_steps"])} if "diagnostic_steps" in workload else {}),
        },
        "implementations": implementations,
        "targets": resolved_targets,
    }


def write_resolved_experiment(path: Path, value: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix == ".json":
        path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
    else:
        path.write_text(yaml.safe_dump(dict(value), sort_keys=False, allow_unicode=True), encoding="utf-8")
