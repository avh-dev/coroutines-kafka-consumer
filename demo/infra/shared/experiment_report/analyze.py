from __future__ import annotations

import json
import math
import operator
import re
from decimal import Decimal, ROUND_CEILING
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml

from .autoscaling import deployment_autoscaling_evidence
from .model import CriterionResult, ExperimentReport, LatencySlaResult, TargetReport
from .prometheus import (
    STANDARD_MEASUREMENTS,
    PrometheusClient,
    collect_kafka_network_counters,
    collect_report_time_series,
    collect_standard_measurements,
    collect_target_application_resources,
)

from .warmup import (
    application_budget,
    broker_requests,
    broker_usage,
    broker_version,
    configured_warmup_settings,
    cpu_cores,
    memory_gib,
    warmup_summary,
)


OPERATORS = {
    "eq": operator.eq,
    "lte": operator.le,
    "lt": operator.lt,
    "gte": operator.ge,
    "gt": operator.gt,
}


def load_json(path: Path) -> dict[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"JSON document must be an object: {path}")
    return value


def load_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as file:
        value = yaml.load(file, Loader=getattr(yaml, "CSafeLoader", yaml.SafeLoader)) or {}
    if not isinstance(value, dict):
        raise ValueError(f"YAML document must be an object: {path}")
    return value


def parse_instant(value: Any) -> datetime | None:
    if not value:
        return None
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def duration_value_seconds(value: str) -> int:
    total = 0
    for number, unit in re.findall(r"(\d+)\s*([hms])", value):
        total += int(number) * {"h": 3600, "m": 60, "s": 1}[unit]
    return total


def parse_load_profile(value: str) -> list[dict[str, Any]]:
    parts = [part.strip() for part in value.split("->")]
    if len(parts) < 3 or len(parts) % 2 == 0:
        raise ValueError(f"Unsupported load profile: {value!r}")
    phases = []
    elapsed = 0
    for index in range(0, len(parts) - 2, 2):
        start_percent = float(parts[index])
        match = re.fullmatch(r"\(([^,]+),\s*([^)]+)\)", parts[index + 1])
        if not match:
            raise ValueError(f"Unsupported load profile phase: {parts[index + 1]!r}")
        duration = duration_value_seconds(match.group(1))
        if duration <= 0:
            raise ValueError(f"Load profile phase duration must be positive: {parts[index + 1]!r}")
        end_percent = float(parts[index + 2])
        phases.append(
            {
                "name": match.group(2).strip(),
                "start_seconds": elapsed,
                "duration_seconds": duration,
                "start_percent": start_percent,
                "end_percent": end_percent,
            }
        )
        elapsed += duration
    return phases


CHAOS_ACTIONS = {
    "sequence": "sequence",
    "delay": "delay",
    "deployment_scale": "scale",
    "pod_delete": "delete",
    "pod_crash": "crash",
    "service_restart": "restart",
    "stubs_degradation": "degradation",
    "network_degradation": "network",
    "service_outage": "outage",
    "service_crash": "crash",
}


STUB_STREAM_NAMES = {
    "eta": "Arcane ETA ML",
    "flavour": "Order flavour ML",
    "registry": "Legacy brewing registry",
}


def chaos_scenario_target(scenario_type: str, configured: Any) -> str:
    target = str(configured or "").strip()
    if target:
        return target
    if scenario_type in {"deployment_scale", "pod_delete", "pod_crash"}:
        return "ckc-demo"
    if scenario_type == "stubs_degradation":
        return "demo-stubs"
    return ""


LOAD_TOPIC_FIELDS = (
    ("order.events.v1", "order", "order_event_percent"),
    ("batch.events.v1", "batch", "batch_event_percent"),
    ("cauldron.events.v1", "telemetry", "cauldron_telemetry_percent"),
)


def percentile_sort_key(name: str) -> Decimal:
    if name == "p100":
        return Decimal(1)
    if not re.fullmatch(r"p[1-9][0-9]*", name):
        return Decimal(2)
    return Decimal(f"0.{name[1:]}")


def stub_percentiles(stream: Any) -> dict[str, Any]:
    if not isinstance(stream, dict):
        return {}
    percentiles = stream.get("percentiles")
    return percentiles if isinstance(percentiles, dict) else {}


def percentile_delay_at_boundary(percentiles: dict[str, Any], boundary: str) -> Any:
    quantile = percentile_sort_key(boundary)
    for name in sorted(percentiles, key=percentile_sort_key):
        if percentile_sort_key(name) >= quantile:
            return percentiles[name]
    return None


def planned_load_topics(load_test: Any) -> list[dict[str, Any]]:
    if not isinstance(load_test, dict):
        return []
    traffic = load_test.get("traffic_percent")
    traffic = traffic if isinstance(traffic, dict) else {}
    topics = []
    for topic, label, field in LOAD_TOPIC_FIELDS:
        traffic_field = {
            "order_event_percent": "order_events",
            "batch_event_percent": "batch_events",
            "cauldron_telemetry_percent": "cauldron_telemetry",
        }[field]
        value = traffic.get(traffic_field, load_test.get(field, 0))
        try:
            percent = float(value or 0)
        except (TypeError, ValueError):
            continue
        if percent > 0:
            topics.append({"topic": topic, "label": label, "percent": percent})
    return topics


def peak_telemetry_fleet_size(load_test: dict[str, Any], phases: list[dict[str, Any]]) -> int | None:
    if str(load_test.get("telemetry_source_mode") or "") != "FLEET":
        return None
    try:
        base_tps = int(load_test.get("base_tps") or 0)
        interval = int(load_test.get("telemetry_publish_interval_seconds") or 5)
        telemetry_percent = load_test.get("cauldron_telemetry_percent") or 0
        peak = max(max(float(phase["start_percent"]), float(phase["end_percent"])) for phase in phases)
    except (TypeError, ValueError):
        return None
    if base_tps <= 0 or interval <= 0:
        return None
    return int((
        Decimal(base_tps)
        * Decimal(str(telemetry_percent))
        * Decimal(str(peak))
        * Decimal(interval)
        / Decimal(10_000)
    ).to_integral_value(rounding=ROUND_CEILING))


def stubs_change_table(baseline: Any, degraded: Any) -> dict[str, Any] | None:
    if not isinstance(baseline, dict) or not isinstance(degraded, dict):
        return None
    base_errors = baseline.get("error_rate_percent")
    new_errors = degraded.get("error_rate_percent", base_errors)
    rows = []
    stream_ids = list(STUB_STREAM_NAMES)
    stream_ids.extend(
        key
        for key, value in degraded.items()
        if key not in stream_ids and key != "error_rate_percent" and isinstance(value, dict)
    )
    percentile_columns = sorted(
        {
            percentile
            for stream_id in stream_ids
            for source in (baseline, degraded)
            for percentile in stub_percentiles(source.get(stream_id)).keys()
        },
        key=percentile_sort_key,
    )
    for stream_id in stream_ids:
        raw_base_stream = baseline.get(stream_id)
        raw_new_stream = degraded.get(stream_id)
        if not isinstance(raw_base_stream, dict) and not isinstance(raw_new_stream, dict):
            continue
        base_stream = raw_base_stream
        new_stream = raw_new_stream
        if not isinstance(base_stream, dict):
            base_stream = {}
        if not isinstance(new_stream, dict):
            new_stream = {}
        values = {}
        stream_changed = False
        base_percentiles = stub_percentiles(base_stream)
        new_percentiles = {**base_percentiles, **stub_percentiles(new_stream)}
        for percentile in percentile_columns:
            base_value = percentile_delay_at_boundary(base_percentiles, percentile)
            new_value = percentile_delay_at_boundary(new_percentiles, percentile)
            changed = new_value != base_value
            stream_changed = stream_changed or changed
            values[percentile] = {
                "base": base_value,
                "new": new_value,
                "changed": changed,
            }
        errors_changed = new_errors != base_errors
        stream_changed = stream_changed or errors_changed
        values["errors"] = {
            "base": base_errors,
            "new": new_errors,
            "changed": errors_changed,
        }
        if stream_changed:
            rows.append(
                {
                    "id": stream_id,
                    "name": STUB_STREAM_NAMES.get(stream_id, stream_id.replace("_", " ").title()),
                    "values": values,
                }
            )
    if not rows:
        return None
    return {
        "columns": [*percentile_columns, "errors"],
        "rows": rows,
    }


def chaos_param(params: dict[str, Any], snake_name: str, camel_name: str) -> Any:
    return params.get(snake_name, params.get(camel_name))


def compact_duration(seconds: float) -> str:
    remaining = max(0, int(seconds))
    parts = []
    for suffix, unit_seconds in (("h", 3600), ("m", 60), ("s", 1)):
        value, remaining = divmod(remaining, unit_seconds)
        if value:
            parts.append(f"{value}{suffix}")
    return " ".join(parts) or "0s"


def chaos_target_name(target: str, params: dict[str, Any]) -> str:
    if target == "kafka":
        broker_id = chaos_param(params, "broker_id", "brokerId") or 1
        return f"Kafka broker {broker_id}"
    return {
        "ckc-demo": "application",
        "demo-stubs": "downstream stubs",
        "redis": "Redis",
        "audit": "audit collector",
    }.get(target, target or "service")


def chaos_scenario_title(scenario: dict[str, Any], previous_replicas: int | None = None) -> str:
    scenario_type = str(scenario.get("type") or "chaos")
    target = str(scenario.get("target") or "").strip().lower()
    params = scenario.get("params") if isinstance(scenario.get("params"), dict) else {}
    target_name = chaos_target_name(target, params)
    if scenario_type == "sequence":
        words = str(scenario.get("name") or "sequence").replace("_", " ").replace("-", " ").split()
        acronyms = {"ckc": "CKC", "eta": "ETA"}
        name = " ".join(acronyms.get(word.lower(), word) for word in words)
        return f"Repeating chaos sequence • {name[:1].upper()}{name[1:]}"
    if scenario_type == "delay":
        return "Wait"
    if scenario_type == "deployment_scale":
        replicas = params.get("replicas")
        if previous_replicas is not None:
            return f"Scale {target_name}: {previous_replicas} → {replicas} replicas"
        return f"Scale {target_name} to {replicas} replicas"
    if scenario_type == "pod_delete":
        return f"Delete random {target_name} pod"
    if scenario_type == "pod_crash":
        return f"Crash random {target_name} pod"
    if scenario_type == "service_restart":
        return f"Restart {target_name}"
    if scenario_type == "service_outage":
        return f"Pause {target_name}"
    if scenario_type == "service_crash":
        duration = scenario.get("duration_seconds")
        recovery = f"; start after {compact_duration(float(duration))}" if duration is not None else ""
        return f"Kill {target_name}{recovery}"
    if scenario_type == "stubs_degradation":
        return "Degrade downstream responses"
    if scenario_type == "network_degradation":
        effects = []
        delay = chaos_param(params, "delay_ms", "delayMs")
        jitter = chaos_param(params, "jitter_ms", "jitterMs")
        loss = chaos_param(params, "loss_percent", "lossPercent")
        rate = params.get("rate")
        if delay or jitter:
            latency = f"+{delay or 0} ms"
            if jitter:
                latency += f" ± {jitter} ms"
            effects.append(latency)
        if loss:
            effects.append(f"{loss}% loss")
        if rate:
            effects.append(f"limit {rate}")
        detail = f": {', '.join(effects)}" if effects else ""
        return f"Degrade {target_name} network{detail}"
    return scenario_type.replace("_", " ").capitalize()


def common_application_replicas(experiment: dict[str, Any]) -> int | None:
    replicas = {
        application.get("replicas")
        for target in experiment.get("targets", [])
        if isinstance(target, dict)
        and isinstance((application := target.get("application")), dict)
        and isinstance(application.get("replicas"), int)
        and not isinstance(application.get("replicas"), bool)
    }
    return next(iter(replicas)) if len(replicas) == 1 else None


def normalize_chaos_scenarios(
    raw_scenarios: Any,
    baseline_stubs: Any = None,
    initial_application_replicas: int | None = None,
) -> list[dict[str, Any]]:
    if not isinstance(raw_scenarios, list):
        return []
    result = []
    for raw in raw_scenarios:
        if not isinstance(raw, dict):
            continue
        scenario_type = str(raw.get("type") or "chaos")
        action = CHAOS_ACTIONS.get(scenario_type, "chaos")
        at_seconds = duration_value_seconds(str(raw.get("at") or "0"))
        duration_seconds = (
            duration_value_seconds(str(raw["duration"]))
            if raw.get("duration") not in (None, "")
            else None
        )
        target = chaos_scenario_target(scenario_type, raw.get("target"))
        sequence_steps = []
        if scenario_type == "sequence" and isinstance(raw.get("steps"), list):
            for raw_step in raw["steps"]:
                if not isinstance(raw_step, dict):
                    continue
                nested_duration = (
                    duration_value_seconds(str(raw_step["duration"]))
                    if raw_step.get("duration") not in (None, "")
                    else None
                )
                nested_type = str(raw_step.get("type") or "chaos")
                sequence_steps.append({
                    "type": nested_type,
                    "action": CHAOS_ACTIONS.get(nested_type, "chaos"),
                    "target": chaos_scenario_target(nested_type, raw_step.get("target")),
                    "duration_seconds": nested_duration,
                    "params": raw_step.get("params") if isinstance(raw_step.get("params"), dict) else {},
                })
                if sequence_steps[-1]["type"] == "stubs_degradation":
                    sequence_steps[-1]["stubs_changes"] = stubs_change_table(
                        baseline_stubs,
                        sequence_steps[-1]["params"],
                    )
            sequence_targets = {
                step["target"] for step in sequence_steps if step["type"] != "delay" and step["target"]
            }
            if not target and len(sequence_targets) == 1:
                target = next(iter(sequence_targets))
        scenario = {
            "type": scenario_type,
            "action": action,
            "target": target,
            "at_seconds": at_seconds,
            "duration_seconds": duration_seconds,
            "end_seconds": at_seconds + duration_seconds if duration_seconds is not None else None,
            "params": raw.get("params") if isinstance(raw.get("params"), dict) else {},
            "name": str(raw.get("name") or "") if scenario_type == "sequence" else "",
            "steps": sequence_steps,
        }
        if scenario_type == "stubs_degradation":
            scenario["stubs_changes"] = stubs_change_table(baseline_stubs, scenario["params"])
        result.append(scenario)
    result.sort(key=lambda scenario: float(scenario["at_seconds"]))
    current_replicas = initial_application_replicas
    for scenario in result:
        scenario["title"] = chaos_scenario_title(scenario, current_replicas)
        if scenario["type"] == "sequence":
            nested_replicas = current_replicas
            for step in scenario["steps"]:
                step["title"] = chaos_scenario_title(step, nested_replicas)
                if step["type"] == "deployment_scale":
                    replicas = step["params"].get("replicas")
                    nested_replicas = replicas if isinstance(replicas, int) and not isinstance(replicas, bool) else None
            current_replicas = nested_replicas
        if scenario["type"] == "deployment_scale":
            replicas = scenario["params"].get("replicas")
            current_replicas = replicas if isinstance(replicas, int) and not isinstance(replicas, bool) else None
    return result


def nested_value(document: dict[str, Any], path: list[Any]) -> Any:
    value: Any = document
    for key in path:
        if not isinstance(value, dict) or key not in value:
            return None
        value = value[key]
    return value


def load_sla_profile(lab_root: Path, experiment: dict[str, Any]) -> dict[str, Any] | None:
    del lab_root
    inline = experiment.get("acceptance")
    if inline is None:
        return None
    if not isinstance(inline, dict):
        raise ValueError("Experiment acceptance must be an object")
    profile = inline
    criteria = profile.get("criteria")
    latency = profile.get("latency")
    if not isinstance(criteria, list):
        raise ValueError("Experiment acceptance criteria must be a list")
    if not criteria and not latency:
        return profile
    identifiers = set()
    for index, criterion in enumerate(criteria, start=1):
        if not isinstance(criterion, dict):
            raise ValueError(f"Acceptance criterion {index} must be an object")
        criterion_id = str(criterion.get("id") or "")
        if not criterion_id or criterion_id in identifiers:
            raise ValueError("Acceptance criterion ids must be non-empty and unique")
        identifiers.add(criterion_id)
        source = str(criterion.get("source") or "audit")
        if source == "audit":
            criterion_path = criterion.get("path")
            if not isinstance(criterion_path, list) or not criterion_path:
                raise ValueError(f"Audit acceptance criterion {criterion_id!r} must define a non-empty path")
        elif source == "measurement":
            measurement = str(criterion.get("measurement") or "")
            if measurement not in STANDARD_MEASUREMENTS:
                raise ValueError(f"Unknown standard measurement {measurement!r}")
        else:
            raise ValueError(f"Unknown acceptance criterion source {source!r}")
        operator_name = str(criterion.get("operator") or "lte")
        if operator_name not in OPERATORS:
            raise ValueError(f"Unknown acceptance operator {operator_name!r}")
        if "threshold" not in criterion:
            raise ValueError(f"Acceptance criterion {criterion_id!r} must define threshold")
    if latency is not None:
        if not isinstance(latency, dict) or not isinstance(latency.get("rules"), list) or not latency["rules"]:
            raise ValueError("Experiment acceptance latency.rules must be a non-empty list")
        latency_ids = set()
        supported_topics = {"order.events.v1", "batch.events.v1", "cauldron.events.v1"}
        for index, rule in enumerate(latency["rules"], start=1):
            if not isinstance(rule, dict):
                raise ValueError(f"Latency acceptance rule {index} must be an object")
            rule_id = str(rule.get("id") or "")
            if not rule_id or rule_id in latency_ids:
                raise ValueError("Latency acceptance rule ids must be non-empty and unique")
            latency_ids.add(rule_id)
            topics = rule.get("topics")
            if not isinstance(topics, list) or not topics:
                raise ValueError(f"Latency acceptance rule {rule_id!r} must define topics")
            unknown_topics = sorted(set(topics) - supported_topics)
            if unknown_topics:
                raise ValueError(f"Unknown latency acceptance topics {unknown_topics}")
            max_ms = rule.get("max_ms")
            allowed_percent = rule.get("allowed_exceed_percent")
            if not isinstance(max_ms, int | float) or max_ms < 0:
                raise ValueError(f"Latency acceptance rule {rule_id!r} max_ms must be non-negative")
            if not isinstance(allowed_percent, int | float) or not 0 <= allowed_percent <= 100:
                raise ValueError(
                    f"Latency acceptance rule {rule_id!r} allowed_exceed_percent must be between 0 and 100"
                )
    return profile


def evaluate_criterion(
    definition: dict[str, Any],
    audit: dict[str, Any],
    measurements: dict[str, float | None],
) -> CriterionResult:
    criterion_id = str(definition.get("id") or "")
    title = str(definition.get("title") or criterion_id)
    source = str(definition.get("source") or "audit")
    path = definition.get("path")
    if source == "audit":
        if not isinstance(path, list) or not path:
            raise ValueError(f"Audit SLA criterion {criterion_id!r} must define path as a list")
        observed = nested_value(audit, path)
    elif source == "measurement":
        observed = measurements.get(str(definition.get("measurement") or ""))
    else:
        raise ValueError(f"Unknown SLA criterion source {source!r}: {criterion_id}")
    operator_name = str(definition.get("operator") or "lte")
    if operator_name not in OPERATORS:
        raise ValueError(f"Unknown SLA operator {operator_name!r}: {criterion_id}")
    threshold = definition.get("threshold")
    required = bool(definition.get("required", True))
    if observed is None:
        status = "INCOMPLETE" if required else "NOT_EVALUATED"
        detail = "Required value is unavailable" if required else "Optional value is unavailable"
    else:
        status = "PASS" if OPERATORS[operator_name](observed, threshold) else "FAIL"
        detail = ""
    return CriterionResult(
        id=criterion_id,
        title=title,
        source=source,
        observed=observed,
        operator=operator_name,
        threshold=threshold,
        unit=str(definition.get("unit") or ""),
        status=status,
        detail=detail,
    )


def component_evaluation_status(statuses: list[str], configured: bool) -> str:
    if not configured:
        return "NOT_EVALUATED"
    if not statuses:
        return "INCOMPLETE"
    if "FAIL" in statuses:
        return "FAIL"
    if "INCOMPLETE" in statuses:
        return "INCOMPLETE"
    if all(status == "NOT_EVALUATED" for status in statuses):
        return "NOT_EVALUATED"
    return "PASS"


def target_evaluation_status(
    execution_status: str,
    delivery_status: str,
    latency_status: str,
    delivery_configured: bool,
    latency_configured: bool,
) -> str:
    if execution_status != "COMPLETED":
        return "INCOMPLETE"
    values = []
    if delivery_configured:
        values.append(delivery_status)
    if latency_configured:
        values.append(latency_status)
    return overall_status(values, "NOT_EVALUATED")


def overall_status(values: list[str], empty: str) -> str:
    if not values:
        return empty
    for status in ("FAIL", "INCOMPLETE", "NOT_EVALUATED"):
        if status in values:
            return status
    return "PASS" if all(value == "PASS" for value in values) else empty


def latency_sla_results(audit: dict[str, Any]) -> list[LatencySlaResult]:
    totals = audit.get("totals") if isinstance(audit.get("totals"), dict) else {}
    latency_sla = totals.get("latency_sla") if isinstance(totals.get("latency_sla"), dict) else {}
    results = []
    for value in latency_sla.get("rules", []):
        if not isinstance(value, dict):
            continue
        results.append(
            LatencySlaResult(
                id=str(value.get("id") or ""),
                title=str(value.get("title") or value.get("id") or ""),
                topics=[str(topic) for topic in value.get("topics", [])],
                max_ms=int(value.get("max_ms") or 0),
                allowed_exceed_percent=float(value.get("allowed_exceed_percent") or 0),
                processed=int(value.get("processed") or 0),
                measured=int(value.get("measured") or 0),
                unmeasured=int(value.get("unmeasured") or 0),
                within_sla=int(value.get("within_sla") or 0),
                exceeded=int(value.get("exceeded") or 0),
                exceeded_percent=(
                    float(value["exceeded_percent"])
                    if value.get("exceeded_percent") is not None
                    else None
                ),
                max_observed_ms=(
                    int(value["max_observed_ms"])
                    if value.get("max_observed_ms") is not None
                    else None
                ),
                invalid_negative_latency=int(value.get("invalid_negative_latency") or 0),
                status=str(value.get("status") or "INCOMPLETE"),
            )
        )
    return results


def latency_profile_matches(
    configured_rules: list[dict[str, Any]],
    results: list[LatencySlaResult],
) -> bool:
    configured = {
        str(rule.get("id") or ""): (
            tuple(str(topic) for topic in rule.get("topics", [])),
            int(rule.get("max_ms") or 0),
            float(rule.get("allowed_exceed_percent") or 0),
        )
        for rule in configured_rules
    }
    observed = {
        result.id: (
            tuple(result.topics),
            result.max_ms,
            result.allowed_exceed_percent,
        )
        for result in results
    }
    return configured == observed


def configuration(metadata: dict[str, Any]) -> dict[str, Any]:
    application = metadata.get("application") if isinstance(metadata.get("application"), dict) else {}
    run_plan = metadata.get("run_plan") if isinstance(metadata.get("run_plan"), dict) else {}
    kafka = metadata.get("kafka") if isinstance(metadata.get("kafka"), dict) else {}
    load_test = metadata.get("load_test") if isinstance(metadata.get("load_test"), dict) else {}
    common_consumer = kafka.get("consumer") if isinstance(kafka.get("consumer"), dict) else {}
    topic_consumers = kafka.get("topic_consumers") if isinstance(kafka.get("topic_consumers"), dict) else {}
    producer_keys = ("linger_ms", "batch_size", "compression_type", "buffer_memory")
    shared_producer = {
        key: load_test.get(f"kafka_producer_{key}")
        for key in producer_keys
    }
    if isinstance(load_test.get("kafka_producer"), dict):
        shared_producer.update(load_test["kafka_producer"])
    topic_producers = (
        load_test.get("topic_kafka_producers")
        if isinstance(load_test.get("topic_kafka_producers"), dict)
        else {}
    )
    producer_defaults = {
        "linger_ms": 20,
        "batch_size": 64 * 1024,
        "compression_type": "lz4",
        "buffer_memory": 32 * 1024 * 1024,
    }

    def resolved_value(primary: dict[str, Any], fallback: dict[str, Any], key: str, default: Any = None) -> Any:
        value = primary.get(key)
        if value is not None and value != "":
            return value
        value = fallback.get(key)
        return value if value is not None and value != "" else default
    profile = application.get("run_profile") or application.get("profile")
    dedicated_workers = run_plan.get("dedicated_processing_workers")
    if dedicated_workers is None:
        dedicated_workers = profile != "spring-kafka"
    business_logic = run_plan.get("business_logic")
    if business_logic is None:
        business_logic = "BLOCKING" if profile in {
            "spring-kafka", "spring-kafka-thread-pool", "spring-kafka-virtual-thread-pool", "ckc-sync"
        } else "NON_BLOCKING"
    business_logic = str(business_logic).upper()
    topics = []
    for item in run_plan.get("topics", []):
        if not isinstance(item, dict):
            continue
        topic_name = str(item.get("name") or "")
        consumer = topic_consumers.get(topic_name) if isinstance(topic_consumers.get(topic_name), dict) else {}
        producer = {
            key: load_test.get(f"{topic_name}_kafka_producer_{key}")
            for key in producer_defaults
        }
        if isinstance(topic_producers.get(topic_name), dict):
            producer.update(topic_producers[topic_name])
        topics.append(
            {
                "name": topic_name,
                "kafka_topic": item.get("kafka_topic"),
                "processing_mode": item.get("processing_mode"),
                "partitions": item.get("partitions"),
                "workers": item.get("worker_concurrency"),
                "pollers": item.get("poll_loop_concurrency"),
                "queue_capacity": item.get("work_channel_capacity"),
                "planning_latency_ms": item.get("average_processing_ms"),
                "parallelism": item.get("parallelism") if isinstance(item.get("parallelism"), list) else [],
                "consumer": {
                    key: resolved_value(consumer, common_consumer, key)
                    for key in ("fetch_min_bytes", "fetch_max_wait_ms", "max_poll_records")
                },
                "producer": {
                    key: resolved_value(producer, shared_producer, key, producer_defaults[key])
                    for key in producer_defaults
                },
            }
        )
    return {
        "profile": profile,
        "placement": application.get("placement_requested"),
        "replicas": application.get("replica_count"),
        "stub_replicas": application.get("stub_replica_count"),
        "load_test": {
            key: load_test.get(key)
            for key in ("shards", "workers", "base_tps")
            if load_test.get(key) is not None
        },
        "resources": (
            run_plan.get("application", {}).get("resources", {})
            if isinstance(run_plan.get("application"), dict)
            else {}
        ),
        "hpa": (
            run_plan.get("application", {}).get("hpa", {})
            if isinstance(run_plan.get("application"), dict)
            else {}
        ),
        "dedicated_processing_workers": bool(dedicated_workers),
        "business_logic": business_logic,
        "dispatcher": application.get("processing_dispatcher_type"),
        "dispatcher_threads": application.get("worker_dispatcher_threads"),
        "jdk_http_client_executor": application.get("jdk_http_client_executor"),
        "http_client": (
            application.get("model_sync_http_client")
            if business_logic == "BLOCKING"
            else application.get("model_http_client") or application.get("model_sync_http_client")
        ),
        "topics": topics,
    }


def requested_pod_capacity(
    measurements: dict[str, float | None],
    configuration: dict[str, Any],
    duration_seconds: float,
) -> None:
    """Add request-weighted replica-hours to Prometheus measurements.

    Kubernetes does not expose kube-state-metrics in every supported
    environment. The resolved request is therefore taken from the immutable
    run plan, while the replica average is observed from application pods.
    This is capacity demand, deliberately not an infrastructure-cost estimate.
    """
    replicas = measurements.get("application_replicas_average")
    resources = configuration.get("resources")
    requests = resources.get("requests") if isinstance(resources, dict) else None
    if replicas is None or not isinstance(requests, dict) or duration_seconds <= 0:
        measurements.update({
            "application_pod_hours": None,
            "application_requested_vcpu_hours": None,
            "application_requested_gib_hours": None,
        })
        return

    duration_hours = duration_seconds / 3600
    pod_hours = replicas * duration_hours

    def reserved(resource: str, parse) -> float | None:
        default = parse(requests.get(resource))
        workloads = configuration.get("workloads") or {}
        if configuration.get("deployment_mode") != "per_topic" or not workloads:
            return pod_hours * default if default is not None else None
        total = 0.0
        for name, workload in workloads.items():
            count = measurements.get(f"application_{name}_replicas_average")
            override = ((workload.get("resources") or {}).get("requests") or {}).get(resource)
            request = parse(override) if override is not None else default
            if count is None or request is None:
                return None
            total += count * request * duration_hours
        return total

    measurements.update({
        "application_pod_hours": pod_hours,
        "application_requested_vcpu_hours": reserved("cpu", cpu_cores),
        "application_requested_gib_hours": reserved("memory", memory_gib),
    })


def thread_stats_coverage(
    run_dir: Path,
    metadata: dict[str, Any],
    warnings: list[str],
) -> dict[str, Any]:
    configured = metadata.get("thread_stats_snapshots")
    configured = configured if isinstance(configured, dict) else {}
    enabled = bool(configured.get("enabled"))
    summary_path = run_dir / "diagnostics" / "thread-stats" / "summary.json"
    if not summary_path.is_file():
        if enabled:
            warnings.append("Thread Stats collection was enabled but its summary is unavailable")
        return {
            "enabled": enabled,
            "status": "unavailable" if enabled else "disabled",
            "interval_seconds": configured.get("interval_seconds"),
            "cycles": 0,
            "snapshot_attempts": 0,
            "successful_snapshots": 0,
            "partial_snapshots": 0,
            "failed_snapshots": 0,
            "pod_discovery_failures": 0,
            "empty_pod_cycles": 0,
            "coverage_percent": None,
            "pod_count": 0,
        }
    summary = load_json(summary_path)
    failed = int(summary.get("failed_snapshots") or 0)
    partial = int(summary.get("partial_snapshots") or 0)
    discovery_failures = int(summary.get("pod_discovery_failures") or 0)
    empty_cycles = int(summary.get("empty_pod_cycles") or 0)
    if failed or partial or discovery_failures or empty_cycles:
        warnings.append(
            "Thread Stats collection was incomplete: "
            f"partial snapshots={partial}, failed snapshots={failed}, "
            f"discovery failures={discovery_failures}, empty pod cycles={empty_cycles}"
        )
    pods = summary.get("pods") if isinstance(summary.get("pods"), dict) else {}
    summary_configuration = summary.get("configuration")
    summary_configuration = summary_configuration if isinstance(summary_configuration, dict) else {}
    return {
        "enabled": enabled,
        "status": str(summary.get("status") or "unknown"),
        "interval_seconds": summary_configuration.get(
            "interval_seconds", configured.get("interval_seconds")
        ),
        "cycles": int(summary.get("cycles") or 0),
        "snapshot_attempts": int(summary.get("snapshot_attempts") or 0),
        "successful_snapshots": int(summary.get("successful_snapshots") or 0),
        "partial_snapshots": partial,
        "failed_snapshots": failed,
        "pod_discovery_failures": discovery_failures,
        "empty_pod_cycles": empty_cycles,
        "coverage_percent": summary.get("coverage_percent"),
        "pod_count": len(pods),
    }


def network_counter_summary(run_dir: Path) -> dict[str, Any]:
    path = run_dir / "diagnostics" / "network-counters" / "summary.json"
    if not path.is_file():
        return {"status": "unavailable"}
    value = load_json(path)
    return value if isinstance(value, dict) else {"status": "unusable", "reason": "invalid summary"}


def network_counters_in_window(
    summary: dict[str, Any],
    run_start: datetime | None,
    window: dict[str, Any],
) -> dict[str, Any]:
    """Return counters only when their entire measured interval belongs to a report window."""
    if summary.get("status") != "success" or run_start is None:
        return {"status": "unavailable"}
    interval = summary.get("window")
    if not isinstance(interval, dict):
        return {"status": "unavailable"}
    start_ms = interval.get("start_epoch_ms")
    end_ms = interval.get("end_epoch_ms")
    duration = float(window.get("duration_seconds") or 0)
    if not isinstance(start_ms, (int, float)) or not isinstance(end_ms, (int, float)) or duration <= 0:
        return {"status": "unavailable"}
    window_start = run_start.timestamp() * 1000 + float(window.get("start_seconds") or 0) * 1000
    window_end = window_start + duration * 1000
    return summary if window_start <= start_ms and end_ms <= window_end else {"status": "unavailable"}


def packet_capture_coverage(run_dir: Path, metadata: dict[str, Any], warnings: list[str]) -> dict[str, Any]:
    configured = metadata.get("packet_captures")
    configured = configured if isinstance(configured, dict) else {}
    enabled = bool(configured.get("enabled"))
    summary_path = run_dir / "diagnostics" / "tcpdump" / "summary.json"
    if not summary_path.is_file():
        if enabled:
            warnings.append("Packet capture was enabled but its summary is unavailable")
        return {
            "enabled": enabled,
            "status": "unavailable" if enabled else "disabled",
            "attempted": 0,
            "succeeded": 0,
            "failed": 0,
            "raw_size_bytes": 0,
            "compressed_size_bytes": 0,
            "targets": {},
        }
    summary = load_json(summary_path)
    captures = [item for item in summary.get("captures", []) if isinstance(item, dict)]
    by_target: dict[str, dict[str, int]] = {}
    for capture in captures:
        target = str(capture.get("target") or "unknown")
        target_summary = by_target.setdefault(target, {"attempted": 0, "succeeded": 0, "failed": 0})
        target_summary["attempted"] += 1
        if capture.get("status") == "success":
            target_summary["succeeded"] += 1
        elif capture.get("status") == "failed":
            target_summary["failed"] += 1
    failed = int(summary.get("captures_failed") or 0)
    if failed:
        warnings.append(f"Packet capture was incomplete: failed captures={failed}")
    return {
        "enabled": enabled,
        "status": str(summary.get("status") or "unknown"),
        "attempted": int(summary.get("captures_attempted") or 0),
        "succeeded": int(summary.get("captures_succeeded") or 0),
        "failed": failed,
        "raw_size_bytes": sum(int(item.get("raw_size_bytes") or 0) for item in captures),
        "compressed_size_bytes": sum(int(item.get("compressed_size_bytes") or 0) for item in captures),
        "targets": by_target,
    }


def packet_capture_analysis(run_dir: Path, enabled: bool, warnings: list[str]) -> dict[str, Any]:
    summary_path = run_dir / "diagnostics" / "pcap-analysis" / "summary.json"
    if not summary_path.is_file():
        if enabled:
            warnings.append("Kafka packet-capture analysis is unavailable")
        return {"status": "unavailable" if enabled else "disabled", "roles": {}}
    summary = load_json(summary_path)
    status = str(summary.get("status") or "unknown")
    if status != "success":
        warnings.append(f"Kafka packet-capture analysis status is {status}")
    return {
        "status": status,
        "tshark_version": summary.get("tshark_version"),
        "captures": summary.get("captures") if isinstance(summary.get("captures"), list) else [],
        "roles": summary.get("roles") if isinstance(summary.get("roles"), dict) else {},
        "warnings": summary.get("warnings") if isinstance(summary.get("warnings"), list) else [],
    }


def resolved_environment(snapshots: list[dict[str, Any]], warnings: list[str]) -> dict[str, Any]:
    if not snapshots:
        warnings.append("Resolved environment evidence is unavailable")
        return {}
    environment = dict(snapshots[0])
    identity = tuple(environment.get(key) for key in ("provider", "environment", "region", "cluster_name"))
    if any(tuple(snapshot.get(key) for key in ("provider", "environment", "region", "cluster_name")) != identity for snapshot in snapshots[1:]):
        warnings.append("Targets were captured with different resolved environment identities")
    # Some evidence is collected only by particular target workloads (for
    # example, the load generator image manifest).  Preserve every observed
    # Java runtime instead of letting the first target hide it.
    java = dict(environment.get("java") or {})
    for snapshot in snapshots[1:]:
        snapshot_java = snapshot.get("java")
        if isinstance(snapshot_java, dict):
            for role, version in snapshot_java.items():
                if version and not java.get(role):
                    java[role] = version
    if java:
        environment["java"] = java
    return environment


def resolved_environment_topologies(
    snapshots: list[tuple[str, dict[str, Any]]],
) -> list[dict[str, Any]]:
    grouped: list[dict[str, Any]] = []
    by_placement: dict[tuple[str, ...], dict[str, Any]] = {}
    for target_name, environment in snapshots:
        # AWS target runs can legitimately resize MSK and application autoscaling.
        # Those are target settings, not different system topologies.  Keep one
        # readable diagram and surface the varying values in the target table.
        if str(environment.get("provider") or "").upper() == "AWS":
            placement = ("aws-shared-topology",)
        else:
            workloads = environment.get("workloads") if isinstance(environment.get("workloads"), dict) else {}
            roles = ("application", "stubs", "producer", "warmup_kafka") if environment.get("hardware_snapshot_at") else ("application",)
            placement = tuple(f"{role}={node}" for role in roles for node in sorted(map(str, workloads.get(role) or [])))
        topology = by_placement.get(placement)
        if topology is None:
            topology = {"targets": [], "environment": environment}
            by_placement[placement] = topology
            grouped.append(topology)
        if placement == ("aws-shared-topology",):
            canonical = topology["environment"]
            types = canonical.setdefault("target_msk_instance_types", [])
            instance_type = ((environment.get("kafka") or {}) if isinstance(environment.get("kafka"), dict) else {}).get("instance_type")
            if instance_type and instance_type not in types:
                types.append(instance_type)
            java = canonical.get("java") or {}
            generator_java = (environment.get("java") or {}).get("load_generator")
            if generator_java and not java.get("load_generator"):
                canonical["java"] = {**java, "load_generator": generator_java}
        elif topology["targets"] and (environment.get("kafka") or {}).get("mode") == "docker":
            canonical = topology["environment"]
            java = canonical.get("java") or {}
            if java.get("application") != (environment.get("java") or {}).get("application"):
                topology["environment"] = {
                    **canonical, "java": {role: version for role, version in java.items() if role != "application"}
                }
        topology["targets"].append(target_name)
    return grouped


def window_audit(
    audit: dict[str, Any],
    window: dict[str, Any],
    warnings: list[str],
) -> dict[str, Any]:
    name = str(window.get("name") or "unnamed")
    cached_windows = audit.get("measurement_windows")
    if isinstance(cached_windows, list):
        for cached in cached_windows:
            if isinstance(cached, dict) and str(cached.get("name") or "") == name:
                return cached
    warnings.append(f"Measurement window {name} is absent from the persisted audit summary")
    return {}


def configured_measurement_windows(
    load_test: dict[str, Any], load_duration: float | None = None
) -> list[dict[str, Any]]:
    windows = load_test.get("measurement_windows")
    configured = [window for window in windows if isinstance(window, dict)] if isinstance(windows, list) else []
    if load_duration is None:
        return configured
    return [
        window
        for window in configured
        if not (
            float(window.get("start_seconds") or 0) == 0
            and math.isclose(float(window.get("duration_seconds") or 0), load_duration)
        )
    ]


def analyze_experiment(
    experiment_set_id: str,
    experiment_summary: dict[str, Any],
    lab_root: Path,
    prometheus_url: str,
    generated_at: datetime | None = None,
) -> ExperimentReport:
    experiment_path = Path(str(experiment_summary["experiment_file"]))
    experiment = load_yaml(experiment_path)
    resolved_path_value = experiment_summary.get("resolved_experiment_path")
    resolved_path = Path(resolved_path_value) if resolved_path_value else None
    resolved_experiment = load_yaml(resolved_path) if resolved_path and resolved_path.is_file() else {}
    resolved_test_path = str(experiment_summary.get("resolved_test_path") or "").strip()
    if not resolved_test_path:
        raise ValueError("Experiment summary does not contain resolved_test_path")
    test_definition_path = Path(resolved_test_path)
    test_definition_name = str(experiment_summary.get("test_definition") or experiment_summary.get("experiment") or "experiment")
    test_definition = load_yaml(test_definition_path)
    load_test = test_definition.get("load_test") if isinstance(test_definition.get("load_test"), dict) else {}
    phases = parse_load_profile(str(load_test.get("load_profile") or ""))
    measurement_duration = float(sum(phase["duration_seconds"] for phase in phases))
    comparison_windows = configured_measurement_windows(load_test, measurement_duration)
    load_topics = planned_load_topics(load_test)
    workload = experiment.get("workload") if isinstance(experiment.get("workload"), dict) else {}
    workload_topics = workload.get("topics") if isinstance(workload.get("topics"), dict) else {}
    e2e_targets_ms = {
        str(topic["kafka_topic"]): topic["max_e2e_latency_ms"]
        for topic in workload_topics.values()
        if isinstance(topic, dict) and topic.get("kafka_topic") and topic.get("max_e2e_latency_ms") is not None
    }
    topic_contracts = {
        str(topic.get("kafka_topic")): dict(topic["contract"])
        for topic in workload_topics.values()
        if isinstance(topic, dict)
        and topic.get("kafka_topic")
        and isinstance(topic.get("contract"), dict)
    }
    chaos_scenarios = normalize_chaos_scenarios(
        test_definition.get("chaos_steps"),
        test_definition.get("stubs"),
        common_application_replicas(experiment),
    )
    sla_profile = load_sla_profile(lab_root, experiment)
    prometheus = PrometheusClient(prometheus_url)
    result_dir = Path(str(experiment_summary.get("result_dir") or test_definition_path.parent))
    targets: list[TargetReport] = []
    report_warnings: list[str] = []
    observed_events: list[dict[str, Any]] = []
    environment_snapshots: list[tuple[str, dict[str, Any]]] = []
    timeline_diagnostic_steps: list[dict[str, Any]] = []
    timeline_diagnostic_keys: set[str] = set()
    configured_targets = {
        str(item.get("name") or item.get("id")): item
        for item in (experiment.get("targets") or [])
        if isinstance(item, dict)
    }

    resolved_experiment_path = Path(str(experiment_summary.get("resolved_experiment_path") or ""))
    resolved_targets = {
        str(item.get("name") or item.get("id")): item
        for item in (
            (load_yaml(resolved_experiment_path).get("targets") or []) if resolved_experiment_path.is_file() else []
        )
        if isinstance(item, dict)
    }

    audit_analysis_by_run = {
        item["run_dir"]: item
        for item in experiment_summary.get("analysis") or []
        if isinstance(item, dict) and item.get("run_dir")
    }
    for target in experiment_summary.get("targets", []):
        report_target_name = str(target.get("name") or target.get("target") or "")
        run_dir = Path(str(target.get("run_dir") or ""))
        target_test_path = Path(str(target.get("resolved_test_path") or test_definition_path))
        target_test_definition = load_yaml(target_test_path)
        target_load_test = (
            target_test_definition.get("load_test")
            if isinstance(target_test_definition.get("load_test"), dict)
            else {}
        )
        target_phases = parse_load_profile(str(target_load_test.get("load_profile") or ""))
        target_load_duration = float(sum(phase["duration_seconds"] for phase in target_phases))
        target_deployment = target_test_definition.get("deployment")
        target_transport = str(
            target_deployment.get("kafka_transport") if isinstance(target_deployment, dict) else ""
        ).strip().lower()
        # TLS packet captures carry encrypted payloads and add no protocol
        # evidence.  They are intentionally absent from the common timeline.
        if target_transport != "tls":
            for step in target_test_definition.get("diagnostic_steps") or []:
                if not isinstance(step, dict) or step.get("type") != "tcpdump":
                    continue
                key = json.dumps(step, sort_keys=True, default=str)
                if key not in timeline_diagnostic_keys:
                    timeline_diagnostic_steps.append(step)
                    timeline_diagnostic_keys.add(key)
        if target_test_path != test_definition_path and target_test_definition != test_definition:
            report_warnings.append(
                f"Target {target.get('name') or target.get('target')} uses a target-specific resolved test"
            )
        metadata_path = run_dir / "run-metadata.json"
        status_path = run_dir / "run-status.json"
        audit_path = run_dir / "audit" / "summary.yaml"
        metadata = load_json(metadata_path) if metadata_path.is_file() else {}
        if isinstance(metadata.get("environment_evidence"), dict):
            environment_snapshots.append((
                str(target.get("name") or target.get("target") or run_dir.name),
                metadata["environment_evidence"],
            ))
        status = load_json(status_path) if status_path.is_file() else {}
        audit_document = load_yaml(audit_path) if audit_path.is_file() else {}
        audit = audit_document.get("audit") if isinstance(audit_document.get("audit"), dict) else {}
        audit_timeline = audit.get("timeline") if isinstance(audit.get("timeline"), dict) else {}
        audit_analysis = audit_analysis_by_run.get(str(run_dir), {})
        audit_collection = {
            "enabled": metadata.get("audit_log_enabled", target_load_test.get("audit_log_enabled")),
            "analysis_error": bool(audit_analysis.get("exit_code")) and not audit,
        }
        configured_target = configured_targets.get(report_target_name, {})
        implementation = str(
            target.get("implementation")
            or configured_target.get("implementation")
            or ""
        )
        warnings: list[str] = []
        qualification = None
        if target.get("verify_warmup_scale_up"):
            qualification = audit.get("warmup_scale_up") or {"status": "unavailable"}
            if qualification.get("status") != "passed":
                warnings.append(
                    "Warm-up scale-up verification failed: "
                    + str(qualification.get("error") or "required audit evidence is unavailable")
                )
            if target.get("exit_code"):
                status = {**status, **(target.get("run_status") or {})}
        start = parse_instant(metadata.get("started_at") or target.get("started_at"))
        network_counters = {"status": "unavailable", "source": "nftables via Prometheus"}
        measurements = {name: None for name in STANDARD_MEASUREMENTS}
        time_series: dict[str, list[dict[str, float]]] = {}
        measurement_window_results: list[dict[str, Any]] = []
        if start is not None:
            try:
                measurements = collect_standard_measurements(prometheus, start, target_load_duration)
            except Exception as error:
                warnings.append(f"Prometheus measurements are unavailable: {error}")
            try:
                network_counters = collect_kafka_network_counters(
                    prometheus, start, target_load_duration, run_dir.name, implementation
                )
            except Exception as error:
                warnings.append(f"Kafka network counters are unavailable: {error}")
            time_series = collect_report_time_series(
                prometheus, start, target_load_duration,
                replica_until_seconds=audit_timeline.get("observed_until_second"),
                warnings=warnings,
            )
        else:
            warnings.append("Run start time is unavailable; Prometheus measurements were not collected")
        for window in configured_measurement_windows(target_load_test, target_load_duration):
            result = {
                **window,
                "delivery": {},
                "topic_evidence": {},
                "timeline": {},
                "measurements": {name: None for name in STANDARD_MEASUREMENTS},
                "network_counters": {"status": "unavailable", "source": "nftables via Prometheus"},
            }
            name = str(window.get("name") or "unnamed")
            window_offset = float(window.get("start_seconds") or 0)
            window_duration = float(window.get("duration_seconds") or 0)
            if window_duration > 0 and window_offset + window_duration <= target_load_duration:
                audit_document = window_audit(audit, window, warnings)
                for field, key in (
                    ("delivery", "totals"), ("topic_evidence", "topics"), ("timeline", "timeline"),
                ):
                    value = audit_document.get(key)
                    if isinstance(value, dict):
                        result[field] = value
                if start is not None:
                    window_start = start + timedelta(seconds=window_offset)
                    try:
                        result["measurements"] = collect_standard_measurements(
                            prometheus, window_start, window_duration
                        )
                    except Exception as error:
                        warnings.append(f"Prometheus measurements for window {name} are unavailable: {error}")
                    try:
                        result["network_counters"] = collect_kafka_network_counters(
                            prometheus, window_start, window_duration, run_dir.name, implementation
                        )
                    except Exception as error:
                        warnings.append(f"Kafka network counters for window {name} are unavailable: {error}")
            else:
                warnings.append(f"Configured measurement window {name} falls outside the planned load profile")
            measurement_window_results.append(result)
        first_window = measurement_window_results[0] if measurement_window_results else {}
        window_measurements = first_window.get("measurements", {})
        window_delivery = first_window.get("delivery", {})
        window_topic_evidence = first_window.get("topic_evidence", {})
        criteria = [
            evaluate_criterion(item, audit, measurements)
            for item in (sla_profile or {}).get("criteria", [])
            if isinstance(item, dict)
        ]
        latency_results = latency_sla_results(audit)
        delivery_configured = bool((sla_profile or {}).get("criteria"))
        latency_profile = (sla_profile or {}).get("latency")
        latency_configured = isinstance(latency_profile, dict) and bool(latency_profile.get("rules"))
        if latency_configured and not latency_results:
            warnings.append(
                "Audit summary does not contain configured latency SLA results; re-run audit analysis with the resolved SLA profile"
            )
        delivery_status = component_evaluation_status(
            [criterion.status for criterion in criteria],
            delivery_configured,
        )
        latency_status = component_evaluation_status(
            [latency.status for latency in latency_results],
            latency_configured,
        )
        if latency_configured and latency_results and not latency_profile_matches(
            latency_profile["rules"],
            latency_results,
        ):
            latency_status = "INCOMPLETE"
            warnings.append(
                "Audit latency SLA rules do not match the current resolved profile; re-run audit analysis before evaluating latency"
            )
        execution = (
            "COMPLETED"
            if str(status.get("status") or "").lower() == "completed" and int(target.get("exit_code", 1)) == 0
            else str(status.get("status") or "unknown").upper()
        )
        started = parse_instant(target.get("started_at") or status.get("started_at"))
        ended = parse_instant(target.get("ended_at") or status.get("ended_at"))
        packet_captures = packet_capture_coverage(run_dir, metadata, warnings)
        events: list[dict[str, Any]] = []
        events_path = run_dir / "experiment-events.jsonl"
        if events_path.is_file():
            for line in events_path.read_text(encoding="utf-8").splitlines():
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    warnings.append("Experiment event timeline contains an invalid JSONL record")
                    continue
                if not isinstance(event, dict):
                    continue
                timestamp = parse_instant(event.get("timestamp"))
                event["at_seconds"] = max(0.0, (timestamp - start).total_seconds()) if timestamp and start else None
                event["target_name"] = str(target.get("name") or target.get("target") or run_dir.name)
                events.append(event)
                observed_events.append(event)
        target_configuration = configuration(metadata)
        environment_evidence = (
            metadata.get("environment_evidence")
            if isinstance(metadata.get("environment_evidence"), dict)
            else {}
        )
        resolved_workloads = (
            environment_evidence.get("workloads")
            if isinstance(environment_evidence.get("workloads"), dict)
            else {}
        )
        application_nodes = resolved_workloads.get("application")
        if isinstance(application_nodes, list):
            target_configuration["actual_placement"] = ", ".join(
                sorted(str(node) for node in application_nodes)
            ) or None
        configured_target = configured_targets.get(report_target_name)
        configured_application = (
            configured_target.get("application")
            if isinstance(configured_target, dict) and isinstance(configured_target.get("application"), dict)
            else {}
        )
        resolved_application = resolved_targets.get(report_target_name, {}).get("application") or configured_application
        configured_hpa = resolved_application.get("hpa") or {}
        if configured_hpa:
            target_configuration["hpa"] = {
                **target_configuration["hpa"],
                **configured_hpa,
            }
        configured_lab = configured_target.get("lab") if isinstance(configured_target, dict) else {}
        configured_kafka = configured_lab.get("kafka") if isinstance(configured_lab, dict) else {}
        observed_kafka = environment_evidence.get("kafka")
        msk_instance_type = observed_kafka.get("instance_type") if isinstance(observed_kafka, dict) else None
        if not msk_instance_type and isinstance(configured_kafka, dict):
            msk_instance_type = configured_kafka.get("msk_instance_type")
        if msk_instance_type:
            target_configuration["msk_instance_type"] = msk_instance_type
        if isinstance(configured_kafka, dict) and configured_kafka.get("transport"):
            target_configuration["kafka_transport"] = str(configured_kafka["transport"]).upper()
        if configured_application.get("deployment_mode") == "per_topic":
            target_configuration.update({
                "deployment_mode": "per_topic",
                "workloads": configured_application.get("workloads") or {},
                "resources": configured_application.get("resources") or target_configuration.get("resources") or {},
            })
        requested_pod_capacity(measurements, target_configuration, target_load_duration)
        for window in measurement_window_results:
            window_measurements = window.get("measurements")
            if isinstance(window_measurements, dict):
                requested_pod_capacity(
                    window_measurements,
                    target_configuration,
                    float(window.get("duration_seconds") or 0),
                )
        deployment = target_deployment if isinstance(target_deployment, dict) else {}
        run_deployment = metadata.get("deployment")
        if not isinstance(run_deployment, dict):
            run_deployment = {}
        warmup_broker = dict(run_deployment.get("warmup_kafka", deployment.get("warmup_kafka")) or {})
        if isinstance(metadata.get("warmup_kafka_enabled"), bool):
            warmup_broker["enabled"] = metadata["warmup_kafka_enabled"]
        broker_enabled = bool(warmup_broker.get("enabled"))
        traffic_warmup = metadata.get(
            "traffic_warmup_enabled",
            run_deployment.get("traffic_warmup_enabled", deployment.get("traffic_warmup_enabled")),
        )
        warmup_settings = configured_warmup_settings(
            configured_target or {}, target, resolved_targets.get(report_target_name, {}),
        )
        configured_warmup = warmup_settings.pop("ENABLED", None)
        if traffic_warmup is None and configured_warmup is not None:
            traffic_warmup = str(configured_warmup).lower() == "true"
        if traffic_warmup is None and broker_enabled:
            # Older resolved definitions only recorded the dedicated broker.
            traffic_warmup = True
        preparation_start = parse_instant(
            status.get("orchestration_started_at") or metadata.get("orchestration_started_at")
        ) or started or start
        target_end = parse_instant(status.get("ended_at")) or ended

        def resources_for_interval(
            interval_data: dict[str, Any], interval_start: datetime | None, interval_end: datetime | None
        ) -> dict[str, Any]:
            duration = (interval_end - interval_start).total_seconds() if interval_start and interval_end else None
            broker = broker_requests(warmup_broker, duration)
            try:
                broker.update(broker_usage(prometheus, run_dir.name, broker_enabled, interval_start, interval_end))
            except Exception as error:
                warnings.append(f"Warmup Kafka resource measurements are unavailable: {error}")
            return {"application": application_budget(interval_data), "broker": broker}

        target_measurements = {}
        target_duration = (target_end - preparation_start).total_seconds() if preparation_start and target_end else None
        if target_duration is not None and target_duration > 0:
            try:
                target_measurements = collect_target_application_resources(
                    prometheus, run_dir.name, preparation_start, target_end,
                    per_topic=target_configuration.get("deployment_mode") == "per_topic",
                )
                requested_pod_capacity(target_measurements, target_configuration, target_duration)
            except Exception as error:
                warnings.append(f"Full-target application resource measurements are unavailable: {error}")
        full_target_budget = resources_for_interval(target_measurements, preparation_start, target_end)
        full_target_budget["duration_seconds"] = target_duration if target_duration and target_duration > 0 else None
        resource_windows = []
        for window in comparison_windows or [{"start_seconds": 0, "duration_seconds": measurement_duration}]:
            offset = float(window.get("start_seconds") or 0)
            seconds = float(window.get("duration_seconds") or 0)
            if offset == 0 and seconds == target_load_duration:
                interval_end = start + timedelta(seconds=seconds) if start else None
                budget = resources_for_interval(measurements, start, interval_end)
            elif start and 0 <= offset < offset + seconds <= target_load_duration:
                interval_start = start + timedelta(seconds=offset)
                interval_data = next((
                    candidate["measurements"] for candidate in measurement_window_results
                    if candidate.get("start_seconds") == offset and candidate.get("duration_seconds") == seconds
                ), None)
                if interval_data is None:
                    try:
                        interval_data = collect_standard_measurements(prometheus, interval_start, seconds)
                        requested_pod_capacity(interval_data, target_configuration, seconds)
                    except Exception as error:
                        interval_data = {}
                        warnings.append(f"Resource measurement window is unavailable: {error}")
                budget = resources_for_interval(interval_data, interval_start, interval_start + timedelta(seconds=seconds))
            else:
                budget = {}
            resource_windows.append({**window, "resource_budget": budget})
        warmup = {"enabled": traffic_warmup, "broker_enabled": broker_enabled, "broker_config": warmup_broker}
        if broker_enabled and warmup_broker.get("placement") == "warmup":
            warmup["broker_version"] = broker_version(run_dir)
        if qualification is not None:
            warmup["scale_up"] = qualification
        if warmup_settings:
            warmup["settings"] = warmup_settings
        try:
            warmup.update(warmup_summary(prometheus, run_dir.name, traffic_warmup, preparation_start, target_end))
        except Exception as error:
            warnings.append(f"Application warm-up outcomes are unavailable: {error}")
        targets.append(
            TargetReport(
                name=str(target.get("name") or target.get("target") or run_dir.name),
                run_id=run_dir.name,
                run_dir=str(run_dir),
                execution_status=execution,
                delivery_evaluation_status=delivery_status,
                latency_evaluation_status=latency_status,
                evaluation_status=target_evaluation_status(
                    execution,
                    delivery_status,
                    latency_status,
                    delivery_configured,
                    latency_configured,
                ),
                started_at=started.isoformat() if started else "",
                ended_at=ended.isoformat() if ended else "",
                duration_seconds=(ended - started).total_seconds() if started and ended else None,
                configuration=target_configuration,
                test_definition={
                    "name": str(target.get("test_definition") or test_definition_name),
                    "resolved_path": str(target_test_path),
                    "base_tps": target_load_test.get("base_tps"),
                    "load_duration_seconds": target_load_duration,
                    "load_topics": planned_load_topics(target_load_test),
                    "e2e_targets_ms": e2e_targets_ms,
                    "load_profile": target_load_test.get("load_profile"),
                    "telemetry_source_mode": target_load_test.get("telemetry_source_mode"),
                    "telemetry_publish_interval_seconds": target_load_test.get("telemetry_publish_interval_seconds"),
                    "peak_telemetry_fleet_size": peak_telemetry_fleet_size(target_load_test, target_phases),
                    "stubs": target_test_definition.get("stubs") or {},
                    "chaos_steps": target_test_definition.get("chaos_steps") or [],
                    "diagnostic_steps": target_test_definition.get("diagnostic_steps") or [],
                },
                delivery=audit.get("totals", {}) if isinstance(audit.get("totals"), dict) else {},
                window_delivery=window_delivery,
                topic_evidence=audit.get("topics", {}) if isinstance(audit.get("topics"), dict) else {},
                window_topic_evidence=window_topic_evidence,
                measurements=measurements,
                window_measurements=window_measurements,
                measurement_windows=measurement_window_results,
                thread_stats=thread_stats_coverage(run_dir, metadata, warnings),
                packet_captures=packet_captures,
                pcap_analysis=packet_capture_analysis(run_dir, bool(packet_captures.get("enabled")), warnings),
                network_counters=network_counters,
                time_series=time_series,
                audit_timeline=audit_timeline,
                autoscaling_evidence=deployment_autoscaling_evidence(run_dir, target_test_path, result_dir),
                audit_collection=audit_collection,
                resource_windows=resource_windows,
                full_target_budget=full_target_budget,
                warmup=warmup,
                events=events,
                criteria=criteria,
                latency_sla=latency_results,
                warnings=warnings,
                provenance=metadata.get("provenance") or {},
            )
        )

    starts = [parse_instant(target.started_at) for target in targets if target.started_at]
    ends = [parse_instant(target.ended_at) for target in targets if target.ended_at]
    start = min(value for value in starts if value is not None) if starts else None
    end = max(value for value in ends if value is not None) if ends else None
    execution_values = ["PASS" if target.execution_status == "COMPLETED" else "INCOMPLETE" for target in targets]
    generated = generated_at or datetime.now(timezone.utc)
    return ExperimentReport(
        schema_version=2,
        generated_at=generated.isoformat(),
        experiment_set_id=experiment_set_id,
        name=str(experiment_summary.get("experiment") or experiment.get("name") or experiment_path.stem),
        full_name=str(resolved_experiment.get("full-name") or experiment.get("full-name") or "").strip(),
        description=str(experiment_summary.get("description") or experiment.get("description") or ""),
        execution_status="COMPLETED" if all(value == "PASS" for value in execution_values) else "INCOMPLETE",
        evaluation_status=overall_status([target.evaluation_status for target in targets], "NOT_EVALUATED"),
        started_at=start.isoformat() if start else "",
        ended_at=end.isoformat() if end else "",
        duration_seconds=(end - start).total_seconds() if start and end else None,
        environment=resolved_environment(
            [environment for _, environment in environment_snapshots], report_warnings
        ),
        test_definition={
            "name": test_definition_name,
            "base_tps": experiment_summary.get("base_tps"),
            "load_test": load_test,
            "load_phases": phases,
            "load_topics": load_topics,
            "topic_contracts": topic_contracts,
            "measurement_windows": comparison_windows,
            "stubs": test_definition.get("stubs") or {},
            "chaos_steps": test_definition.get("chaos_steps") or [],
            "chaos_scenarios": chaos_scenarios,
            "diagnostic_steps": timeline_diagnostic_steps or test_definition.get("diagnostic_steps") or [],
            "observed_events": observed_events,
        },
        sla_profile=sla_profile,
        targets=targets,
        provenance=experiment_summary.get("provenance") or {},
        cost_evidence=(
            experiment_summary.get("cost_evidence")
            if isinstance(experiment_summary.get("cost_evidence"), dict) else {}
        ),
        environment_topologies=resolved_environment_topologies(environment_snapshots),
        warnings=report_warnings,
    )
