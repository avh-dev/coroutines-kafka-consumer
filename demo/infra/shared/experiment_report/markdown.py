from __future__ import annotations

import html
import math
import re
from datetime import datetime, timezone
from typing import Any

from .autoscaling import Autoscaler, autoscalers, differing_settings
from .latency_distribution import format_delay_beyond_target
from .model import ExperimentReport, TargetReport
from .prometheus import POD_SERIES_SOURCES, application_pod_samples
from .results_timeline import THROUGHPUT_WINDOW_SECONDS, drain_description, timeline_filename
from .theme import topic_palette
from .warmup import RESOURCE_ROWS, WARMUP_PROFILE_KEYS, cpu_cores

REPORT_GENERATOR_VERSION = "7"
ZERO_ISSUES = '<span class="no-issues">0</span>'


def percentage(value: float | None, digits: int = 3) -> str:
    if value is None:
        return "—"
    if value == 0:
        return "0%"
    if 0 < value < 0.001:
        return "&lt;0.001%"
    return f"{value:,.{3 if abs(value) < 1 else digits}f}%"


def exceedance_rate(measured: int | None, exceeded: int | None) -> float | None:
    return 100 * exceeded / measured if measured and exceeded is not None else None


def slow_messages(measured: int | None, exceeded: int | None) -> str:
    if measured == 0 and exceeded == 0:
        return "0 / 0 · —"
    rate = exceedance_rate(measured, exceeded)
    if rate is None:
        return "unavailable"
    count = ZERO_ISSUES if exceeded == 0 else f"{exceeded:,}"
    return f"{count} / {measured:,} · {percentage(rate)}"


def topic_latency_limits(evidence: dict[str, Any], topics: list[str]) -> tuple[tuple[str, int], ...]:
    return tuple(
        (topic, limit) for topic in topics
        if (limit := (evidence.get(topic, {}).get("e2e_latency") or {}).get("limit_ms")) is not None
    )


def audit_count(value: int | None) -> str:
    if value == 0:
        return ZERO_ISSUES
    display = number(value, 0)
    return f'<span class="audit-anomaly">{display}</span>' if value else display


def delivery_count(value: dict, field: str) -> str:
    count = value.get(field)
    if count is None and value.get("missing_terminal") == 0:
        count = 0
    if count is None:
        return '<span title="Delivery evidence or processing contract unavailable for exact classification">N/A</span>'
    display = f"{count:,}"
    if value.get(field + "_complete") is False:
        display = f'<span title="Confirmed minimum; some missing records cannot be classified">&ge; {display}</span>'
    if field == "remaining_after_drain_timeout" and count:
        return f'<span style="color: #d97706">{display}</span>'
    if count:
        return f'<span class="audit-anomaly">{display}</span>'
    return audit_count(count)


def partial_cpu(app: float | None, broker: float | None) -> str:
    if app is None and broker is None:
        return "unavailable"
    known = f"application {app:.4f}" if app is not None else f"Warmup Kafka {broker:.4f}"
    return f"partial · {known} vCPU·h"


def report_methodology() -> list[str]:
    return [
        "## Methodology and artifacts",
        "",
        "Audit throughput counts unique Kafka publications and first successful completions by event second. "
        f"Published, Successfully processed, and the red Above E2E target area use the same trailing "
        f"{THROUGHPUT_WINDOW_SECONDS}-second moving average of consecutive one-second counts. "
        "The Published and Successfully processed curves then use a centered three-point filter with weights 1:2:1. "
        "It reduces one-second noise and has no fixed time shift. The curves omit vertices within one pixel. "
        "The red area and pod counts retain their original series. "
        "Per-topic P99 is calculated from individual E2E latency measurements "
        "in the preceding 60 seconds, including the plotted second. Archived charts show their recorded window size.",
        "The throughput and pod axes each use a shared scale across compared targets.",
        "",
        "A message is above target when its E2E latency exceeds the target for its topic. "
        "The percentage uses successful completions with a measured latency and an applicable target. "
        "The timeline sums these messages across topics by completion second. The red area is the part of the processed rate that finished above target.",
        "",
        "The Delayed messages distribution pools delays beyond target across topics for each full run. Each successful completion above its topic's E2E target contributes its measured latency minus that threshold. The largest P99.9 delay beyond target across the compared runs guides the shared histogram intervals. "
        "For N ≥ 2 delayed messages, the one-based rank is min(N − 1, ceil(0.999 × N)). Runs with at least two delayed messages contribute a percentile. If every run has fewer than two delayed messages, the smallest available delay beyond target guides the intervals.",
        "",
        "Compared targets share interval boundaries and a count axis. Each regular interval includes its upper endpoint. "
        "The report chooses the smallest interval from 1, 2, 5, 10, 30 and 60 seconds that gives at most ten columns "
        "including the final open-ended interval. For longer ranges, the tail follows nine 60-second intervals. "
        "The maximum delay beyond target is shown beside each run's last occupied interval. Timeline smoothing affects only the charts. Full-run counts and percentiles use the underlying audit measurements.",
        "",
        "Application pod counts use Prometheus Ready samples with a 30 s lookback, or observed application containers with a 60 s lookback when the Ready series is absent. "
        "A measurement window includes its start and excludes its end. Full run spans zero through the last observed chart second, including that endpoint. "
        "The average is the arithmetic mean of available samples. Zero is a valid observation, and gaps are left unfilled.",
        "",
        "Measurement-window E2E latency follows publication cohorts, including valid completions after the window. Cohort membership uses the publication audit timestamp. Prometheus rates and resource samples cover the corresponding time interval. Reserved CPU integrates configured requests for the application and dedicated Warmup Kafka across the full target, including preparation.",
        "",
        "In Measurement windows and Full run, the comparison multiplier uses the absolute E2E latency. The separate 'above target' line shows the delay beyond that topic's target. The report compares latency with the topic threshold before rounding. The histogram and tables show delays in seconds with millisecond precision below one second and up to two decimal places from one second onward.",
        "",
        "Temporal freshness groups keys by their longest gap between consecutive successful completions in the publication cohort. The thresholds are shared across targets in the same window.",
        "",
        "Application CPU requests combine configured pod requests with replica time from Prometheus. Warmup Kafka requests use configured capacity and target duration. Main broker CPU covers the load interval. Self-managed CPU is summed across brokers, and relative usage uses the configured CPU limit. The peak uses one-minute rates sampled every 15 seconds. MSK percentages describe the busiest broker.",
        "",
        "Kafka network totals sum sent and received bytes during the load interval, using nftables counters from Prometheus. Producer bytes per message use acknowledged publications. Consumer bytes per record use Kafka poll counts where available, or processed plus dropped records. Total bytes per message sum the two normalized values. Consumer and total bytes per message are compared when the consumer denominators use the same method.",
        "",
    ]


def number(value: Any, digits: int = 2) -> str:
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:,.{digits}f}"
    return f"{value:,}" if isinstance(value, int) else str(value)


def milliseconds(value: Any) -> str:
    if value is None:
        return "—"
    numeric = float(value)
    if numeric >= 1000:
        return f"{numeric / 1000:,.2f} s"
    return f"{numeric:,.0f} ms"


def escaped(value: Any) -> str:
    if value is None or value == "":
        return "—"
    return html.escape(str(value), quote=True)


def percentile_sort_key(name: str) -> float:
    if name == "p100":
        return 1.0
    try:
        return float(f"0.{name[1:]}")
    except (TypeError, ValueError):
        return 2.0


def report_instant(value: str) -> datetime | None:
    if not value:
        return None
    try:
        instant = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if instant.tzinfo is None:
        return instant.replace(tzinfo=timezone.utc)
    return instant.astimezone(timezone.utc)


def execution_time(report: ExperimentReport) -> str:
    started = report_instant(report.started_at)
    ended = report_instant(report.ended_at)
    if started and ended:
        if started.date() == ended.date():
            return f"{started:%Y-%m-%d %H:%M}–{ended:%H:%M} UTC"
        return f"{started:%Y-%m-%d %H:%M}–{ended:%Y-%m-%d %H:%M} UTC"
    if started:
        return f"{started:%Y-%m-%d %H:%M} UTC"
    return ""


def execution_duration(seconds: float | None) -> str:
    if seconds is None:
        return ""
    hours, remainder = divmod(max(0, round(seconds)), 3600)
    minutes, seconds = divmod(remainder, 60)
    parts = [f"{value}{unit}" for value, unit in ((hours, "h"), (minutes, "m"), (seconds, "s")) if value]
    return " ".join(parts) or "0s"


def normalized_histogram(raw: Any) -> dict[int, int]:
    if not isinstance(raw, dict):
        return {}
    return {int(bucket): int(count or 0) for bucket, count in raw.items()}


def histogram_quantile_ms(histogram: dict[int, int], quantile: float) -> float | None:
    items = [(value, count) for value, count in sorted(histogram.items()) if count > 0]
    total = sum(count for _, count in items)
    if total == 0:
        return None
    rank = max(0, min(total - 1, math.ceil(total * quantile) - 1))
    seen = 0
    for value, count in items:
        seen += count
        if seen > rank:
            return float(value)
    return float(items[-1][0])


def freshness_threshold_granularity(seconds: float) -> int:
    if seconds <= 10:
        return 1
    if seconds <= 120:
        return 5
    if seconds <= 600:
        return 10
    if seconds <= 3600:
        return 30
    return 60


def freshness_count_over(histogram: dict[int, int], threshold_seconds: int) -> int:
    return sum(count for gap_ms, count in histogram.items() if gap_ms > threshold_seconds * 1000)


def adaptive_freshness_thresholds(
    histograms: list[dict[int, int]],
    publication_period_seconds: float | None,
) -> list[int]:
    """Choose readable shared boundaries from the worst comparison envelope."""
    available = [histogram for histogram in histograms if sum(histogram.values()) > 0]
    if not available:
        return []
    minimum = max(1, math.ceil(float(publication_period_seconds or 0)))
    candidates: list[int] = []
    for quantile in (0.50, 0.80, 0.95, 0.99):
        values = [histogram_quantile_ms(histogram, quantile) for histogram in available]
        raw_seconds = max(value for value in values if value is not None) / 1000
        granularity = freshness_threshold_granularity(raw_seconds)
        threshold = max(minimum, int(round(raw_seconds / granularity)) * granularity)
        while threshold > minimum and all(freshness_count_over(histogram, threshold) == 0 for histogram in available):
            threshold = max(minimum, threshold - granularity)
        candidates.append(threshold)

    result: list[int] = []
    previous_counts: tuple[int, ...] | None = None
    for threshold in sorted(set(candidates)):
        counts = tuple(freshness_count_over(histogram, threshold) for histogram in histograms)
        if not any(counts) or counts == previous_counts:
            continue
        result.append(threshold)
        previous_counts = counts
    return result


def planned_rate(report: ExperimentReport, start: float, duration: float) -> float | None:
    if duration <= 0:
        return None
    base = float(report.test_definition.get("base_tps") or 0)
    total = 0.0
    end = start + duration
    for phase in report.test_definition.get("load_phases", []):
        phase_start = float(phase.get("start_seconds") or 0)
        phase_duration = float(phase.get("duration_seconds") or 0)
        overlap_start, overlap_end = max(start, phase_start), min(end, phase_start + phase_duration)
        if overlap_end <= overlap_start or phase_duration <= 0:
            continue
        def value(at: float) -> float:
            progress = (at - phase_start) / phase_duration
            return base * (float(phase.get("start_percent") or 0) + progress * (float(phase.get("end_percent") or 0) - float(phase.get("start_percent") or 0))) / 100
        total += (value(overlap_start) + value(overlap_end)) * (overlap_end - overlap_start) / 2
    return total / duration


def e2e_compliance_stats(data: dict[str, Any], denominator: str) -> dict[str, float | int] | None:
    e2e = data.get("e2e_latency")
    if not isinstance(e2e, dict):
        return None
    total = int(data.get(denominator) or 0)
    if total <= 0:
        return None
    measured = min(total, max(0, int(e2e.get("assessed", e2e.get("count")) or 0)))
    exceeded = max(0, int(e2e.get("exceeded") or 0))
    within = max(0, measured - exceeded)
    outside = min(measured, exceeded)
    return {
        "total": total,
        "measured": measured,
        "within": within,
        "outside": outside,
        "within_percent": 100 * within / measured if measured else None,
        "outside_percent": 100 * outside / measured if measured else None,
    }


def e2e_compliance_cells(
    data: list[dict[str, Any]],
    *,
    denominator: str,
    primary_label: str,
    complement_label: str,
    comparison_noun: str,
    zero_note: str,
    compare: bool = True,
) -> list[str]:
    stats = [e2e_compliance_stats(value, denominator) for value in data]
    baseline = stats[0] if compare and stats else None
    if baseline is not None and baseline["outside_percent"] is None:
        baseline = None
    available = [float(value["outside_percent"]) for value in stats if value is not None and value["outside_percent"] is not None]
    best = min(available) if available else None
    cells = []
    for index, value in enumerate(stats):
        if value is None:
            cells.append("—")
            continue
        outside_percent = value["outside_percent"]
        outside_count = int(value["outside"])
        measured = int(value["measured"])
        if outside_percent is None:
            cells.append("—")
            continue
        outside_percent = float(outside_percent)
        message_word = "message" if outside_count == 1 else "messages"
        primary = f'{percentage(value["within_percent"], 2)} {primary_label} · {number(measured, 0)} measured'
        complement = (
            f'{percentage(outside_percent, 2)} {complement_label} · '
            f'{number(outside_count, 0)} {message_word}'
        )
        if baseline is None:
            note = ""
        elif index == 0:
            note = "baseline"
        else:
            baseline_outside = float(baseline["outside_percent"])
            if baseline_outside == 0:
                note = "≈ baseline" if outside_percent == 0 else f"{comparison_noun} appeared"
            elif outside_percent == 0:
                note = zero_note
            elif math.isclose(outside_percent, baseline_outside, rel_tol=0.005):
                note = "≈ baseline"
            elif outside_percent < baseline_outside:
                note = f"{baseline_outside / outside_percent:.2f}× fewer {comparison_noun}"
            else:
                note = f"{outside_percent / baseline_outside:.2f}× more {comparison_noun}"
        detail = complement + (f" · {note}" if note else "")
        content = f'{primary}<br><span class="delta">{detail}</span>'
        if compare and best is not None and math.isclose(outside_percent, best, rel_tol=0.0, abs_tol=1e-12):
            content = f'<span class="champion">{content}</span>'
        cells.append(content)
    return cells


def render_warmup_and_resources(
    targets: list[TargetReport]
) -> list[str]:
    if not any(target.full_target_budget or target.resource_windows or target.warmup for target in targets):
        return []
    lines = ["## Application and Warmup Kafka resource budget", ""]
    lines.extend([
        "The full-target broker requests use configured capacity from preparation through target completion. Application CPU includes its own warm-up work.",
        "",
    ])

    def value(raw: Any, digits: int) -> str:
        return "unavailable" if raw is None else number(raw, digits)

    def resource_table(title: str, budget: dict[str, Any]) -> None:
        lines.extend([
            f"**{title}**",
            "",
            "| Resource | Application | Warmup Kafka | Total |",
            "| --- | ---: | ---: | ---: |",
        ])
        for key, label, digits in RESOURCE_ROWS:
            app = budget.get("application", {}).get(key)
            broker = budget.get("broker", {}).get(key)
            total = app + broker if app is not None and broker is not None else None
            cells = [number(raw, digits) if raw is not None else "no data" for raw in (app, broker, total)]
            lines.append(f"| {label} | " + " | ".join(cells) + " |")
        lines.append("")

    for target in targets:
        lines.extend([f"### {escaped(target.name)}", ""])
        if target.full_target_budget:
            duration = target.full_target_budget.get("duration_seconds")
            title = "Full target including preparation"
            if duration is not None:
                title += f" · {number(duration, 1)} s"
            resource_table(title, target.full_target_budget)
        for window in target.resource_windows:
            start = float(window.get("start_seconds") or 0)
            seconds = float(window.get("duration_seconds") or 0)
            label = escaped(window.get("name") or "Full measurement")
            resource_table(
                f"{label} · {number(start, 0)}–{number(start + seconds, 0)} s",
                window["resource_budget"],
            )

        outcome = target.warmup
        enabled = outcome.get("enabled")
        status = {True: "enabled", False: "disabled"}.get(enabled, "unavailable")
        broker_status = "enabled" if outcome.get("broker_enabled") else "disabled"
        lines.extend([
            f"Application warm-up **{status}** · dedicated broker **{broker_status}**",
            "",
            "| Warmed pods | Duration median (s) | Duration max (s) | Records handled | Errors | Timeouts |",
            "| ---: | ---: | ---: | ---: | ---: | ---: |",
        ])
        duration_missing = "—" if outcome.get("pods") == 0 else "unavailable"
        cells = [
            value(outcome.get("pods"), 0),
            *[
                value(outcome[key], 2) if key in outcome else duration_missing
                for key in ("median_seconds", "max_seconds")
            ],
            *[value(outcome.get(key), 0) for key in ("records", "errors", "timeouts")],
        ]
        lines.extend(["| " + " | ".join(cells) + " |", ""])
        qualification = outcome.get("scale_up")
        if qualification:
            processed = qualification.get("processed_by_participant", {})
            if processed:
                lines.extend([
                    "| Participant | Confirmed delegated records |",
                    "| --- | ---: |",
                    *[f"| {escaped(participant)} | {number(count, 0)} |" for participant, count in processed.items()],
                    "",
                ])
    return lines


def provenance_block(report: ExperimentReport) -> list[str]:
    revision = report.provenance.get("revision") or {}
    if not revision:
        return []
    branch = f" ({escaped(revision['branch'])})" if revision.get("branch") else ""
    lines = ["### Run provenance", "", f"Experiment commit `{revision['sha'][:12]}`{branch}", ""]
    if tags := revision.get("tags"):
        tag_list = ", ".join(f"<code>{escaped(tag)}</code>" for tag in tags)
        lines.extend([f"Git {'tag' if len(tags) == 1 else 'tags'} · {tag_list}", ""])
    if revision.get("dirty"):
        lines.extend(["The checkout contained uncommitted changes.", ""])
    targets_by_images: dict[tuple[tuple[str, str, str, tuple[str, ...]], ...], list[str]] = {}
    for target in report.targets:
        images = []
        for image in target.provenance.get("images", []):
            build = image.get("build")
            if not build:
                continue
            image_ids = tuple(sorted({
                container["image_id"].rsplit("@", 1)[-1].removeprefix("containerd://")
                for container in image["containers"]
            }))
            images.append((image["service"], build["sha"], build["digest"], image_ids))
        targets_by_images.setdefault(tuple(sorted(images)), []).append(target.name)

    for images, target_names in targets_by_images.items():
        target_label = ", ".join(escaped(name) for name in target_names)
        if not images:
            lines.extend([f"- **{target_label}**. No workload image identities were recorded.", ""])
            continue
        if len(target_names) == 1 or len(targets_by_images) > 1:
            lines.extend([f"**{target_label}**", ""])
        lines.extend([
            "| Lab image | Build commit | Published digest | Kubernetes image ID |",
            "| --- | --- | --- | --- |",
        ])
        for service, build_sha, digest, image_ids in images:
            observed = ", ".join(f"`{escaped(image_id[:19])}`" for image_id in image_ids)
            lines.append(f"| {escaped(service)} | `{build_sha[:12]}` | `{digest[:19]}` | {observed} |")
        lines.append("")
    return lines


def metric_source_legend(lines: list[str]) -> str:
    capture = (
        '<div><span class="metric-source source-c">C</span>Network packet capture</div>'
        if any('class="metric-source source-c" title=' in line for line in lines)
        else ""
    )
    return (
        '<div class="metric-source-legend">'
        '<strong>Metric sources</strong>'
        '<div><span class="metric-source source-a">A</span>Audit records</div>'
        '<div><span class="metric-source source-p">P</span>Prometheus time series</div>'
        f'{capture}</div>'
    )


def settings_paragraph(settings: dict[str, Any]) -> str:
    return "<p>" + "<br>".join(
        f"{escaped(label)}: {escaped(value)}" for label, value in settings.items() if value is not None
    ) + "</p>"


def render_autoscaling_details(autoscaler: Autoscaler, *, metrics_server: bool) -> list[str]:
    evidence = autoscaler.evidence
    is_keda = autoscaler.configuration_kind == "KEDA"
    settings = {
        "Autoscaler": "Kubernetes HPA",
        "HPA configuration": "KEDA ScaledObject" if is_keda else "Direct",
        "HPA name": evidence.get("hpa_name"),
        "Pods": autoscaler.pods,
        **autoscaler.targets,
        "Signal": autoscaler.signal,
        **autoscaler.settings,
    }
    resource_metrics = autoscaler.resource_metrics
    prometheus_triggers = evidence.get("prometheus_triggers") or []
    kafka_triggers = evidence.get("kafka_triggers") or []
    if prometheus_triggers:
        for key in (
            "Prometheus threshold", "CPU rate window", "Observation window",
            "Prometheus query step", "Activation threshold", "Ignore missing metric values",
        ):
            settings.pop(key, None)
        settings["Built-in CPU trigger"] = "Enabled" if resource_metrics else "Disabled"
    if kafka_triggers:
        settings.pop("Activation lag", None)
        settings.pop("Offset reset policy", None)
    if is_keda:
        settings.pop("Trigger", None)

    lines = [settings_paragraph(settings)]
    for metric in resource_metrics:
        lines.append(settings_paragraph({
            "Metric source type": metric.get("type"),
            "Metrics API": "metrics.k8s.io",
            "Metric provider": "Metrics Server" if metrics_server else None,
            "Source": "Kubernetes Resource Metrics API",
            "Resource": metric.get("resource"),
            "Container": metric.get("container"),
            "Metric target type": metric.get("target_type"),
            "Target utilization": f"{utilization}% of request"
            if (utilization := metric.get("utilization")) is not None else None,
        }))

    external_metric = autoscaler.external_metric if is_keda else None
    if not prometheus_triggers and external_metric and external_metric["source"] == "Prometheus" and not evidence:
        prometheus_triggers = [external_metric]
    if "kafka_triggers" not in evidence and external_metric and external_metric["source"] == "Kafka":
        kafka_triggers = [external_metric]

    external_settings = {
        "Metric source type": "External",
        "Metrics API": "external.metrics.k8s.io",
        "Metric provider": "KEDA",
    }
    for trigger in prometheus_triggers:
        threshold = trigger.get("threshold")
        if trigger.get("name") == "total-effective-cpu" and (cores := cpu_cores(str(threshold))) is not None:
            threshold = f"{threshold} CPU ({cores * 1000:g}m per pod)"
        ignore_null = trigger.get("ignore_null_values")
        query_settings = dict(trigger.get("settings") or {})
        if query_settings.get("Scrape interval") == "Unknown":
            del query_settings["Scrape interval"]
        lines.append(settings_paragraph({
            **external_settings,
            "Source": "Prometheus",
            "Trigger name": trigger.get("name") or "Unnamed",
            "Metric target type": trigger.get("metric_type"),
            "HPA metric": trigger.get("hpa_metric_name"),
            "Prometheus threshold": threshold,
            "Activation threshold": trigger.get("activation_threshold"),
            "Ignore missing metric values": {"true": "Yes", "false": "No"}.get(str(ignore_null).lower()),
            "Prometheus metrics": autoscaler.prometheus_metric if not evidence else None,
            **query_settings,
        }))
        query = trigger.get("query")
        if query:
            fence = "`" * max(3, max((len(run) for run in re.findall(r"`+", query)), default=0) + 1)
            lines.extend(["", f"{fence}promql", query.rstrip("\n"), fence, ""])
        else:
            lines.append("<p>Query unavailable</p>")
        if fallback_query := trigger.get("container_fallback_query"):
            lines.append("<p>Pods using container CPU because Thread Stats is missing</p>")
            lines.extend(["", "```promql", fallback_query, "```", ""])
    for trigger in kafka_triggers:
        threshold = trigger.get("threshold")
        activation = trigger.get("activation_threshold")
        lines.append(settings_paragraph({
            **external_settings,
            "Source": "Kafka",
            "Trigger name": trigger.get("name") or "Unnamed",
            "Metric target type": trigger.get("metric_type"),
            "Lag threshold": f"{threshold} messages" if threshold is not None else None,
            "Activation lag": f"{activation} messages" if activation is not None else None,
            "Offset reset policy": trigger.get("offset_reset_policy"),
        }))
    return lines


def topic_targets_ms(target: TargetReport) -> dict[str, int]:
    limits = dict(target.test_definition.get("e2e_targets_ms") or {})
    for evidence in (
        target.window_topic_evidence,
        *(window.get("topic_evidence", {}) for window in target.measurement_windows),
        target.topic_evidence,
    ):
        for topic, value in evidence.items():
            limit = (value.get("e2e_latency") or {}).get("limit_ms")
            if limit is not None:
                limits[topic] = limit
    return limits


def render_markdown(report: ExperimentReport, *, diagnostics: bool = False) -> str:
    targets = report.targets
    column_count = len(targets) + 1
    environment = report.environment if isinstance(report.environment, dict) else {}
    environment_label = str(environment.get("provider") or environment.get("environment") or "unknown").upper()
    kafka = environment.get("kafka") if isinstance(environment.get("kafka"), dict) else {}
    redis = environment.get("redis") if isinstance(environment.get("redis"), dict) else {}
    kafka_mode = str(kafka.get("mode") or "").lower()
    redis_mode = str(redis.get("mode") or "").lower()
    show_host_kafka_metrics = kafka_mode == "docker"
    show_msk_metrics = kafka_mode == "msk"
    show_elasticache_metrics = redis_mode == "elasticache"
    is_internal_lab = environment.get("environment") == "internal-lab"
    node_groups = environment.get("node_groups") if isinstance(environment.get("node_groups"), dict) else {}
    application_node_group = (
        node_groups.get("application") if isinstance(node_groups.get("application"), dict) else {}
    )
    diagnostic_steps = []
    diagnostic_names = set()
    diagnostic_definitions = [(report.test_definition, "")]
    diagnostic_definitions.extend(
        (target.test_definition, str(target.configuration.get("kafka_transport") or "").lower())
        for target in targets
    )
    for definition, kafka_transport in diagnostic_definitions:
        if kafka_transport == "tls":
            continue
        for step in definition.get("diagnostic_steps", []):
            if (
                isinstance(step, dict)
                and step.get("type") == "tcpdump"
                and step.get("name")
                and step["name"] not in diagnostic_names
            ):
                diagnostic_steps.append(step)
                diagnostic_names.add(step["name"])
    preferred_topics = ("order.events.v1", "batch.events.v1", "cauldron.events.v1")
    available_topics = {topic for target in targets for topic in target.topic_evidence}
    topics = [topic for topic in preferred_topics if topic in available_topics]
    topics.extend(sorted(available_topics - set(topics)))
    def capture_title(name: str) -> str:
        del name
        return "TCP dump"

    def matching_captures(target: TargetReport, capture_name: str, role: str | None = None) -> list[dict[str, Any]]:
        result = []
        for capture in target.pcap_analysis.get("captures", []):
            if not isinstance(capture, dict) or (role is not None and capture.get("role") != role):
                continue
            metadata = capture.get("capture", {})
            if isinstance(metadata, dict) and metadata.get("name") == capture_name:
                result.append(capture)
        return result

    def capture_topics(capture_name: str) -> list[str]:
        found = set()
        for target in targets:
            for capture in matching_captures(target, capture_name):
                protocol = capture.get("protocol", {})
                values = protocol.get("topics", {}) if isinstance(protocol, dict) else {}
                if isinstance(values, dict):
                    found.update(str(topic) for topic in values)
        selected = found or set(topics)
        ordered = [topic for topic in preferred_topics if topic in selected]
        ordered.extend(sorted(selected - set(ordered)))
        return ordered

    def role_topic_wire(target: TargetReport, capture_name: str, topic: str, role: str) -> tuple[int, int]:
        total_bytes = records = 0
        for capture in matching_captures(target, capture_name, role):
            protocol = capture.get("protocol", {})
            capture_topics = protocol.get("topics", {}) if isinstance(protocol, dict) else {}
            values = capture_topics.get(topic, {}) if isinstance(capture_topics, dict) else {}
            if isinstance(values, dict):
                total_bytes += int(values.get("captured_wire_bytes") or 0)
                records += int(values.get("records") or 0)
        return total_bytes, records

    def role_topic_batch_evidence(target: TargetReport, capture_name: str, topic: str, role: str) -> dict[str, Any]:
        totals: dict[str, Any] = {
            "batches": 0,
            "records": 0,
            "parsed_records": 0,
            "value_bytes": 0,
            "uncompressed_record_bytes": 0,
            "compressed_record_bytes": 0,
            "codecs": {},
        }
        for capture in matching_captures(target, capture_name, role):
            protocol = capture.get("protocol", {})
            capture_topics = protocol.get("topics", {}) if isinstance(protocol, dict) else {}
            values = capture_topics.get(topic, {}) if isinstance(capture_topics, dict) else {}
            if not isinstance(values, dict):
                continue
            for key in ("batches", "records", "parsed_records", "value_bytes", "uncompressed_record_bytes", "compressed_record_bytes"):
                totals[key] += int(values.get(key) or 0)
            codecs = values.get("codecs")
            if isinstance(codecs, dict):
                for codec, count in codecs.items():
                    totals["codecs"][str(codec)] = totals["codecs"].get(str(codec), 0) + int(count or 0)
        return totals

    def topic_record_average(target: TargetReport, capture_name: str, topic: str, field: str) -> float | None:
        evidence = role_topic_batch_evidence(target, capture_name, topic, "producer")
        records = int(evidence.get("parsed_records") or 0)
        return float(evidence.get(field) or 0) / records if records else None

    def topic_messages_per_batch(target: TargetReport, capture_name: str, topic: str) -> float | None:
        evidence = role_topic_batch_evidence(target, capture_name, topic, "producer")
        batches = int(evidence.get("batches") or 0)
        return float(evidence.get("records") or 0) / batches if batches else None

    def topic_compression(target: TargetReport, capture_name: str, topic: str) -> tuple[float | None, str]:
        evidence = role_topic_batch_evidence(target, capture_name, topic, "producer")
        uncompressed = int(evidence.get("uncompressed_record_bytes") or 0)
        compressed = int(evidence.get("compressed_record_bytes") or 0)
        if not uncompressed or not compressed:
            return None, "—"
        saving = 100 * (uncompressed - compressed) / uncompressed
        codecs = list(evidence.get("codecs", {}))
        codec = codecs[0] if len(codecs) == 1 else "/".join(sorted(codecs)) or "unknown"
        return saving, f"{escaped(codec)} · {uncompressed / compressed:.2f}× · {percentage(saving, 1)} saved"

    def bytes_per_message(target: TargetReport, capture_name: str, topic: str, role: str) -> float | None:
        total_bytes, records = role_topic_wire(target, capture_name, topic, role)
        return total_bytes / records if records else None

    def all_topic_bytes_per_message(target: TargetReport, capture_name: str, role: str) -> float | None:
        total_bytes = records = 0
        for topic in capture_topics(capture_name):
            topic_bytes, topic_records = role_topic_wire(target, capture_name, topic, role)
            total_bytes += topic_bytes
            records += topic_records
        return total_bytes / records if records else None

    def kafka_api(target: TargetReport, capture_name: str, topic: str, role: str, api_name: str) -> dict[str, int] | None:
        totals = {"requests": 0, "responses": 0, "request_bytes": 0, "response_bytes": 0}
        found = False
        topic_keys = [topic, "__shared__"] if topic == "__unattributed__" else [topic]
        for capture in matching_captures(target, capture_name, role):
            protocol = capture.get("protocol", {})
            topic_api_types = protocol.get("topic_api_types", {}) if isinstance(protocol, dict) else {}
            for topic_key in topic_keys:
                api_types = topic_api_types.get(topic_key, {}) if isinstance(topic_api_types, dict) else {}
                values = api_types.get(api_name) if isinstance(api_types, dict) else None
                if not isinstance(values, dict):
                    continue
                found = True
                for key in totals:
                    totals[key] += int(values.get(key) or 0)
        return totals if found else None

    def kafka_api_count(target: TargetReport, capture_name: str, topic: str, role: str, api_name: str, direction: str) -> int | None:
        values = kafka_api(target, capture_name, topic, role, api_name)
        return int(values.get(f"{direction}s") or 0) if values is not None else None

    def capture_duration_seconds(target: TargetReport, capture_name: str, role: str) -> float | None:
        durations = []
        for capture in matching_captures(target, capture_name, role):
            if capture.get("status") == "failed":
                continue
            metadata = capture.get("capture", {})
            seconds = metadata.get("duration_seconds") if isinstance(metadata, dict) else None
            if seconds is not None and float(seconds) > 0:
                durations.append(float(seconds))
        return max(durations) if durations else None

    def kafka_api_rate(target: TargetReport, capture_name: str, topic: str, role: str, api_name: str) -> float | None:
        requests = kafka_api_count(target, capture_name, topic, role, api_name, "request")
        duration = capture_duration_seconds(target, capture_name, role)
        return requests / duration if requests is not None and duration else None

    def decoded_records_per_exchange(target: TargetReport, capture_name: str, topic: str, role: str, api_name: str, direction: str) -> float | None:
        exchanges = kafka_api_count(target, capture_name, topic, role, api_name, direction)
        records = role_topic_wire(target, capture_name, topic, role)[1]
        return records / exchanges if exchanges else None

    def has_topic_bucket(capture_name: str, topic: str) -> bool:
        return any(
            kafka_api(target, capture_name, topic, role, api_name) is not None
            for target in targets
            for role, api_name in (("consumer", "Fetch"), ("producer", "Produce"))
        )

    def metric_value(value: float | None, digits: int, suffix: str) -> str:
        if value is None:
            return "—"
        return percentage(value, digits) if suffix == "%" else f"{number(value, digits)}{suffix}"

    def compared(
        values: list[float | None],
        digits: int,
        suffix: str,
        *,
        lower_is_better: bool = True,
        best_rel_tol: float = 0.005,
        primary_values: list[str] | None = None,
    ) -> list[str]:
        baseline = values[0] if len(targets) > 1 and values else None
        available = [float(value) for value in values if value is not None]
        best = (min(available) if lower_is_better else max(available)) if available else None
        cells = []
        for index, value in enumerate(values):
            primary = primary_values[index] if primary_values is not None else metric_value(value, digits, suffix)
            if value is None or value == 0 or baseline is None:
                note = ""
            elif index == 0:
                note = "baseline"
            elif baseline == 0:
                note = "higher than baseline"
            elif math.isclose(float(value), float(baseline), rel_tol=0.005):
                note = "≈ baseline"
            elif value < baseline:
                note = f"{baseline / value:.2f}× lower"
            else:
                note = f"{value / baseline:.2f}× higher"
            content = primary + (f'<br><span class="delta">{note}</span>' if note else "")
            if primary != ZERO_ISSUES and len(targets) > 1 and value is not None and best is not None and math.isclose(float(value), best, rel_tol=best_rel_tol):
                content = f'<span class="champion">{content}</span>'
            cells.append(content)
        return cells

    def matched_comparison(values: list[float | None], keys: list[Any], displays: list[str]) -> list[str]:
        if not keys or values[0] is None:
            return displays
        matching = [value if key == keys[0] else None for value, key in zip(values, keys, strict=True)]
        if sum(value is not None for value in matching) < 2:
            return displays
        return compared(matching, 0, "", primary_values=displays)

    def slow_message_comparison(
        counts: list[tuple[int | None, int | None]], keys: list[Any],
    ) -> list[str]:
        return matched_comparison(
            [exceedance_rate(measured, exceeded) for measured, exceeded in counts],
            keys,
            [slow_messages(measured, exceeded) for measured, exceeded in counts],
        )

    def topic_slow_message_comparison(values: list[dict[str, Any]]) -> list[str]:
        distributions = [value.get("e2e_latency") or {} for value in values]
        limits = [value.get("limit_ms") for value in distributions]
        return slow_message_comparison([
            (value.get("assessed", value.get("count")), value.get("exceeded")) if limit is not None else (None, None)
            for value, limit in zip(distributions, limits, strict=True)
        ], limits)

    def counts(values: list[Any], *, lower_is_better: bool = True) -> list[str]:
        return compared(
            [None if value is None else int(value) for value in values],
            0,
            "",
            lower_is_better=lower_is_better,
            best_rel_tol=0.0,
        )

    def formatted(values: list[float | None], digits: int, suffix: str) -> list[str]:
        return [metric_value(value, digits, suffix) for value in values]

    def plain_counts(values: list[Any]) -> list[str]:
        return ["—" if value is None else number(int(value), 0) for value in values]

    def optional_plain_count_row(label: str, values: list[Any]) -> None:
        if any(int(value or 0) for value in values):
            row(label, plain_counts(values), "audit")

    def dropped_values(data: list[dict[str, Any]], published: list[int | None] | None = None) -> list[str]:
        denominators = [value.get("published") for value in data] if published is None else published
        dropped = [value.get("dropped") for value in data]
        shares = [exceedance_rate(total, count) for total, count in zip(denominators, dropped, strict=True)]
        displays = [
            ZERO_ISSUES if count == 0 else f"{number(count, 0)} · {percentage(share)}"
            if share is not None else number(count, 0)
            for count, share in zip(dropped, shares, strict=True)
        ]
        return compared(shares, 3, "%", best_rel_tol=0.0, primary_values=displays)

    def successfully_processed_values(data: list[dict[str, Any]]) -> list[str]:
        shares = [
            100 * int(value.get("processed") or 0) / int(value.get("published") or 0)
            if int(value.get("published") or 0) > 0 else None
            for value in data
        ]
        displays = [
            f'{number(value.get("processed"), 0)} · {percentage(share)} of published'
            if share is not None else f'{number(value.get("processed"), 0)} · —'
            for value, share in zip(data, shares)
        ]
        return compared(
            shares,
            3,
            "%",
            lower_is_better=False,
            best_rel_tol=0.0,
            primary_values=displays,
        )

    def e2e_compliance_rows(data: list[dict[str, Any]]) -> None:
        if not any(
            isinstance(value.get("e2e_latency"), dict)
            and value["e2e_latency"].get("limit_ms") is not None
            for value in data
        ):
            return
        row(
            "Processed within E2E target",
            e2e_compliance_cells(
                data,
                denominator="processed",
                primary_label="within target",
                complement_label="outside target",
                comparison_noun="target misses",
                zero_note="no observed target misses",
                compare=len(targets) > 1,
            ),
            "audit",
        )
    def drop_reason(data: dict[str, Any], reason: str) -> int:
        reasons = data.get("dropped_by_reason")
        return int(reasons.get(reason) or 0) if isinstance(reasons, dict) else 0

    def replay_drop_reason(data: dict[str, Any], reason: str) -> int:
        reasons = data.get("replay_dropped_after_processed_by_reason")
        if isinstance(reasons, dict):
            return int(reasons.get(reason) or 0)
        return drop_reason(data, reason) if reason == "already_processed" else 0

    def freshness_replay_drops(data: dict[str, Any]) -> int:
        total = data.get("replay_dropped_after_processed")
        if total is None:
            return 0
        return max(0, int(total) - replay_drop_reason(data, "already_processed"))

    def lifecycle_handoff_reprocessed(data: dict[str, Any]) -> int:
        return int(data.get("lifecycle_handoff_reprocessed") or 0)

    def unexpected_terminal_conflicts(data: dict[str, Any]) -> int:
        unexpected = data.get("unexpected_terminal_outcomes")
        if unexpected is not None:
            return int(unexpected)
        return max(
            0,
            int(data.get("conflicting_terminal_outcomes") or 0)
            - drop_reason(data, "already_processed"),
        )

    def drop_reason_rows(data: list[dict[str, Any]]) -> None:
        if not any(int(value.get("dropped") or 0) for value in data):
            return
        row(
            "Replaced by newer record for key",
            [number(drop_reason(value, "replaced_by_newer_key_record"), 0) for value in data],
            "audit",
        )
        row("Dropped as stale", [number(drop_reason(value, "stale_age"), 0) for value in data], "audit")
        row(
            "New key rejected · queue full",
            counts([drop_reason(value, "new_key_queue_full") for value in data]),
            "audit",
        )

    topic_contracts = report.test_definition.get("topic_contracts")
    if not isinstance(topic_contracts, dict):
        topic_contracts = {}

    def topic_contract(topic: str) -> dict[str, Any]:
        value = topic_contracts.get(topic, {})
        return value if isinstance(value, dict) else {}

    def target_topic_contract(target: TargetReport, topic: str) -> dict[str, Any]:
        declared = topic_contract(topic)
        if declared:
            return declared
        mode = next((
            config.get("processing_mode")
            for config in target.configuration.get("topics", [])
            if config.get("kafka_topic") == topic
        ), "")
        if mode == "HARDCODED_FRESHNESS_FIRST_DROP_EXPIRED" or str(mode).startswith("FRESHNESS_FIRST_"):
            return {"semantics": "freshness_first"}
        ordering = {
            "AT_LEAST_ONCE_KEY_ORDERING": "per_key",
            "AT_LEAST_ONCE_PARTITION_ORDERING": "per_partition",
        }.get(mode)
        return {"ordering": ordering} if ordering else {}

    def without_publish_count(data: dict[str, Any]) -> int | None:
        value = data.get("without_publish")
        if not isinstance(value, dict):
            return None
        return sum(int(value.get(key) or 0) for key in ("processed", "failed", "dropped"))

    def integrity_row(label: str, values: list[int | None]) -> None:
        if any(value not in (None, 0) for value in values):
            row(
                label,
                [audit_count(value) for value in values],
                "audit",
            )

    def downstream_share(stream: str) -> str:
        if stream == "eta":
            return "100%"
        if stream == "flavour":
            return "25%"
        load_test = report.test_definition.get("load_test")
        if stream != "registry" or not isinstance(load_test, dict):
            return "—"
        minimum = load_test.get("min_brewing_steps")
        maximum = load_test.get("max_brewing_steps")
        if not isinstance(minimum, int) or not isinstance(maximum, int) or minimum <= 0 or maximum < minimum:
            return "—"
        shares = [100 * steps / (steps + 9) for steps in range(minimum, maximum + 1)]
        average = sum(shares) / len(shares)
        return f"≈{percentage(average, 1)}"

    stubs = report.test_definition.get("stubs")
    stubs = stubs if isinstance(stubs, dict) else {}
    downstream_definitions = (
        ("eta", "Arcane ETA ML", "cauldron.events.v1"),
        ("flavour", "Order flavour ML", "order.events.v1"),
        ("registry", "Legacy brewing registry", "batch.events.v1"),
    )
    downstream_cards = []
    for stream, name, topic in downstream_definitions:
        latency = stubs.get(stream)
        if not isinstance(latency, dict):
            continue
        percentiles = latency.get("percentiles")
        if not isinstance(percentiles, dict):
            continue
        ordered_percentiles = sorted(percentiles.items(), key=lambda item: percentile_sort_key(item[0]))
        percentile_rows = "".join(
            f'<div><dt>{escaped(percentile)}</dt><dd>{number(delay, 0)} ms</dd></div>'
            for percentile, delay in ordered_percentiles
        )
        fill_color, boundary_color, text_color = topic_palette(topic)
        downstream_cards.append(
            f'<article class="stub-card" data-topic="{escaped(topic)}" '
            f'style="--topic-fill:{fill_color};--topic-border:{boundary_color};--topic-text:{text_color}">'
            f'<h4>{escaped(name)}</h4>'
            f'<p class="downstream-context"><code class="topic-badge">{escaped(topic)}</code><br>'
            f'{downstream_share(stream)} of messages</p>'
            f'<dl>{percentile_rows}'
            f'<div class="stub-errors"><dt>Errors</dt><dd>{percentage(stubs.get("error_rate_percent"), 1)}</dd></div>'
            '</dl></article>'
        )
    downstream_table = [
        "### Initial HTTP stub behavior",
        "",
        '<div class="stub-cards">',
        *downstream_cards,
        '</div>',
        "",
        '<p class="stub-percentile-help"><code>pN</code> is a cumulative upper boundary: '
        '<code>p50</code> means <code>0.50</code>, <code>p999</code> means <code>0.999</code>, and '
        '<code>p100</code> is the required <code>1.0</code> endpoint. Each delay applies from the previous '
        'boundary up to the current one. For example, <code>p999 = 80 ms</code> followed by '
        '<code>p100 = 60 s</code> gives the final 0.1% of calls a 60-second delay.</p>',
        "",
        "Configured demo-stub response delays and error rates; separate from application message-handling time below.",
    ]

    e2e_cards = []
    topic_targets_by_target = [topic_targets_ms(target) for target in targets]
    e2e_topics = dict.fromkeys([
        *topics, *(topic for limits in topic_targets_by_target for topic in limits),
        *(topic for target in targets for rule in target.latency_sla for topic in rule.topics),
    ])
    for topic in e2e_topics:
        limits_by_target = []
        for target, canonical_limits in zip(targets, topic_targets_by_target, strict=True):
            limits = {rule.max_ms for rule in target.latency_sla if topic in rule.topics}
            if topic in canonical_limits:
                limits.add(canonical_limits[topic])
            limits_by_target.append(tuple(sorted(limits)))
        if not any(limits_by_target):
            continue
        displays = [" / ".join(f"≤ {limit:,g} ms" for limit in limits) or "—" for limits in limits_by_target]
        rows = (
            [("Target", displays[0])] if len(set(displays)) == 1
            else [(target.name, display) for target, display in zip(targets, displays, strict=True)]
        )
        fill, border, color = topic_palette(topic)
        details = "".join(f"<div><dt>{escaped(name)}</dt><dd>{value}</dd></div>" for name, value in rows)
        e2e_cards.append(
            f'<article class="stub-card" style="--topic-fill:{fill};--topic-border:{border};--topic-text:{color}">'
            f'<h4><code class="topic-badge">{escaped(topic)}</code></h4><dl>{details}</dl></article>'
        )
    e2e_targets = (
        ["### End-to-end latency targets", "", '<div class="stub-cards">', *e2e_cards, '</div>', ""]
        if e2e_cards else []
    )

    def inter_host_link_description(environment: dict[str, Any]) -> str:
        raw_link = environment.get("inter_host_link")
        link = raw_link if isinstance(raw_link, dict) else {}
        speed_mbps = link.get("speed_mbps")
        if speed_mbps and int(speed_mbps) % 1000 == 0:
            speed = f"{int(speed_mbps) // 1000} Gbit/s"
        elif speed_mbps:
            speed = f"{int(speed_mbps)} Mbit/s"
        else:
            speed = ""
        properties = " ".join(part for part in [speed, f"{link.get('duplex')}-duplex" if link.get("duplex") else ""] if part)
        qualified_ethernet = f"{properties} Ethernet" if properties else "Ethernet"
        if link.get("type") == "direct":
            return f"The two nodes are connected by a direct {qualified_ethernet} link."
        measured = f" ({properties} at the measured endpoints)" if properties else ""
        return f"The two nodes communicate over the configured LAN{measured}."

    topologies = report.environment_topologies or (
        [{"targets": [target.name for target in report.targets], "environment": report.environment}]
        if report.environment else []
    )
    environment_block: list[str] = []
    for index, topology in enumerate(topologies, start=1):
        environment = topology.get("environment") if isinstance(topology.get("environment"), dict) else {}
        topology_targets = [str(target) for target in topology.get("targets") or []]
        workloads = environment.get("workloads") if isinstance(environment.get("workloads"), dict) else {}
        controller_name = str(environment.get("cluster_name") or "")
        application_nodes = workloads.get("application", []) if isinstance(workloads, dict) else []
        kafka = environment.get("kafka") if isinstance(environment.get("kafka"), dict) else {}
        split_internal_lab = bool(
            controller_name and any(str(node) != controller_name for node in application_nodes)
        )
        filename = "environment-topology.svg" if len(topologies) == 1 else f"environment-topology-{index}.svg"
        if len(topologies) > 1:
            environment_block.extend([
                f"### Topology {index}: {escaped(', '.join(topology_targets))}",
                "",
            ])
        environment_block.append(f"![Resolved environment topology]({filename})")
        if kafka.get("mode") == "msk":
            environment_block.append(
                "EKS runs the measured application, load generator, HTTP stubs, and telemetry collectors; "
                "Amazon MSK and ElastiCache provide managed dependencies, while the runner EC2 instance "
                "stores metrics, logs, dashboards, and the audit stream."
            )
        elif str(environment.get("provider") or "").upper() == "AWS":
            environment_block.append(
                "EKS runs the measured application, load generator, HTTP stubs, data services, and telemetry "
                "collectors, while the runner EC2 instance stores metrics, logs, dashboards, and the audit stream."
            )
        elif environment.get("hardware_snapshot_at"):
            environment_block.append(f"Hardware snapshot from `{escaped(str(environment['hardware_snapshot_at']))}`.")
            placement = [
                f"{label} on {', '.join(escaped(str(node)) for node in workloads[role])}"
                for role, label in (("application", "Application"), ("stubs", "stubs"), ("producer", "load generator"),
                                    ("warmup_kafka", "warm-up Kafka"))
                if workloads.get(role)
            ]
            if placement:
                environment_block.append("Pod placement for this run · " + " · ".join(placement))
            if environment.get("inter_host_link"):
                environment_block.append(inter_host_link_description(environment))
        elif split_internal_lab:
            environment_block.append(
                "The controller runs orchestration, load generation, dependencies, and observability; "
                f"the application worker runs the measured application. {inter_host_link_description(environment)}"
            )
        else:
            environment_block.append(
                "The measured application shares the controller host with load generation, dependencies, "
                "and observability."
            )
        environment_block.append("")
    if not topologies:
        environment_block = ["**Environment evidence is unavailable for this run.**"]
    report_styles = (
        '<style>table.comparison{border-collapse:collapse;width:100%}'
        'table.comparison th,table.comparison td{border:1px solid #d0d7de;padding:5px 8px;text-align:right}'
        'table.comparison th:first-child{text-align:left}'
        'table.comparison tbody th[scope=row]{font-weight:400}'
        'table.comparison .topic-breakdown{padding-left:1.25em}'
        'table.comparison tbody tr.configuration-difference>td{font-weight:700}'
        'table.comparison thead{background:#24292f;color:#fff}'
        'table.comparison tr.section th{background:#dbeafe;color:#172554;text-align:left;font-size:1.05em;padding:9px 8px}'
        'table.comparison tr.subsection th{background:#eaeef2;color:#24292f;text-align:left;padding:7px 8px;font-weight:650}'
        'table.comparison tr.nested-subsection th{background:#f6f8fa;color:#424a53;text-align:left;padding:6px 8px 6px 18px;font-weight:600;font-size:.94em}'
        'table.comparison .delta,table.comparison .delay-beyond-target{font-size:.82em;color:#57606a;font-weight:400}'
        'table.comparison .no-issues,table.comparison .champion{color:#15803d;font-weight:600}'
        'table.comparison .champion .delta{color:#3f6212}'
        'table.comparison .freshness-zero-tail{color:#15803d;font-weight:600}'
        'table.comparison .audit-anomaly{color:#b42318;font-weight:700}'
        'table.comparison .topic-name{font-weight:600}'
        'table.comparison .topic-requirements{font-size:.88em;color:#57606a}'
        '.report-header .report-label{margin:0;color:#57606a;font-size:1.34em}'
        '.report-header h1{margin:.65em 0 .85em;padding:0 0 .85em;border-bottom:1px solid #d0d7de;'
        'font-size:clamp(2.04em,4vw,2.52em);line-height:1.25;overflow-wrap:anywhere}'
        '.report-header .report-badges{display:flex;flex-wrap:wrap;gap:.65em;margin:0 0 1em}'
        '.report-header .report-badge{border:0;padding:.28em .55em}'
        '.report-header .report-metadata{margin:0}'
        '.report-metadata div{display:grid;grid-template-columns:minmax(8em,25%) minmax(0,1fr);'
        'gap:.5em;padding:.65em 0;border-bottom:1px solid #eaeef2}'
        '.report-metadata div:last-child{border-bottom:0}'
        '.report-metadata dt,.report-metadata dd,.report-header .report-badge{font:inherit}'
        '.report-metadata dt{color:#57606a}.report-metadata dd{margin:0;overflow-wrap:anywhere}'
        '@media(max-width:480px){.report-metadata div{grid-template-columns:1fr;gap:.15em}}'
        '.report-badge{display:inline-block;padding:.12em .65em;border:1px solid #d0d7de;border-radius:1em;background:#f6f8fa;color:#424a53}'
        '.report-badge.env-local{background:#e8f2f8;border-color:#c5dce9;color:#244b63}'
        '.report-badge.env-aws{background:#f0ecf7;border-color:#dbd1e9;color:#503b6d}'
        '.report-badge.execution-complete{background:#e9f4ed;border-color:#c6e1cf;color:#275c3c}'
        '.report-badge.execution-problem{background:#faecec;border-color:#edcccc;color:#8b3434}'
        '.stub-cards{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px}'
        '.stub-card{border:1px solid var(--topic-border);border-radius:8px;padding:12px 14px;background:#f8fafc}'
        '.stub-card h4{margin:0 0 4px}.stub-card .downstream-context{margin:0 0 10px;color:#57606a;font-size:.85em}'
        '.stub-card .topic-badge{display:inline-block;padding:1px 5px;border:1px solid var(--topic-border);border-radius:4px;background:var(--topic-fill);color:var(--topic-text)}'
        '.stub-card dl{margin:0}.stub-card dl div{display:flex;justify-content:space-between;gap:12px;padding:3px 0;border-top:1px solid #e5e7eb}'
        '.stub-card dt{font-weight:600}.stub-card dd{margin:0;font-variant-numeric:tabular-nums}'
        '.stub-card .stub-errors{margin-top:3px;color:#57606a}'
        '.stub-percentile-help{margin:.75em 0 0;color:#57606a;font-size:.9em}'
        '@media(max-width:760px){.stub-cards{grid-template-columns:1fr}}'
        '.metric-source{display:inline-block;box-sizing:border-box;width:1.45em;height:1.45em;margin-left:.35em;border:1px solid;border-radius:50%;font-size:.68em;font-weight:700;line-height:1.3em;text-align:center;vertical-align:.12em}'
        '.source-a{color:#1d4ed8;background:#eff6ff;border-color:#93c5fd}'
        '.source-p{color:#c2410c;background:#fff7ed;border-color:#fdba74}'
        '.source-c{color:#6d28d9;background:#f5f3ff;border-color:#c4b5fd}'
        '.metric-source-legend{margin:.45em 0;color:#57606a}'
        '.metric-source-legend div{margin:.18em 0}'
        '.metric-source-legend .metric-source{margin-left:0;margin-right:.45em}</style>'
    )
    configuration_rendering = True
    lines = [
        "### Application target configurations",
        "",
        '<table class="comparison">',
        "<thead><tr><th></th>" + "".join(
            f'<th>{"Baseline<br>" if len(targets) > 1 and index == 0 else ""}<span class="target-name">{escaped(target.name)}</span></th>'
            for index, target in enumerate(targets)
        ) + "</tr></thead>",
        "<tbody>",
    ]
    def section(title: str) -> None:
        lines.append(f'<tr class="section"><th colspan="{column_count}">{escaped(title)}</th></tr>')

    def subsection(title: str) -> None:
        lines.append(f'<tr class="subsection"><th colspan="{column_count}">{escaped(title)}</th></tr>')

    def nested_subsection(title: str) -> None:
        lines.append(f'<tr class="nested-subsection"><th colspan="{column_count}">{escaped(title)}</th></tr>')

    def topic_heading(topic: str, suffix: str = "", *, show_target: bool = True) -> str:
        limits = {
            (evidence.get(topic, {}).get("e2e_latency") or {}).get("limit_ms")
            for target in targets
            for evidence in (
                target.topic_evidence,
                target.window_topic_evidence,
                *(window.get("topic_evidence", {}) for window in target.measurement_windows),
            )
            if (evidence.get(topic, {}).get("e2e_latency") or {}).get("limit_ms") is not None
        }
        requirements = []
        if show_target and not configuration_rendering and len(limits) == 1:
            requirements.append(f"E2E target ≤ {number(limits.pop(), 0)} ms")
        if suffix:
            requirements.append(suffix)
        detail = " · ".join(requirements)
        detail_html = f'<br><span class="topic-requirements">{escaped(detail)}</span>' if detail else ""
        return f'<span class="topic-name">{escaped(topic)}</span>{detail_html}'

    def topic_subsection(topic: str, suffix: str = "", *, show_target: bool = True) -> None:
        lines.append(
            f'<tr class="subsection"><th colspan="{column_count}">'
            f'{topic_heading(topic, suffix, show_target=show_target)}</th></tr>'
        )

    def source_badge(source: str | None) -> str:
        definitions = {
            "audit": ("A", "Audit records"),
            "prometheus": ("P", "Prometheus time series"),
            "capture": ("C", "Network packet capture"),
            "network": ("P", "Prometheus counters (nftables via Prometheus)"),
        }
        if source == "audit-network":
            return '<span class="metric-source source-p" title="Prometheus counters (nftables via Prometheus)">P</span>'
        if source not in definitions:
            return ""
        letter, title = definitions[source]
        return f'<span class="metric-source source-{letter.lower()}" title="{title}">{letter}</span>'

    def row(
        label: str, values: list[str], source: str | None = None, *, show_empty: bool = False, topic: str | None = None,
    ) -> None:
        if not show_empty and values and all(value == "—" for value in values):
            return
        row_heading = escaped(label)
        if topic is not None:
            topic_name = escaped(topic)
            row_heading = (
                f"<strong>{topic_name}</strong> · {row_heading}"
                if label else f'<span class="topic-breakdown">{topic_name}</span>'
            )
        compare_configuration = configuration_rendering and len(targets) > 1
        distinct_values = len(set(values)) if compare_configuration else 0
        if distinct_values == 1:
            lines.append(
                f'<tr><th scope="row">{row_heading}{source_badge(source)}</th>'
                f'<td colspan="{len(targets)}">{values[0]}</td></tr>'
            )
            return
        highlight = ' class="configuration-difference"' if distinct_values > 1 and source is None else ""
        lines.append(
            f'<tr{highlight}><th scope="row">{row_heading}{source_badge(source)}</th>'
            + "".join(f"<td>{value}</td>" for value in values)
            + "</tr>"
        )

    def bytes_value(value: Any) -> str:
        if value is None:
            return "—"
        size = int(value)
        if size % (1024 * 1024) == 0:
            return f"{number(size // (1024 * 1024), 0)} MiB"
        if size % 1024 == 0:
            return f"{number(size // 1024, 0)} KiB"
        return f"{number(size, 0)} bytes"

    def resource_value(target: TargetReport, group: str, name: str) -> str:
        resources = target.configuration.get("resources")
        values = resources.get(group) if isinstance(resources, dict) else None
        return escaped(values.get(name)) if isinstance(values, dict) else "—"

    def replica_configuration(target: TargetReport) -> str:
        workloads = target.configuration.get("workloads")
        if target.configuration.get("deployment_mode") != "per_topic" or not isinstance(workloads, dict):
            return number(target.configuration.get("replicas"), 0)
        return " · ".join(
            f"{escaped(name)} {number((workloads.get(name) or {}).get('replicas'), 0)}"
            for name in ("order", "batch", "telemetry")
        )

    def hpa_configuration(target: TargetReport) -> str:
        workloads = target.configuration.get("workloads")
        if target.configuration.get("deployment_mode") == "per_topic" and isinstance(workloads, dict):
            values = []
            for name in ("order", "batch", "telemetry"):
                hpa = (workloads.get(name) or {}).get("hpa") or {}
                if not hpa.get("enabled"):
                    values.append(f"{escaped(name)} disabled")
                    continue
                values.append(
                    f"{escaped(name)} {number(hpa.get('min_replicas', hpa.get('minReplicas')), 0)}–"
                    f"{number(hpa.get('max_replicas', hpa.get('maxReplicas')), 0)}"
                )
            return " · ".join(values) + " pods"
        hpa = target.configuration.get("hpa") or {}
        return (
            f'{number(hpa.get("minReplicas"), 0)}–{number(hpa.get("maxReplicas"), 0)} pods'
            if hpa.get("enabled") else "Disabled"
        )

    def target_uses_hpa(target: TargetReport) -> bool:
        workloads = target.configuration.get("workloads")
        if target.configuration.get("deployment_mode") == "per_topic" and isinstance(workloads, dict):
            return any(bool(((workloads.get(name) or {}).get("hpa") or {}).get("enabled")) for name in workloads)
        return bool((target.configuration.get("hpa") or {}).get("enabled"))

    def execution_model(target: TargetReport) -> str:
        configuration = target.configuration
        if str(configuration.get("profile") or "").startswith("spring-kafka"):
            return "Platform thread per consumer"
        dispatcher = str(configuration.get("dispatcher") or "").upper()
        threads = configuration.get("dispatcher_threads")
        if "VIRTUAL" in dispatcher:
            return "Coroutine dispatcher — virtual threads (1 carrier platform thread)"
        if threads:
            count = number(threads, 0)
            unit = "thread" if count == "1" else "threads"
            return f"Coroutine dispatcher — {count} fixed platform {unit}"
        return "Coroutine dispatcher"

    ckc_profiles = {"ckc", "ckc-sync", "ckc-spring-boot"}

    def warmup_status(target: TargetReport) -> str:
        if target.configuration.get("profile") not in ckc_profiles:
            return "N/A"
        if not target.warmup.get("enabled"):
            return "Disabled"
        broker = "dedicated Kafka (K8s)" if target.warmup.get("broker_enabled") else "main Kafka"
        return f"Enabled · {broker}"

    section("Target configuration")
    row("Application", [escaped(target.configuration.get("profile")) for target in targets])
    row("Requested application placement", [escaped(target.configuration.get("placement")) for target in targets])
    if any(target.configuration.get("kafka_transport") for target in targets):
        row("Kafka transport", [escaped(target.configuration.get("kafka_transport") or "—") for target in targets])
    msk_instance_types = [
        target.configuration.get("msk_instance_type") or kafka.get("instance_type")
        for target in targets
    ]
    if any(msk_instance_types):
        row("MSK broker type", [escaped(instance_type) for instance_type in msk_instance_types])
    row("Consumer execution model", [execution_model(target) for target in targets])
    target_autoscalers = [autoscalers(target) for target in targets]
    all_autoscalers = [autoscaler for group in target_autoscalers for autoscaler in group]
    if len(targets) > 1 and all(len(group) == 1 and not group[0].workload for group in target_autoscalers):
        scalers = [group[0] for group in target_autoscalers]
        row("Autoscaler", ["Kubernetes HPA"] * len(scalers))
        row("HPA configuration", [
            "KEDA ScaledObject" if scaler.configuration_kind == "KEDA" else "Direct" for scaler in scalers
        ])
        row("Pods", [escaped(scaler.pods) for scaler in scalers])
        for label in dict.fromkeys(label for scaler in scalers for label in scaler.targets):
            row(label, [escaped(scaler.targets.get(label)) for scaler in scalers])
        row("CPU signal", [escaped(scaler.signal) for scaler in scalers])
        for label in ("Scale-up policy", "Scale-down policy", "Scale-down stabilization"):
            row(label, [escaped(scaler.settings.get(label)) for scaler in scalers])
    elif all_autoscalers:
        cells = []
        for group in target_autoscalers:
            summaries = []
            for autoscaler in group:
                heading = f"{autoscaler.configuration_label} · {autoscaler.pods} pods"
                settings = [
                    heading,
                    *(f"{label}: {value}" for label, value in autoscaler.targets.items()),
                    f"Signal: {autoscaler.signal}",
                ]
                if autoscaler.workload:
                    settings = [f"{autoscaler.workload}: " + " · ".join(settings)]
                settings.extend(
                    f"{label}: {value}" for label, value in differing_settings(autoscaler, all_autoscalers).items()
                )
                summaries.extend(escaped(setting) for setting in settings)
            cells.append("<br>".join(summaries) or "Static replicas")
        row("Autoscaling configuration", cells)
    else:
        row("Static replicas", [replica_configuration(target) for target in targets])
    row("CPU request", [resource_value(target, "requests", "cpu") for target in targets])
    row("CPU limit", [resource_value(target, "limits", "cpu") for target in targets])
    row("Memory request", [resource_value(target, "requests", "memory") for target in targets])
    row("Memory limit", [resource_value(target, "limits", "memory") for target in targets])
    row(
        "Business logic",
        [
            "Blocking" if target.configuration.get("business_logic") == "BLOCKING" else "Non-blocking"
            for target in targets
        ],
    )
    row("HTTP client", [escaped(target.configuration.get("http_client")) for target in targets])
    if any(target.test_definition.get("telemetry_source_mode") == "FLEET" for target in targets):
        row("Telemetry source", [escaped(target.test_definition.get("telemetry_source_mode")) for target in targets])
        row(
            "Per-key telemetry interval",
            [f'{number(target.test_definition.get("telemetry_publish_interval_seconds"), 0)} s' for target in targets],
        )
        row("Peak telemetry fleet", [number(target.test_definition.get("peak_telemetry_fleet_size"), 0) for target in targets])
    row("Warm-up", [warmup_status(target) for target in targets])

    configured_topics = {}
    for target in targets:
        for topic in target.configuration.get("topics", []):
            if isinstance(topic, dict) and topic.get("name"):
                name = topic["name"]
                configured_topics[name] = configured_topics.get(name) or topic.get("kafka_topic")
    for topic in topic_contracts:
        if topic not in configured_topics.values():
            configured_topics.setdefault(topic, topic)

    def configured_topic(target: TargetReport, topic_name: str) -> dict[str, Any]:
        return next(
            (value for value in target.configuration.get("topics", []) if value.get("name") == topic_name),
            {},
        )

    kafka_setting_rows = (
        ("Consumer fetch.min.bytes", lambda topic: bytes_value((topic.get("consumer") or {}).get("fetch_min_bytes"))),
        (
            "Consumer fetch.max.wait.ms",
            lambda topic: (
                "—" if (topic.get("consumer") or {}).get("fetch_max_wait_ms") is None
                else number((topic.get("consumer") or {}).get("fetch_max_wait_ms"), 0) + " ms"
            ),
        ),
        ("Consumer max.poll.records", lambda topic: number((topic.get("consumer") or {}).get("max_poll_records"), 0)),
        (
            "Load producer linger.ms",
            lambda topic: (
                "—" if (topic.get("producer") or {}).get("linger_ms") is None
                else number((topic.get("producer") or {}).get("linger_ms"), 0) + " ms"
            ),
        ),
        ("Load producer batch.size", lambda topic: bytes_value((topic.get("producer") or {}).get("batch_size"))),
        ("Load producer compression.type", lambda topic: escaped((topic.get("producer") or {}).get("compression_type"))),
        ("Load producer buffer.memory", lambda topic: bytes_value((topic.get("producer") or {}).get("buffer_memory"))),
    )
    warmup_profiles = {
        topic_name: [
            escaped(target.warmup.get("settings", {}).get(WARMUP_PROFILE_KEYS.get(topic_name)))
            if target.configuration.get("profile") in ckc_profiles and target.warmup.get("enabled")
            else "—"
            for target in targets
        ]
        for topic_name in configured_topics
    }
    shared_warmup_profile = len(warmup_profiles) > 1 and len({
        tuple(values) for values in warmup_profiles.values()
    }) == 1

    section("Topics configuration")
    shared_kafka_settings: set[str] = set()
    if configured_topics:
        first_topic = next(iter(configured_topics))
        for label, formatter in kafka_setting_rows:
            per_target = [
                [formatter(configured_topic(target, topic_name)) for topic_name in configured_topics]
                for target in targets
            ]
            if all(values and len(set(values)) == 1 for values in per_target):
                shared_kafka_settings.add(label)
        if shared_kafka_settings or shared_warmup_profile:
            subsection("Shared topic settings" if shared_warmup_profile else "Shared Kafka client settings")
            for label, formatter in kafka_setting_rows:
                if label in shared_kafka_settings:
                    row(label, [formatter(configured_topic(target, first_topic)) for target in targets])
            if shared_warmup_profile:
                row("Warm-up load profile", warmup_profiles[first_topic], show_empty=True)

    def ordering_violation_count(data: dict[str, Any], order: str) -> int | None:
        ordering = data.get("ordering") if isinstance(data.get("ordering"), dict) else {}
        counters = ordering.get(order)
        return counters.get("out_of_order") if isinstance(counters, dict) else None

    def ordering_violation_rows(
        topic: str, values: list[dict[str, Any]], *, summary: bool = False, window: bool = False,
    ) -> None:
        contracts = [target_topic_contract(target, topic) for target in targets]
        for guarantee, audit_key in (("per_key", "by_key"), ("per_partition", "by_partition")):
            if not any(contract.get("ordering") == guarantee for contract in contracts):
                continue
            cells = []
            for target, contract, value in zip(targets, contracts, values, strict=True):
                count = ordering_violation_count(value, audit_key) if contract.get("ordering") == guarantee else None
                cell = audit_count(count)
                if window and count:
                    full_count = ordering_violation_count(target.topic_evidence.get(topic) or {}, audit_key)
                    if full_count is not None and count > full_count:
                        cell += '<br><span class="delta">exceeds full-run audit count</span>'
                cells.append(cell)
            label = f"{guarantee.replace('_', '-')} ordering violations"
            row(
                label if summary else label.capitalize(),
                cells,
                "audit",
                show_empty=summary,
                topic=topic if summary else None,
            )

    for topic_name, kafka_topic in configured_topics.items():
        kafka_topic = kafka_topic or topic_name
        topic_subsection(str(kafka_topic))
        modes = [configured_topic(target, topic_name).get("processing_mode") for target in targets]
        declared = topic_contract(str(kafka_topic))
        mode_labels = {
            "AT_LEAST_ONCE_KEY_ORDERING": "At least once",
            "AT_LEAST_ONCE_PARTITION_ORDERING": "At least once",
            "AT_LEAST_ONCE_NO_ORDERING": "At least once",
            "AT_LEAST_ONCE_UNORDERED": "At least once",
            "FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY": "Freshness first · replace pending records by key",
            "FRESHNESS_FIRST_DROP_OLDEST": "Freshness first · drop oldest",
            "HARDCODED_FRESHNESS_FIRST_DROP_EXPIRED": "Freshness first · drop expired",
        }
        ordering_labels = {
            "AT_LEAST_ONCE_KEY_ORDERING": "By key",
            "AT_LEAST_ONCE_PARTITION_ORDERING": "By partition",
            "AT_LEAST_ONCE_NO_ORDERING": "Unordered",
            "AT_LEAST_ONCE_UNORDERED": "Unordered",
        }
        declared_mode = "Freshness first" if declared.get("semantics") == "freshness_first" else (
            "At least once" if declared.get("delivery") == "at_least_once" else None
        )
        declared_order = {"per_key": "By key", "per_partition": "By partition"}.get(declared.get("ordering"))
        row("Processing mode", [
            escaped(mode_labels.get(mode, str(mode).lower().replace("_", "-")) if mode else declared_mode)
            for mode in modes
        ])
        row("Ordering", [
            escaped(ordering_labels.get(mode, declared_order)) for mode in modes
        ])
        row("Partitions", [number(configured_topic(target, topic_name).get("partitions"), 0) for target in targets])
        row("Poll/listener concurrency", [number(configured_topic(target, topic_name).get("pollers"), 0) for target in targets])
        row(
            "Dedicated processing workers",
            [
                number(configured_topic(target, topic_name).get("workers"), 0)
                if target.configuration.get("dedicated_processing_workers")
                else "—"
                for target in targets
            ],
        )
        row(
            "Processing queue capacity",
            [
                number(configured_topic(target, topic_name).get("queue_capacity"), 0)
                if target.configuration.get("dedicated_processing_workers")
                else "—"
                for target in targets
            ],
        )
        row(
            "Planned average handling time",
            [
                "—" if configured_topic(target, topic_name).get("planning_latency_ms") is None
                else number(configured_topic(target, topic_name).get("planning_latency_ms"), 0) + " ms"
                for target in targets
            ],
        )
        for label, formatter in kafka_setting_rows:
            if label not in shared_kafka_settings:
                row(label, [formatter(configured_topic(target, topic_name)) for target in targets])
        if not shared_warmup_profile:
            row("Warm-up load profile", warmup_profiles[topic_name], show_empty=True)

    measurement_windows = report.test_definition.get("measurement_windows")
    if not isinstance(measurement_windows, list):
        measurement_windows = []
    window_keys = ("name", "start_seconds", "duration_seconds")
    windows_by_key = {
        tuple(window.get(key) for key in window_keys): window
        for window in measurement_windows if isinstance(window, dict)
    }
    for target in targets:
        for window in target.measurement_windows:
            if all(key in window for key in window_keys):
                windows_by_key.setdefault(tuple(window[key] for key in window_keys), window)
    measurement_windows = list(windows_by_key.values())

    def target_window(target: TargetReport, index: int) -> dict[str, Any]:
        window = measurement_windows[index]
        for result in target.measurement_windows:
            if all(result.get(key) == window.get(key) for key in window_keys):
                return result
        if target.measurement_windows:
            return {}
        if index == 0:
            return {
                "delivery": target.window_delivery,
                "topic_evidence": target.window_topic_evidence,
                "measurements": target.window_measurements,
            }
        return {}

    def render_network_counter_rows(counter_values: list[dict[str, Any]]) -> list[str]:
        start_index = len(lines)
        if not any(value.get("status") != "unavailable" for value in counter_values):
            return []
        subsection("Kafka network counters")

        def counter(role: str, field: str) -> list[Any]:
            return [value.get(role, {}).get(field) if isinstance(value.get(role), dict) else None for value in counter_values]

        def bytes_(role: str, field: str) -> list[str]:
            return formatted(counter(role, field), 0, " bytes")

        def packets(role: str, field: str) -> list[str]:
            return formatted(counter(role, field), 0, " packets")

        def traffic_rows(role: str, denominator: str, message_label: str) -> None:
            nested_subsection(role.capitalize())
            if role == "producer":
                row("Acknowledged published messages", formatted(counter(role, "published_messages"), 0, ""), "prometheus")
            elif role == "consumer":
                labels = {"ckc_polled": "CKC poll records", "processed_plus_dropped": "Processed + dropped records"}
                row("Consumer normalization denominator", [labels.get(str(value.get("consumer", {}).get("denominator_source") or ""), "—") if isinstance(value.get("consumer"), dict) else "—" for value in counter_values], "prometheus")
                row("Consumer records used for normalization", formatted(counter(role, "consumer_records"), 0, ""), "prometheus")
            else:
                row("Published messages", formatted(counter(role, "published_messages"), 0, ""), "audit")
                row("Consumer records used for normalization", formatted(counter(role, "consumer_records"), 0, ""), "prometheus")
            for label, field, formatter in (("RX bytes", "rx_bytes", bytes_), ("TX bytes", "tx_bytes", bytes_), ("Total bytes", "total_bytes", bytes_), ("RX packets", "rx_packets", packets), ("TX packets", "tx_packets", packets), ("Total packets", "total_packets", packets)):
                row(label, formatter(role, field), "network")
            row(f"RX bytes per {message_label}", compared(counter(role, "rx_bytes_per_message"), 0, " bytes/msg"), "audit-network")
            row(f"TX bytes per {message_label}", compared(counter(role, "tx_bytes_per_message"), 0, " bytes/msg"), "audit-network")
            row(f"Total bytes per {message_label}", compared(counter(role, "bytes_per_message"), 0, " bytes/msg"), "audit-network")

        traffic_rows("producer", "published_messages", "published message")
        traffic_rows("consumer", "consumer_records", "consumer record")
        traffic_rows("total", "", "message")
        row("Unusable reason", [str(value.get("reason") or "—") for value in counter_values], "audit")
        return lines[start_index:]

    network_counter_start = len(lines)
    network_counter_rows = render_network_counter_rows([target.network_counters for target in targets])
    del lines[network_counter_start:]

    lines.extend(["</tbody></table>", ""])
    if all_autoscalers:
        lines.extend(["<details>", "<summary>Autoscaling details</summary>"])
        for target, group in zip(targets, target_autoscalers):
            if not group:
                continue
            lines.append(f"<p><strong>{escaped(target.name)}</strong></p>")
            for autoscaler in group:
                if autoscaler.workload:
                    lines.append(f"<p><strong>{escaped(autoscaler.workload)}</strong></p>")
                lines.extend(render_autoscaling_details(
                    autoscaler, metrics_server=is_internal_lab or environment_label in {"INTERNAL-LAB", "AWS"},
                ))
        lines.extend(["</details>", ""])

    lines.extend([
        "Kafka client settings show effective values after shared defaults and per-topic overrides.",
        "",
    ])
    configuration_block = list(lines)
    configuration_rendering = False
    environment_class = {"AWS": " env-aws", "BARE METAL": " env-local", "INTERNAL-LAB": " env-local"}.get(
        environment_label, "",
    )
    execution_class = {
        "COMPLETED": " execution-complete", "INCOMPLETE": " execution-problem", "FAILED": " execution-problem",
    }.get(report.execution_status, "")
    generated = report_instant(report.generated_at)
    run_id = re.sub(r"^(\d{8}T\d{4})\d{2}Z$", r"\1Z", report.experiment_set_id)
    metadata = (
        ("Experiment ID", report.name),
        ("Run ID", run_id),
        ("Environment", environment.get("environment")),
        ("Execution", execution_time(report)),
        ("Duration", execution_duration(report.duration_seconds)),
        ("Generated", f"{generated:%Y-%m-%d %H:%M:%S} UTC" if generated else report.generated_at),
        ("Report generator", f"v{REPORT_GENERATOR_VERSION}"),
    )
    lines = [
        report_styles,
        "",
        '<header class="report-header">',
        '<p class="report-label">CKC Lab · Experiment Report</p>',
        f"<h1>{escaped(report.full_name or report.name)}</h1>",
        '<p class="report-badges">',
        f'<span class="report-badge{environment_class}">{escaped(environment_label)}</span>',
        f'<span class="report-badge{execution_class}">{escaped(report.execution_status)}</span>',
        "</p>",
        '<dl class="report-metadata">',
        *(f"<div><dt>{label}</dt><dd>{escaped(value)}</dd></div>" for label, value in metadata),
        "</dl>",
        "</header>",
        "",
        "## Experiment goal",
        "",
        escaped(report.description),
        "",
        "## Experiment conditions",
        "",
        *provenance_block(report),
        "### Environment",
        "",
        *environment_block,
        "",
        *configuration_block,
        *downstream_table,
        "### Planned load and experiment stages",
        "",
        "![Load profile](load-profile.svg)",
        "",
        *e2e_targets,
        "## Results",
        "",
        "### Highlights",
        "",
        "N/A means the available delivery evidence or processing contract does not allow exact classification; historical results use the audit closing boundary.",
        "",
        '<table class="comparison">',
        "<thead><tr><th></th>" + "".join(
            f'<th>{"Baseline<br>" if len(targets) > 1 and index == 0 else ""}<span class="target-name">{escaped(target.name)}</span></th>'
            for index, target in enumerate(targets)
        ) + "</tr></thead>",
        "<tbody>",
    ]
    section("Outcome")
    row("Execution status", [escaped(target.execution_status) for target in targets])
    section("Delivery")
    row("Published messages", [number(target.delivery.get("published"), 0) for target in targets], "audit", show_empty=True)
    row("Successfully processed", [number(target.delivery.get("processed"), 0) for target in targets], "audit", show_empty=True)
    row("Lost messages", [delivery_count(target.delivery, "lost_messages") for target in targets], "audit", show_empty=True)
    row("Remaining after drain timeout", [delivery_count(target.delivery, "remaining_after_drain_timeout") for target in targets], "audit", show_empty=True)
    row("Duplicate successful processing", [
        number((target.delivery.get("duplicates") or {}).get("processed"), 0) for target in targets
    ], "audit", show_empty=True)
    row("Processing failures", [number(target.delivery.get("failed"), 0) for target in targets], "audit", show_empty=True)
    for topic in dict.fromkeys([*topics, *topic_contracts]):
        contracts = [target_topic_contract(target, topic) for target in targets]
        values = [target.topic_evidence.get(topic, {}) for target in targets]
        freshness = [contract.get("semantics") == "freshness_first" for contract in contracts]
        if any(freshness):
            row("freshness-first drops · % of all published", dropped_values(
                [value if applies else {} for applies, value in zip(freshness, values, strict=True)],
                published=[target.delivery.get("published") for target in targets],
            ), "audit", topic=topic)
        if any(value.get("missing_terminal") for value in values):
            row("Lost messages", [delivery_count(value, "lost_messages") for value in values], "audit", topic=topic)
            row("Remaining after drain timeout", [delivery_count(value, "remaining_after_drain_timeout") for value in values], "audit", topic=topic)
        ordering_violation_rows(topic, values, summary=True)
    section("End-to-end latency")
    limits = [topic_latency_limits(target.topic_evidence, list(e2e_topics)) for target in targets]
    aggregate_counts = []
    for target, topic_limits in zip(targets, limits, strict=True):
        latency = target.delivery.get("e2e_latency") or {}
        if "assessed" in latency:
            aggregate_counts.append((latency["assessed"], latency.get("exceeded")))
            continue
        distributions = [target.topic_evidence[topic]["e2e_latency"] for topic, _ in topic_limits]
        measured = [
            (count, exceeded) for item in distributions
            if (count := item.get("assessed", item.get("count"))) is not None
            and (exceeded := item.get("exceeded")) is not None
        ]
        if measured:
            aggregate_counts.append((sum(count for count, _ in measured), sum(exceeded for _, exceeded in measured)))
        else:
            aggregate_counts.append((None, None))
    row("Messages above E2E target", slow_message_comparison(aggregate_counts, limits), "audit", show_empty=True)
    rules_by_target = []
    for target, topic_limits, aggregate in zip(targets, limits, aggregate_counts, strict=True):
        canonical = {(tuple(sorted(topic_limits)), aggregate)}
        for topic, limit in topic_limits:
            latency = target.topic_evidence[topic]["e2e_latency"]
            canonical.add((((topic, limit),), (latency.get("assessed", latency.get("count")), latency.get("exceeded"))))
        rules = {}
        for rule in target.latency_sla:
            rule_topics = tuple(sorted(set(rule.topics)))
            counts_for_rule = (rule.measured, rule.exceeded)
            topic_limits_for_rule = tuple((topic, rule.max_ms) for topic in rule_topics)
            if (topic_limits_for_rule, counts_for_rule) not in canonical:
                rules[rule_topics, rule.max_ms] = counts_for_rule
        rules_by_target.append(rules)
    for key in dict.fromkeys(key for rules in rules_by_target for key in rules):
        rule_topics, threshold = key
        names = ", ".join(rule_topics) or "All topics"
        displays = slow_message_comparison(
            [rules.get(key, (None, None)) for rules in rules_by_target], [key] * len(targets),
        )
        row(
            f"Messages above E2E target · {names} · {threshold:,g} ms",
            [display if key in rules else "—" for rules, display in zip(rules_by_target, displays, strict=True)],
            "audit",
        )
    for topic in e2e_topics:
        values = [target.topic_evidence.get(topic, {}) for target in targets]
        if any((value.get("e2e_latency") or {}).get("limit_ms") is not None for value in values):
            row("", topic_slow_message_comparison(values), "audit", topic=topic)
    section("Application CPU budget")
    app_cpu = [(target.full_target_budget.get("application") or {}).get("requested_cpu") for target in targets]
    warmup_brokers = [target.warmup.get("broker_enabled") for target in targets]
    broker_cpu = [
        (target.full_target_budget.get("broker") or {}).get("requested_cpu") if enabled else None
        for target, enabled in zip(targets, warmup_brokers, strict=True)
    ]
    budgets = [
        app + (broker or 0.0) if app is not None and (broker is not None or not enabled) else None
        for app, broker, enabled in zip(app_cpu, broker_cpu, warmup_brokers, strict=True)
    ]
    row("Reserved CPU requests · full target including preparation", compared(
        budgets, 4, " vCPU·h",
        primary_values=[
            f"{total:,.4f} vCPU·h" if total is not None else partial_cpu(app, broker)
            for total, app, broker in zip(budgets, app_cpu, broker_cpu, strict=True)
        ],
    ), "prometheus", show_empty=True)
    if any(warmup_brokers):
        row("Application · reserved CPU", compared(app_cpu, 4, " vCPU·h"), "prometheus", show_empty=True)
        row("Warmup Kafka · reserved CPU (configured)", [
            (f"{value:,.4f} vCPU·h" if value is not None else "unavailable")
            if enabled else "—"
            for enabled, value in zip(warmup_brokers, broker_cpu, strict=True)
        ])

    section("Broker CPU pressure")
    kafka_config = [
        next((item["environment"].get("kafka", kafka) for item in topologies if target.name in item.get("targets", [])), kafka)
        for target in targets
    ]
    capacity = [
        config.get("cpu_limit") or (config.get("brokers") or 0) * (config.get("cpu_limit_per_broker") or 0)
        or (target.measurements.get("kubernetes_broker_cpu_capacity_cores") if config.get("mode") == "kubernetes" else None)
        for config, target in zip(kafka_config, targets, strict=True)
    ]
    fleet_labels = []
    for config, limit in zip(kafka_config, capacity, strict=True):
        labels = []
        if count := config.get("brokers"):
            labels.append(f"{count} {'broker' if str(count) == '1' else 'brokers'}")
        if limit:
            labels.append(f"{limit:g} cores available")
        fleet_labels.append(" · ".join(labels) or "—")
    row("Main Kafka fleet", fleet_labels, show_empty=True)
    for statistic in ("average", "max"):
        used = [
            target.measurements.get(f"{'kubernetes_' if config.get('mode') == 'kubernetes' else ''}broker_cpu_{statistic}_cores")
            if config.get("mode") != "msk" else None
            for target, config in zip(targets, kafka_config, strict=True)
        ]
        relative = [
            target.measurements.get(f"msk_cpu_{statistic}_percent") if config.get("mode") == "msk"
            else 100 * value / limit if value is not None and limit else None
            for target, config, value, limit in zip(targets, kafka_config, used, capacity, strict=True)
        ]
        label = "Average" if statistic == "average" else "Peak"
        row(f"{label} broker CPU", formatted(used, 3, " cores"), "prometheus", show_empty=True)
        row(f"{label} broker CPU · % of capacity", [
            f"{display} · busiest broker" if config.get("mode") == "msk" and display != "—" else display
            for config, display in zip(kafka_config, formatted(relative, 1, "%"), strict=True)
        ], "prometheus", show_empty=True)

    section("Kafka network traffic")
    traffic = [
        target.network_counters if target.network_counters.get("status") == "success" else {}
        for target in targets
    ]

    def kafka_traffic_values(role: str, counter: dict[str, Any], field: str) -> float | None:
        if role != "total":
            return (counter.get(role) or {}).get(field)
        producer = (counter.get("producer") or {}).get(field)
        consumer = (counter.get("consumer") or {}).get(field)
        return producer + consumer if producer is not None and consumer is not None else None

    for field, heading, divisor, digits, suffix in (
        ("total_bytes", "Total traffic", 1024 ** 3, 2, " GiB"),
        ("bytes_per_message", "Bytes per message", 1, 0, " B"),
    ):
        subsection(heading)
        for role in ("producer", "consumer", "total"):
            values = [
                value / divisor if (value := kafka_traffic_values(role, counter, field)) is not None else None
                for counter in traffic
            ]
            displays = formatted(values, digits, suffix)
            if field == "bytes_per_message" and role != "producer":
                cells = matched_comparison(values, [
                    (counter.get("consumer") or {}).get("denominator_source") for counter in traffic
                ], displays)
            else:
                cells = matched_comparison(values, [None] * len(values), displays)
            row(role.capitalize(), cells, "network", show_empty=True)

    cost_evidence = report.cost_evidence
    if cost_evidence:
        section("AWS cost evidence")
        status = str(cost_evidence.get("status") or "unavailable")
        attribution = cost_evidence.get("attribution") if isinstance(cost_evidence.get("attribution"), dict) else {}
        window = cost_evidence.get("requested_session_window") if isinstance(cost_evidence.get("requested_session_window"), dict) else {}
        period = cost_evidence.get("cost_explorer_time_period") if isinstance(cost_evidence.get("cost_explorer_time_period"), dict) else {}
        summary = cost_evidence.get("summary") if isinstance(cost_evidence.get("summary"), dict) else {}
        cost = summary.get("total_unblended_cost")
        currency = summary.get("currency") or "USD"
        same = lambda value: [escaped(value) for _ in targets]
        row("Collection status", same(status))
        row("Attribution", same(f"{attribution.get('tag_key') or '—'}={attribution.get('tag_value') or '—'}"))
        row("Requested session window", same(f"{window.get('start') or '—'} to {window.get('end') or '—'}"))
        row("Cost Explorer period", same(f"{period.get('start') or '—'} to {period.get('end') or '—'} (daily)"))
        if status == "available" and cost is not None:
            row("Attributed unblended cost", same(f"{cost} {currency}"))
            for service in summary.get("services") or []:
                if isinstance(service, dict):
                    row(
                        f"Cost · {service.get('service') or 'Unspecified service'}",
                        same(f"{service.get('unblended_cost') or '0'} {service.get('currency') or currency}"),
                    )
        else:
            row("Availability", same(str(cost_evidence.get("reason") or "Cost data is not available yet.")))
        warmup = cost_evidence.get("warmup_node_estimate")
        if isinstance(warmup, dict):
            section("Dedicated warm-up node cost")
            if warmup.get("status") == "available":
                row("EC2 and EBS estimate", same(f"{warmup['total_estimated_usd']} USD"))
                for charge in warmup["charges"]:
                    row(
                        f"{charge['resource_id']} · {'EC2' if charge['kind'] == 'instances' else 'EBS'}",
                        same(f"{charge['estimated_usd']} USD · {charge['lifetime_seconds']:,.0f} s"),
                    )
                row("Basis", same("Regional on-demand rates through first observed termination or deletion"))
            else:
                row("Availability", same(str(warmup.get("reason") or "Warm-up node estimate unavailable")))

    lines.extend(["</tbody></table>", ""])
    if targets:
        lines.extend(["## Results timeline", ""])
        for index, target in enumerate(targets):
            lines.extend([
                f"### {escaped(target.name)}",
                "",
                f"![Results timeline for {escaped(target.name)}]({timeline_filename(index)})",
                "",
            ])
            if description := drain_description(target):
                lines.extend([description, ""])

    def interval_throughput(
        target: TargetReport, field: str, start: float, end: float | None,
    ) -> tuple[float | None, str]:
        timeline = target.audit_timeline
        if end is None:
            end = timeline.get("observed_until_second")
        if end is None or end <= start:
            return None, "—"
        step = timeline.get("step_seconds") or 1
        weighted_sum = covered = 0.0
        minimum, maximum = math.inf, -math.inf
        for point in timeline.get("points") or []:
            second = point["second"]
            rate = point.get(field)
            overlap = min(second + step, end) - max(second, start)
            if overlap > 0 and rate is not None:
                rate /= step
                minimum = min(minimum, rate)
                maximum = max(maximum, rate)
                weighted_sum += rate * overlap
                covered += overlap
        if not covered:
            return None, "—"
        average = weighted_sum / covered
        display = f"{minimum:,.0f}–{maximum:,.0f} msg/s<br>avg {average:,.0f} msg/s"
        if not math.isclose(covered, end - start) or timeline.get("status") in {"PARTIAL", "INCOMPLETE"}:
            return None, display + '<br><span class="delta">partial audit coverage</span>'
        return average, display

    def render_temporal_freshness_rows(values: list[dict[str, Any]]) -> None:
        gap_summaries = [
            (value.get("key_fairness") or {}).get("processed_max_gap_ms") or {}
            for value in values
        ]
        if not any(summary.get("count") is not None for summary in gap_summaries):
            return
        histograms = [normalized_histogram(summary.get("histogram_ms")) for summary in gap_summaries]
        periods = [
            target.test_definition.get("telemetry_publish_interval_seconds")
            for target in targets
        ]
        shared_period = next(
            (float(value) for value in periods if value not in (None, "")),
            None,
        )
        thresholds = adaptive_freshness_thresholds(histograms, shared_period)
        nested_subsection("Temporal freshness")
        row(
            "Publication period",
            ["unavailable" if value in (None, "") else number(value, 0) + " s" for value in periods],
        )
        row("Total keys", [number((value.get("key_fairness") or {}).get("keys"), 0) for value in values], "audit")
        row("Keys with completed gaps", [number(summary.get("count"), 0) for summary in gap_summaries], "audit")
        if thresholds:
            for threshold in thresholds:
                row(
                    f"Maximum completed gap > {threshold} s",
                    [
                        number(freshness_count_over(histogram, threshold), 0)
                        if histogram or summary.get("count") == 0 else "—"
                        for histogram, summary in zip(histograms, gap_summaries, strict=True)
                    ],
                    "audit",
                )
        else:
            row("Adaptive thresholds", ["unavailable" for _target in targets])

    def compact_topic_results(evidence: list[dict[str, Any]], *, window: bool) -> None:
        available = {topic for item in evidence for topic in item}
        diagnostic_topics = {topic for target in targets for topic in target.audit_timeline.get("diagnostic_topics") or []}
        for topic in dict.fromkeys([*topics, *sorted(available)]):
            values = [item.get(topic) or {} for item in evidence]
            if not any(
                value.get("published") or value.get("processed") or value.get("dropped") or value.get("e2e_latency")
                for value in values
            ):
                continue
            if topic in diagnostic_topics:
                continue
            topic_subsection(topic, show_target=False)
            row("Published messages", [number(value.get("published"), 0) for value in values], "audit")
            row("Successfully processed", successfully_processed_values(values), "audit")
            row("Lost messages", [delivery_count(value, "lost_messages") for value in values], "audit")
            row("Remaining after drain timeout", [delivery_count(value, "remaining_after_drain_timeout") for value in values], "audit")
            row("Duplicate successful processing", counts([(value.get("duplicates") or {}).get("processed") for value in values]), "audit")
            row("Processing failures", counts([value.get("failed") for value in values]), "audit")
            contracts = [target_topic_contract(target, topic) for target in targets]
            if any(contract.get("semantics") == "freshness_first" for contract in contracts):
                row("Freshness-first drops · % of topic publications", dropped_values([
                    value if contract.get("semantics") == "freshness_first" else {}
                    for value, contract in zip(values, contracts, strict=True)
                ]), "audit")
            ordering_violation_rows(topic, values, window=window)
            distributions = [value.get("e2e_latency") or {} for value in values]
            for percentile in ("p50", "p95", "p99", "p999", "max"):
                latencies = [distribution.get(percentile) for distribution in distributions]
                cells = compared(latencies, 0, " ms")
                for index, (latency, distribution) in enumerate(zip(latencies, distributions, strict=True)):
                    limit = distribution.get("limit_ms")
                    if latency is not None and limit is not None and latency > limit:
                        delay = escaped(format_delay_beyond_target(latency - limit))
                        cells[index] += f'<br><span class="delay-beyond-target">{delay} above target</span>'
                row(f"E2E latency {'p99.9' if percentile == 'p999' else percentile}", cells, "audit")
            if any(topic_latency_limits(item, [topic]) for item in evidence):
                row("Messages above E2E target", topic_slow_message_comparison(values), "audit")
            if any((value.get("dropped") or 0) > 0 for value in values):
                render_temporal_freshness_rows(values)

    def pod_summary(source: str | None, points: dict[float, int], start: float, end: float | None) -> str:
        values = [value for second, value in points.items() if second >= start and (end is None or second < end)]
        if not values:
            return "—"
        summary = f"{min(values):,} / {sum(values) / len(values):,.2f} / {max(values):,}"
        if source == "application_replicas":
            summary += f"<br>{POD_SERIES_SOURCES[source]}"
        return summary

    pod_data = [application_pod_samples(target) for target in targets]
    has_autoscaling = any(autoscalers(target) for target in targets)
    if targets:
        lines.extend([
            "## Measurement windows",
            "",
            "Throughput shows the range and average of observed one-second audit rates. Full-run throughput includes the drain after load. E2E latency follows publications in each window.",
            "",
        ])

        def render_measurement_window(results: list[dict[str, Any]], start: float, end: float | None) -> None:
            lines.extend([
                '<table class="comparison">',
                "<thead><tr><th>Measurement</th>" + "".join(
                    f'<th scope="col">{escaped(target.name)}</th>' for target in targets
                ) + "</tr></thead>",
                "<tbody>",
            ])
            measurements = [result.get("measurements", {}) for result in results]
            evidence = [result.get("topic_evidence", {}) for result in results]
            for field, label in (("published", "Published throughput"), ("processed", "Successfully processed throughput")):
                rates = [
                    interval_throughput(target, field, start, end) if result else (None, "—")
                    for target, result in zip(targets, results, strict=True)
                ]
                averages, displays = zip(*rates)
                row(
                    label,
                    compared(list(averages), 0, " msg/s", lower_is_better=False, primary_values=list(displays)),
                    "audit",
                    show_empty=True,
                )
            subsection("Resource usage")
            if has_autoscaling:
                row("Application pods · min / avg / max", [
                    pod_summary(source, points, start, end) for source, points in pod_data
                ], "prometheus", show_empty=True)
            row("Application CPU average (all pods)", compared([
                value.get("cpu_average_cores") for value in measurements
            ], 3, " cores"), "prometheus")
            row("Application memory average", compared([
                value.get("application_memory_average_mib") for value in measurements
            ], 0, " MiB"), "prometheus")
            compact_topic_results(evidence, window=end is not None)
            lines.extend(["</tbody></table>", ""])

        for window_index, window in enumerate(measurement_windows):
            start = float(window["start_seconds"])
            end = start + float(window["duration_seconds"])
            lines.extend([f"### {escaped(window['name'])} window · {start:g}–{end:g} s", ""])
            if purpose := window.get("description") or window.get("purpose"):
                lines.extend([escaped(purpose), ""])
            render_measurement_window([target_window(target, window_index) for target in targets], start, end)

        lines.extend(["### Full run", ""])
        render_measurement_window([
            {"measurements": target.measurements, "topic_evidence": target.topic_evidence, "timeline": target.audit_timeline}
            for target in targets
        ], 0, None)
        if len(targets) > 1:
            lines.extend(["Window multipliers compare each metric with the first target in the same window.", ""])

    scheduled_network_counters = any(
        isinstance(step, dict) and step.get("type") == "kafka-network-counters"
        for definition, _ in diagnostic_definitions for step in definition.get("diagnostic_steps", [])
    )
    main_legend_index = lines.index("### Highlights")
    lines[main_legend_index:main_legend_index] = [metric_source_legend(lines), ""]
    if not diagnostics and not (diagnostic_steps or (scheduled_network_counters and network_counter_rows)):
        return "\n".join([*lines, *report_methodology()])
    main_lines = lines
    lines = [
        "# Experiment diagnostics", "", f"## {escaped(report.name)}", "",
        "[Main report](report.md)", "", report_styles, "",
    ]
    diagnostics_legend_index = len(lines)
    load_duration = sum(
        float(phase.get("duration_seconds") or 0)
        for phase in report.test_definition.get("load_phases", [])
    )

    lines.extend([
        "## Detailed results",
        "",
        "### Window and full-run tables",
        "",
        '<table class="comparison">',
        "<thead><tr><th></th>" + "".join(
            f'<th>{"Baseline<br>" if len(targets) > 1 and index == 0 else ""}<span class="target-name">{escaped(target.name)}</span></th>'
            for index, target in enumerate(targets)
        ) + "</tr></thead>",
        "<tbody>",
    ])

    def render_interval(
        title: str,
        start: float,
        duration: float,
        deliveries: list[dict[str, Any]],
        measurements: list[dict[str, Any]],
        evidence: list[dict[str, Any]],
        *,
        window: bool = False,
    ) -> None:
        section(title)
        subsection("Run summary")
        row("Planned average publish rate", [number(planned_rate(report, start, duration), 0) + " msg/s" for _target in targets])
        row(
            "Actual producer sent rate",
            formatted(
                [
                    value.get("producer_records_sent_total") / duration
                    if duration and value.get("producer_records_sent_total") is not None else None
                    for value in measurements
                ],
                0,
                " msg/s",
            ),
            "prometheus",
        )
        row(
            "Actual producer acknowledged rate",
            formatted(
                [
                    value.get("producer_records_acked_total") / duration
                    if duration and value.get("producer_records_acked_total") is not None else None
                    for value in measurements
                ],
                0,
                " msg/s",
            ),
            "prometheus",
        )
        row(
            "Producer failures",
            counts([value.get("producer_records_failed_total") for value in measurements]),
            "prometheus",
        )
        row("Processed throughput", compared([value.get("throughput_average_rps") for value in measurements], 0, " msg/s", lower_is_better=False), "prometheus")
        subsection("Application scaling")
        if any(target_uses_hpa(target) for target in targets):
            row("Application replicas minimum", compared([value.get("application_replicas_min") for value in measurements], 0, " pods"), "prometheus")
            row("Application replicas average", compared([value.get("application_replicas_average") for value in measurements], 2, " pods"), "prometheus")
            row("Application replicas maximum", compared([value.get("application_replicas_max") for value in measurements], 0, " pods"), "prometheus")
        else:
            row("Application replicas", [replica_configuration(target) for target in targets])
        if any(target.configuration.get("deployment_mode") == "per_topic" for target in targets):
            for workload in ("order", "batch", "telemetry"):
                label = workload.capitalize()
                row(
                    f"{label} replicas minimum / average / maximum",
                    [
                        " / ".join((
                            number(value.get(f"application_{workload}_replicas_min"), 0),
                            number(value.get(f"application_{workload}_replicas_average"), 2),
                            number(value.get(f"application_{workload}_replicas_max"), 0),
                        )) + " pods"
                        for value in measurements
                    ],
                    "prometheus",
                )
        if any(target_uses_hpa(target) for target in targets):
            row("Configured HPA range", [hpa_configuration(target) for target in targets])
        row("Application pod-hours (measurement window)", compared([value.get("application_pod_hours") for value in measurements], 3, " pod·h"), "prometheus")
        row("Requested application CPU (measurement window)", compared([value.get("application_requested_vcpu_hours") for value in measurements], 3, " vCPU·h"), "prometheus")
        row("Requested application memory (measurement window)", compared([value.get("application_requested_gib_hours") for value in measurements], 3, " GiB·h"), "prometheus")
        if not is_internal_lab:
            row("Application nodes minimum", compared([value.get("application_nodes_min") for value in measurements], 0, " nodes"), "prometheus")
            row("Application nodes average", compared([value.get("application_nodes_average") for value in measurements], 2, " nodes"), "prometheus")
            row("Application nodes maximum", compared([value.get("application_nodes_max") for value in measurements], 0, " nodes"), "prometheus")
        if not is_internal_lab and application_node_group:
            row(
                "Configured application node range",
                [
                    f'{number(application_node_group.get("min_size"), 0)}–'
                    f'{number(application_node_group.get("max_size"), 0)} nodes'
                    for _target in targets
                ],
            )
        if not is_internal_lab:
            row("Application node-hours", compared([value.get("application_node_hours") for value in measurements], 3, " h"), "prometheus")
            row("Support node-hours", compared([value.get("support_node_hours") for value in measurements], 3, " h"), "prometheus")

        subsection("Application resources")
        row("Application pod-hours (interval)", compared([value.get("application_pod_hours") for value in measurements], 3, " pod·h"), "prometheus")
        row("Requested application CPU (interval)", compared([value.get("application_requested_vcpu_hours") for value in measurements], 3, " vCPU·h"), "prometheus")
        row("Requested application memory (interval)", compared([value.get("application_requested_gib_hours") for value in measurements], 3, " GiB·h"), "prometheus")
        row("Application CPU average (all pods)", compared([value.get("cpu_average_cores") for value in measurements], 3, " cores"), "prometheus")
        row("Application memory average", compared([value.get("application_memory_average_mib") for value in measurements], 0, " MiB"), "prometheus")
        row("Measured processing time average", compared([value.get("processing_duration_average_ms") for value in measurements], 1, " ms"), "prometheus")

        subsection("Saturation signals")
        row("Consumer lag maximum", compared([value.get("consumer_lag_max_records") for value in measurements], 0, " records"), "prometheus")
        row("Processing queue utilization maximum", compared([value.get("work_queue_utilization_max_percent") for value in measurements], 1, "%"), "prometheus")
        row("Worker utilization maximum", compared([value.get("worker_utilization_max_percent") for value in measurements], 1, "%"), "prometheus")
        row("Application CPU throttling", compared([value.get("cpu_throttling_seconds_total") for value in measurements], 2, " s"), "prometheus")

        subsection("JVM thread context switches")
        row("Voluntary", compared([value.get("voluntary_context_switches_average_per_second") for value in measurements], 0, " /s"), "prometheus")
        row("Involuntary", compared([value.get("involuntary_context_switches_average_per_second") for value in measurements], 0, " /s"), "prometheus")

        subsection("Network I/O")
        row("Application network receive average¹", compared([value.get("application_network_receive_average_mib_per_second") for value in measurements], 2, " MiB/s"), "prometheus")
        row("Application network transmit average¹", compared([value.get("application_network_transmit_average_mib_per_second") for value in measurements], 2, " MiB/s"), "prometheus")
        row("Load generator network transmit average¹", compared([value.get("load_test_network_transmit_average_mib_per_second") for value in measurements], 2, " MiB/s"), "prometheus")
        row("Stubs network receive average¹", compared([value.get("stubs_network_receive_average_mib_per_second") for value in measurements], 2, " MiB/s"), "prometheus")
        if show_msk_metrics:
            row("MSK ingress average", compared([value.get("msk_ingress_average_mib_per_second") for value in measurements], 2, " MiB/s"), "prometheus")
            row("MSK egress average", compared([value.get("msk_egress_average_mib_per_second") for value in measurements], 2, " MiB/s"), "prometheus")
        if show_elasticache_metrics:
            row("ElastiCache network receive average", compared([value.get("redis_network_receive_average_mib_per_second") for value in measurements], 2, " MiB/s"), "prometheus")
            row("ElastiCache network transmit average", compared([value.get("redis_network_transmit_average_mib_per_second") for value in measurements], 2, " MiB/s"), "prometheus")
        subsection("Support workloads")
        row("Load generator CPU average", compared([value.get("load_test_cpu_average_cores") for value in measurements], 3, " cores"), "prometheus")
        row("Load generator memory average", compared([value.get("load_test_memory_average_mib") for value in measurements], 0, " MiB"), "prometheus")
        row("Stubs CPU average", compared([value.get("stubs_cpu_average_cores") for value in measurements], 3, " cores"), "prometheus")
        row("Stubs memory average", compared([value.get("stubs_memory_average_mib") for value in measurements], 0, " MiB"), "prometheus")
        row("Producer CPU average", compared([value.get("producer_cpu_average_cores") for value in measurements], 3, " cores"), "prometheus")
        row("Producer memory average", compared([value.get("producer_memory_average_mib") for value in measurements], 0, " MiB"), "prometheus")
        row("Producer Kafka buffer utilization maximum", compared([value.get("producer_buffer_utilization_max_percent") for value in measurements], 1, "%"), "prometheus")
        if show_elasticache_metrics:
            subsection("Redis")
            row("ElastiCache engine CPU maximum", compared([value.get("redis_engine_cpu_max_percent") for value in measurements], 1, "%"), "prometheus")
            row("ElastiCache connections maximum", compared([value.get("redis_connections_max") for value in measurements], 0, ""), "prometheus")
            row("ElastiCache evictions", counts([value.get("redis_evictions_total") for value in measurements]), "prometheus")
        available = {name for target_evidence in evidence for name in target_evidence}
        available = {
            topic
            for topic in available
            if any(
                any(
                    (target_evidence.get(topic, {}) or {}).get(field)
                    for field in ("published", "processed", "dropped", "failed", "missing_terminal")
                )
                or bool((target_evidence.get(topic, {}) or {}).get("e2e_latency"))
                for target_evidence in evidence
            )
        }
        interval_topics = [topic for topic in preferred_topics if topic in available]
        interval_topics.extend(sorted(available - set(interval_topics)))
        for topic in interval_topics:
            topic_subsection(topic)
            values = [
                target_evidence.get(topic, {}) if isinstance(target_evidence.get(topic), dict) else {}
                for target_evidence in evidence
            ]
            freshness_first = topic_contract(topic).get("semantics") == "freshness_first"
            row("Published", [number(value.get("published"), 0) for value in values], "audit")
            row("Successfully processed", successfully_processed_values(values), "audit")
            if freshness_first:
                row("Intentionally dropped", dropped_values(values), "audit")
                drop_reason_rows(values)
            row("Failed processing", counts([value.get("failed") for value in values]), "audit")
            row("Lost messages", [delivery_count(value, "lost_messages") for value in values], "audit")
            row("Remaining after drain timeout", [delivery_count(value, "remaining_after_drain_timeout") for value in values], "audit")
            row("Processed duplicates", counts([(value.get("duplicates") or {}).get("processed") for value in values]), "audit")
            optional_plain_count_row(
                "Replay dropped · already processed",
                [replay_drop_reason(value, "already_processed") for value in values],
            )
            optional_plain_count_row(
                "Ownership handoff · reprocessed",
                [lifecycle_handoff_reprocessed(value) for value in values],
            )
            optional_plain_count_row(
                "Replay dropped · freshness policy",
                [freshness_replay_drops(value) for value in values],
            )
            integrity_row("Terminal outcomes without publish", [without_publish_count(value) for value in values])
            integrity_row(
                "Conflicting terminal outcomes",
                [unexpected_terminal_conflicts(value) for value in values],
            )
            ordering_violation_rows(topic, values, window=window)
            for percentile in ("p50", "p95", "p99", "p999", "max"):
                row(f"E2E latency {'p99.9' if percentile == 'p999' else percentile}", compared([(value.get("e2e_latency") or {}).get(percentile) for value in values], 0, " ms"), "audit")
            e2e_compliance_rows(values)
            render_temporal_freshness_rows(values)
    for window_index, window in enumerate(measurement_windows):
        if not isinstance(window, dict):
            continue
        window_start = float(window.get("start_seconds") or 0)
        window_duration = float(window.get("duration_seconds") or 0)
        window_results = [target_window(target, window_index) for target in targets]
        render_interval(
            f"{escaped(window.get('name') or 'Steady-state')} window · {number(window_start, 0)}–{number(window_start + window_duration, 0)} s",
            window_start,
            window_duration,
            [result.get("delivery", {}) for result in window_results],
            [result.get("measurements", {}) for result in window_results],
            [result.get("topic_evidence", {}) for result in window_results],
            window=True,
        )
    if not measurement_windows:
        render_interval(
            f"Full run · {number(load_duration, 0)} s",
            0,
            load_duration,
            [target.delivery for target in targets],
            [target.measurements for target in targets],
            [target.topic_evidence for target in targets],
        )
    else:
        section(f"Full run completion · {number(load_duration, 0)} s")
        subsection("Delivery balance")
        row("Published", [number(target.delivery.get("published"), 0) for target in targets], "audit")
        row("Successfully processed", successfully_processed_values([target.delivery for target in targets]), "audit")
        row("Intentionally dropped", dropped_values([target.delivery for target in targets]), "audit")
        drop_reason_rows([target.delivery for target in targets])
        row("Failed processing", counts([target.delivery.get("failed") for target in targets]), "audit")
        row("Lost messages", [delivery_count(target.delivery, "lost_messages") for target in targets], "audit")
        row("Remaining after drain timeout", [delivery_count(target.delivery, "remaining_after_drain_timeout") for target in targets], "audit")
        optional_plain_count_row(
            "Replay dropped · already processed",
            [replay_drop_reason(target.delivery, "already_processed") for target in targets],
        )
        optional_plain_count_row(
            "Ownership handoff · reprocessed",
            [lifecycle_handoff_reprocessed(target.delivery) for target in targets],
        )
        optional_plain_count_row(
            "Replay dropped · freshness policy",
            [freshness_replay_drops(target.delivery) for target in targets],
        )
        integrity_row(
            "Terminal outcomes without publish",
            [without_publish_count(target.delivery) for target in targets],
        )
        integrity_row(
            "Conflicting terminal outcomes",
            [unexpected_terminal_conflicts(target.delivery) for target in targets],
        )
        subsection("Application requested capacity")
        row("Application pod-hours", compared([target.measurements.get("application_pod_hours") for target in targets], 3, " pod·h"), "prometheus")
        row("Requested application CPU", compared([target.measurements.get("application_requested_vcpu_hours") for target in targets], 3, " vCPU·h"), "prometheus")
        row("Requested application memory", compared([target.measurements.get("application_requested_gib_hours") for target in targets], 3, " GiB·h"), "prometheus")

    if not diagnostics:
        lines = [
            "## Network diagnostics",
            "",
            '<table class="comparison">',
            "<thead><tr><th>Measurement</th>" + "".join(
                f'<th scope="col">{escaped(target.name)}</th>' for target in targets
            ) + "</tr></thead>",
            "<tbody>",
        ]
    has_network_counters = bool(network_counter_rows)
    if has_network_counters or diagnostic_steps:
        section("Network diagnostics")
    if has_network_counters:
        rendered_network_counter_window = False
        for window_index, window in enumerate(measurement_windows):
            if not isinstance(window, dict):
                continue
            window_results = [target_window(target, window_index) for target in targets]
            if any(
                isinstance(result.get("network_counters"), dict)
                and result["network_counters"].get("status") == "success"
                for result in window_results
            ):
                counter_start = float(window.get("start_seconds") or 0)
                counter_end = counter_start + float(window.get("duration_seconds") or 0)
                nested_subsection(
                    f"Kafka network counters · {window.get('name') or 'measurement'} window · "
                    f"{number(counter_start, 0)}–{number(counter_end, 0)} s"
                )
                render_network_counter_rows([
                    result.get("network_counters", {}) if isinstance(result.get("network_counters"), dict) else {}
                    for result in window_results
                ])
                rendered_network_counter_window = True
        if not rendered_network_counter_window:
            nested_subsection("Kafka network counters")
            lines.extend(network_counter_rows)

    def request_metrics(capture_name: str, topic: str, role: str, api_name: str, record_direction: str | None) -> None:
        label = "Consumer fetch" if role == "consumer" else "Producer"
        if record_direction is not None:
            row(
                f"{label} records per {record_direction}",
                formatted(
                    [
                        decoded_records_per_exchange(target, capture_name, topic, role, api_name, record_direction)
                        for target in targets
                    ],
                    2,
                    " records",
                ),
                "capture",
            )
        row(
            f"{label} request rate",
            formatted([kafka_api_rate(target, capture_name, topic, role, api_name) for target in targets], 2, " requests/s"),
            "capture",
        )

    def network_topic_subsection(topic: str) -> None:
        lines.append(
            f'<tr class="nested-subsection"><th colspan="{column_count}">'
            f'<span class="topic-name">{escaped(topic)}</span></th></tr>'
        )

    for step in diagnostic_steps:
        capture_name = str(step["name"])
        step_start = float(step.get("start_seconds") or 0)
        step_duration = float(step.get("duration_seconds") or 0)
        bounds = f" · {number(step_start, 0)}–{number(step_start + step_duration, 0)} s" if step_duration else ""
        nested_subsection(f"{capture_title(capture_name)}{bounds}")
        for topic in capture_topics(capture_name):
            network_topic_subsection(topic)
            row(
                "Message payload average",
                formatted([topic_record_average(target, capture_name, topic, "value_bytes") for target in targets], 0, " bytes/msg"),
                "capture",
            )
            row(
                "Kafka record average before compression",
                formatted([topic_record_average(target, capture_name, topic, "uncompressed_record_bytes") for target in targets], 0, " bytes/msg"),
                "capture",
            )
            row(
                "Messages per Kafka record batch",
                compared(
                    [topic_messages_per_batch(target, capture_name, topic) for target in targets],
                    2,
                    " messages/batch",
                    lower_is_better=False,
                ),
                "capture",
            )
            compression = [topic_compression(target, capture_name, topic) for target in targets]
            row(
                "Batch compression",
                compared(
                    [value[0] for value in compression],
                    1,
                    "%",
                    lower_is_better=False,
                    best_rel_tol=0.0,
                    primary_values=[value[1] for value in compression],
                ),
                "capture",
            )
            request_metrics(capture_name, topic, "producer", "Produce", "request")
            request_metrics(capture_name, topic, "consumer", "Fetch", "response")
            row("Producer wire bytes per message", compared([bytes_per_message(target, capture_name, topic, "producer") for target in targets], 0, " bytes/msg"), "capture")
            row("Consumer wire bytes per message", compared([bytes_per_message(target, capture_name, topic, "consumer") for target in targets], 0, " bytes/msg"), "capture")
            row(
                "Total wire bytes per message",
                compared([
                    None
                    if bytes_per_message(target, capture_name, topic, "producer") is None
                    or bytes_per_message(target, capture_name, topic, "consumer") is None
                    else bytes_per_message(target, capture_name, topic, "producer")
                    + bytes_per_message(target, capture_name, topic, "consumer")
                    for target in targets
                ], 0, " bytes/msg"),
                "capture",
            )
        for bucket, label in (
            ("__multiple_topics__", "Multiple topics"),
            ("__unattributed__", "Unattributed / capture boundary"),
        ):
            if has_topic_bucket(capture_name, bucket):
                nested_subsection(label)
                request_metrics(capture_name, bucket, "producer", "Produce", None)
                request_metrics(capture_name, bucket, "consumer", "Fetch", None)
        nested_subsection("All topics")
        row(
            "Producer wire bytes per message",
            compared([all_topic_bytes_per_message(target, capture_name, "producer") for target in targets], 0, " bytes/msg"),
            "capture",
        )
        row(
            "Consumer wire bytes per message",
            compared([all_topic_bytes_per_message(target, capture_name, "consumer") for target in targets], 0, " bytes/msg"),
            "capture",
        )
        row(
            "Total wire bytes per message",
            compared([
                None
                if all_topic_bytes_per_message(target, capture_name, "producer") is None
                or all_topic_bytes_per_message(target, capture_name, "consumer") is None
                else all_topic_bytes_per_message(target, capture_name, "producer")
                + all_topic_bytes_per_message(target, capture_name, "consumer")
                for target in targets
            ], 0, " bytes/msg"),
            "capture",
        )

    lines.extend([
        "</tbody></table>",
        "",
        "¹ **Network metrics.** Kubernetes rows are total pod-interface rates reported by cAdvisor. They include Kafka, Redis, stubs, monitoring, DNS, and protocol overhead, so they are neither application-payload nor per-destination rates. MSK and ElastiCache rows come from CloudWatch.",
        "",
    ])
    if diagnostic_steps:
        lines.extend([
            "Kafka request metrics are calculated per named packet-capture window from decoded Kafka protocol messages. Single-topic Produce and Fetch exchanges are attributed exactly. Empty incremental Fetch exchanges inherit a topic only when their TCP stream is unambiguous; genuine multi-topic and remaining unattributed exchanges are reported separately. Rates use the scheduled capture duration. Fetch records are carried by responses, while Produce records are carried by requests. Captures can begin or end with an exchange in flight, so request and response counts may differ at window boundaries.",
            "",
            "Wire traffic is a rounded estimate from each scheduled packet-capture window. Message payload and pre-compression Kafka record sizes are producer-capture averages over decoded records. Messages per Kafka record batch divides the producer batch record count by decoded topic batches; batch compression compares compressed and uncompressed record bytes without the batch header. Wire totals include Kafka requests and responses, shared protocol traffic, TCP/IP headers, acknowledgements, and retransmissions. Shared bytes without a topic identity are allocated by decoded record-batch size. Producer estimates can differ across targets because Kafka batches records separately for each partition and the targets use different partition counts.",
            "",
        ])
    if not diagnostics:
        main_lines[main_legend_index] = metric_source_legend([*main_lines, *lines])
        return "\n".join([*main_lines, *lines, *report_methodology()])
    lines[diagnostics_legend_index:diagnostics_legend_index] = [metric_source_legend(lines), ""]
    lines.extend(render_warmup_and_resources(targets))
    lines.extend([
        "## Methodology and artifacts",
        "",
        "### Calculation notes",
        "",
        "Percentages use the population named in each row: delivery percentages use uniquely published messages, while E2E target comparisons use successfully processed messages with a valid E2E latency measurement.",
        "",
        "Measurement-window audit results use publication cohorts selected by the publication audit timestamp. Later terminal outcomes stay attached to those cohorts. Prometheus rows use the corresponding wall-clock interval.",
        "",
        "Temporal freshness is calculated per key from consecutive successful terminal outcomes whose publications belong to the same audit cohort. Leading and trailing unfinished gaps are excluded. Shared thresholds are selected automatically from the worst normalized target envelope at the 50th, 80th, 95th, and 99th percentiles, rounded to readable seconds; empty and duplicate rows are omitted.",
        "",
        "A dash means the setting is not applicable or was not configured. `unavailable` means the report expected measured evidence but the required samples or audit distribution were absent.",
        "",
        "Every diagnostic subsection uses its own named measurement window. Compare diagnostic totals within the same window.",
        "",
    ])
    def has_rows_before_next_subsection(index: int) -> bool:
        for candidate in lines[index + 1:]:
            if candidate.startswith('<tr class="section"') or candidate.startswith('<tr class="subsection"'):
                return False
            if candidate == "</tbody></table>":
                return False
            if candidate.startswith('<tr><th scope="row"'):
                return True
        return False

    lines = [
        line
        for index, line in enumerate(lines)
        if not (
            line.startswith('<tr class="subsection"')
            and not has_rows_before_next_subsection(index)
        )
    ]
    return "\n".join(lines)
