from __future__ import annotations

import math
from collections import deque
from collections.abc import Callable, Iterable
from typing import Any

from .model import ExperimentReport, TargetReport
from .prometheus import report_time_series_step
from .svg import esc, horizontal_tick_seconds, nice_step, svg_document
from .theme import TOPIC_PALETTE, topic_palette


THROUGHPUT_WINDOW_SECONDS = 15
PUBLISHED = "#1d4ed8"
PROCESSED = "#047857"
REPLICAS = "#7e22ce"
CHAOS = "#a21caf"
THRESHOLD = "#b91c1c"
CHAOS_COLORS = {
    "Applied": CHAOS, "Recovered": "#047857", "Failed": "#b91c1c",
    "Unconfirmed": "#64748b",
}


def timeline_filename(index: int) -> str:
    return f"results-timeline-{index + 1}.svg"


def series_path(
    points: Iterable[tuple[float, float | None]],
    x: Callable[[float], float],
    y: Callable[[float], float],
    *,
    step: float,
    stepped: bool = False,
) -> str:
    commands = []
    previous = None
    for second, value in points:
        if value is None or not math.isfinite(value):
            previous = None
            continue
        px, py = x(second), y(value)
        if previous is None or second - previous > step + 0.001:
            commands.append(f"M{px:.2f},{py:.2f}h0.01")
        elif stepped:
            commands.append(f"H{px:.2f}V{py:.2f}")
        else:
            commands.append(f"L{px:.2f},{py:.2f}")
        previous = second
    return "".join(commands)


def topic_timeline(target: TargetReport, topic: str) -> dict[str, Any]:
    return target.topic_evidence.get(topic, {}).get("timeline") or {}


def smooth_flow(points: list[dict[str, Any]], key: str) -> list[tuple[int, float | None]]:
    window: deque[float] = deque()
    total = 0.0
    previous = None
    result = []
    for point in points:
        second, value = point["second"], point.get(key)
        if previous is None or second != previous + 1 or value is None:
            window.clear()
            total = 0.0
        previous = second
        if value is None:
            result.append((second, None))
            continue
        if len(window) == THROUGHPUT_WINDOW_SECONDS:
            total -= window.popleft()
        window.append(value)
        total += value
        result.append((second, total / len(window)))
    return result


def chaos_events(target: TargetReport) -> list[tuple[float, str, str]]:
    attempts = {}
    markers = []
    for event in target.events:
        at = event.get("at_seconds")
        if event.get("source") != "chaos" or at is None or not event.get("timestamp"):
            continue
        if event.get("type") in {"delay", "sequence"}:
            continue
        details = event.get("details") or {}
        title = event.get("title") or event.get("type") or "Chaos action"
        key = (title, *(details.get(field) for field in (
            "phase", "scheduledAtSeconds", "sequence", "iteration", "step",
        )))
        status = event.get("status")
        if status == "started":
            attempts[key] = at
        elif status in {"completed", "success", "failed", "interrupted"}:
            start = attempts.pop(key, at)
            if status in {"failed", "interrupted"}:
                error = event.get("error")
                markers.append((start, "Failed" if status == "failed" else "Unconfirmed",
                                f"{title} · {error}" if error else title))
            else:
                phase = details.get("phase")
                markers.append((start, "Recovered" if phase == "end" else "Applied", title))
                if details.get("sequence") and event.get("type") in {
                    "stubs_degradation", "network_degradation", "service_outage", "service_crash",
                }:
                    markers.append((at, "Recovered", title))
    markers.extend((second, "Unconfirmed", key[0]) for key, second in attempts.items())
    return sorted(markers)


def axis_scale(maximum: float, ticks: int = 3) -> tuple[float, float]:
    step = nice_step(maximum, target_ticks=ticks)
    return max(step, math.ceil(maximum / step) * step), step


def timeline_method(report: ExperimentReport) -> str:
    windows = {
        data["window_seconds"]
        for target in report.targets for topic in TOPIC_PALETTE
        if (data := topic_timeline(target, topic)).get("points") and data.get("window_seconds")
    }
    latency_window = " / ".join(f"{window:g} s" for window in sorted(windows))
    return (
        f"Throughput · {THROUGHPUT_WINDOW_SECONDS} s average"
        f"   |   E2E latency p99{f' · {latency_window} window' if latency_window else ''}"
        " by successful completion time"
    )


def drain_description(target: TargetReport) -> str | None:
    points = target.audit_timeline.get("points", [])
    published = max((point["second"] for point in points if point.get("published")), default=None)
    processed = max((point["second"] for point in points if point.get("processed")), default=None)
    if published is None or processed is None or processed < published:
        return None
    if processed == published:
        return "Last publication and last successful completion were within 1 s."
    return f"Successful processing continued for about {processed - published:,} s after the last publication."


def results_timeline_svgs(report: ExperimentReport) -> dict[str, str]:
    topics = [
        topic for topic in TOPIC_PALETTE
        if any(config.get("topic") == topic for config in report.test_definition.get("load_topics", []))
        or any(
            topic_timeline(target, topic).get("points")
            or any(config.get("kafka_topic") == topic for config in target.configuration.get("topics", []))
            for target in report.targets
        )
    ] or list(TOPIC_PALETTE)
    flows = [
        {key: smooth_flow(target.audit_timeline.get("points", []), key) for key in ("processed", "published")}
        for target in report.targets
    ]
    flow_scale = axis_scale(max(
        (value for flow in flows for series in flow.values() for second, value in series
         if second >= 0 and value is not None),
        default=1,
    ), ticks=5)
    replica_data = [
        (target.time_series.get("application_ready_replicas") or target.time_series.get("application_replicas") or [],
         bool(target.time_series.get("application_ready_replicas")))
        for target in report.targets
    ]
    pod_max = max([1, *(math.ceil(point["value"]) for series, _ in replica_data for point in series)])
    pod_step = max(1, math.ceil(nice_step(pod_max, target_ticks=4)))
    pod_scale = (math.ceil(pod_max / pod_step) * pod_step, pod_step)
    topic_scales = {}
    for topic in topics:
        timelines = [topic_timeline(target, topic) for target in report.targets]
        topic_scales[topic] = axis_scale(max([
            1, *(data.get("threshold_ms") or 0 for data in timelines),
            *(point.get("p99_ms") or 0 for data in timelines for point in data.get("points", [])),
        ]) / 1000)
    return {
        timeline_filename(index): render_target_timeline(
            target, flow, flow_scale, replicas, ready, pod_scale, topic_scales,
        )
        for index, (target, flow, (replicas, ready)) in enumerate(
            zip(report.targets, flows, replica_data, strict=True)
        )
    }


def render_target_timeline(
    target: TargetReport,
    flow: dict[str, list[tuple[int, float | None]]],
    flow_scale: tuple[float, float],
    worker_points: list[dict[str, Any]],
    ready: bool,
    pod_scale: tuple[int, int],
    topic_scales: dict[str, tuple[float, float]],
) -> str:
    width, left, right = 1100, 190, 1010
    flow_top, flow_height = 86, 220
    first_topic = flow_top + flow_height + 27
    bottom = first_topic + 89 * len(topic_scales)
    observed_end = target.audit_timeline.get("observed_until_second")
    if observed_end is None:
        observed_end = max([
            0, *(point["at_seconds"] for point in worker_points),
            *(second + 1 for series in flow.values() for second, _ in series),
            *(point["second"] + 1 for topic in topic_scales
              for point in topic_timeline(target, topic).get("points", [])),
        ])
    total = max(1, observed_end)
    events = [event for event in chaos_events(target) if 0 <= event[0] <= observed_end]
    event_labels = events[:8]
    height = bottom + 43 + 17 * (math.ceil(len(event_labels) / 2) + (len(events) > len(event_labels)))

    def x(second: float) -> float:
        return left + (right - left) * second / total

    def label(px: float, py: float, value: Any, style: str = "axis-label", anchor: str = "start") -> str:
        return f'<text class="{style}" x="{px:.2f}" y="{py:.2f}" text-anchor="{anchor}">{esc(value)}</text>'

    def line(x1: float, y1: float, x2: float, y2: float, color: str, dash: str = "") -> str:
        pattern = f' stroke-dasharray="{dash}"' if dash else ""
        return (
            f'<line x1="{x1:.2f}" y1="{y1:.2f}" x2="{x2:.2f}" y2="{y2:.2f}" '
            f'stroke="{color}"{pattern}/>'
        )

    def trace(path: str, color: str, stroke_width: float = 1.8) -> str:
        return (
            f'<path d="{path}" fill="none" stroke="{color}" stroke-width="{stroke_width}" '
            f'stroke-linecap="round" stroke-linejoin="round"/>'
        )

    def chaos_symbol(px: float, py: float, outcome: str) -> str:
        color = CHAOS_COLORS[outcome]
        if outcome == "Failed":
            return f'<path d="M{px - 4:.2f},{py - 4}l8,8m-8,0l8,-8" stroke="{color}" stroke-width="2"/>'
        fill = color if outcome in {"Applied", "Recovered"} else "white"
        return f'<path d="M{px:.2f},{py - 5}l5,5 -5,5 -5,-5z" fill="{fill}" stroke="{color}"/>'

    body = [f'<rect width="{width}" height="{height}" fill="white" rx="12"/>']
    for px, color, name in (
        (22, PUBLISHED, "Published"), (151, PROCESSED, "Successfully processed"),
        (355, REPLICAS, "Worker pods"), (485, THRESHOLD, "E2E target / p99 above target"),
    ):
        body.extend((trace(f"M{px},23h20", color, 2.2), label(px + 27, 27, name, "legend-label")))

    def grid(top: float, panel_height: float, maximum: float, step: float) -> Callable[[float], float]:
        def y(value: float) -> float:
            return top + panel_height * (1 - value / maximum)

        for index in range(round(maximum / step) + 1):
            value = index * step
            body.append(line(left, y(value), right, y(value), "#e2e8f0"))
            body.append(label(left - 8, y(value) + 4, f"{value:,.4f}".rstrip("0").rstrip("."), anchor="end"))
        return y

    tick = horizontal_tick_seconds(total, right - left)
    ticks = list(range(0, math.floor(total) + 1, tick))
    if total != ticks[-1]:
        if len(ticks) > 1 and total - ticks[-1] < tick * 0.45:
            ticks.pop()
        ticks.append(total)
    for second in ticks:
        body.append(line(x(second), flow_top, x(second), bottom, "#e2e8f0"))
        body.append(label(x(second), bottom + 17, f"{second:,.0f} s", anchor="middle"))
    body.append(line(left, bottom, right, bottom, "#94a3b8"))
    body.append(label((left + right) / 2, bottom + 32, "Elapsed time from target start", anchor="middle"))

    last_publish = max(
        (point["second"] for point in target.audit_timeline.get("points", []) if point.get("published")),
        default=None,
    )
    if events:
        body.append(label(22, 48, "Chaos", "legend-title"))
        outcomes = [status for status in CHAOS_COLORS if any(event[1] == status for event in events)]
        for index, outcome in enumerate(outcomes):
            px = 86 + 110 * index
            body.extend((chaos_symbol(px, 44, outcome), label(px + 11, 48, outcome, "legend-label")))
    y_flow = grid(flow_top, flow_height, *flow_scale)
    body.append(label(22, flow_top + 13, "Throughput", "legend-title"))
    body.append(label(22, flow_top + 31, "msg/s", "legend-label"))
    if last_publish is not None and 0 <= last_publish <= observed_end:
        px = x(last_publish)
        body.extend([
            f'<g data-event="last-publication"><title>Last publication · {last_publish:g} s</title>',
            line(px, flow_top, px, bottom, "#64748b", "4 3"),
            label(px - 4, flow_top - 5, "Last publication", anchor="end"),
            "</g>",
        ])
    for second, outcome, title in events:
        px, py = x(second), flow_top
        body.extend([
            f'<g data-event="{outcome}" data-second="{second:g}"><title>{esc(outcome)} · {esc(title)} · {second:g} s</title>',
            line(px, py, px, bottom, CHAOS_COLORS[outcome], "3 4"),
            chaos_symbol(px, py, outcome),
            "</g>",
        ])
    has_flow = False
    for key, color, weight in (("processed", PROCESSED, 2.0), ("published", PUBLISHED, 2.2)):
        path = series_path(((t, value) for t, value in flow[key] if 0 <= t <= observed_end), x, y_flow, step=1)
        if path:
            has_flow = True
            body.append(f'<g data-series="{key}">{trace(path, color, weight)}</g>')
    if not has_flow:
        body.append(label(left + 10, flow_top + 19, "Audit throughput unavailable", "legend-label"))

    worker_points = [point for point in worker_points if 0 <= point["at_seconds"] <= observed_end]
    if worker_points:
        sample_step = report_time_series_step(target.test_definition.get("load_duration_seconds") or total)
        source = "Ready worker pods · 30 s lookback" if ready else "Observed worker containers · 60 s lookback"
        body.append(label(right, 65, f"{source} · {sample_step} s step", "legend-label", "end"))
        pod_max, pod_step = pod_scale
        for value in range(0, pod_max + 1, pod_step):
            body.append(label(right + 8, flow_top + flow_height * (1 - value / pod_max) + 4, value))
        path = series_path(
            ((point["at_seconds"], point["value"]) for point in worker_points),
            x, lambda value: flow_top + flow_height * (1 - value / pod_max),
            step=sample_step, stepped=True,
        )
        body.append(f'<g data-series="worker-pods">{trace(path, REPLICAS)}</g>')
    else:
        body.append(label(right, 65, "Worker pod history unavailable", "legend-label", "end"))

    for row, (topic, scale) in enumerate(topic_scales.items()):
        panel_top = first_topic + row * 89
        body.append(f'<g data-topic="{esc(topic)}">')
        body.append(label(22, panel_top + 14, topic, "legend-title"))
        body.append(label(22, panel_top + 32, "E2E latency p99 · s", "legend-label"))
        y_latency = grid(panel_top, 65, *scale)
        data = topic_timeline(target, topic)
        for episode in data.get("episodes", []):
            start, end = max(0, episode["start_second"]), min(observed_end, episode["end_second"])
            if end <= start:
                continue
            peak = episode["peak_p99_ms"] / 1000
            body.append(
                f'<rect x="{x(start):.2f}" y="{panel_top}" width="{x(end) - x(start):.2f}" '
                f'height="65" fill="#fee2e2" opacity="0.65"><title>{start:g}–{end:g} s · '
                f'peak p99 {peak:g} s</title></rect>'
            )
            body.append(
                f'<circle cx="{x((start + end) / 2):.2f}" cy="{panel_top}" r="3" fill="{THRESHOLD}">'
                f'<title>p99 above target · {start:g}–{end:g} s</title></circle>'
            )
        threshold = data.get("threshold_ms")
        if threshold is not None:
            value = threshold / 1000
            body.append(line(left, y_latency(value), right, y_latency(value), THRESHOLD, "4 3"))
            body.append(label(right + 8, y_latency(value) + 4, f"Target {value:g} s"))
        path = series_path(
            ((point["second"], None if point.get("p99_ms") is None else point["p99_ms"] / 1000)
             for point in data.get("points", []) if 0 <= point["second"] <= observed_end),
            x, y_latency, step=data.get("step_seconds") or 1,
        )
        if path:
            body.append(trace(path, topic_palette(topic)[2]))
        else:
            message = "Insufficient p99 samples" if data.get("points") else "No topic audit timeline"
            if any(
                config.get("kafka_topic") == topic and config.get("processing_mode") == "DISABLED"
                for config in target.configuration.get("topics", [])
            ):
                message = "Topic processing disabled"
            elif not data.get("points") and target.test_definition.get("load_topics") and all(
                config.get("topic") != topic for config in target.test_definition["load_topics"]
            ):
                message = "No planned traffic for this topic"
            body.append(label(left + 10, panel_top + 24, message, "legend-label"))
        body.append("</g>")

    for index, (second, outcome, title) in enumerate(event_labels):
        px = 27 + 535 * (index % 2)
        py = bottom + 49 + 17 * (index // 2)
        text = f"{second:,.1f} s · {outcome} · {title}"
        body.extend((
            chaos_symbol(px, py - 4, outcome),
            label(px + 12, py, text if len(text) <= 76 else text[:75] + "…", "legend-label"),
        ))
    if len(events) > len(event_labels):
        body.append(label(22, height - 6, f"{len(events) - len(event_labels):,} more markers shown on the axis", "legend-label"))
    return svg_document(width, height, body, "Experiment results timeline")
