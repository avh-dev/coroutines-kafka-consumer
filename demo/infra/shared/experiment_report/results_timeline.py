from __future__ import annotations

import math
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any

from .analyze import parse_load_profile
from .latency_distribution import LatencyDistribution, shared_latency_boundaries, target_latency_distribution
from .model import ExperimentReport, TargetReport
from .prometheus import report_time_series_step
from .svg import esc, estimated_text_width, horizontal_tick_seconds, nice_step, svg_document
from .theme import TOPIC_PALETTE, topic_palette


THROUGHPUT_WINDOW_SECONDS = 60
FLOW_SIMPLIFICATION_PX = 1.8
PROCESSED_FILL = "#e3f3e8"
ABOVE_SLA_FILL = "#f9dddd"
PUBLISHED = "#1d4ed8"
PROCESSED = "#047857"
REPLICAS = "#9a4a14"
E2E_TARGET = "#b91c1c"
PANEL_FONT_SIZE = 25
LABEL_FONT_SIZE = 16
CHAOS = "#a21caf"
ABOVE_SLA = "#b91c1c"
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
    baseline: float | None = None,
) -> str:
    commands = []
    previous = None
    for second, value in points:
        if value is None or not math.isfinite(value):
            if previous is not None and baseline is not None:
                commands.append(f"V{baseline:.2f}Z")
            previous = None
            continue
        px, py = x(second), y(value)
        if previous is None or second - previous > step + 0.001:
            if previous is not None and baseline is not None:
                commands.append(f"V{baseline:.2f}Z")
            if baseline is None:
                commands.append(f"M{px:.2f},{py:.2f}h0.01")
            else:
                commands.append(f"M{px:.2f},{baseline:.2f}V{py:.2f}")
        elif stepped:
            commands.append(f"H{px:.2f}V{py:.2f}")
        else:
            commands.append(f"L{px:.2f},{py:.2f}")
        previous = second
    if previous is not None and baseline is not None:
        commands.append(f"V{baseline:.2f}Z")
    return "".join(commands)


def topic_timeline(target: TargetReport, topic: str) -> dict[str, Any]:
    return target.topic_evidence.get(topic, {}).get("timeline") or {}


def smooth_flow(points: list[dict[str, Any]], key: str) -> list[tuple[int, float | None]]:
    window: deque[float | None] = deque()
    total = 0.0
    missing = 0
    previous = None
    result = []
    for point in points:
        second, value = point["second"], point.get(key)
        if previous is None or second != previous + 1:
            window.clear()
            total = 0.0
            missing = 0
        previous = second
        if len(window) == THROUGHPUT_WINDOW_SECONDS:
            expired = window.popleft()
            if expired is None:
                missing -= 1
            else:
                total -= expired
        window.append(value)
        if value is None:
            missing += 1
        else:
            total += value
        result.append((second, None if missing else total / len(window)))
    return result


def simplify_flow(
    flow: dict[str, list[tuple[int, float | None]]], tolerance: float,
) -> dict[str, list[tuple[int, float | None]]]:
    """Use the same vertices for all series so the filled areas keep their ordering."""
    series = list(flow.values())
    kept = set()
    parts = []
    start = None
    previous = None
    for index, row in enumerate(zip(*series, strict=True)):
        second = row[0][0]
        present = tuple(i for i, (_, value) in enumerate(row) if value is not None)
        if previous is None or second != previous[0] + 1 or present != previous[1]:
            if start is not None:
                parts.append((start, index - 1, previous[1]))
                kept.update((start, index - 1))
            start = index
        previous = (second, present)
    if start is not None:
        parts.append((start, len(series[0]) - 1, previous[1]))
        kept.update((start, len(series[0]) - 1))
    while parts:
        first, last, present = parts.pop()
        if last - first < 2 or not present:
            continue
        slopes = [(series[i][last][1] - series[i][first][1]) / (last - first) for i in present]
        worst_error, split = tolerance, None
        for index in range(first + 1, last):
            error = max(
                abs(series[i][index][1] - series[i][first][1] - slope * (index - first))
                for i, slope in zip(present, slopes, strict=True)
            )
            if error > worst_error:
                worst_error, split = error, index
        if split is not None:
            kept.add(split)
            parts.extend(((first, split, present), (split, last, present)))
    indices = sorted(kept)
    return {key: [points[index] for index in indices] for key, points in flow.items()}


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


def drain_description(target: TargetReport) -> str | None:
    points = target.audit_timeline.get("points", [])
    published = max((point["second"] for point in points if point.get("published")), default=None)
    processed = max((point["second"] for point in points if point.get("processed")), default=None)
    if published is None or processed is None or processed < published:
        return None
    if processed == published:
        return "Last publication and last successful completion were within 1 s."
    return f"Successful processing continued for about {processed - published:,} s after the last publication."


@dataclass(frozen=True)
class PodScaleAnchor:
    cooldown_start: float
    pods: int
    published_peak: float


def pod_scale_anchor(
    target: TargetReport,
    shared_phases: list[dict[str, Any]],
    published: list[tuple[int, float | None]],
    worker_points: list[dict[str, Any]],
) -> PodScaleAnchor | None:
    if not published or not worker_points:
        return None
    phases = shared_phases
    if profile := target.test_definition.get("load_profile"):
        try:
            phases = parse_load_profile(profile)
        except ValueError:
            return None
    if not phases:
        return None
    peak_percent = max(max(phase["start_percent"], phase["end_percent"]) for phase in phases)
    cooldown_start = min((
        phase["start_seconds"] for phase in phases
        if phase["start_percent"] == peak_percent and phase["end_percent"] < peak_percent
    ), default=None)
    observed_end = target.audit_timeline.get("observed_until_second")
    if cooldown_start is None or (observed_end is not None and cooldown_start >= observed_end):
        return None

    rates = [(second, rate) for second, rate in published if 0 <= second < cooldown_start and rate is not None]
    if not rates or cooldown_start - rates[-1][0] > 1:
        return None
    peak = max(rate for _, rate in rates)
    duration = target.test_definition.get("load_duration_seconds") or sum(phase["duration_seconds"] for phase in phases)
    step = report_time_series_step(duration)
    sample = max((
        point for point in worker_points if max(0, cooldown_start - step - 1e-6) <= point["at_seconds"] < cooldown_start
    ), key=lambda point: point["at_seconds"], default=None)
    pods = sample["value"] if sample else 0
    if peak <= 0 or pods <= 0 or not float(pods).is_integer():
        return None
    return PodScaleAnchor(cooldown_start, int(pods), peak)


def results_timeline_svgs(report: ExperimentReport) -> dict[str, str]:
    topics = [
        topic for topic in TOPIC_PALETTE
        if any(config.get("topic") == topic for config in report.test_definition.get("load_topics", []))
        or any(
            topic_timeline(target, topic).get("points")
            or (target.topic_evidence.get(topic, {}).get("e2e_latency") or {}).get("count")
            or any(config.get("kafka_topic") == topic for config in target.configuration.get("topics", []))
            for target in report.targets
        )
    ] or list(TOPIC_PALETTE)
    flows = [
        {key: smooth_flow(target.audit_timeline.get("points", []), key) for key in ("processed", "published", "above_sla")}
        for target in report.targets
    ]
    flow_max = max(
        (value for flow in flows for series in flow.values() for second, value in series
         if second >= 0 and value is not None),
        default=1,
    )
    replica_data = [
        (target.time_series.get("application_ready_replicas") or target.time_series.get("application_replicas") or [],
         bool(target.time_series.get("application_ready_replicas")))
        for target in report.targets
    ]
    pod_max = max([1, *(math.ceil(point["value"]) for series, _ in replica_data for point in series)])
    pod_step = max(1, math.ceil(nice_step(pod_max, target_ticks=4)))
    pod_scale = (math.ceil(pod_max / pod_step) * pod_step, pod_step)
    shared_phases = report.test_definition.get("load_phases") or []
    anchors = []
    for target, flow, (replicas, _) in zip(report.targets, flows, replica_data, strict=True):
        anchor = pod_scale_anchor(target, shared_phases, flow["published"], replicas)
        anchors.append(anchor)
        if anchor is not None:
            observed_end = target.audit_timeline.get("observed_until_second")
            visible_max = max(
                point["value"] for point in replicas
                if point["at_seconds"] >= 0 and (observed_end is None or point["at_seconds"] <= observed_end)
            )
            flow_max = max(flow_max, visible_max * anchor.published_peak / anchor.pods)
    flow_scale = axis_scale(flow_max, ticks=5)
    distributions = [target_latency_distribution(target, topics) for target in report.targets]
    boundaries = shared_latency_boundaries(distributions)
    include_tail = bool(boundaries) and any(
        distribution.max_excess_ms > boundaries[-1] for distribution in distributions if distribution
    )
    histogram_bins = [
        distribution.bins(boundaries, include_tail) if distribution else {}
        for distribution in distributions
    ]
    peak_count = max((
        sum(column) for bins in histogram_bins if bins for column in zip(*bins.values(), strict=True)
    ), default=1)
    scale, tick_step = axis_scale(peak_count, ticks=4)
    histogram_scale = (max(1, scale), max(1, tick_step))
    return {
        timeline_filename(index): render_target_timeline(
            target, flow, flow_scale, replicas, ready, pod_scale, anchor, topics, distribution, boundaries, bins, histogram_scale,
        )
        for index, (target, flow, (replicas, ready), anchor, distribution, bins) in enumerate(
            zip(report.targets, flows, replica_data, anchors, distributions, histogram_bins, strict=True)
        )
    }


def render_target_timeline(
    target: TargetReport,
    flow: dict[str, list[tuple[int, float | None]]],
    flow_scale: tuple[float, float],
    worker_points: list[dict[str, Any]],
    ready: bool,
    pod_scale: tuple[int, int],
    pod_anchor: PodScaleAnchor | None,
    topics: list[str],
    distribution: LatencyDistribution | None,
    boundaries: list[int],
    bins: dict[str, list[int]],
    histogram_scale: tuple[float, float],
) -> str:
    width, left, right = 1100, 100, 996
    panel_inset, content_left = 8, 24
    flow_panel_top, flow_top, flow_height = 8, 111, 220
    flow_bottom = flow_top + flow_height
    latency_panel_top = flow_bottom + 30
    topic_height, topic_spacing = 114, 160
    first_topic = latency_panel_top + 80
    topic_tops = {topic: first_topic + row * topic_spacing for row, topic in enumerate(topics)}
    latency_data = {topic: topic_timeline(target, topic) for topic in topics}
    plot_regions = [(flow_top, flow_height), *((top, topic_height) for top in topic_tops.values())]
    bottom = max(top + plot_height for top, plot_height in plot_regions)
    latency_panel_bottom = bottom + 58
    observed_end = target.audit_timeline.get("observed_until_second")
    if observed_end is None:
        observed_end = max([
            0, *(point["at_seconds"] for point in worker_points),
            *(second + 1 for series in flow.values() for second, _ in series),
            *(point["second"] + 1 for data in latency_data.values() for point in data.get("points", [])),
        ])
    total = max(1, observed_end)
    events = [event for event in chaos_events(target) if 0 <= event[0] <= observed_end]
    event_labels = events[:8]
    event_rows = math.ceil(len(event_labels) / 2)
    events_top = latency_panel_bottom + 25
    height = latency_panel_bottom + panel_inset
    if events:
        height = events_top + event_rows * 23 + 16
        if len(events) > len(event_labels):
            height += 23

    distribution_top = height + 12
    has_distribution = distribution is not None and distribution.assessed > 0
    has_violations = has_distribution and distribution.above_sla > 0
    distribution_height = 397 if has_violations else 136 if has_distribution else 84
    height = distribution_top + distribution_height + panel_inset

    # Keep real gaps as explicit breaks while simplifying the shared vertices.
    visible_flow = {}
    for key, series in flow.items():
        visible_flow[key] = []
        previous = None
        for second, value in series:
            if not 0 <= second <= observed_end:
                continue
            if previous is not None and second > previous + 1:
                visible_flow[key].append((previous + 1, None))
            visible_flow[key].append((second, value))
            previous = second
    visible_flow = simplify_flow(visible_flow, FLOW_SIMPLIFICATION_PX * flow_scale[0] / flow_height)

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
            'stroke-linecap="round" stroke-linejoin="round"/>'
        )

    def chaos_symbol(px: float, py: float, outcome: str) -> str:
        color = CHAOS_COLORS[outcome]
        if outcome == "Failed":
            return f'<path d="M{px - 4:.2f},{py - 4}l8,8m-8,0l8,-8" stroke="{color}" stroke-width="2"/>'
        fill = color if outcome in {"Applied", "Recovered"} else "white"
        return f'<path d="M{px:.2f},{py - 5}l5,5 -5,5 -5,-5z" fill="{fill}" stroke="{color}"/>'

    badge_radius, badge_gap = 9, 4

    def source_badge(px: float, py: float, source: str) -> str:
        letter, meaning, fill, border = (
            ("A", "Audit records", "#eff6ff", "#93c5fd") if source == "audit"
            else ("P", "Prometheus", "#fff7ed", "#fdba74")
        )
        return (
            f'<g data-metric-source="{source}"><title>{meaning}</title>'
            f'<circle cx="{px:.2f}" cy="{py:.2f}" r="{badge_radius}" fill="{fill}" stroke="{border}"/>'
            f'{label(px, py + 4, letter, f"source-{source}", "middle")}</g>'
        )

    swatch_width, swatch_gap = 22, 7

    def series_key_width(name: str) -> float:
        return swatch_width + swatch_gap + estimated_text_width(name, LABEL_FONT_SIZE) * 0.94 + badge_gap + 2 * badge_radius

    def series_key(px: float, py: float, name: str, color: str, source: str) -> list[str]:
        name_x = px + swatch_width + swatch_gap
        badge_x = px + series_key_width(name) - badge_radius
        name_width = badge_x - badge_radius - badge_gap - name_x
        return [
            trace(f"M{px:.2f},{py}h{swatch_width}", color, 2.2),
            f'<text class="legend-label" x="{name_x:.2f}" y="{py + 5:.2f}" '
            f'textLength="{name_width:.2f}" lengthAdjust="spacing">{esc(name)}</text>',
            source_badge(badge_x, py, source),
        ]

    body = [
        "<style>"
        f".panel-title{{font-size:{PANEL_FONT_SIZE}px;font-weight:650;fill:#1e3a5f}}"
        ".topic-title{font-size:18px;font-weight:650;fill:#1e3a5f}"
        ".legend-title{font-size:17px;font-weight:600;fill:#1e3a5f}"
        f".legend-label,.axis-label{{font-size:{LABEL_FONT_SIZE}px;fill:#475569}}"
        ".source-audit,.source-prometheus{font-size:12px;font-weight:700}"
        ".source-audit{fill:#1d4ed8}.source-prometheus{fill:#c2410c}"
        ".target-within,.target-above{font-size:18px;font-weight:650}"
        f".target-within{{fill:{PROCESSED}}}.target-above{{fill:{ABOVE_SLA}}}"
        "</style>",
        f'<rect data-panel="throughput" x="{panel_inset}" y="{flow_panel_top}" width="{width - 2 * panel_inset}" '
        f'height="{flow_bottom - flow_panel_top + 16}" rx="12" fill="#edf4fc" stroke="#b5c8e3"/>',
        f'<rect data-panel="latency" x="{panel_inset}" y="{latency_panel_top}" width="{width - 2 * panel_inset}" '
        f'height="{latency_panel_bottom - latency_panel_top}" rx="12" fill="#f0f5f9" stroke="#b5c8e3"/>',
        label(content_left, flow_panel_top + 30, "Throughput & E2E target", "panel-title"),
        label(385, flow_panel_top + 30, f"{THROUGHPUT_WINDOW_SECONDS} s average", "legend-label"),
        label(left - 9, flow_top - 11, "msg/s", "legend-label", "end"),
    ]
    above_label = "Above E2E target" if any(value is not None for _, value in flow["above_sla"]) else "Above E2E target unavailable"
    for px, color, name, source in (
        (left, PUBLISHED, "Published", "audit"),
        (left + series_key_width("Published") + 25, PROCESSED, "Successfully processed", "audit"),
        (left + series_key_width("Published") + series_key_width("Successfully processed") + 50, ABOVE_SLA, above_label, "audit"),
        (right - series_key_width("Application pods"), REPLICAS, "Application pods", "prometheus"),
    ):
        body.extend(series_key(px, flow_panel_top + 63, name, color, source))

    panel_title_y = latency_panel_top + 30
    windows = sorted({
        data["window_seconds"] for data in latency_data.values() if data.get("points") and data.get("window_seconds")
    })
    windows_label = " / ".join(f"{window:g} s" for window in windows)
    latency_note = "seconds" + (f" · {windows_label} window" if windows_label else "")
    latency_title = "P99 end-to-end latency"
    latency_title_end = content_left + estimated_text_width(latency_title, PANEL_FONT_SIZE) * 0.92
    latency_badge_x = latency_title_end + badge_gap + badge_radius
    body.extend([
        label(latency_title_end, panel_title_y, latency_title, "panel-title", "end"),
        source_badge(latency_badge_x, panel_title_y - 7, "audit"),
        label(latency_badge_x + 19, panel_title_y, latency_note, "legend-label"),
    ])
    time_divisor, time_unit = (60, "min") if total >= 300 else (1, "s")
    tick = max(time_divisor, horizontal_tick_seconds(total, right - left))
    ticks = list(range(0, math.floor(total) + 1, tick))
    if total != ticks[-1]:
        same_label = round(total / time_divisor) == round(ticks[-1] / time_divisor)
        if len(ticks) > 1 and (total - ticks[-1] < tick * 0.45 or same_label):
            ticks.pop()
        ticks.append(total)

    def grid(
        top: float, plot_height: float, maximum: float, step: float, *, shade_flow: bool = False,
    ) -> Callable[[float], float]:
        def y(value: float) -> float:
            return top + plot_height * (1 - value / maximum)

        body.append(
            f'<rect data-plot-background="true" x="{left}" y="{top}" width="{right-left}" height="{plot_height}" '
            'rx="3" fill="white" stroke="#dbe5f0"/>'
        )
        if shade_flow:
            for key, fill in (("processed", PROCESSED_FILL), ("above_sla", ABOVE_SLA_FILL)):
                path = series_path(visible_flow[key], x, y, step=math.inf, baseline=y(0))
                if path:
                    body.append(f'<path data-area="{key}" d="{path}" fill="{fill}"/>')
        for second in ticks:
            px = x(second)
            body.append(line(px, top, px, top + plot_height, "#e2e8f0"))
        for index in range(round(maximum / step) + 1):
            value = index * step
            body.append(line(left, y(value), right, y(value), "#e2e8f0"))
            body.append(label(left - 9, y(value) + 5, f"{value:,.4f}".rstrip("0").rstrip("."), anchor="end"))
        return y

    y_flow = grid(flow_top, flow_height, *flow_scale, shade_flow=True)
    latency_axes = {}
    thresholds = {}
    for topic, data in latency_data.items():
        top = topic_tops[topic]
        threshold_ms = data.get("threshold_ms")
        if threshold_ms is None:
            threshold_ms = (target.topic_evidence.get(topic, {}).get("e2e_latency") or {}).get("limit_ms")
        threshold = (threshold_ms or 0) / 1000
        peak = max((
            value / 1000 for point in data.get("points", [])
            if 0 <= point["second"] <= observed_end
            and (value := point.get("p99_ms")) is not None and math.isfinite(value)
        ), default=0)
        scale = axis_scale(max(0.001, peak, threshold * 1.05))
        if threshold_ms is not None:
            thresholds[topic] = threshold
        body.append(label(left, top - 11, topic, "topic-title"))
        latency_axes[topic] = grid(top, topic_height, *scale)

    body.append('<g data-time-axis="shared">')
    for second in ticks:
        value = f"{second / time_divisor:,.0f}" if time_unit == "min" else f"{second:,.2f}".rstrip("0").rstrip(".")
        body.append(label(x(second), bottom + 24, value, anchor="middle"))
    body.append(label((left + right) / 2, bottom + 45, f"Elapsed time · {time_unit}", anchor="middle"))
    body.append("</g>")

    def plot_markers(px: float, color: str, dash: str) -> list[str]:
        return [line(px, top, px, top + plot_height, color, dash) for top, plot_height in plot_regions]

    for second, outcome, title in events:
        px = x(second)
        body.extend([
            f'<g data-event="{outcome}" data-second="{second:g}"><title>{esc(outcome)} · {esc(title)} · {second:g} s</title>',
            *plot_markers(px, CHAOS_COLORS[outcome], "3 4"),
            chaos_symbol(px, flow_top, outcome),
            "</g>",
        ])
    has_flow = False
    for key, color, weight in (("processed", PROCESSED, 3.2), ("above_sla", ABOVE_SLA, 1.8), ("published", PUBLISHED, 1.8)):
        if key == "above_sla" and not any(value is not None and value > 0 for _, value in visible_flow[key]):
            continue
        path = series_path(visible_flow[key], x, y_flow, step=math.inf)
        if path:
            has_flow = True
            body.append(f'<g data-series="{key}" data-source="audit">{trace(path, color, weight)}</g>')
    if not has_flow:
        body.append(label(left + 10, flow_top + 19, "Audit throughput unavailable", "legend-label"))

    worker_points = [point for point in worker_points if 0 <= point["at_seconds"] <= observed_end]
    if worker_points:
        sample_step = report_time_series_step(target.test_definition.get("load_duration_seconds") or total)
        source = "Ready application pods · 30 s lookback" if ready else "Observed application containers · 60 s lookback"
        body.append(label(right + 8, flow_top - 11, "pods", "legend-label"))
        pod_max, pod_step = pod_scale
        if pod_anchor is not None:
            pod_max = flow_scale[0] * pod_anchor.pods / pod_anchor.published_peak
            pod_step = max(1, math.ceil(nice_step(pod_max, target_ticks=5)))
            source += (
                f" · {pod_anchor.pods} pods before {pod_anchor.cooldown_start:g} s align with "
                f"{pod_anchor.published_peak:,.2f} msg/s"
            )

        def y_pods(value: float) -> float:
            return flow_top + flow_height * (1 - value / pod_max)

        ticks = list(range(0, math.floor(pod_max + 1e-9) + 1, pod_step))
        if pod_anchor is not None:
            ticks = [value for value in ticks if abs(y_pods(value) - y_pods(pod_anchor.pods)) >= 19]
            ticks = sorted([*ticks, pod_anchor.pods])
        for value in ticks:
            body.append(label(right + 8, y_pods(value) + 4, value))
        path = series_path(
            ((point["at_seconds"], point["value"]) for point in worker_points),
            x, y_pods,
            step=sample_step, stepped=True,
        )
        body.append(
            '<g data-series="worker-pods" data-source="prometheus">'
            f'<title>{source} · {sample_step} s step</title>{trace(path, REPLICAS)}</g>'
        )
    else:
        body.append(label(right, flow_top - 11, "Application pod history unavailable", "legend-label", "end"))

    for topic, data in latency_data.items():
        panel_top = topic_tops[topic]
        y_latency = latency_axes[topic]
        body.append(f'<g data-topic="{esc(topic)}" data-source="audit">')
        if topic in thresholds:
            threshold = thresholds[topic]
            py = y_latency(threshold)
            body.append(line(left, py, right, py, E2E_TARGET, "6 4"))
            body.append(label(right - 6, py - 5, f"E2E target · {threshold:g} s", anchor="end"))
        step = data.get("step_seconds") or 1
        color = topic_palette(topic)[2]
        path = series_path(
            ((point["second"], None if point.get("p99_ms") is None else point["p99_ms"] / 1000)
             for point in data.get("points", []) if 0 <= point["second"] <= observed_end),
            x, y_latency, step=step,
        )
        if path:
            body.append(trace(path, color))
        if not path:
            message = "Insufficient P99 samples" if data.get("points") else "No topic audit timeline"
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

    if events:
        body.append(label(content_left, events_top, "Chaos · event journal", "legend-title"))
        for index, (second, outcome, title) in enumerate(event_labels):
            px = content_left + 524 * (index % 2)
            py = events_top + 23 + 23 * (index // 2)
            text = f"{second:,.1f} s · {outcome} · {title}"
            if estimated_text_width(text, LABEL_FONT_SIZE) > 486:
                while estimated_text_width(text + "…", LABEL_FONT_SIZE) > 486:
                    text = text[:-1]
                text = text.rstrip() + "…"
            body.extend((chaos_symbol(px + 5, py - 4, outcome), label(px + 17, py, text, "legend-label")))
        if len(events) > len(event_labels):
            body.append(label(
                content_left, events_top + 23 + event_rows * 23,
                f"{len(events) - len(event_labels):,} more markers shown on the timeline", "legend-label",
            ))
    body.extend([
        f'<rect data-panel="latency-distribution" x="{panel_inset}" y="{distribution_top}" '
        f'width="{width - 2 * panel_inset}" height="{distribution_height}" rx="12" fill="#f0f5f9" stroke="#b5c8e3"/>',
        label(content_left, distribution_top + 30, "End-to-end latency distribution", "panel-title"),
        source_badge(content_left + 407, distribution_top + 23, "audit"),
    ])
    if not has_distribution:
        message = "Latency distribution unavailable"
        if distribution is not None and target.delivery.get("processed") == 0:
            message = "No successful completions"
        body.append(label(content_left, distribution_top + 60, message, "legend-label"))
    else:
        above = distribution.above_sla
        within = distribution.assessed - above
        for px, name, count, style in (
            (content_left, "Within E2E target", within, "target-within"),
            (content_left + 248, "Above E2E target", above, "target-above"),
        ):
            fraction = count / distribution.assessed
            percentage = f"{fraction:.2%}"
            if 0 < fraction < 0.0001:
                percentage = "<0.01%"
            elif 0.9999 < fraction < 1:
                percentage = ">99.99%"
            body.append(label(px, distribution_top + 61, name, "legend-title"))
            body.append(label(px, distribution_top + 84, f"{count:,} · {percentage}", style))
        if not has_violations:
            body.append(label(content_left, distribution_top + 114, "No messages above target", "legend-label"))
    if has_violations:
        totals = [sum(column) for column in zip(*bins.values(), strict=True)]
        chart_top, chart_bottom = distribution_top + 134, distribution_top + 310
        chart_height = chart_bottom - chart_top
        scale, step = histogram_scale
        bar_step = (right - left) / len(totals)
        bar_width = min(72, bar_step * 0.7)
        legend_x = right
        for topic in reversed(topics):
            legend_width = estimated_text_width(topic, LABEL_FONT_SIZE) + 35
            legend_x -= legend_width
            body.append(f'<rect x="{legend_x:.2f}" y="{distribution_top + 63}" width="12" height="12" rx="2" fill="{topic_palette(topic)[1]}"/>')
            body.append(label(legend_x + 18, distribution_top + 74, topic, "legend-label"))
        body.append(label(left - 9, chart_top - 13, "messages", "axis-label", "end"))
        body.append(f'<rect x="{left}" y="{chart_top}" width="{right-left}" height="{chart_height}" rx="3" fill="white" stroke="#dbe5f0"/>')
        for index in range(math.floor(scale / step) + 1):
            value = index * step
            py = chart_bottom - value * chart_height / scale
            body.append(line(left, py, right, py, "#e2e8f0"))
            body.append(label(left - 9, py + 4, f"{value:,.0f}", anchor="end"))
        edges = [0, *boundaries]
        last_nonzero = max(index for index, count in enumerate(totals) if count)
        dense = len(totals) > 14
        count_labels = []
        for index, count in enumerate(totals):
            lower = edges[index]
            upper = boundaries[index] if index < len(boundaries) else None
            interval = f"{lower / 1000:g}–{upper / 1000:g}" if upper is not None else f"> {lower / 1000:g}"
            px = left + bar_step * (index + 0.5)
            py = chart_bottom
            body.append(f'<g data-excess-bin="{index}" data-count="{count}">')
            for topic, topic_counts in bins.items():
                segment = topic_counts[index]
                if not segment:
                    continue
                segment_height = segment * chart_height / scale
                py -= segment_height
                body.append(
                    f'<rect x="{px - bar_width / 2:.2f}" y="{py:.2f}" width="{bar_width:.2f}" '
                    f'height="{segment_height:.4f}" fill="{topic_palette(topic)[1]}">'
                    f'<title>{esc(topic)} · {segment:,} messages</title></rect>'
                )
            count_y = py - 7
            count_text = f"{count:,}" if count else ""
            if count:
                half_width = estimated_text_width(count_text, 17) / 2 + 3
                while any(
                    abs(px - other_x) < half_width + other_width and abs(count_y - other_y) < 17
                    for other_x, other_y, other_width in count_labels
                ):
                    count_y -= 17
                if count_y < py - 7:
                    body.append(line(px, count_y + 3, px, py - 2, "#cbd5e1"))
                count_labels.append((px, count_y, half_width))
            body.append(label(px, count_y, count_text, "legend-title", "middle"))
            tick_y = chart_bottom + 20 + (17 if dense and index % 2 else 0)
            body.append(label(px, tick_y, interval, anchor="middle"))
            if index == last_nonzero:
                maximum = f"(max {distribution.max_excess_ms / 1000:g} s)"
                body.append(label(min(right - 53, max(left + 53, px)), chart_bottom + 56, maximum, anchor="middle"))
            body.append("</g>")
        body.append(label((left + right) / 2, chart_bottom + 77, "Latency above E2E target · s", anchor="middle"))

    return svg_document(width, height, body, "Experiment results timeline")
