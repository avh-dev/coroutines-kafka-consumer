from __future__ import annotations

import math
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from itertools import pairwise
from typing import Any

from .analyze import parse_load_profile
from .latency_distribution import LatencyDistribution, shared_latency_boundaries, target_latency_distribution
from .model import ExperimentReport, TargetReport
from .prometheus import report_time_series_step
from .svg import esc, estimated_text_width, horizontal_tick_seconds, nice_step, svg_document, wrap_svg_label
from .theme import (
    PANEL_BACKGROUND, PANEL_BORDER, PANEL_BORDER_WIDTH, PANEL_RADIUS, PLOT_BACKGROUND, PLOT_GRID,
    TEXT_PRIMARY, TEXT_SECONDARY, TOPIC_PALETTE, topic_line_color, topic_palette,
)


THROUGHPUT_WINDOW_SECONDS = 20
FLOW_SIMPLIFICATION_PX = 1.0
PROCESSED_STROKE_WIDTH = 2.25
PUBLISHED_STROKE_WIDTH = 1.45
PROCESSED_FILL = "#e3f3e8"
ABOVE_SLA_FILL = "#e79494"
PUBLISHED = "#1d4ed8"
PROCESSED = "#047857"
REPLICAS = "#9a4a14"
E2E_TARGET = "#b91c1c"
PANEL_FONT_SIZE = 22
LABEL_FONT_SIZE = 15
SECTION_GAP = 16
PANEL_PADDING = 24
HEADER_BASELINE = 36
HEADER_TO_CONTENT = 52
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


def smooth_flow(points: list[tuple[int, float | None]]) -> list[tuple[int, float | None]]:
    window: deque[float] = deque()
    total = 0.0
    previous = None
    result = []
    for second, value in points:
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


def filter_flow_curve(points: list[tuple[int, float | None]]) -> list[tuple[int, float | None]]:
    """Apply a centered binomial filter within contiguous observed seconds."""
    filtered = points.copy()
    for index in range(1, len(points) - 1):
        (left_second, left), (second, value), (right_second, right) = points[index - 1:index + 2]
        if left is None or value is None or right is None:
            continue
        if left_second == second - 1 and right_second == second + 1:
            filtered[index] = (second, (left + 2 * value + right) / 4)
    return filtered


def processed_curve_floor(
    above_target: list[tuple[int, float | None]],
) -> tuple[dict[int, float], set[int]]:
    """Keep the original red area inside the filtered green area."""
    floor = {second: value for second, value in above_target if value is not None and value > 0}
    anchors = set(floor)
    for (first, left), (last, right) in pairwise(above_target):
        if left is None or right is None or not (left or right):
            continue
        anchors.update((first, last))
        for second in range(first + 1, last):
            floor[second] = left + (right - left) * (second - first) / (last - first)
    return floor, anchors


def simplify_flow(
    flow: dict[str, list[tuple[int, float | None]]],
    tolerance: float,
    *,
    anchors: frozenset[int] | set[int] = frozenset(),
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
        elif second in anchors:
            parts.append((start, index, present))
            kept.update((start, index))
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
        {
            key: smooth_flow([(point["second"], point.get(key)) for point in target.audit_timeline.get("points", [])])
            for key in ("processed", "published", "above_sla")
        }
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
    width, panel_inset = 1100, 8
    content_left = panel_inset + PANEL_PADDING
    content_right = width - content_left
    axis_label_width = estimated_text_width(f"{max(flow_scale[0], histogram_scale[0]):,.0f}", LABEL_FONT_SIZE)
    left = max(108, math.ceil(content_left + axis_label_width + SECTION_GAP))
    right = width - 104
    flow_panel_top = panel_inset
    flow_legend_y = flow_panel_top + HEADER_BASELINE + HEADER_TO_CONTENT
    flow_top, flow_height = flow_legend_y + 50, 232
    flow_bottom = flow_top + flow_height
    axis_footer = 64
    flow_panel_bottom = flow_bottom + axis_footer
    latency_panel_top = flow_panel_bottom + SECTION_GAP
    topic_height = 114
    topic_spacing = topic_height + 46
    topic_heading_gap = 11
    first_topic = latency_panel_top + HEADER_BASELINE + HEADER_TO_CONTENT + topic_heading_gap
    topic_tops = {topic: first_topic + row * topic_spacing for row, topic in enumerate(topics)}
    latency_data = {topic: topic_timeline(target, topic) for topic in topics}
    plot_regions = [(flow_top, flow_height), *((top, topic_height) for top in topic_tops.values())]
    bottom = max(top + plot_height for top, plot_height in plot_regions)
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
    events_top = bottom + axis_footer + 25
    latency_panel_bottom = bottom + axis_footer
    if events:
        latency_panel_bottom = events_top + event_rows * 24 + PANEL_PADDING
        if len(events) > len(event_labels):
            latency_panel_bottom += 24

    distribution_top = latency_panel_bottom + SECTION_GAP
    has_distribution = distribution is not None and distribution.assessed > 0
    has_violations = has_distribution and distribution.above_sla > 0
    metric_label_y = distribution_top + HEADER_BASELINE + HEADER_TO_CONTENT
    metric_value_y = metric_label_y + 26
    distribution_divider_y = metric_value_y + 27
    distribution_legend_y = distribution_divider_y + 34
    legend_columns = max(1, min(len(topics), (right - left) // 230))
    legend_column_width = (right - left) / legend_columns
    legend_entries = [
        wrap_svg_label(topic, legend_column_width - 20 - SECTION_GAP, LABEL_FONT_SIZE)
        for topic in topics
    ]
    legend_rows = [legend_entries[index:index + legend_columns] for index in range(0, len(topics), legend_columns)]
    legend_row_heights = [max(map(len, row)) * 20 + 4 for row in legend_rows]
    distribution_plot_top = distribution_legend_y + sum(legend_row_heights) + 24
    distribution_plot_bottom = distribution_plot_top + 176
    if has_violations:
        distribution_bottom = distribution_plot_bottom + 89
    elif has_distribution:
        distribution_bottom = metric_value_y + 65
    else:
        distribution_bottom = metric_label_y + PANEL_PADDING
    height = distribution_bottom + panel_inset
    if bins:
        bar_slot = (right - left) / len(next(iter(bins.values())))
        count_label_width = estimated_text_width(f"{histogram_scale[0]:,.0f}", LABEL_FONT_SIZE)
        count_font_size = min(LABEL_FONT_SIZE, (bar_slot - 6) * LABEL_FONT_SIZE / count_label_width)
    else:
        count_font_size = LABEL_FONT_SIZE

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
    tolerance = FLOW_SIMPLIFICATION_PX * flow_scale[0] / flow_height
    # Retain the original red path, including its original SVG vertices.
    above_target = simplify_flow(visible_flow, tolerance)["above_sla"]
    floor, anchors = processed_curve_floor(above_target)
    filtered_processed = [
        (second, max(value, floor.get(second, value)) if value is not None else None)
        for second, value in filter_flow_curve(visible_flow["processed"])
    ]
    visible_flow = simplify_flow(
        {"processed": filtered_processed, "published": filter_flow_curve(visible_flow["published"])},
        tolerance, anchors=anchors,
    )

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

    badge_size, badge_gap = 18, 6
    swatch_width, swatch_gap = 22, 12

    def panel(name: str, top: int, end: int) -> str:
        return (
            f'<rect data-panel="{name}" x="{panel_inset}" y="{top}" width="{width - 2 * panel_inset}" '
            f'height="{end - top}" rx="{PANEL_RADIUS}" fill="{PANEL_BACKGROUND}" stroke="{PANEL_BORDER}" '
            f'stroke-width="{PANEL_BORDER_WIDTH}"/>'
        )

    def plot_background(top: float, plot_height: float, *, timeline: bool = True) -> str:
        marker = 'data-plot-background="true"' if timeline else 'data-distribution-plot="true"'
        return (
            f'<rect {marker} x="{left}" y="{top}" width="{right - left}" height="{plot_height}" '
            f'rx="4" fill="{PLOT_BACKGROUND}" stroke="{PLOT_GRID}"/>'
        )

    def text_with_source(
        px: float, baseline: float, name: str, style: str, text_width: float, font_size: int, source: str,
    ) -> str:
        letter, meaning = ("A", "Audit records") if source == "audit" else ("P", "Prometheus time series")
        radius = badge_size / 2
        # Noto Sans capitals are about 0.714 em high.
        half_cap_height = 0.714 / 2
        cx = px + text_width + badge_gap + radius
        cy = baseline - font_size * half_cap_height
        letter_baseline = cy + 11 * half_cap_height
        return (
            f'<g data-source-label=""><text class="{style}" x="{px:.2f}" y="{baseline:.2f}" '
            f'textLength="{text_width:.2f}" lengthAdjust="spacingAndGlyphs">{esc(name)}</text>'
            f'<g data-metric-source="{source}"><title>{meaning}</title>'
            f'<circle class="badge-{source}" cx="{cx:.2f}" cy="{cy:.2f}" r="{radius:g}"/>'
            f'{label(cx, letter_baseline, letter, f"source-{source}", "middle")}</g></g>'
        )

    def heading(top: int, title: str, detail: str = "", *, audit_title_advance: float | None = None) -> str:
        py = top + HEADER_BASELINE
        if audit_title_advance is None:
            text = label(content_left, py, title, "panel-title")
        else:
            # Keep the SVG badge gap fixed even when the viewer uses a fallback font.
            title_width = audit_title_advance * PANEL_FONT_SIZE / 22
            text = text_with_source(content_left, py, title, "panel-title", title_width, PANEL_FONT_SIZE, "audit")
        if detail:
            text += label(content_right, py, detail, "legend-label", "end")
        return text

    def series_key(px: float, py: float, key: str, name: str, source: str, text_width: float) -> str:
        if key == "processed":
            swatch = (
                f'<rect x="0" y="-10" width="{swatch_width}" height="10" fill="{PROCESSED_FILL}"/>'
                f'{trace(f"M0,-10h{swatch_width}", PROCESSED, 1.4)}'
            )
        elif key == "above":
            swatch = f'<rect x="0" y="-10" width="{swatch_width}" height="10" rx="2" fill="{ABOVE_SLA_FILL}"/>'
        elif key == "pods":
            swatch = trace(f"M0,-2h{swatch_width / 2:g}v-6h{swatch_width / 2:g}", REPLICAS, 2.2)
        else:
            swatch = trace(f"M0,-5h{swatch_width}", PUBLISHED, 2.2)
        text_x = swatch_width + swatch_gap
        caption = text_with_source(text_x, 0, name, "legend-label throughput-key", text_width, LABEL_FONT_SIZE, source)
        return f'<g data-legend-series="{key}" transform="translate({px:.2f} {py:.2f})">{swatch}{caption}</g>'

    windows = sorted({
        data["window_seconds"] for data in latency_data.values() if data.get("points") and data.get("window_seconds")
    })
    windows_label = " / ".join(f"{window:g} s" for window in windows)
    latency_note = "seconds" + (f" · {windows_label} window" if windows_label else "")
    body = [
        "<style>"
        f".panel-title{{font-size:{PANEL_FONT_SIZE}px;font-weight:600;fill:{TEXT_PRIMARY}}}"
        f".topic-title,.legend-title{{font-size:16px;font-weight:600;fill:{TEXT_PRIMARY}}}"
        f".legend-label,.axis-label{{font-size:{LABEL_FONT_SIZE}px;font-weight:400;fill:{TEXT_SECONDARY}}}"
        '.throughput-key,.panel-title[textLength]{font-family:"Noto Sans",Arial,sans-serif}'
        ".axis-label,.metric-value,.bar-count{font-variant-numeric:tabular-nums}"
        ".source-audit,.source-prometheus{font-size:11px;font-weight:700}"
        ".source-audit{fill:#1d4ed8}.source-prometheus{fill:#c2410c}"
        ".badge-audit{fill:#eff6ff;stroke:#93c5fd}.badge-prometheus{fill:#fff7ed;stroke:#fdba74}"
        ".metric-value{font-size:21px;font-weight:600}"
        f".target-within{{fill:{PROCESSED}}}.target-above{{fill:{ABOVE_SLA}}}"
        f".bar-count{{font-size:{count_font_size:.1f}px;font-weight:500;fill:{TEXT_PRIMARY}}}"
        "</style>",
        panel("throughput", flow_panel_top, flow_panel_bottom),
        panel("latency", latency_panel_top, latency_panel_bottom),
        heading(flow_panel_top, "Throughput & E2E target", f"{THROUGHPUT_WINDOW_SECONDS} s average · 3-point curve filter"),
        heading(latency_panel_top, "P99 end-to-end latency", latency_note, audit_title_advance=251.35),
        label(left - 10, flow_top - 16, "msg/s", "legend-label", "end"),
    ]
    has_above = any(value is not None for _, value in flow["above_sla"])
    above_label = "Above E2E target" if has_above else "Above E2E target unavailable"
    # Natural Noto Sans advances at 15 px, scaled with the label size. SVG fits any fallback font.
    legend = (
        ("published", "Published", "audit", 69.45),
        ("processed", "Successfully processed", "audit", 160.36),
        ("above", above_label, "audit", 119.70 if has_above else 204.30),
        ("pods", "Application pods", "prometheus", 117.63),
    )
    text_widths = [advance * LABEL_FONT_SIZE / 15 for *_, advance in legend]
    key_insets = swatch_width + swatch_gap + badge_gap + badge_size
    group_gap = (right - left - sum(text_widths) - len(legend) * key_insets) / (len(legend) - 1)
    entry_x = left
    for (key, name, source, _), text_width in zip(legend, text_widths, strict=True):
        body.append(series_key(entry_x, flow_legend_y, key, name, source, text_width))
        entry_x += key_insets + text_width + group_gap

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

        body.append(plot_background(top, plot_height))
        if shade_flow:
            processed = series_path(visible_flow["processed"], x, y, step=math.inf, baseline=y(0))
            if processed:
                body.append(f'<path data-area="processed" d="{processed}" fill="{PROCESSED_FILL}"/>')
            if any(value is not None and value > 0 for _, value in above_target):
                path = series_path(above_target, x, y, step=math.inf, baseline=y(0))
                body.append(f'<path data-area="above_sla" d="{path}" fill="{ABOVE_SLA_FILL}"/>')
        for second in ticks:
            px = x(second)
            body.append(line(px, top, px, top + plot_height, PLOT_GRID))
        for index in range(round(maximum / step) + 1):
            value = index * step
            body.append(line(left, y(value), right, y(value), PLOT_GRID))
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
        body.append(label(left, top - topic_heading_gap, topic, "topic-title"))
        if threshold_ms is not None:
            thresholds[topic] = threshold
            body.append(label(right, top - topic_heading_gap, f"E2E target · {threshold:g} s", "legend-label", "end"))
        latency_axes[topic] = grid(top, topic_height, *scale)

    for name, axis_bottom in (("throughput", flow_bottom), ("shared", bottom)):
        body.append(f'<g data-time-axis="{name}">')
        for second in ticks:
            value = f"{second / time_divisor:,.0f}" if time_unit == "min" else f"{second:,.2f}".rstrip("0").rstrip(".")
            body.append(label(x(second), axis_bottom + 24, value, anchor="middle"))
        body.append(label((left + right) / 2, axis_bottom + 45, f"Elapsed time · {time_unit}", anchor="middle"))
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
    for key, color, weight in (
        ("processed", PROCESSED, PROCESSED_STROKE_WIDTH),
        ("published", PUBLISHED, PUBLISHED_STROKE_WIDTH),
    ):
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
        body.append(label(right + 8, flow_top - 17, "pods", "legend-label"))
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
        body.append(label(right, flow_top - 17, "Application pod history unavailable", "legend-label", "end"))

    for topic, data in latency_data.items():
        panel_top = topic_tops[topic]
        y_latency = latency_axes[topic]
        body.append(f'<g data-topic="{esc(topic)}" data-source="audit">')
        if topic in thresholds:
            threshold = thresholds[topic]
            py = y_latency(threshold)
            body.append(line(left, py, right, py, E2E_TARGET, "6 4"))
        step = data.get("step_seconds") or 1
        color = topic_line_color(topic)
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
        body.append(line(content_left, events_top - 19, width - content_left, events_top - 19, PLOT_GRID))
        body.append(label(content_left, events_top, "Chaos · event journal", "legend-title"))
        for index, (second, outcome, title) in enumerate(event_labels):
            px = content_left + (width / 2 - 8) * (index % 2)
            py = events_top + 24 + 24 * (index // 2)
            text = f"{second:,.1f} s · {outcome} · {title}"
            if estimated_text_width(text, LABEL_FONT_SIZE) > 486:
                while estimated_text_width(text + "…", LABEL_FONT_SIZE) > 486:
                    text = text[:-1]
                text = text.rstrip() + "…"
            body.extend((chaos_symbol(px + 5, py - 4, outcome), label(px + 17, py, text, "legend-label")))
        if len(events) > len(event_labels):
            body.append(label(
                content_left, events_top + 24 + event_rows * 24,
                f"{len(events) - len(event_labels):,} more markers shown on the timeline", "legend-label",
            ))
    body.extend([
        panel("latency-distribution", distribution_top, distribution_bottom),
        heading(distribution_top, "E2E target exceedance distribution", audit_title_advance=382.12),
    ])
    if not has_distribution:
        message = "Latency distribution unavailable"
        if distribution is not None and target.delivery.get("processed") == 0:
            message = "No successful completions"
        body.append(label(content_left, metric_label_y, message, "legend-label"))
    else:
        above = distribution.above_sla
        within = distribution.assessed - above
        for px, name, count, style in (
            (content_left, "Within E2E target", within, "target-within"),
            (width / 2, "Above E2E target", above, "target-above"),
        ):
            fraction = count / distribution.assessed
            percentage = f"{fraction:.2%}"
            if 0 < fraction < 0.0001:
                percentage = "<0.01%"
            elif 0.9999 < fraction < 1:
                percentage = ">99.99%"
            body.append(label(px, metric_label_y, name, "legend-label"))
            body.append(label(px, metric_value_y, f"{count:,} · {percentage}", f"metric-value {style}"))
        if not has_violations:
            body.append(label(content_left, metric_value_y + 34, "No messages above target", "legend-label"))
    if has_violations:
        totals = [sum(column) for column in zip(*bins.values(), strict=True)]
        chart_top, chart_bottom = distribution_plot_top, distribution_plot_bottom
        chart_height = chart_bottom - chart_top
        scale, step = histogram_scale
        bar_step = (right - left) / len(totals)
        bar_width = min(72, bar_step * 0.7)
        body.append(line(content_left, distribution_divider_y, content_right, distribution_divider_y, PLOT_GRID))
        legend_y = distribution_legend_y
        for row_index, (row, row_height) in enumerate(zip(legend_rows, legend_row_heights, strict=True)):
            for column, lines in enumerate(row):
                topic = topics[row_index * legend_columns + column]
                legend_x = left + legend_column_width * column
                body.append(
                    f'<rect x="{legend_x:.2f}" y="{legend_y - 11}" '
                    f'width="12" height="12" rx="2" fill="{topic_palette(topic)[1]}"/>'
                )
                for line_index, text in enumerate(lines):
                    body.append(label(legend_x + 20, legend_y + 20 * line_index, text, "legend-label"))
            legend_y += row_height
        body.append(label(left - 10, chart_top - 16, "messages", "axis-label", "end"))
        body.append(plot_background(chart_top, chart_height, timeline=False))
        for index in range(math.floor(scale / step) + 1):
            value = index * step
            py = chart_bottom - value * chart_height / scale
            body.append(line(left, py, right, py, PLOT_GRID))
            body.append(label(left - 9, py + 4, f"{value:,.0f}", anchor="end"))
        edges = [0, *boundaries]
        last_nonzero = max(index for index, count in enumerate(totals) if count)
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
            body.append(label(px, py - 7, f"{count:,}" if count else "", "bar-count", "middle"))
            body.append(label(px, chart_bottom + 24, interval, anchor="middle"))
            if index == last_nonzero:
                excess_seconds = distribution.max_excess_ms / 1000
                decimals = 1 if excess_seconds >= 1 else 2 if excess_seconds >= 0.1 else 3
                rounded = f"{excess_seconds:.{decimals}f}".rstrip("0").rstrip(".")
                if excess_seconds < 0.001:
                    rounded = "<0.001"
                maximum = f"(max {rounded} s)"
                half_width = estimated_text_width(maximum, LABEL_FONT_SIZE) / 2
                max_x = min(width - content_left - half_width, max(content_left + half_width, px))
                body.append(label(max_x, chart_bottom + 47, maximum, anchor="middle"))
            body.append("</g>")
        body.append(label((left + right) / 2, chart_bottom + 69, "Latency above E2E target · s", anchor="middle"))

    return svg_document(width, height, body, "Experiment results timeline")
