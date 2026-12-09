from __future__ import annotations

import json
import urllib.parse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from html import escape
from pathlib import Path
from typing import Any


TARGET_COLORS = ("#5794f2", "#73bf69", "#ff9830", "#b877d9", "#f2495c", "#8ab8ff", "#f2cc0c", "#56c9c3")
BADGE_GAP_PX = 6
BADGE_ROW_WIDTH_PX = 960


@dataclass(frozen=True)
class Target:
    name: str
    run_id: str | None
    start: datetime | None
    end: datetime | None
    logs_start: datetime | None


@dataclass(frozen=True)
class ExperimentPanel:
    html: str
    grid_height: int
    annotation_queries: list[dict[str, Any]]
    annotations: list[dict[str, Any]]


def load_json(path: Path) -> dict[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"JSON document must be an object: {path}")
    return value


def parse_instant(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


def floor_minute(value: datetime | None) -> datetime | None:
    return value.astimezone(timezone.utc).replace(second=0, microsecond=0) if value else None


def ceil_minute(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    utc = value.astimezone(timezone.utc)
    rounded = utc.replace(second=0, microsecond=0)
    return rounded if utc == rounded else rounded + timedelta(minutes=1)


def millis_for_url(value: datetime | None) -> str:
    return str(int(value.timestamp() * 1000)) if value else "now"


def dashboard_time_params(start: datetime | None, end: datetime | None) -> str:
    params: dict[str, str] = {"orgId": "1"}
    range_start = floor_minute(start)
    range_end = ceil_minute(end)
    if range_start and range_end:
        params.update({
            "from": millis_for_url(range_start),
            "to": millis_for_url(range_end),
            "timezone": "utc",
        })
    return urllib.parse.urlencode(params)


def dashboard_url(start: datetime | None, end: datetime | None) -> str:
    return f"/d/ckc-experiment/ckc-experiment?{dashboard_time_params(start, end)}"


def logs_url(start: datetime, end: datetime | None, run_id: str | None = None) -> str:
    selector = f'run_id={json.dumps(run_id, ensure_ascii=False)}' if run_id else 'run_id=~".+"'
    panes = {
        "logs": {
            "datasource": "loki",
            "queries": [{
                "refId": "A",
                "datasource": {"uid": "loki", "type": "loki"},
                "expr": f"{{{selector}}}",
                "queryType": "range",
            }],
            "range": {
                "from": millis_for_url(floor_minute(start)),
                "to": millis_for_url(ceil_minute(end)),
            },
        },
    }
    params = urllib.parse.urlencode({
        "orgId": "1",
        "schemaVersion": "1",
        "panes": json.dumps(panes, separators=(",", ":")),
    })
    return f"/explore?{params}"


def experiment_summary(result_type: str, result_dir: Path) -> dict[str, Any]:
    if result_type == "experiment" and (result_dir / "summary.json").is_file():
        return load_json(result_dir / "summary.json")
    return {}


def html_link(label: str, url: str) -> str:
    return f'<a href="{escape(url)}">{escape(label)}</a>'


def load_target(target: dict[str, Any], run_dir: Path | None) -> Target | None:
    metadata = load_json(run_dir / "run-metadata.json") if run_dir and (run_dir / "run-metadata.json").is_file() else {}
    status = target.get("run_status") or {}
    if run_dir and (run_dir / "run-status.json").is_file():
        status = status | load_json(run_dir / "run-status.json")
    name = str(
        target.get("name") or target.get("target") or metadata.get("target_name")
        or metadata.get("test_name") or (run_dir.name if run_dir else "")
    )
    if not name:
        return None

    started = status.get("started_at") or metadata.get("started_at") or target.get("started_at")
    start = parse_instant(started)
    end = parse_instant(status.get("ended_at") or target.get("ended_at"))
    logs_start = parse_instant(
        status.get("orchestration_started_at") or metadata.get("orchestration_started_at")
        or target.get("started_at") or started
    )
    run_id = status.get("run_id") or metadata.get("run_id")
    if not run_id and run_dir:
        run_id = run_dir.name

    return Target(name, str(run_id) if run_id else None, start, end, logs_start)


def target_badge(target: Target, color: str) -> str:
    timeline = (
        html_link(target.name, dashboard_url(target.start, target.end))
        if target.start and target.end else escape(target.name)
    )
    links = [timeline]
    if target.run_id and target.logs_start:
        links.append(html_link("Logs", logs_url(target.logs_start, target.end, target.run_id)))
    return (
        f'<span style="display:inline-block;border:1px solid {color};border-radius:999px;padding:0 9px;font-size:13px">'
        + " | ".join(links) + "</span>"
    )


def badge_row_count(targets: list[Target]) -> int:
    """Estimate wrapping at a typical dashboard content width."""
    rows = 1
    used = 0
    for target in targets:
        # Allow 8 px per character, including the Logs label, and 20 px for padding and border.
        has_logs = target.run_id and target.logs_start
        width = min(BADGE_ROW_WIDTH_PX, 20 + 8 * (len(target.name) + (7 if has_logs else 0)))
        if used and used + BADGE_GAP_PX + width > BADGE_ROW_WIDTH_PX:
            rows += 1
            used = 0
        used += width + (BADGE_GAP_PX if used else 0)
    return rows


def experiment_targets(summary: dict[str, Any], run_dirs: list[Path]) -> list[Target]:
    by_name = {run_dir.name: run_dir for run_dir in run_dirs}
    targets = []
    for experiment in summary.get("experiments", []):
        if not isinstance(experiment, dict):
            continue
        for target in experiment.get("targets", []):
            if not isinstance(target, dict):
                continue
            configured = Path(str(target["run_dir"])) if target.get("run_dir") else None
            run_dir = None
            if configured:
                run_dir = configured if configured in run_dirs else by_name.get(configured.name)
            info = load_target(target, run_dir)
            if info:
                targets.append(info)
    return targets or [info for run_dir in run_dirs if (info := load_target({}, run_dir))]


def experiment_facts(summary: dict[str, Any], run_dirs: list[Path]) -> list[tuple[Any, Any]]:
    facts = [
        (experiment.get("test_definition"), experiment.get("base_tps"))
        for experiment in summary.get("experiments", [])
        if isinstance(experiment, dict) and (experiment.get("test_definition") or experiment.get("base_tps"))
    ]
    if not facts and run_dirs:
        metadata_file = run_dirs[0] / "run-metadata.json"
        metadata = load_json(metadata_file) if metadata_file.is_file() else {}
        load_test = metadata.get("load_test") if isinstance(metadata.get("load_test"), dict) else {}
        facts.append((metadata.get("test_definition"), load_test.get("base_tps")))
    return facts


def experiment_panel(
    *,
    result_type: str,
    result_dir: Path,
    run_dirs: list[Path],
    start: datetime | None,
    end: datetime | None,
) -> ExperimentPanel:
    summary = experiment_summary(result_type, result_dir)
    targets = experiment_targets(summary, run_dirs)
    facts = []
    for workload, base_tps in experiment_facts(summary, run_dirs):
        values = []
        if workload:
            values.append(f"<code>{escape(str(workload))}</code>")
        if base_tps is not None:
            values.append(f"base TPS <code>{escape(str(base_tps))}</code>")
        if values:
            facts.append(", ".join(values))
    links = [" · ".join(facts)] if facts else []
    links.append(html_link("Reset Experiment Timeline", dashboard_url(start, end)))
    logs_start = min((target.logs_start for target in targets if target.logs_start), default=start)
    if logs_start:
        run_id = targets[0].run_id if len(targets) == 1 else None
        links.append(html_link("Logs", logs_url(logs_start, end, run_id)))
    lines = ["<div>" + " | ".join(links) + "</div>"]

    badges = []
    queries = []
    annotations = []
    for index, target in enumerate(targets):
        color = TARGET_COLORS[index % len(TARGET_COLORS)]
        badges.append(target_badge(target, color))
        if target.start:
            timestamp = int(target.start.timestamp() * 1000)
            tag = f"ckc-target:{target.run_id or index}:{timestamp}"
            queries.append({
                "name": target.name,
                "datasource": {"type": "grafana", "uid": "-- Grafana --"},
                "enable": True,
                "hide": True,
                "iconColor": color,
                "target": {"type": "tags", "tags": [tag], "limit": 1},
            })
            annotations.append({
                "time": timestamp,
                "tags": [tag],
                "text": f"{escape(target.name)} · measurement started",
            })
    if badges:
        lines.append(
            f'<div style="display:flex;flex-wrap:wrap;gap:{BADGE_GAP_PX}px;margin-top:10px">'
            + "".join(badges) + "</div>"
        )
    return ExperimentPanel("\n".join(lines), 2 + badge_row_count(targets), queries, annotations)
