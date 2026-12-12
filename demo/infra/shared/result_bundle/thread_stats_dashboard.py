"""Generate the Thread Stats rows in the shared Grafana dashboard."""

from __future__ import annotations

import argparse
import copy
import json
from dataclasses import dataclass
from pathlib import Path


DATASOURCE = {"type": "prometheus", "uid": "prometheus"}
COMMON_COLORS = {"jit": "purple", "gc": "red", "other": "gray"}
APP_COLORS = dict(zip(
    ("business", "kafka", "redis-client", "http-client", "audit"),
    ("green", "blue", "orange", "yellow", "light-blue"),
))
BROKER_COLORS = dict(zip(
    ("network", "requests", "fetch", "background", "controller", "coordinator"),
    ("blue", "green", "orange", "yellow", "light-blue", "dark-green"),
))

CPU = "thread_stats_cpu_usage_ratio"
CPU_TIME = "thread_stats_cpu_seconds_total"
USER_TIME = "thread_stats_user_seconds_total"
SWITCHES = "thread_stats_context_switches_total"
ALLOCATIONS = "thread_stats_allocated_bytes_total"
COUNT = "thread_stats_threads"
STATES = "thread_stats_thread_state_threads"
ERRORS = "thread_stats_sampling_errors_total"


@dataclass(frozen=True)
class Source:
    row_id: int
    title: str
    prefix: str
    job: str
    instance: str
    selector: str
    grouping: str
    first_id: int
    ids: dict[int, int]

    def metric(self, metric: str, **filters: str) -> str:
        labels = [f'job="{self.job}"', f'{self.instance}=~"{self.selector}"']
        labels.extend(f'{name}="{value}"' for name, value in filters.items())
        return f'{metric}{{{", ".join(labels)}}}'


SOURCES = (
    Source(94, "Thread Stats", "", "ckc-demo", "pod", "$pod", "${pod_grouping}", 200,
           {0: 89, 1: 104, 2: 90, 3: 102, 4: 117, 5: 118, 6: 119, 7: 120, 8: 91, 9: 103, 10: 92}),
    Source(95, "Host Services: Kafka Thread Stats", "Kafka ", "ckc-kafka-thread-stats",
           "broker_id", "$kafka_thread_stats_broker", "${kafka_thread_stats_grouping}", 230,
           {0: 96, 2: 97, 8: 98, 10: 99, 20: 101}),
    Source(260, "Warmup Kafka Thread Stats", "Warmup Kafka ", "ckc-warmup-kafka-thread-stats",
           "pod", "$warmup_thread_stats_pod", "${pod_grouping}", 261,
           {0: 180, 8: 181, 10: 182}),
)

CPU_NOTE = "CPU utilization over the Thread Stats observation interval, as a percentage of one core."
ALLOC_NOTE = "Allocation rate for measured Java threads. Native thread allocations are unavailable."
COUNT_NOTE = "Only measured threads are counted. The JVM does not report individual virtual threads."
AVERAGE_NOTE = "Total sampled CPU divided by all measured threads, including waiting threads."
CONCENTRATION_NOTE = (
    "Minimum number of threads covering the selected share of CPU in one JVM over the latest interval. "
    "Each line represents a single JVM in both grouping modes."
)
STATE_NOTE = "State at the end of the observation interval. Native states are approximate Linux states."
PANEL_SPECS = (
    ("CPU Usage by Group", "percentunit", CPU_NOTE),
    ("CPU Usage by Category", "percentunit", CPU_NOTE),
    ("CPU Time Rate by Group", "mcores", "CPU time rate in millicores."),
    ("CPU Time Rate by Category", "mcores", "CPU time rate in millicores."),
    ("User CPU Time Rate by Category", "mcores", "User-mode CPU time rate in millicores."),
    ("System CPU Time Rate by Category", "mcores", "Total minus user CPU time rate, clamped to zero."),
    ("Voluntary Context Switches by Category", "ops", "Voluntary Linux context switches per second."),
    ("Involuntary Context Switches by Category", "ops", "Involuntary Linux context switches per second."),
    ("Allocation Rate by Group", "Bps", ALLOC_NOTE),
    ("Allocation Rate by Category", "Bps", ALLOC_NOTE),
    ("Thread Count by Group", "short", COUNT_NOTE),
    ("Thread Count by Category", "short", COUNT_NOTE),
    ("Average CPU Usage per Thread by Group", "percentunit", AVERAGE_NOTE),
    ("Average CPU Usage per Thread by Category", "percentunit", AVERAGE_NOTE),
    ("CPU Concentration by Group (${cpu_concentration_threshold:text})", "short", CONCENTRATION_NOTE),
    ("CPU Concentration by Category (${cpu_concentration_threshold:text})", "short", CONCENTRATION_NOTE),
    ("Runnable Threads by Category", "short", STATE_NOTE + " RUNNABLE threads can be waiting for CPU."),
    ("Blocked Threads by Category", "short", STATE_NOTE),
    ("Waiting Threads by Category", "short", STATE_NOTE),
    ("Timed Waiting Threads by Category", "short", STATE_NOTE),
    ("Sampling Errors", "short", "Cumulative Thread Stats sampling errors per JVM."),
)

GROUP_PANELS = {0, 2, 8, 10, 12, 14}
STACKED_PANELS = {1, 3, 4, 5, 6, 7, 9, 11, 16, 17, 18, 19}


def expressions(source: Source) -> tuple[str, ...]:
    def aggregate(metric: str, *, group: bool = False, counter: bool = False, **filters: str) -> str:
        labels = f"category, group, {source.grouping}" if group else f"category, {source.grouping}"
        value = source.metric(metric, **filters)
        if counter:
            value = f"rate({value}[$__rate_interval])"
        return f"sum by ({labels}) ({value})"

    cpu_group = aggregate(CPU, group=True)
    cpu_category = aggregate(CPU)
    cpu_time_category = aggregate(CPU_TIME, counter=True)
    user_time_category = aggregate(USER_TIME, counter=True)
    count_group = aggregate(COUNT, group=True)
    count_category = aggregate(COUNT)
    concentration = {"threshold": "$cpu_concentration_threshold"}
    return (
        cpu_group, cpu_category,
        "1000 * " + aggregate(CPU_TIME, group=True, counter=True),
        "1000 * " + cpu_time_category,
        "1000 * " + user_time_category,
        f"clamp_min(1000 * ({cpu_time_category} - {user_time_category}), 0)",
        aggregate(SWITCHES, counter=True, type="voluntary"),
        aggregate(SWITCHES, counter=True, type="involuntary"),
        aggregate(ALLOCATIONS, group=True, counter=True),
        aggregate(ALLOCATIONS, counter=True),
        count_group, count_category,
        f"{cpu_group} / ({count_group} > 0)",
        f"{cpu_category} / ({count_category} > 0)",
        source.metric("thread_stats_group_cpu_concentration_threads", **concentration),
        source.metric("thread_stats_category_cpu_concentration_threads", **concentration),
        *(aggregate(STATES, state=state) for state in ("runnable", "blocked", "waiting", "timed_waiting")),
        source.metric(ERRORS),
    )


def legend_expression(expression: str, instance: str, *, group: bool) -> str:
    if group:
        # Keep category on the series for matching and sorting, including older unprefixed labels.
        expression = f'label_join({expression}, "category_legend", "", "category")'
        expression = (
            f'label_replace({expression}, "category_legend", "$1", "category", "^[0-9]+\\\\. (.+)$")'
        )
        expression = f'label_join({expression}, "series_legend", " / ", "category_legend", "group")'
    else:
        expression = f'label_join({expression}, "series_legend", "", "category")'
    if instance == "broker_id":
        # Prometheus orders range results by labels. Put the category sort key
        # before broker_id and preserve both labels for the legend and filters.
        expression = f'label_join({expression}, "a_category_order", "", "category")'
        expression = (
            f'label_replace({expression}, "a_category_order", "~other", "category", "(?:[0-9]+\\\\. )?other")'
        )
    expression = f'label_replace({expression}, "instance_legend", " ($1)", "{instance}", "(.+)")'
    return f'label_join({expression}, "series_legend", "", "series_legend", "instance_legend")'


def make_panels(source: Source, y: int) -> list[dict]:
    colors = {**(APP_COLORS if source.job == "ckc-demo" else BROKER_COLORS), **COMMON_COLORS}
    overrides = [
        {"matcher": {"id": "byRegexp", "options": rf"/^(?:[0-9]+\. )?{category}(?:$| \/ | \()/"},
         "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}]}
        for category, color in colors.items()
    ]
    panels = []
    for index, ((title, unit, description), expression) in enumerate(zip(PANEL_SPECS, expressions(source), strict=True)):
        stacked = index in STACKED_PANELS
        errors = index == 20
        panel = {
            "datasource": DATASOURCE,
            "fieldConfig": {
                "defaults": {
                    "color": {"mode": "palette-classic"},
                    "custom": {
                        "drawStyle": "line", "lineInterpolation": "smooth" if stacked and index < 12 else "linear",
                        "lineWidth": 1, "fillOpacity": 45 if stacked else 10,
                        "spanNulls": False, "insertNulls": False,
                        "showPoints": "always" if index == 17 else "never",
                        "pointSize": 3, "stacking": {"mode": "normal" if stacked else "none", "group": "A"},
                    },
                    "min": 0, "unit": unit,
                },
                "overrides": [] if errors else copy.deepcopy(overrides),
            },
            "gridPos": {"h": 8, "w": 24 if errors else 12, "x": index % 2 * 12, "y": y + 1 + index // 2 * 8},
            "id": source.ids.get(index, source.first_id + index),
            "options": {
                "legend": {"calcs": [], "displayMode": "list", "placement": "bottom", "showLegend": True},
                "tooltip": {"mode": "multi", "sort": "none" if stacked else "desc"},
            },
            "description": description,
            "title": source.prefix + title,
            "type": "timeseries",
            "targets": [{
                "datasource": DATASOURCE, "editorMode": "code", "range": True, "refId": "A",
                "expr": expression if errors else legend_expression(expression, source.instance, group=index in GROUP_PANELS),
                "legendFormat": "{{" + source.instance + "}}" if errors else "{{series_legend}}",
            }],
        }
        panels.append(panel)
    return panels


def custom_variable(name: str, label: str, choices: tuple[tuple[str, str], ...], selected: str, description: str) -> dict:
    options = [{"text": text, "value": value, "selected": value == selected} for text, value in choices]
    return {
        "name": name, "label": label, "description": description, "type": "custom",
        "query": ",".join(f"{text} : {value}" for text, value in choices),
        "options": options, "current": next(option for option in options if option["selected"]),
        "multi": False, "includeAll": False, "hide": 0, "skipUrlSync": False,
    }


def instance_query(job: str, label: str) -> str:
    return f'group by ({label}) (present_over_time({COUNT}{{job="{job}"}}[$__range]))'


def instance_variable(name: str, label: str, source: Source) -> dict:
    query = f"query_result({instance_query(source.job, source.instance)})"
    return {
        "name": name, "label": label, "description": f"Select {label.lower()} for the Thread Stats panels.",
        "type": "query", "datasource": DATASOURCE, "definition": query,
        "query": {"query": query, "refId": "PrometheusVariableQueryEditor-VariableQuery"},
        "regex": f'/{source.instance}="([^"]+)"/', "includeAll": True, "allValue": ".*",
        "multi": True, "current": {"text": "All", "value": "$__all", "selected": True},
        "options": [], "refresh": 2, "sort": 1, "hide": 0, "skipUrlSync": False,
    }


def generate(dashboard: dict) -> dict:
    dashboard = copy.deepcopy(dashboard)
    rows = dashboard["panels"]
    warmup = next(panel for panel in rows if panel["id"] == 171)
    warmup["panels"] = [panel for panel in warmup["panels"] if panel["id"] not in (180, 181, 182)]
    warmup_stats = next((panel for panel in rows if panel["id"] == 260), None)
    if warmup_stats is None:
        y = warmup["gridPos"]["y"] + 1
        for panel in rows:
            if panel["gridPos"]["y"] >= y:
                panel["gridPos"]["y"] += 1
                for child in panel.get("panels", []):
                    child["gridPos"]["y"] += 1
        warmup_stats = {"collapsed": True, "gridPos": {"h": 1, "w": 24, "x": 0, "y": y},
                        "id": 260, "title": SOURCES[2].title, "type": "row"}
        rows.insert(rows.index(warmup) + 1, warmup_stats)

    for source in SOURCES:
        row = next(panel for panel in rows if panel["id"] == source.row_id)
        row["description"] = (
            "JIT compiler and GC threads have separate categories. Other includes service executors "
            "and remaining native JVM threads."
        )
        row["panels"] = make_panels(source, row["gridPos"]["y"])

    variables = dashboard["templating"]["list"]
    pod = next(variable for variable in variables if variable["name"] == "pod")
    application_pods = (
        'group by (pod) (max_over_time(container_cpu_usage_seconds_total{namespace="ckc-perf", '
        'container="demo"}[$__range]))'
    )
    pod["definition"] = f'query_result({application_pods} or {instance_query("ckc-demo", "pod")})'
    pod["query"]["query"] = pod["definition"]
    extra_variables = [
        custom_variable("cpu_concentration_threshold", "CPU concentration threshold",
                        (("50%", "0.5"), ("90%", "0.9"), ("99%", "0.99")), "0.9",
                        "Share of interval CPU used to count contributing threads within a JVM."),
        instance_variable("warmup_thread_stats_pod", "Warm-up Kafka pods", SOURCES[2]),
        instance_variable("kafka_thread_stats_broker", "Kafka brokers", SOURCES[1]),
        custom_variable("kafka_thread_stats_grouping", "Kafka broker grouping",
                        (("Combined", "__name__"), ("By broker", "broker_id")), "__name__",
                        "Choose combined metrics or retain the broker ID. CPU concentration is always per broker."),
    ]
    names = {variable["name"] for variable in extra_variables}
    dashboard["templating"]["list"] = [variable for variable in variables if variable["name"] not in names] + extra_variables
    return dashboard


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dashboard", type=Path)
    args = parser.parse_args()
    dashboard = generate(json.loads(args.dashboard.read_text()))
    args.dashboard.write_text(json.dumps(dashboard, indent=2) + "\n")
