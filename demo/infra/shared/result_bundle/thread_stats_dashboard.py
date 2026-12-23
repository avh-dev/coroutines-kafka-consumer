"""Generate the Thread Stats rows in the shared Grafana dashboard."""

from __future__ import annotations

import argparse
import copy
import json
from dataclasses import dataclass
from pathlib import Path

from dashboard import grid_item


COMMON_COLORS = {"jit": "purple", "gc": "red", "other": "gray"}
JIT_GROUP_COLORS = {"c1": "#D9B8FF", "c2": "#A970FF", "other-compiler": "#8A4FBD"}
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
    Source("Thread Stats", "", "ckc-demo", "pod", "$pod", "${pod_grouping}", 200,
           {0: 89, 1: 104, 2: 90, 3: 102, 4: 117, 5: 118, 6: 119, 7: 120, 8: 91, 9: 103, 10: 92}),
    Source("Host Services: Kafka Thread Stats", "Kafka ", "ckc-kafka-thread-stats",
           "broker_id", "$kafka_thread_stats_broker", "${kafka_thread_stats_grouping}", 230,
           {0: 96, 2: 97, 8: 98, 10: 99, 20: 101}),
    Source("Warmup Kafka Thread Stats", "Warmup Kafka ", "ckc-warmup-kafka-thread-stats",
           "pod", "$warmup_thread_stats_pod", "${pod_grouping}", 261,
           {0: 180, 8: 181, 10: 182}),
)

THREAD_CATEGORIES = (
    "JIT compiler and GC threads have separate categories. The JIT category includes c1, c2, "
    "and other-compiler. Historical runs show native-jit. Other includes service executors "
    "and remaining native JVM threads."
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


def make_panels(source: Source) -> list[dict]:
    colors = {**(APP_COLORS if source.job == "ckc-demo" else BROKER_COLORS), **COMMON_COLORS}
    overrides = [
        {"matcher": {"id": "byRegexp", "options": rf"/^(?:[0-9]+\. )?{category}(?:$| \/ | \()/"},
         "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}]}
        for category, color in colors.items()
    ]
    jit_group_overrides = [
        {"matcher": {"id": "byRegexp", "options": rf"/^jit \/ {group}(?:$| \()/"},
         "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}]}
        for group, color in JIT_GROUP_COLORS.items()
    ]
    panels = []
    for index, ((title, unit, description), expression) in enumerate(zip(PANEL_SPECS, expressions(source), strict=True)):
        stacked = index in STACKED_PANELS
        errors = index == 20
        query = {
            "kind": "DataQuery", "group": "prometheus", "version": "v0",
            "datasource": {"name": "prometheus"},
            "spec": {
                "editorMode": "code", "range": True,
                "expr": expression if errors else legend_expression(expression, source.instance, group=index in GROUP_PANELS),
                "legendFormat": "{{" + source.instance + "}}" if errors else "{{series_legend}}",
            },
        }
        panel = {
            "kind": "Panel",
            "spec": {
                "id": source.ids.get(index, source.first_id + index),
                "title": source.prefix + title,
                "description": f"{description} {THREAD_CATEGORIES}" if index == 0 else description,
                "links": [],
                "data": {"kind": "QueryGroup", "spec": {
                    "queries": [{"kind": "PanelQuery", "spec": {"query": query, "refId": "A", "hidden": False}}],
                    "transformations": [], "queryOptions": {},
                }},
                "vizConfig": {"kind": "VizConfig", "group": "timeseries", "version": "", "spec": {
                    "options": {
                        "legend": {"calcs": [], "displayMode": "list", "placement": "bottom", "showLegend": True},
                        "tooltip": {"mode": "multi", "sort": "none" if stacked else "desc"},
                    },
                    "fieldConfig": {
                        "defaults": {
                            "color": {"mode": "palette-classic"},
                            "custom": {
                                "drawStyle": "line",
                                "lineInterpolation": "smooth" if stacked and index < 12 else "linear",
                                "lineWidth": 1, "fillOpacity": 45 if stacked else 10,
                                "spanNulls": False, "insertNulls": False,
                                "showPoints": "always" if index == 17 else "never",
                                "pointSize": 3, "stacking": {"mode": "normal" if stacked else "none", "group": "A"},
                            },
                            "min": 0, "unit": unit,
                        },
                        "overrides": [] if errors else copy.deepcopy(
                            overrides + (jit_group_overrides if index in GROUP_PANELS else [])
                        ),
                    },
                }},
            },
        }
        panels.append(panel)
    return panels


def instance_query(job: str, label: str) -> str:
    return f'group by ({label}) (present_over_time({COUNT}{{job="{job}"}}[$__range]))'


def _update_variable_query(variables: list[dict], name: str, expression: str) -> None:
    variable = next(variable["spec"] for variable in variables if variable["spec"]["name"] == name)
    variable["definition"] = f"query_result({expression})"
    variable["query"]["spec"]["query"] = variable["definition"]


def generate(dashboard: dict) -> dict:
    dashboard = copy.deepcopy(dashboard)
    spec = dashboard["spec"]
    tabs = {tab["spec"]["title"]: tab["spec"] for tab in spec["layout"]["spec"]["tabs"]}
    application = tabs["Application"]
    rows = {
        row["spec"]["title"]: row["spec"]
        for tab in tabs.values()
        for row in tab["layout"]["spec"].get("rows", [])
        if "title" in row["spec"]
    }
    elements = spec["elements"]
    for source in SOURCES:
        row = rows[source.title]
        layout = row["layout"]["spec"]
        for item in layout["items"]:
            elements.pop(item["spec"]["element"]["name"])
        layout["items"] = []
        for index, panel in enumerate(make_panels(source)):
            name = f"panel-{panel['spec']['id']}"
            elements[name] = panel
            layout["items"].append(grid_item(
                name, x=index % 2 * 12, y=index // 2 * 8, width=24 if index == 20 else 12, height=8,
            ))

    application_pods = (
        'group by (pod) (max_over_time(container_cpu_usage_seconds_total{namespace="ckc-perf", '
        'container="demo"}[$__range]))'
    )
    _update_variable_query(application["variables"], "pod", f'{application_pods} or {instance_query("ckc-demo", "pod")}')
    for source, variable_name in zip(SOURCES[1:], ("kafka_thread_stats_broker", "warmup_thread_stats_pod"), strict=True):
        _update_variable_query(rows[source.title]["variables"], variable_name, instance_query(source.job, source.instance))
    spec["elements"] = dict(sorted(elements.items()))
    return dashboard


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dashboard", type=Path)
    args = parser.parse_args()
    dashboard = generate(json.loads(args.dashboard.read_text()))
    args.dashboard.write_text(json.dumps(dashboard, indent=2, ensure_ascii=False) + "\n")
