"""Generate the Kafka partition gauges in the shared Grafana dashboard."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from dashboard import grid_item


TOPICS = {
    "Order Events": ("order.events.v1", "order", 300),
    "Batch Events": ("batch.events.v1", "batch", 302),
    "Cauldron Events": ("cauldron.events.v1", "telemetry", 304),
}
OFFSET = "kafka_topic_partition_current_offset"
LAG = "kafka_consumergroup_lag"
REDPANDA_COMMITTED = "redpanda_kafka_consumer_group_committed_offset"
SUBQUERY_STEP_SECONDS = 5
MAX_OFFSET_SKEW_SECONDS = 7.5  # Half the 15-second scrape interval.


def _redpanda_labels(expression: str) -> str:
    for label, source in (
        ("consumergroup", "redpanda_group"), ("topic", "redpanda_topic"), ("partition", "redpanda_partition"),
    ):
        expression = f'label_replace({expression}, "{label}", "$1", "{source}", "(.+)")'
    return expression


def _observed_timestamps(metric: str, max_age: int) -> str:
    timestamp = f"timestamp({metric})"
    return (
        f"({timestamp} >= ${{__from}} / 1000 and time() - {timestamp} < {max_age}"
        f" and {metric} >= 0)"
    )


def ingress_expression(topic: str) -> str:
    offset = f'{OFFSET}{{topic="{topic}"}}'
    # Stitch exporter identities before calculating the rate. Each scrape can
    # populate only one subquery step, so a held sample cannot become zero TPS.
    observed = _observed_timestamps(offset, SUBQUERY_STEP_SECONDS)
    partition_offsets = f"max by (partition) ({offset} and {observed})"
    return f"sort_desc(rate(({partition_offsets})[$__range:{SUBQUERY_STEP_SECONDS}s]))"


def lag_expression(topic: str, group_variable: str) -> str:
    group = "${" + group_variable + ":regex}"
    lag = f'{LAG}{{topic="{topic}", consumergroup=~"{group}"}}'
    offset = f'{OFFSET}{{topic="{topic}"}}'
    committed = f'{REDPANDA_COMMITTED}{{redpanda_topic="{topic}", redpanda_group=~"{group}"}}'

    # Select the same source sample for the offset and its timestamp, even
    # if more than one exporter has reported the partition.
    current_source = f"topk by (topic, partition) (1, {_observed_timestamps(offset, 45)})"
    committed_source = (
        "topk by (redpanda_group, redpanda_topic, redpanda_partition) "
        f"(1, {_observed_timestamps(committed, 45)})"
    )
    current_offset = f"max by (topic, partition) ({offset} and {current_source})"
    committed_offset = (
        f"max by (consumergroup, topic, partition) ({_redpanda_labels(f'{committed} and {committed_source}')})"
    )
    current_time = f"max by (topic, partition) ({current_source})"
    committed_time = f"max by (consumergroup, topic, partition) ({_redpanda_labels(committed_source)})"
    match = "on (topic, partition) group_right"
    lag_from_offsets = f"clamp_min({current_offset} - {match} {committed_offset}, 0)"
    paired = f"(abs({current_time} - {match} {committed_time}) <= {MAX_OFFSET_SKEW_SECONDS})"
    difference = f"({lag_from_offsets} and {paired})"
    direct = f'max by (consumergroup, partition) (max_over_time({lag}[$__range])) >= 0'
    fallback = f"max by (consumergroup, partition) (max_over_time({difference}[$__range:{SUBQUERY_STEP_SECONDS}s]))"
    return f'sort_desc(({direct}) or on (consumergroup, partition) {fallback})'


def _consumer_group_variable(topic: str, name: str) -> dict[str, Any]:
    direct = f'present_over_time({LAG}{{topic="{topic}"}}[$__range])'
    redpanda = (
        f'label_replace(present_over_time({REDPANDA_COMMITTED}{{redpanda_topic="{topic}"}}[$__range]),'
        ' "consumergroup", "$1", "redpanda_group", "(.+)")'
    )
    expression = f'query_result(group by (consumergroup) ({direct} or {redpanda}))'
    return {
        "kind": "QueryVariable",
        "spec": {
            "name": name, "label": "Consumer group", "current": {"text": "All", "value": "$__all"},
            "hide": "dontHide", "refresh": "onTimeRangeChanged", "skipUrlSync": False,
            "description": "Choose the target's consumer group when the selected range includes several groups.",
            "query": {
                "kind": "DataQuery", "group": "prometheus", "version": "v0", "datasource": {"name": "prometheus"},
                "spec": {"query": expression, "refId": "PrometheusVariableQueryEditor-VariableQuery"},
            },
            "regex": '/consumergroup="([^"]+)"/', "sort": "alphabeticalAsc", "definition": expression,
            "options": [], "multi": False, "includeAll": True, "allValue": ".+", "allowCustomValue": True,
        },
    }


def _panel(
    panel_id: int, title: str, description: str, expression: str, legend: str, unit: str, decimals: int,
) -> dict[str, Any]:
    return {
        "kind": "Panel",
        "spec": {
            "id": panel_id, "title": title, "description": description, "links": [],
            "data": {"kind": "QueryGroup", "spec": {
                "queries": [{"kind": "PanelQuery", "spec": {
                    "refId": "A", "hidden": False,
                    "query": {
                        "kind": "DataQuery", "group": "prometheus", "version": "v0",
                        "datasource": {"name": "prometheus"},
                        "spec": {"editorMode": "code", "expr": expression, "instant": True, "range": False,
                                 "legendFormat": legend},
                    },
                }}],
                "transformations": [], "queryOptions": {},
            }},
            "vizConfig": {"kind": "VizConfig", "group": "bargauge", "version": "", "spec": {
                "options": {
                    "orientation": "horizontal", "displayMode": "basic", "valueMode": "text",
                    "textMode": "value_and_name", "namePlacement": "left", "sizing": "manual",
                    "minVizHeight": 22, "maxVizHeight": 30, "showUnfilled": True,
                    "reduceOptions": {"calcs": ["lastNotNull"], "values": False},
                },
                "fieldConfig": {
                    "defaults": {"min": 0, "unit": unit, "decimals": decimals,
                                 "color": {"mode": "fixed", "fixedColor": "blue"}},
                    "overrides": [],
                },
            }},
        },
    }


def generate(dashboard: dict[str, Any]) -> dict[str, Any]:
    spec = dashboard["spec"]
    tabs = spec["layout"]["spec"]["tabs"]
    application = next(tab["spec"] for tab in tabs if tab["spec"]["title"] == "Application")
    topic_processing = next(
        row["spec"] for row in application["layout"]["spec"]["rows"] if row["spec"]["title"] == "Topic Processing"
    )
    elements = spec["elements"]
    rows = {row["spec"]["title"]: row["spec"] for row in topic_processing["layout"]["spec"]["rows"]}
    for title, (topic, suffix, first_id) in TOPICS.items():
        section = rows[title]
        variable = f"partition_consumer_group_{suffix}"
        panels = (
            _panel(first_id, "Partition Ingress Rate",
                   "Average messages published per second to each partition over the selected time range.",
                   ingress_expression(topic), "P{{partition}}", "suffix: msg/s", 1),
            _panel(first_id + 1, "Partition Consumer Lag",
                   "Highest observed lag per partition over the selected time range. "
                   "Choose the target's consumer group when viewing multiple targets.",
                   lag_expression(topic, variable), "P{{partition}} · {{consumergroup}}", "locale", 0),
        )
        variables = section.setdefault("variables", [])
        variables[:] = [item for item in variables if item["spec"]["name"] != variable]
        variables.append(_consumer_group_variable(topic, variable))
        items = section["layout"]["spec"]["items"]
        panel_names = {f"panel-{panel['spec']['id']}" for panel in panels}
        items[:] = [item for item in items if item["spec"]["element"]["name"] not in panel_names]
        y = max(item["spec"]["y"] + item["spec"]["height"] for item in items)
        for index, panel in enumerate(panels):
            name = f"panel-{panel['spec']['id']}"
            elements[name] = panel
            items.append(grid_item(name, x=index * 12, y=y, width=12, height=10))
    spec["elements"] = dict(sorted(elements.items()))
    return dashboard


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dashboard", type=Path)
    args = parser.parse_args()
    dashboard = generate(json.loads(args.dashboard.read_text()))
    args.dashboard.write_text(json.dumps(dashboard, indent=2, ensure_ascii=False) + "\n")
