from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import tempfile
import unittest
from html import unescape
from urllib.parse import parse_qs, urlsplit
from datetime import datetime, timezone
from pathlib import Path

import yaml

from dashboard import (
    LAYOUT_SECTIONS,
    _latest_kafka_mode,
    environment_dashboard_options,
    load_json,
    materialize_environment_dashboard,
    metric_names_from_dashboard,
    patch_dashboard,
    referenced_metric_names,
)
from prepare import has_parallel_consumer_target, prepare
from partition_dashboard import TOPICS, generate as generate_partition_panels, ingress_expression, lag_expression
from presentation import experiment_panel
from thread_stats_dashboard import GROUP_PANELS, JIT_GROUP_COLORS, PANEL_SPECS, SOURCES, STACKED_PANELS, generate


def dashboard_sections(layout):
    """Visit section specifications in display order, including nested rows."""
    key = LAYOUT_SECTIONS.get(layout["kind"])
    if key:
        for section in layout["spec"][key]:
            spec = section["spec"]
            yield section["kind"], spec
            yield from dashboard_sections(spec["layout"])


def layout_panels(resource):
    """Read panel queries, visualization options, and grid positions by section."""
    spec = resource["spec"]
    for _, row in dashboard_sections(spec["layout"]):
        if row["layout"]["kind"] != "GridLayout":
            continue
        panels = []
        for item in row["layout"]["spec"]["items"]:
            placement = item["spec"]
            panel = spec["elements"][placement["element"]["name"]]["spec"]
            viz = panel["vizConfig"]
            targets = [
                {**query["spec"]["query"]["spec"], "refId": query["spec"]["refId"]}
                for query in panel["data"]["spec"]["queries"]
            ]
            panels.append({
                **panel, **viz["spec"], "type": viz["group"], "targets": targets,
                "gridPos": {"x": placement["x"], "y": placement["y"], "w": placement["width"], "h": placement["height"]},
            })
        yield {"title": row.get("title", ""), "type": "row", "panels": panels}


def read_dashboard(path):
    return {"panels": list(layout_panels(load_json(path)))}


class DashboardTest(unittest.TestCase):
    def test_dashboard_contains_network_panels(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        rows = {panel.get("title"): panel for panel in dashboard["panels"]}
        consumer = rows["Consumer Network"]
        producer = rows["Producer Network"]

        consumer_expressions = [target["expr"] for panel in consumer["panels"] for target in panel["targets"]]
        consumer_titles = {panel["title"] for panel in consumer["panels"]}
        self.assertEqual(
            {
                "Consumer Network Throughput",
                "Consumer Network Throughput by Traffic Type",
                "Consumer Network Packets",
                "Consumer Network Packets by Traffic Type",
            },
            consumer_titles,
        )
        self.assertTrue(all(panel["gridPos"]["w"] == 12 for panel in [*consumer["panels"], *producer["panels"]]))
        self.assertTrue(all('role="consumer"' in expression for expression in consumer_expressions))
        self.assertTrue(any("ckc_client_network_packets_total" in expression for expression in consumer_expressions))
        for panel in consumer["panels"]:
            expression = panel["targets"][0]["expr"]
            if panel["title"].endswith("by Traffic Type"):
                self.assertIn("sum by (service)", expression)
                self.assertNotIn("direction", expression)
                self.assertNotIn("pod_grouping", expression)
            else:
                self.assertIn("sum by (service, direction, ${pod_grouping})", expression)

        producer_expressions = [target["expr"] for panel in producer["panels"] for target in panel["targets"]]
        self.assertEqual(
            {
                "Producer Kafka Network Throughput",
                "Producer Kafka Network Packets",
                "Producer Kafka Bytes per Message",
            },
            {panel["title"] for panel in producer["panels"]},
        )
        self.assertTrue(all('service="kafka"' in expression and 'role="producer"' in expression for expression in producer_expressions))
        self.assertTrue(any("ckc_load_test_producer_records_acked_total" in expression for expression in producer_expressions))
        self.assertTrue(all(expression.startswith("sum(rate(") for expression in producer_expressions[:2]))
        self.assertTrue(all("pod" not in expression for expression in producer_expressions))

    def test_total_message_throughput_always_overlays_application_pods(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        panel = dashboard["panels"][0]["panels"][0]

        targets = {target["refId"]: target for target in panel["targets"]}
        self.assertIn("demo_ckc_record_process_duration_seconds_count", targets["A"]["expr"])
        self.assertIn("kafka_topic_partition_current_offset", targets["B"]["expr"])
        self.assertIn("last_over_time(container_memory_working_set_bytes", targets["C"]["expr"])
        self.assertEqual("application pods", targets["C"]["legendFormat"])
        override = next(
            override for override in panel["fieldConfig"]["overrides"]
            if override["matcher"] == {"id": "byFrameRefID", "options": "C"}
        )
        properties = {property_["id"]: property_["value"] for property_ in override["properties"]}
        self.assertEqual("right", properties["custom.axisPlacement"])
        self.assertEqual("Application pods", properties["custom.axisLabel"])
        self.assertEqual("short", properties["unit"])

    def test_detects_parallel_consumer_targets_from_run_metadata(self) -> None:
        self.assertTrue(has_parallel_consumer_target([
            {"application": {"run_profile": "spring-kafka"}},
            {"application": {"run_profile": "confluent-reactor", "profile": "confluent-parallel-reactor"}},
        ]))

    def test_rejects_non_parallel_consumer_targets(self) -> None:
        self.assertFalse(has_parallel_consumer_target([
            {"application": {"run_profile": "spring-kafka"}},
            {"application": {"run_profile": "ckc"}},
        ]))

    def test_dashboard_contains_native_parallel_consumer_metrics(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        rows = [panel for panel in dashboard["panels"] if panel.get("title") == "Confluent Parallel Consumer"]

        self.assertEqual(1, len(rows))
        self.assertEqual(12, len(rows[0]["panels"]))
        expressions = [
            target["expr"]
            for panel in rows[0]["panels"]
            for target in panel.get("targets", [])
        ]
        self.assertTrue(all('pod=~"$pod"' in expression for expression in expressions))
        self.assertTrue(any("pc_inflight_records" in expression for expression in expressions))
        self.assertTrue(any("pc_offsets_encoding_usage_total" in expression for expression in expressions))

    def test_overview_panels_are_directly_in_the_tab(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        panels = dashboard["panels"]
        by_title = {panel["title"]: panel for panel in panels}
        self.assertNotIn("Profile Timeline", by_title)
        self.assertNotIn("Kafka Consumer Client Runtime", by_title)
        self.assertEqual("Overview", panels[0]["title"])
        self.assertEqual(["Total Message Throughput", "End-to-End Latency P99"],
                         [panel["title"] for panel in panels[0]["panels"]])
        latency_targets = panels[0]["panels"][1]["targets"]
        self.assertEqual(3, len(latency_targets))
        for target, topic in zip(latency_targets, ("order", "batch", "cauldron"), strict=True):
            self.assertIn(f'consumer_id=~"{topic}[-_]events"', target["expr"])
            self.assertIn("histogram_quantile(0.99, sum by (le)", target["expr"])
            self.assertNotIn("pod", target["expr"])
        for row in panels:
            self.assertEqual(0, min(p["gridPos"]["y"] for p in row["panels"]))

    def test_cauldron_metrics_combine_warmup_and_main_topics(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        row = next(panel for panel in dashboard["panels"] if panel["title"] == "Cauldron Events")
        for panel in row["panels"]:
            if panel["type"] == "bargauge":
                continue
            for target in panel["targets"]:
                self.assertNotIn("topic", target["expr"])
                self.assertNotIn("{{topic}}", target["legendFormat"])
                self.assertIn("${pod_grouping}", target["expr"])

    def test_dashboard_keeps_record_drops_out_of_ckc_runtime(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        rows = {panel.get("title"): panel for panel in dashboard["panels"]}

        cauldron_panels = rows["Cauldron Events"]["panels"]
        drop_panels = [
            panel for panel in cauldron_panels
            if panel.get("title") == "Cauldron Events Drop Throughput"
        ]
        self.assertEqual(1, len(drop_panels))
        target = drop_panels[0]["targets"][0]
        self.assertIn("demo_ckc_record_dropped_total", target["expr"])
        self.assertIn('consumer_id=~"cauldron[-_]events"', target["expr"])
        self.assertNotIn("(order|batch)[-_]events", target["expr"])
        self.assertEqual("{{reason}} {{pod_legend}}", target["legendFormat"])
        self.assertEqual("ops", drop_panels[0]["fieldConfig"]["defaults"]["unit"])

        ckc_titles = {panel.get("title") for panel in rows["CKC Runtime"]["panels"]}
        self.assertNotIn("CKC Drop Throughput", ckc_titles)

    def test_consumer_panels_explain_metrics_and_duration_filter(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        documented_rows = {
            "Order Events",
            "Batch Events",
            "Cauldron Events",
            "CKC Runtime",
            "Confluent Parallel Consumer",
        }

        for row in dashboard["panels"]:
            if row.get("title") not in documented_rows:
                continue
            for panel in row["panels"]:
                self.assertTrue(panel.get("description"), panel["title"])

        duration_panels = [
            panel
            for row in dashboard["panels"]
            for panel in row.get("panels", [])
            if ("Processing Duration" in panel["title"] or "End-to-End Latency" in panel["title"])
            and row["title"] != "Overview"
        ]
        self.assertEqual(6, len(duration_panels))
        self.assertTrue(all("Duration statistic" in panel["description"] for panel in duration_panels))

        spec = load_json(dashboard_path)["spec"]
        events = next(row for _, row in dashboard_sections(spec["layout"]) if row.get("title") == "Topic Processing")
        duration_filter = events["variables"][0]["spec"]
        self.assertEqual("Duration statistic", duration_filter["label"])
        self.assertIn("p99", duration_filter["description"])

    def test_all_metric_panels_have_usage_descriptions(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)

        def metric_panels(items: list[dict]) -> list[dict]:
            return [
                child
                for panel in items
                for child in ([panel] + metric_panels(panel.get("panels", [])))
                if child.get("type") not in {"row", "text"} and child.get("targets")
            ]

        undocumented = [panel["title"] for panel in metric_panels(dashboard["panels"]) if not panel.get("description")]
        self.assertEqual([], undocumented)

    def test_dashboard_controls_are_scoped_and_explained(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        spec = load_json(dashboard_path)["spec"]
        self.assertEqual([], spec["variables"])
        tabs = spec["layout"]["spec"]["tabs"]
        self.assertEqual(["Overview", "Application", "Infrastructure"], [tab["spec"]["title"] for tab in tabs])
        sections = {section["title"]: section for _, section in dashboard_sections(spec["layout"])}
        expected_controls = {
            "Application": ["pod", "pod_grouping"],
            "Topic Processing": ["duration_percentile"],
            "Order Events": ["event_type_grouping", "partition_consumer_group_order"],
            "Batch Events": ["event_type_grouping", "partition_consumer_group_batch"],
            "Cauldron Events": ["partition_consumer_group_telemetry"],
            "HTTP Downstream Calls": ["duration_percentile"],
            "Redis Calls": ["duration_percentile"],
            "Thread Stats": ["cpu_concentration_threshold"],
            "Warmup Kafka Thread Stats": ["warmup_thread_stats_pod", "pod_grouping", "cpu_concentration_threshold"],
            "Kubernetes Nodes": ["node"],
            "Host Services: Kafka Thread Stats": [
                "kafka_thread_stats_broker", "kafka_thread_stats_grouping", "cpu_concentration_threshold",
            ],
        }
        self.assertEqual(expected_controls, {
            title: [variable["spec"]["name"] for variable in section["variables"]]
            for title, section in sections.items() if section.get("variables")
        })

        def assert_scope(layout, available):
            key = LAYOUT_SECTIONS.get(layout["kind"])
            if key:
                for section in layout["spec"][key]:
                    entry = section["spec"]
                    variables = [variable["spec"] for variable in entry.get("variables", [])]
                    self.assertTrue(all(v["label"] and v["description"] for v in variables))
                    assert_scope(entry["layout"], available | {v["name"] for v in variables})
                return
            for item in layout["spec"]["items"]:
                element = spec["elements"][item["spec"]["element"]["name"]]
                names = set(re.findall(r"\$\{?([a-zA-Z]\w*)", json.dumps(element)))
                self.assertLessEqual(names, available, element["spec"]["title"])

        assert_scope(spec["layout"], set())

        def targets_with_pod_legend(panels: list[dict]) -> list[dict]:
            targets: list[dict] = []
            for panel in panels:
                targets.extend(
                    target
                    for target in panel.get("targets", [])
                    if "pod_legend" in target.get("legendFormat", "")
                )
                targets.extend(targets_with_pod_legend(panel.get("panels", [])))
            return targets

        pod_targets = targets_with_pod_legend(dashboard["panels"])
        self.assertTrue(pod_targets)
        for target in pod_targets:
            expression = target["expr"]
            self.assertIn(") > 0)", expression)
            self.assertIn(") <= 0)", expression)
            self.assertNotIn(") > 1)", expression)
            self.assertNotIn(") <= 1)", expression)

    def test_application_resources_show_total_and_average_per_pod(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        row = next(panel for panel in dashboard["panels"] if panel.get("title") == "Application Resources")
        panels = {panel["title"]: panel for panel in row["panels"]}

        cpu = panels["Application CPU"]["targets"]
        self.assertEqual(1, len(cpu))
        self.assertIn("sum by (${pod_grouping})", cpu[0]["expr"])
        self.assertNotIn("warmup", cpu[0]["expr"])
        warmup = next(panel for panel in dashboard["panels"] if panel["title"] == "Warmup Kafka")
        self.assertEqual(6, len(warmup["panels"]))
        warmup_thread_metrics = [
            target["expr"] for panel in warmup["panels"] for target in panel["targets"]
            if 'job="ckc-warmup-kafka-thread-stats"' in target["expr"]
        ]
        self.assertEqual([], warmup_thread_metrics)
        self.assertNotIn("Application CPU — Container vs Thread Stats by Pod", panels)
        comparison = panels["Application CPU and Autoscaling"]
        targets = {target["refId"]: target["expr"] for target in comparison["targets"]}
        self.assertIn("kube_deployment_status_replicas", targets["A"])
        self.assertIn("kube_horizontalpodautoscaler_spec_target_metric", targets["B"])
        self.assertIn('metric_name=~"cpu", metric_target_type="utilization"', targets["B"])
        self.assertIn("kube_pod_container_resource_requests", targets["B"])
        for actual, threshold, kind in (("C", "D", "average"), ("E", "F", "value")):
            self.assertIn("kube_horizontalpodautoscaler_status_target_metric", targets[actual])
            self.assertIn("kube_horizontalpodautoscaler_spec_target_metric", targets[threshold])
            for ref in (actual, threshold):
                self.assertIn(f'metric_name=~"s[0-9]+-prometheus", metric_target_type="{kind}"', targets[ref])
                self.assertIn('scaletargetref_kind="Deployment"', targets[ref])
        self.assertEqual(
            {"kube_horizontalpodautoscaler_info", "kube_horizontalpodautoscaler_spec_target_metric",
             "kube_horizontalpodautoscaler_status_target_metric", "kube_deployment_status_replicas"},
            {metric for metric in metric_names_from_dashboard(dashboard_path.parent)
             if metric.startswith(("kube_horizontalpodautoscaler_", "kube_deployment_"))},
        )
        self.assertIn("kube_deployment_status_replicas", targets["G"])
        replicas_override = comparison["fieldConfig"]["overrides"][-1]
        self.assertEqual({"id": "byFrameRefID", "options": "G"}, replicas_override["matcher"])
        self.assertIn({"id": "custom.axisPlacement", "value": "right"}, replicas_override["properties"])
        self.assertIn("sum(container_memory_working_set_bytes", panels["Application Container Working Set — Total"]["targets"][0]["expr"])
        self.assertIn("avg(container_memory_working_set_bytes", panels["Application Container Working Set — Average per Pod"]["targets"][0]["expr"])
        for title, panel in panels.items():
            if not title.startswith("Application Container"):
                continue
            self.assertNotIn("${pod_grouping}", " ".join(target.get("expr", "") for target in panel.get("targets", [])))

    def test_internal_lab_dashboard_contains_node_and_per_core_utilization(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        row = next(panel for panel in dashboard["panels"] if panel.get("title") == "Kubernetes Nodes")
        panels = {panel["title"]: panel for panel in row["panels"]}

        cpu = panels["Node CPU Utilization"]
        self.assertIn(
            'container_cpu_usage_seconds_total{job="kubernetes-cadvisor", id="/", cpu="total", node=~"$node"}',
            cpu["targets"][0]["expr"],
        )
        self.assertIn('machine_cpu_cores{job="kubernetes-cadvisor", node=~"$node"}', cpu["targets"][0]["expr"])
        self.assertIn('/ on (node) machine_cpu_cores', cpu["targets"][0]["expr"])
        memory = panels["Node Memory Utilization"]
        self.assertIn('container_memory_working_set_bytes{job="kubernetes-cadvisor", id="/", node=~"$node"}', memory["targets"][0]["expr"])
        self.assertIn('machine_memory_bytes{job="kubernetes-cadvisor", node=~"$node"}', memory["targets"][0]["expr"])

        per_core = panels["Node CPU Utilization by Core"]
        self.assertIn('node_cpu_seconds_total{job="ckc-node-exporter", mode="idle", node=~"$node"}', per_core["targets"][0]["expr"])
        self.assertEqual("{{node}} cpu{{cpu}}", per_core["targets"][0]["legendFormat"])
        softirq = panels["Node SoftIRQ CPU by Core"]
        self.assertIn('mode="softirq"', softirq["targets"][0]["expr"])
        softnet_expressions = " ".join(target["expr"] for target in panels["Node Softnet Pressure by Core"]["targets"])
        self.assertIn("node_softnet_dropped_total", softnet_expressions)
        self.assertIn("node_softnet_times_squeezed_total", softnet_expressions)
        for panel in panels.values():
            for target in panel["targets"]:
                selectors = re.findall(r'\{[^}]+}', target["expr"])
                self.assertTrue(selectors, panel["title"])
                self.assertTrue(all('node=~"$node"' in selector for selector in selectors), panel["title"])

        sections = dashboard_sections(load_json(dashboard_path)["spec"]["layout"])
        node_row = next(section for _, section in sections if section["title"] == "Kubernetes Nodes")
        node, = node_row["variables"]
        variable = node["spec"]
        self.assertTrue(variable["multi"])
        self.assertTrue(variable["includeAll"])
        self.assertEqual("$__all", variable["current"]["value"])
        self.assertEqual("onTimeRangeChanged", variable["refresh"])
        query = variable["query"]["spec"]["query"]
        self.assertIn('present_over_time(machine_cpu_cores{job="kubernetes-cadvisor"', query)
        self.assertIn('present_over_time(node_cpu_seconds_total{job="ckc-node-exporter"', query)
        self.assertEqual(2, query.count("[$__range]"))

        options = environment_dashboard_options("aws", "msk")
        self.assertIn("Kubernetes Nodes", options["excluded_row_titles"])

    def test_application_replica_count_tolerates_short_cadvisor_scrape_gaps(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        row = next(panel for panel in dashboard["panels"] if panel.get("title") == "Application Resources")
        panel = next(
            panel for panel in row["panels"]
            if panel.get("title") == "Application Replicas — Aggregate and per Topic"
        )

        for target in panel["targets"]:
            self.assertIn("last_over_time(container_memory_working_set_bytes", target["expr"])
            self.assertIn("[1m]", target["expr"])

    def test_aws_dependency_capacity_panels_cover_msk_and_elasticache(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        row = next(panel for panel in dashboard["panels"] if panel.get("title") == "AWS Managed Dependencies")
        panels = {panel["title"]: panel for panel in row["panels"]}

        self.assertEqual(
            {
                "MSK Broker CPU",
                "MSK Broker Executor Utilization",
                "MSK Client Network Throughput",
                "MSK Storage Capacity",
                "MSK Health and Burst Credits",
                "MSK Request Latency and Throttling",
                "ElastiCache Capacity",
            },
            set(panels),
        )
        expressions = " ".join(
            target["expr"] for panel in panels.values() for target in panel["targets"]
        )
        for metric in (
            "aws_kafka_cpu_user_average",
            "aws_kafka_bytes_out_per_sec_average",
            "aws_kafka_cpucredit_balance_minimum",
            "aws_kafka_fetch_consumer_total_time_ms_mean_maximum",
            "aws_elasticache_engine_cpuutilization_maximum",
            "aws_elasticache_network_bytes_out_sum",
        ):
            self.assertIn(metric, expressions)
        executor_expressions = {
            target["refId"]: target["expr"]
            for target in panels["MSK Broker Executor Utilization"]["targets"]
        }
        self.assertEqual(
            "100 * (1 - aws_kafka_network_processor_avg_idle_percent_minimum)",
            executor_expressions["A"],
        )
        self.assertEqual(
            "100 * (1 - aws_kafka_request_handler_avg_idle_percent_minimum)",
            executor_expressions["B"],
        )

        exported_metrics = metric_names_from_dashboard(dashboard_path.parent)
        self.assertIn("aws_kafka_cpu_user_average", exported_metrics)
        self.assertIn("aws_elasticache_engine_cpuutilization_maximum", exported_metrics)

    def test_redis_panels_do_not_depend_on_event_type_control(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        row = next(panel for panel in dashboard["panels"] if panel.get("title") == "Redis Calls")
        panels = {panel["title"]: panel for panel in row["panels"]}

        self.assertEqual(
            {"Redis Command Rate — Total", "Redis Command Rate — By Command", "Redis Command Latency"},
            set(panels),
        )
        expressions = " ".join(target["expr"] for panel in panels.values() for target in panel["targets"])
        self.assertNotIn("event_type_grouping", expressions)
        self.assertNotIn("breakdown", panels["Redis Command Rate — Total"]["targets"][0]["expr"])
        self.assertIn("command", panels["Redis Command Rate — By Command"]["targets"][0]["expr"])

    def test_workload_resource_panels_separate_application_load_and_stubs(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        row = next(panel for panel in dashboard["panels"] if panel.get("title") == "Application Resources")
        panels = {panel["title"]: panel for panel in row["panels"]}

        for title in (
            "Workload CPU by Component",
            "Workload Memory by Component",
            "Workload Network by Component",
        ):
            expressions = " ".join(target["expr"] for target in panels[title]["targets"])
            self.assertIn("ckc-demo", expressions)
            self.assertIn("ckc-load-test", expressions)
            self.assertIn("ckc-demo-stubs", expressions)

    def test_dashboard_smooths_cadvisor_rates_before_aggregation(self) -> None:
        source = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(source)
        panels = {panel["title"]: panel for row in dashboard["panels"] for panel in row.get("panels", [])}
        smoothed_rate = re.compile(
            r"avg_over_time\(\(irate\((?P<counter>container_\w+_total\{[^}]+\})\[1m\]\)"
            r" and \(idelta\((?P=counter)\[1m\]\) >= 0\)\)\[1m:15s\]\)"
            r" and \(time\(\) - timestamp\((?P=counter)\) < 45\)"
        )
        cases = {
            "Application CPU": [1],
            "Application CPU and Autoscaling": [1, 0, 0, 0, 0, 0, 0],
            "Workload CPU by Component": [1, 1, 1],
            "Workload Network by Component": [1, 1, 1, 1],
            "Node CPU Utilization": [1],
            "Node CPU Utilization by Core": [0],
            "Broker CPU Usage and Capacity": [1, 0, 0],
            "Broker Network RX / TX": [1, 1],
            "Broker CPU Throttling": [0],
        }
        for title, expected in cases.items():
            with self.subTest(panel=title):
                queries = [target["expr"] for target in panels[title]["targets"]]
                self.assertEqual(expected, [len(smoothed_rate.findall(query)) for query in queries])

        for target in panels["Broker Network RX / TX"]["targets"]:
            self.assertIn("sum by (pod) (max by (pod, interface)", target["expr"])
            self.assertIn('interface!="lo"', target["expr"])
        throttling = panels["Broker CPU Throttling"]["targets"][0]["expr"]
        self.assertIn("sum by (pod) (rate(container_cpu_cfs_throttled_periods_total", throttling)
        self.assertIn(" / sum by (pod) (rate(container_cpu_cfs_periods_total", throttling)

    def test_dashboard_aggregates_offset_trackers_and_exposes_commit_metadata(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        runtime = next(panel for panel in dashboard["panels"] if panel.get("title") == "CKC Runtime")
        panels = {panel["title"]: panel for panel in runtime["panels"]}

        offset_window = panels["CKC Offset Tracker Window"]
        self.assertEqual(2, len(offset_window["targets"]))
        for target in offset_window["targets"]:
            self.assertIn("sum by (consumer_id, ${pod_grouping})", target["expr"])
            self.assertNotIn("max by (consumer_id, ${pod_grouping})", target["expr"])
            self.assertIn('pod=~"$pod"', target["expr"])
        self.assertIn("Combined sums across partitions from all selected pods", offset_window["description"])
        self.assertIn("By pod shows a separate sum", offset_window["description"])

        total = panels["CKC Offset Tracker Total Capacity"]["targets"][0]
        maximum = panels["CKC Offset Tracker Maximum Partition Capacity"]["targets"][0]
        self.assertIn("sum by (consumer_id, ${pod_grouping})", total["expr"])
        self.assertIn("max by (consumer_id, ${pod_grouping})", maximum["expr"])
        self.assertNotIn("partition, ${pod_grouping}", total["expr"])
        self.assertNotIn("partition, ${pod_grouping}", maximum["expr"])
        self.assertEqual("short", panels["CKC Offset Tracker Total Capacity"]["fieldConfig"]["defaults"]["unit"])
        self.assertEqual(
            "short",
            panels["CKC Offset Tracker Maximum Partition Capacity"]["fieldConfig"]["defaults"]["unit"],
        )

        size_expressions = " ".join(
            target["expr"] for target in panels["CKC Commit Metadata Size"]["targets"]
        )
        self.assertIn("demo_ckc_commit_metadata_size_sum", size_expressions)
        self.assertIn("demo_ckc_commit_metadata_payload_raw_size_sum", size_expressions)
        self.assertIn("demo_ckc_commit_metadata_payload_encoded_size_sum", size_expressions)
        self.assertIn('included=\"true\"', size_expressions)

        compression = panels["CKC Commit Metadata Compression Ratio"]["targets"][0]["expr"]
        utilization = " ".join(
            target["expr"] for target in panels["CKC Commit Metadata Limit Utilization"]["targets"]
        )
        self.assertIn("demo_ckc_commit_metadata_payload_compression_ratio_sum", compression)
        self.assertIn("demo_ckc_commit_metadata_limit_utilization_sum", utilization)
        self.assertIn("demo_ckc_commit_metadata_limit_utilization_max", utilization)

    def test_dashboard_panel_ids_are_unique(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        panel_ids: list[int] = []

        def collect(items: list[dict]) -> None:
            for panel in items:
                if "id" in panel:
                    panel_ids.append(panel["id"])
                collect(panel.get("panels", []))

        collect(dashboard["panels"])
        self.assertEqual(len(panel_ids), len(set(panel_ids)))

    def test_metric_panels_keep_half_width_when_the_other_half_is_empty(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)

        def collect(items: list[dict]) -> list[dict]:
            return [
                child
                for panel in items
                for child in ([panel] + collect(panel.get("panels", [])))
                if child.get("type") not in {"row", "text"}
            ]

        full_width = [panel["title"] for panel in collect(dashboard["panels"]) if panel.get("gridPos", {}).get("w") == 24]
        self.assertCountEqual(
            ["Sampling Errors", "Kafka Sampling Errors", "Warmup Kafka Sampling Errors"], full_width,
        )

    def test_parallel_consumer_state_and_partition_progress_are_readable(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        row = next(panel for panel in dashboard["panels"] if panel.get("title") == "Confluent Parallel Consumer")
        panels = {panel["title"]: panel for panel in row["panels"]}

        state = panels["PC Runtime State"]
        self.assertEqual("state-timeline", state["type"])
        mappings = state["fieldConfig"]["defaults"]["mappings"][0]["options"]
        self.assertEqual(
            ["UNUSED", "RUNNING", "PAUSED", "DRAINING", "CLOSING", "CLOSED"],
            [mappings[str(index)]["text"] for index in range(6)],
        )
        progress = panels["PC Partition Offset Progress"]
        for target in progress["targets"]:
            self.assertIn("partition, ${pod_grouping}", target["expr"])
            self.assertIn("p{{partition}}", target["legendFormat"])

    def test_application_context_switch_panel_uses_thread_stats_and_pod_filter(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        panels: list[dict] = []

        def collect(items: list[dict]) -> None:
            for panel in items:
                if panel.get("id") == 105:
                    panels.append(panel)
                collect(panel.get("panels", []))

        collect(dashboard["panels"])
        self.assertEqual(1, len(panels))
        self.assertEqual("Application Context Switches", panels[0]["title"])
        target = panels[0]["targets"][0]
        self.assertIn("thread_stats_context_switches_total", target["expr"])
        self.assertIn('job="ckc-demo"', target["expr"])
        self.assertIn('pod=~"$pod"', target["expr"])
        self.assertIn("sum by (type, ${pod_grouping})", target["expr"])
        self.assertEqual("{{type}} {{pod_legend}}", target["legendFormat"])
        self.assertNotIn("namedprocess_", target["expr"])

    def test_thread_stats_category_panels_use_explicit_category_labels(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        panels: list[dict] = []

        def collect(items: list[dict]) -> None:
            for panel in items:
                if panel.get("id") in {102, 103, 104}:
                    panels.append(panel)
                collect(panel.get("panels", []))

        collect(dashboard["panels"])
        self.assertEqual(3, len(panels))
        for panel in panels:
            self.assertEqual(1, len(panel["targets"]))
            target = panel["targets"][0]
            self.assertIn(
                "sum by (category, ${pod_grouping})",
                target["expr"],
            )
            self.assertNotIn('category="', target["expr"])
            self.assertNotIn("category_order", target["expr"])
            self.assertNotIn("ordered_category", target["expr"])
            self.assertNotIn("group=~", target["expr"])
            self.assertNotIn("group!~", target["expr"])
            self.assertEqual(
                "{{series_legend}}",
                target["legendFormat"],
            )
            self.assertEqual("A", target["refId"])

    def test_thread_stats_row_explains_jit_and_other_categories(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        row = next(panel for panel in dashboard["panels"] if panel["title"] == "Thread Stats")
        panel = row["panels"][0]

        self.assertIn("JIT compiler and GC threads have separate categories", panel["description"])
        self.assertIn("c1, c2, and other-compiler", panel["description"])
        self.assertIn("Historical runs show native-jit", panel["description"])
        self.assertIn("Other includes service executors", panel["description"])
        self.assertIn("remaining native JVM threads", panel["description"])

    def test_thread_stats_context_switch_panels_are_split_smooth_and_stacked(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        panels: dict[int, dict] = {}

        def collect(items: list[dict]) -> None:
            for panel in items:
                if panel.get("id") in {119, 120}:
                    panels[panel["id"]] = panel
                collect(panel.get("panels", []))

        collect(dashboard["panels"])
        self.assertEqual({119, 120}, set(panels))
        expectations = {
            119: ("Voluntary Context Switches by Category", "voluntary"),
            120: ("Involuntary Context Switches by Category", "involuntary"),
        }
        for panel_id, (title, switch_type) in expectations.items():
            panel = panels[panel_id]
            self.assertEqual(title, panel["title"])
            custom = panel["fieldConfig"]["defaults"]["custom"]
            self.assertEqual("smooth", custom["lineInterpolation"])
            self.assertEqual("normal", custom["stacking"]["mode"])
            target = panel["targets"][0]
            self.assertIn("thread_stats_context_switches_total", target["expr"])
            self.assertIn(f'type="{switch_type}"', target["expr"])
            self.assertIn("sum by (category, ${pod_grouping})", target["expr"])
            self.assertIn('pod=~"$pod"', target["expr"])
            self.assertEqual("{{series_legend}}", target["legendFormat"])

    def test_thread_stats_detail_panels_preserve_category_and_group(self) -> None:
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = read_dashboard(dashboard_path)
        targets: list[dict] = []

        def collect(items: list[dict]) -> None:
            for panel in items:
                if panel.get("id") in {89, 90, 91, 92, 96, 97, 98, 99, 180, 181, 182}:
                    targets.extend(panel.get("targets", []))
                collect(panel.get("panels", []))

        collect(dashboard["panels"])
        self.assertEqual(11, len(targets))
        for target in targets:
            self.assertIn(
                'label_replace(',
                target["expr"],
            )
            self.assertIn(
                '"category_legend", "$1", "category", "^[0-9]+\\\\. (.+)$"',
                target["expr"],
            )
            self.assertIn("group", target["expr"])
            self.assertIn('"series_legend", " / ", "category_legend", "group"', target["expr"])
            self.assertEqual("{{series_legend}}", target["legendFormat"])

    def test_generated_thread_stats_contract(self) -> None:
        source_path = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        dashboard = load_json(source_path)
        self.assertEqual(dashboard, generate(dashboard))
        rows = {row["title"]: row["panels"] for row in layout_panels(dashboard)}
        all_panels = [panel for panels in rows.values() for panel in panels]
        self.assertEqual(len(all_panels), len({panel["id"] for panel in all_panels}))
        for panels in rows.values():
            self.assertEqual(len(panels), len({panel["title"] for panel in panels}))
        for source in SOURCES:
            panels = rows[source.title]
            self.assertEqual(21, len(panels))
            occupied = set()
            for index, (panel, (title, unit, _)) in enumerate(zip(panels, PANEL_SPECS, strict=True)):
                self.assertEqual(source.prefix + title, panel["title"])
                defaults = panel["fieldConfig"]["defaults"]
                self.assertEqual(unit, defaults["unit"])
                self.assertEqual("normal" if index in STACKED_PANELS else "none",
                                 defaults["custom"]["stacking"]["mode"])
                self.assertFalse(defaults["custom"]["spanNulls"])
                expression = panel["targets"][0]["expr"]
                self.assertIn(f'job="{source.job}"', expression)
                self.assertIn(f'{source.instance}=~"{source.selector}"', expression)
                if 14 <= index <= 15:
                    self.assertIn('threshold="$cpu_concentration_threshold"', expression)
                    self.assertNotIn("sum by", expression)
                    self.assertNotIn("rate(", expression)
                    self.assertNotIn(source.grouping, expression)
                    self.assertNotIn("last_over_time", expression)
                if source.instance == "broker_id" and index != 20:
                    self.assertIn('"a_category_order", "", "category"', expression)
                    self.assertIn('"a_category_order", "~other", "category"', expression)
                if 12 <= index <= 13:
                    self.assertEqual(2, expression.count(source.grouping))
                    self.assertIn("> 0)", expression)
                if 16 <= index <= 19:
                    self.assertIn(f'state="{("runnable", "blocked", "waiting", "timed_waiting")[index - 16]}"', expression)
                if index != 20:
                    reference = panels[0 if index in GROUP_PANELS else 1]["fieldConfig"]["overrides"]
                    self.assertEqual(reference, panel["fieldConfig"]["overrides"])
                    colors = {
                        rule["properties"][0]["value"]["fixedColor"] for rule in reference
                    }
                    self.assertIn("purple", colors)
                    self.assertEqual(index in GROUP_PANELS, set(JIT_GROUP_COLORS.values()) <= colors)
                grid = panel["gridPos"]
                cells = {(x, y) for x in range(grid["x"], grid["x"] + grid["w"])
                         for y in range(grid["y"], grid["y"] + grid["h"])}
                self.assertTrue(cells.isdisjoint(occupied), panel["title"])
                occupied.update(cells)

        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "aws.json"
            materialize_environment_dashboard(source_path, target, environment="aws", kafka_mode="msk")
            once = load_json(target)
            materialize_environment_dashboard(target, target, environment="aws", kafka_mode="msk")
            self.assertEqual(once, load_json(target))
            aws_rows = {row["title"]: row["panels"] for row in layout_panels(once)}
            self.assertNotIn("Host Services: Kafka Thread Stats", aws_rows)
            self.assertTrue({"Thread Stats", "Warmup Kafka Thread Stats"} <= aws_rows.keys())
            sections = {section["title"]: section for _, section in dashboard_sections(once["spec"]["layout"])}
            pod = sections["Application"]["variables"][0]["spec"]
            self.assertIn('namespace="ckc-app"', pod["definition"])
            for title in ("Thread Stats", "Warmup Kafka Thread Stats"):
                threshold = next(v["spec"] for v in sections[title]["variables"]
                                 if v["spec"]["name"] == "cpu_concentration_threshold")
                self.assertEqual("0.9", threshold["current"]["value"])
                self.assertEqual({"0.5", "0.9", "0.99"}, {option["value"] for option in threshold["options"]})
            alloy = (source_path.parents[3] / "aws/runner-assets/bin/create-lab.sh").read_text()
            for title, scrape_job in (("Thread Stats", "ckc_demo"), ("Warmup Kafka Thread Stats", "warmup_kafka_thread_stats")):
                scrape = re.search(rf'prometheus\.scrape "{scrape_job}" \{{([^}}]+)}}', alloy)
                interval = re.search(r'scrape_interval\s*=\s*"([^"]+)"', scrape[1])[1]
                self.assertEqual("15s", interval)
                panels = aws_rows[title]
                for index in (14, 15):
                    expression = panels[index]["targets"][0]["expr"]
                    self.assertRegex(
                        expression,
                        rf"last_over_time\(thread_stats_(?:group|category)_cpu_concentration_threads"
                        rf"\{{[^}}]+}}\[{interval}]\)",
                    )
                self.assertNotIn("last_over_time", panels[0]["targets"][0]["expr"])

    def test_partition_gauges_are_generated_for_both_environments(self) -> None:
        source = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        self.assertEqual(load_json(source), generate_partition_panels(load_json(source)))
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "dashboard.json"
            for environment, kafka_mode in (("internal-lab", "kubernetes"), ("aws", "msk")):
                with self.subTest(environment=environment):
                    materialize_environment_dashboard(source, target, environment=environment, kafka_mode=kafka_mode)
                    rows = {row["title"]: row["panels"] for row in layout_panels(load_json(target))}
                    for row, (topic, suffix, _) in TOPICS.items():
                        ingress, lag = rows[row][-2:]
                        self.assertEqual(["Partition Ingress Rate", "Partition Consumer Lag"],
                                         [panel["title"] for panel in (ingress, lag)])
                        self.assertEqual(ingress["gridPos"]["y"], lag["gridPos"]["y"])
                        for x, panel in zip((0, 12), (ingress, lag), strict=True):
                            self.assertEqual(x, panel["gridPos"]["x"])
                            self.assertEqual(12, panel["gridPos"]["w"])
                            self.assertEqual("bargauge", panel["type"])
                            self.assertEqual("horizontal", panel["options"]["orientation"])
                            self.assertEqual("manual", panel["options"]["sizing"])
                            self.assertGreaterEqual(panel["options"]["minVizHeight"], 20)
                            self.assertTrue(panel["targets"][0]["instant"])
                            self.assertFalse(panel["targets"][0]["range"])
                        self.assertEqual(ingress_expression(topic), ingress["targets"][0]["expr"])
                        self.assertEqual(lag_expression(topic, f"partition_consumer_group_{suffix}"),
                                         lag["targets"][0]["expr"])

    @unittest.skipUnless(shutil.which("promtool"), "promtool is required for PromQL execution")
    def test_partition_queries_preserve_zeroes_and_use_only_observed_samples(self) -> None:
        topic = "order.events.v1"
        group = "ckc-demo-order"

        def offsets(partition, values, pod="exporter"):
            return {
                "series": f'kafka_topic_partition_current_offset{{topic="{topic}",partition="{partition}",pod="{pod}"}}',
                "values": values,
            }

        def lag(partition, values, consumergroup=group):
            return {
                "series": f'kafka_consumergroup_lag{{topic="{topic}",partition="{partition}",consumergroup="{consumergroup}"}}',
                "values": values,
            }

        def committed(partition, values):
            return {
                "series": 'redpanda_kafka_consumer_group_committed_offset'
                          f'{{redpanda_topic="{topic}",redpanda_partition="{partition}",redpanda_group="{group}"}}',
                "values": values,
            }

        def test(expression, expected, *, group_label=""):
            return {
                "expr": expression, "eval_time": "2m30s",
                "exp_samples": [{"labels": f'{{{group_label}partition="{partition}"}}', "value": value}
                                for partition, value in expected.items()],
            }

        ingress = ingress_expression(topic)
        restarted_ingress = ingress.replace("$__range", "2m").replace("${__from}", "30000")
        ingress = ingress.replace("$__range", "1m").replace("${__from}", "90000")
        query = (lag_expression(topic, "group").replace("$__range", "1m")
                 .replace("${group:regex}", group).replace("${__from}", "90000"))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "partitions.yaml"
            path.write_text(yaml.safe_dump({"evaluation_interval": "15s", "tests": [{
                "name": "measured zeroes, missing lag samples, and the offset fallback",
                "interval": "15s",
                "input_series": [
                    offsets("0", "0+150x10"), offsets("1", "42+0x10"), offsets("2", "0+300x10"),
                    offsets("3", "100+0x5 _ _ _ _ _"), offsets("4", "0+450x10"),
                    lag("0", "0+0x7 25 7 0"), lag("1", "0+0x10"), lag("2", "0+0x10", "other"),
                    committed("0", "0+0x10"), committed("2", "0+295x10"),
                    committed("3", "100+0x10"), committed("4", "-1+0x10"),
                    offsets("5", "0+150x10"), committed("5", "0+150x7 _ 1350 1500"),
                ],
                "promql_expr_test": [
                    test(f"round({ingress}, 0.001)", {"0": 10, "1": 0, "2": 20, "4": 30, "5": 10}),
                    test(query, {"0": 25, "1": 0, "2": 50, "5": 0}, group_label=f'consumergroup="{group}",'),
                ],
            }, {
                "name": "stitch a partition across an exporter restart and keep single observations missing",
                "interval": "15s",
                "input_series": [
                    offsets("0", "0+150x10"),
                    offsets("1", "0+150x5 stale _ _ _ _", pod="exporter-old"),
                    offsets("1", "_x6 900+150x4", pod="exporter-new"),
                    offsets("2", "_x8 900 _ _"),
                ],
                "promql_expr_test": [test(f"round({restarted_ingress}, 0.001)", {"0": 10, "1": 10})],
            }, {
                "name": "pair offset samples across scrape skew and reject unsynchronized pairs",
                "interval": "5s",
                "input_series": [
                    offsets("0", "_x20 100 _ _ 250 _ _ 400 _ _ 550 _"),
                    offsets("0", "_x19 900", pod="older-exporter"),
                    committed("0", "_x21 100 _ _ 250 _ _ 400 _ _ 550"),
                    offsets("1", "_x26 400"),
                    committed("1", "_x24 250"),
                ],
                "promql_expr_test": [test(query, {"0": 0}, group_label=f'consumergroup="{group}",')],
            }]}))
            result = subprocess.run(["promtool", "test", "rules", str(path)], capture_output=True, text=True)
            self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_metric_export_ignores_grafana_interpolation(self) -> None:
        self.assertEqual(
            {"thread_stats_threads", "kafka_consumer_records_total"},
            referenced_metric_names(
                'sum by (${kafka_thread_stats_grouping:raw}) '
                '(thread_stats_threads{broker_id=~"$kafka_thread_stats_broker"}) + kafka_consumer_records_total'
            ),
        )
        dashboard_path = Path(__file__).resolve().parents[1] / "grafana/dashboards"
        metrics = metric_names_from_dashboard(dashboard_path)
        self.assertNotIn("kafka_thread_stats_broker", metrics)
        self.assertNotIn("kafka_thread_stats_grouping", metrics)
        self.assertIn("thread_stats_group_cpu_concentration_threads", metrics)
        self.assertIn("thread_stats_category_cpu_concentration_threads", metrics)

    def test_patches_time_summary_environment_and_capabilities(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source.json"
            target = root / "target.json"
            source.write_text(json.dumps({
                "uid": "old",
                "title": "Old",
                "time": {"from": "now-30m", "to": "now"},
                "panels": [
                    {"id": 1, "type": "row", "title": "Run", "gridPos": {"y": 0}},
                    {"id": 2, "type": "row", "title": "Host", "gridPos": {"y": 1}, "panels": []},
                    {"id": 4, "type": "row", "title": "Pod", "gridPos": {"y": 2}, "panels": [
                        {"id": 5, "type": "timeseries", "title": "Context Switches"},
                    ]},
                    {"id": 3, "type": "timeseries", "title": "CPU", "gridPos": {"y": 3}, "targets": [{"expr": 'container_cpu_usage_seconds_total{namespace="ckc-perf"}'}]},
                ],
            }))
            result = patch_dashboard(
                source,
                target,
                title="AWS run",
                panel_html="hello",
                start=datetime(2026, 8, 30, 10, 1, 20, tzinfo=timezone.utc),
                end=datetime(2026, 8, 30, 10, 11, 40, tzinfo=timezone.utc),
                excluded_row_titles={"Host"},
                excluded_panel_titles={"Context Switches"},
                substitutions={'namespace="ckc-perf"': 'namespace="ckc-app"'},
            )
            dashboard = json.loads(target.read_text())
            self.assertEqual("ckc-experiment", dashboard["uid"])
            self.assertEqual({"from": "2026-08-30T10:01Z", "to": "2026-08-30T10:12Z"}, dashboard["time"])
            self.assertEqual("Experiment", dashboard["panels"][0]["title"])
            self.assertNotIn("Host", [panel.get("title") for panel in dashboard["panels"]])
            self.assertNotIn("Context Switches", json.dumps(dashboard))
            self.assertIn('namespace="ckc-app"', dashboard["panels"][3]["targets"][0]["expr"])
            self.assertEqual(["Host"], result["excluded_rows"])
            self.assertEqual(["Context Switches"], result["excluded_panels"])

    def test_materializes_live_dashboard_for_each_environment(self) -> None:
        source = Path(__file__).resolve().parents[1] / "grafana/dashboards/ckc-overview.json"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cases = [
                ("internal-lab", "kubernetes", True, False, 'namespace="ckc-perf"'),
                ("aws", "kubernetes", False, False, 'namespace="ckc-app"'),
                ("aws", "msk", False, True, 'namespace="ckc-app"'),
            ]
            for environment, kafka_mode, has_host_rows, has_msk, namespace in cases:
                target = root / f"{environment}-{kafka_mode}.json"
                materialize_environment_dashboard(
                    source,
                    target,
                    environment=environment,
                    kafka_mode=kafka_mode,
                )
                content = target.read_text(encoding="utf-8")
                decoded_content = str(json.loads(content))
                self.assertEqual(has_host_rows, "Host Services: Redis" in content)
                self.assertEqual(has_msk, "MSK CloudWatch Time Lag" in content)
                self.assertEqual(has_msk, "AWS Managed Dependencies" in content)
                self.assertIn(namespace, decoded_content)
                options = environment_dashboard_options(environment, kafka_mode)
                restored = root / f"{environment}-{kafka_mode}-restore.json"
                patch_dashboard(source, restored, title="Experiment", panel_html="", start=None, end=None, **options)
                for path in (target, restored):
                    dashboard = read_dashboard(path)
                    rows = {panel["title"]: panel for panel in dashboard["panels"]}
                    panels = {panel["title"]: panel for panel in rows["Application Resources"]["panels"]}
                    query = panels["Application CPU"]["targets"][0]["expr"]
                    self.assertIn(f'irate(container_cpu_usage_seconds_total{{{namespace}', query)
                    freshness = "present_over_time" if environment == "aws" else "timestamp"
                    self.assertIn(f'{freshness}(container_cpu_usage_seconds_total{{{namespace}', query)
                    targets = panels["Application CPU and Autoscaling"]["targets"]
                    self.assertTrue(all(namespace in target["expr"] for target in targets))
                    replicas = targets[-1]["expr"]
                    self.assertIn("kube_deployment_status_replicas", replicas)
                    self.assertIn(f'{freshness}(container_memory_working_set_bytes{{{namespace}', replicas)
                    memory = panels["Application Container Working Set — Total"]["targets"][0]["expr"]
                    network = panels["Workload Network by Component"]["targets"][-1]["expr"]
                    broker = rows["Warmup Kafka"]["panels"][0]["targets"][0]["expr"]
                    self.assertEqual(environment == "aws", "last_over_time(" in memory)
                    self.assertIn(f'{freshness}(container_network_receive_bytes_total', network)
                    self.assertIn(f'{freshness}(container_cpu_usage_seconds_total', broker)
                    self.assertEqual(has_host_rows, "Kubernetes Nodes" in rows)

    def test_prepares_aws_bundle_from_an_archived_dashboard(self) -> None:
        repo_root = Path(__file__).resolve().parents[4]
        source = repo_root / "demo/infra/shared/grafana/dashboards/ckc-overview.json"
        with tempfile.TemporaryDirectory() as directory:
            result = Path(directory)
            run = result / "runs" / "aws-run"
            run.mkdir(parents=True)
            (run / "run-metadata.json").write_text('{"run_id":"aws-run","kafka_mode":"msk"}')
            (result / "summary.json").write_text('{"experiments":[{"experiment":"aws-run"}]}')
            materialize_environment_dashboard(source, result / "live.json", environment="aws", kafka_mode="msk")
            (result / "config").mkdir()
            (result / "config/ckc-overview.json").write_bytes(source.read_bytes())
            saved = read_dashboard(result / "live.json")
            prepare(result, repo_root, "aws")
            dashboard = read_dashboard(result / "config/ckc-experiment.json")
            archived = {panel["title"]: panel for panel in saved["panels"]}
            restored = {panel["title"]: panel for panel in dashboard["panels"]}
            self.assertIn("AWS Managed Dependencies", restored)
            saved_panels = archived["Application Resources"]["panels"]
            restored_panels = restored["Application Resources"]["panels"]
            for before, after in zip(saved_panels, restored_panels, strict=True):
                self.assertEqual(before["targets"], after["targets"])
            self.assertIn("[45s]", restored_panels[0]["targets"][0]["expr"])

    def test_uses_latest_aws_lab_context_for_live_dashboard_mode(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            older = root / "load-lab-old.json"
            newer = root / "load-lab-new.json"
            older.write_text(json.dumps({"kafka_mode": "kubernetes"}), encoding="utf-8")
            newer.write_text(json.dumps({"kafka_mode": "msk"}), encoding="utf-8")
            older.touch()
            newer.touch()
            older_time = newer.stat().st_mtime - 10
            os.utime(older, (older_time, older_time))

            self.assertEqual("msk", _latest_kafka_mode(root))

    def test_extracts_dashboard_metrics(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "dashboard.json").write_text(json.dumps({"targets": [{"expr": "rate(demo_requests_total[5m])"}]}))
            self.assertEqual(["demo_requests_total"], metric_names_from_dashboard(root))

    def test_shared_experiment_panel_links_run_and_logs_to_exact_ranges(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            run_dir = Path(directory)
            (run_dir / "run-metadata.json").write_text(json.dumps({
                "run_id": "run-a",
                "test_name": "ckc.fixed.2<&",
                "test_definition": "6min",
                "load_test": {"base_tps": 12000},
            }))
            (run_dir / "run-status.json").write_text(json.dumps({
                "status": "COMPLETED",
                "orchestration_started_at": "2026-08-31T09:58:20Z",
                "started_at": "2026-08-31T10:01:20Z",
                "ended_at": "2026-08-31T10:07:40Z",
            }))
            panel = experiment_panel(
                result_type="run",
                result_dir=run_dir,
                run_dirs=[run_dir],
                start=datetime(2026, 8, 31, 10, 1, 20, tzinfo=timezone.utc),
                end=datetime(2026, 8, 31, 10, 7, 40, tzinfo=timezone.utc),
            )
            panel_html = panel.html
            reset, all_logs, timeline, logs = (unescape(url) for url in re.findall(r'href="([^"]+)"', panel_html))
            self.assertEqual(reset, timeline)
            self.assertEqual(all_logs, logs)
            self.assertIn("from=1788170460000", timeline)
            self.assertIn("to=1788170880000", timeline)
            self.assertIn(">Reset Experiment Timeline</a>", panel_html)
            self.assertIn(">ckc.fixed.2&lt;&amp;</a>", panel_html)
            self.assertIn("</a> | <a", panel_html)
            self.assertIn("border-radius:4px", panel_html)
            self.assertIn('style="color:#fff">Logs</a>', panel_html)
            self.assertIn("margin-top:13px", panel_html)
            self.assertIn("padding:2px 8px", panel_html)
            self.assertEqual(3, panel.grid_height)
            self.assertTrue(panel_html.split(">", 1)[1].startswith("<code>6min</code>, base TPS <code>12000</code> | "))

            params = parse_qs(urlsplit(logs).query)
            self.assertEqual(["1"], params["schemaVersion"])
            pane = json.loads(params["panes"][0])["logs"]
            self.assertEqual({"from": "1788170280000", "to": "1788170880000"}, pane["range"])
            self.assertEqual('{run_id="run-a"}', pane["queries"][0]["expr"])

    def test_experiment_panel_reserves_height_for_wrapped_target_badges(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            result = Path(directory)
            (result / "summary.json").write_text(json.dumps({"experiments": [{
                "targets": [{"name": f"target-with-a-long-label-{index}"} for index in range(10)],
            }]}))
            panel = experiment_panel(result_type="experiment", result_dir=result, run_dirs=[], start=None, end=None)

        self.assertIn("flex-wrap:wrap", panel.html)
        self.assertEqual(10, panel.html.count("border-radius:4px"))
        self.assertEqual(5, panel.grid_height)

    def test_experiment_panel_keeps_all_markers_for_a_repeated_target_name(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            result = Path(directory)
            (result / "summary.json").write_text(json.dumps({"experiments": [{
                "targets": [
                    {"name": "ckc.cpu-60", "started_at": "2026-08-31T10:01:00Z"},
                    {"name": "ckc.cpu-60", "started_at": "2026-08-31T10:02:00Z"},
                ],
            }]}))
            panel = experiment_panel(result_type="experiment", result_dir=result, run_dirs=[], start=None, end=None)

        query, = panel.annotation_queries
        self.assertEqual({"type": "tags", "tags": ["ckc.cpu-60"], "limit": 2}, query["target"])
        self.assertEqual("#497A3C", query["iconColor"])
        self.assertEqual(2, len({marker["time"] for marker in panel.annotations}))
        self.assertTrue(all(marker["tags"] == ["ckc.cpu-60"] for marker in panel.annotations))


if __name__ == "__main__":
    unittest.main()
