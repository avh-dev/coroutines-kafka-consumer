from __future__ import annotations

import json
from collections import Counter
from copy import deepcopy
import shutil
import subprocess
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import yaml

HELPERS = Path(__file__).resolve().parents[1] / "assets" / "helpers"
sys.path.insert(0, str(HELPERS))

from experiment_report.analyze import (  # noqa: E402
    analyze_experiment,
    configured_measurement_windows,
    configuration,
    latency_profile_matches,
    normalize_chaos_scenarios,
    parse_load_profile,
    peak_telemetry_fleet_size,
    requested_pod_capacity,
    resolved_environment_topologies,
)
from experiment_report.generate import generate_experiment_reports, write_report  # noqa: E402
from experiment_report.latency_distribution import (  # noqa: E402
    LatencyDistribution,
    format_delay_beyond_target,
    shared_latency_boundaries,
    target_latency_distribution,
)
from experiment_report.markdown import (  # noqa: E402
    adaptive_freshness_thresholds,
    e2e_compliance_cells,
    freshness_count_over,
    provenance_block,
    render_markdown,
)
from experiment_report.model import ExperimentReport, LatencySlaResult  # noqa: E402
from experiment_report.prometheus import STANDARD_MEASUREMENTS  # noqa: E402
from experiment_report import svg as svg_renderer  # noqa: E402
from experiment_report.results_timeline import (  # noqa: E402
    drain_description,
    filter_flow_curve,
    processed_curve_floor,
    results_timeline_svgs,
    simplify_flow,
    smooth_flow,
)


class ExperimentReportTest(unittest.TestCase):
    def render_diagnostics(self, report_dir: Path) -> str:
        model = yaml.safe_load((report_dir / "report-model.yaml").read_text(encoding="utf-8"))
        return render_markdown(ExperimentReport.from_dict(model), diagnostics=True)

    def test_requested_pod_capacity_uses_observed_replicas_and_resolved_requests(self) -> None:
        measurements = {"application_replicas_average": 3.5}

        requested_pod_capacity(
            measurements,
            {"resources": {"requests": {"cpu": "200m", "memory": "512Mi"}}},
            3600,
        )

        self.assertEqual(3.5, measurements["application_pod_hours"])
        self.assertAlmostEqual(0.7, measurements["application_requested_vcpu_hours"])
        self.assertEqual(1.75, measurements["application_requested_gib_hours"])

    def test_full_run_measurement_window_is_implicit(self) -> None:
        windows = configured_measurement_windows(
            {
                "measurement_windows": [
                    {"name": "complete", "start_seconds": 0, "duration_seconds": 60},
                    {"name": "steady", "start_seconds": 20, "duration_seconds": 30},
                ]
            },
            60,
        )

        self.assertEqual(["steady"], [window["name"] for window in windows])

    def test_configuration_reads_flat_resolved_producer_settings(self) -> None:
        result = configuration({
            "application": {"profile": "ckc"},
            "load_test": {
                "kafka_producer_linger_ms": 300,
                "kafka_producer_batch_size": 32768,
                "kafka_producer_compression_type": "lz4",
                "kafka_producer_buffer_memory": 67108864,
                "order_kafka_producer_batch_size": 524288,
            },
            "run_plan": {"topics": [{"name": "order"}, {"name": "telemetry"}]},
        })

        order, telemetry = result["topics"]
        self.assertEqual(300, order["producer"]["linger_ms"])
        self.assertEqual(524288, order["producer"]["batch_size"])
        self.assertEqual("lz4", order["producer"]["compression_type"])
        self.assertEqual(67108864, order["producer"]["buffer_memory"])
        self.assertEqual(32768, telemetry["producer"]["batch_size"])

    def test_configuration_preserves_hpa_range(self) -> None:
        result = configuration({
            "application": {"profile": "ckc"},
            "run_plan": {
                "application": {
                    "hpa": {"enabled": True, "minReplicas": 2, "maxReplicas": 12},
                }
            },
        })

        self.assertEqual(
            {"enabled": True, "minReplicas": 2, "maxReplicas": 12},
            result["hpa"],
        )

    def test_sla_compliance_compares_the_complement_instead_of_near_hundred_percentages(self) -> None:
        values = [
            {"processed": 1000, "e2e_latency": {"count": 1000, "exceeded": 45}},
            {"processed": 1000, "e2e_latency": {"count": 1000, "exceeded": 5}},
        ]

        cells = e2e_compliance_cells(
            values,
            denominator="processed",
            primary_label="within SLA",
            complement_label="outside SLA",
            comparison_noun="SLA misses",
            zero_note="no observed SLA misses",
        )

        self.assertIn("95.50% within SLA", cells[0])
        self.assertIn("4.50% outside SLA · 45 messages · baseline", cells[0])
        self.assertIn("99.50% within SLA", cells[1])
        self.assertIn("0.500% outside SLA · 5 messages · 9.00× fewer SLA misses", cells[1])
        self.assertIn('class="champion"', cells[1])
        self.assertNotIn("1.04×", "".join(cells))

    def test_sla_compliance_handles_zero_misses_without_an_infinite_multiplier(self) -> None:
        values = [
            {"processed": 1000, "e2e_latency": {"count": 1000, "exceeded": 5}},
            {"processed": 1000, "e2e_latency": {"count": 1000, "exceeded": 0}},
        ]
        cells = e2e_compliance_cells(
            values,
            denominator="processed",
            primary_label="within SLA",
            complement_label="outside SLA",
            comparison_noun="SLA misses",
            zero_note="no observed SLA misses",
        )

        self.assertIn("100.00% within SLA", cells[1])
        self.assertIn("0% outside SLA · 0 messages · no observed SLA misses", cells[1])
        self.assertNotIn("∞", "".join(cells))

        reversed_cells = e2e_compliance_cells(
            list(reversed(values)),
            denominator="processed",
            primary_label="within SLA",
            complement_label="outside SLA",
            comparison_noun="SLA misses",
            zero_note="no observed SLA misses",
        )
        self.assertIn("SLA misses appeared", reversed_cells[1])

    def test_sla_compliance_keeps_invalid_timestamps_out_of_target_misses(self) -> None:
        cells = e2e_compliance_cells(
            [{"processed": 1000, "e2e_latency": {"count": 340, "exceeded": 0}}],
            denominator="processed",
            primary_label="within SLA",
            complement_label="outside SLA",
            comparison_noun="SLA misses",
            zero_note="no observed SLA misses",
        )

        self.assertIn("100.00% within SLA · 340 measured", cells[0])
        self.assertIn("0% outside SLA · 0 messages", cells[0])
        self.assertNotIn("unmeasured", cells[0])

    def test_application_resources_are_averaged_after_summing_live_pods(self) -> None:
        cpu_query = STANDARD_MEASUREMENTS["cpu_average_cores"]
        memory_query = STANDARD_MEASUREMENTS["application_memory_average_mib"]

        self.assertIn("avg_over_time((sum(rate(", cpu_query)
        self.assertIn("[1m])))[{window}:15s]", cpu_query)
        self.assertIn('namespace=~"ckc-perf|ckc-app"', cpu_query)
        self.assertIn("avg_over_time((sum(container_memory_working_set_bytes", memory_query)
        self.assertIn("))[{window}:15s]", memory_query)
        self.assertNotIn("sum(avg_over_time", memory_query)

    def test_runtime_time_series_renders_lag_and_per_topic_hpa_replicas(self) -> None:
        target = SimpleNamespace(
            name="ckc",
            configuration={
                "deployment_mode": "per_topic",
                "workloads": {
                    "order": {"hpa": {"enabled": True}},
                    "batch": {"hpa": {"enabled": False}},
                },
            },
            time_series={
                "published_rps": [{"at_seconds": 0, "value": 100}, {"at_seconds": 60, "value": 200}],
                "processed_rps": [{"at_seconds": 0, "value": 90}, {"at_seconds": 60, "value": 195}],
                "consumer_lag_records": [{"at_seconds": 0, "value": 0}, {"at_seconds": 60, "value": 25}],
                "application_replicas": [{"at_seconds": 0, "value": 2}, {"at_seconds": 60, "value": 4}],
            },
        )

        rendered = svg_renderer.runtime_time_series_svg(SimpleNamespace(targets=[target]))

        self.assertIn("Input and processed throughput", rendered)
        self.assertIn("Consumer lag", rendered)
        self.assertIn("Application replicas", rendered)
        self.assertIn('stroke-dasharray="7 5"', rendered)

    def test_aws_capacity_measurements_cover_managed_dependencies_and_workload_pods(self) -> None:
        self.assertIn(
            "aws_kafka_cpu_user_average",
            STANDARD_MEASUREMENTS["msk_cpu_average_percent"],
        )
        self.assertIn(
            "aws_kafka_network_processor_avg_idle_percent_minimum",
            STANDARD_MEASUREMENTS["msk_network_processor_utilization_max_percent"],
        )
        for measurement in (
            "msk_network_processor_utilization_max_percent",
            "msk_request_handler_utilization_max_percent",
        ):
            query = STANDARD_MEASUREMENTS[measurement]
            self.assertIn("clamp(100 * (1 - min(min_over_time(", query)
            self.assertNotIn("100 - min", query)
        self.assertIn(
            "aws_elasticache_engine_cpuutilization_maximum",
            STANDARD_MEASUREMENTS["redis_engine_cpu_max_percent"],
        )
        self.assertIn(
            'container="load-test"',
            STANDARD_MEASUREMENTS["load_test_cpu_average_cores"],
        )
        self.assertIn(
            'container="demo-stubs"',
            STANDARD_MEASUREMENTS["stubs_cpu_average_cores"],
        )

    def test_generator_delivery_measurements_use_kubernetes_pod_counters(self) -> None:
        for name in (
            "producer_records_sent_total",
            "producer_records_acked_total",
            "producer_records_failed_total",
        ):
            query = STANDARD_MEASUREMENTS[name]
            self.assertIn("ckc_load_test_producer_records_", query)
            self.assertIn('job="ckc-load-test"', query)
            self.assertIn('pod=~"ckc-load-test-.+"', query)
            self.assertIn("increase(", query)

    def test_context_switch_measurement_uses_application_thread_stats(self) -> None:
        for switch_type in ("voluntary", "involuntary"):
            query = STANDARD_MEASUREMENTS[f"{switch_type}_context_switches_average_per_second"]
            self.assertIn("thread_stats_context_switches_total", query)
            self.assertIn('job="ckc-demo"', query)
            self.assertIn('pod=~"ckc-demo-.+"', query)
            self.assertIn(f'type="{switch_type}"', query)
            self.assertNotIn("namedprocess_", query)

    def test_peak_telemetry_fleet_size_is_aggregate_across_shards_and_workers(self) -> None:
        self.assertEqual(
            202,
            peak_telemetry_fleet_size(
                {
                    "telemetry_source_mode": "FLEET",
                    "base_tps": 101,
                    "workers": 2,
                    "shards": 2,
                    "cauldron_telemetry_percent": 40,
                    "telemetry_publish_interval_seconds": 5,
                },
                [{"start_percent": 0, "end_percent": 100}],
            ),
        )

    def test_freshness_thresholds_follow_the_worst_shared_tail(self) -> None:
        histograms = [
            {1_000: 50, 8_000: 30, 25_000: 15, 65_000: 4, 125_000: 1},
            {1_000: 50, 12_000: 30, 35_000: 15, 75_000: 4, 180_000: 1},
        ]
        thresholds = adaptive_freshness_thresholds(histograms, 1)
        self.assertEqual(sorted(set(thresholds)), thresholds)
        self.assertGreaterEqual(thresholds[0], 1)
        self.assertTrue(all(any(freshness_count_over(histogram, value) for histogram in histograms) for value in thresholds))
        self.assertLessEqual(len(thresholds), 4)

    def test_freshness_thresholds_omit_empty_or_duplicate_rows(self) -> None:
        self.assertEqual([], adaptive_freshness_thresholds([{}], 1))
        self.assertEqual([1], adaptive_freshness_thresholds([{2_000: 10}], 1))

    def test_latency_result_must_match_resolved_profile(self) -> None:
        result = LatencySlaResult(
            id="business-events",
            title="Business events",
            topics=["order.events.v1"],
            max_ms=2000,
            allowed_exceed_percent=1.0,
            processed=1,
            measured=1,
            unmeasured=0,
            within_sla=1,
            exceeded=0,
            exceeded_percent=0.0,
            max_observed_ms=100,
            invalid_negative_latency=0,
            status="PASS",
        )
        configured = [
            {
                "id": "business-events",
                "topics": ["order.events.v1"],
                "max_ms": 2000,
                "allowed_exceed_percent": 1.0,
            }
        ]
        self.assertTrue(latency_profile_matches(configured, [result]))
        configured[0]["max_ms"] = 1000
        self.assertFalse(latency_profile_matches(configured, [result]))

    def write_yaml(self, path: Path, value: object) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(yaml.safe_dump(value, sort_keys=False), encoding="utf-8")

    def write_json(self, path: Path, value: object) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value), encoding="utf-8")

    def write_acceptance(self, root: Path, value: dict) -> None:
        path = root / "lab/experiments/comparison.yaml"
        experiment = yaml.safe_load(path.read_text(encoding="utf-8"))
        experiment["acceptance"] = value
        self.write_yaml(path, experiment)

    def fixture(self, root: Path, missing_terminal: int = 0) -> Path:
        lab_root = root / "lab"
        experiment_path = lab_root / "experiments" / "comparison.yaml"
        self.write_yaml(
            experiment_path,
            {
                "name": "comparison",
                "full-name": "Comparison <one> & two",
                "description": "Compare <one> & two.",
                "acceptance": {
                    "criteria": [{
                        "id": "no-loss",
                        "title": "No loss",
                        "source": "audit",
                        "path": ["totals", "missing_terminal"],
                        "operator": "eq",
                        "threshold": 0,
                        "unit": "records",
                    }],
                },
                "targets": [{"name": "target-a", "profile": "ckc"}],
            },
        )
        self.write_yaml(
            lab_root / "experiments" / "smoke-materialized" / "ckc" / "resolved-test.yaml",
            {
                "name": "smoke",
                "stubs": {
                    "error_rate_percent": 0,
                    "eta": {
                        "percentiles": {"p50": 10, "p90": 25, "p95": 40, "p99": 160, "p100": 300},
                    },
                    "flavour": {
                        "percentiles": {"p90": 4, "p95": 6, "p99": 8, "p100": 50},
                    },
                    "registry": {
                        "percentiles": {"p90": 2, "p95": 3, "p99": 4, "p100": 5},
                    },
                },
                "load_test": {
                    "shards": 2,
                    "cpu_request": "500m",
                    "memory_request": "512Mi",
                    "memory_limit": "1Gi",
                    "load_profile": "0 -> (10s, warmup) -> 100 -> (60s, maximum) -> 100 -> (10s, cool-down) -> 0",
                    "measurement_windows": [
                        {"name": "max-load", "start_seconds": 20, "duration_seconds": 30},
                    ],
                    "order_event_percent": 60,
                    "batch_event_percent": 40,
                    "cauldron_telemetry_percent": 0,
                    "min_brewing_steps": 5,
                    "max_brewing_steps": 8,
                },
                "chaos_steps": [
                    {"at": "20s", "type": "pod_delete", "target": "ckc-demo"},
                    {"at": "40s", "duration": "10s", "type": "service_outage", "target": "kafka"},
                    {"at": "60s", "type": "service_restart", "target": "redis"},
                    {
                        "at": "70s",
                        "duration": "5s",
                        "type": "stubs_degradation",
                        "target": "demo-stubs",
                        "params": {
                            "error_rate_percent": 0,
                            "eta": {
                                "percentiles": {"p95": 150, "p99": 250, "p999": 300, "p100": 500},
                            },
                        },
                    },
                ],
                "diagnostic_steps": [{
                    "at": "30s",
                    "duration": "5s",
                    "type": "tcpdump",
                    "name": "max-load",
                    "targets": ["application", "load-test"],
                }],
            },
        )
        run_dir = root / "results" / "runs" / "run-a"
        self.write_json(
            run_dir / "run-metadata.json",
            {
                "started_at": "2026-08-07T10:00:00Z",
                "application": {
                    "profile": "ckc",
                    "run_profile": "ckc",
                    "replica_count": 2,
                    "stub_replica_count": 1,
                    "processing_dispatcher_type": "FIXED",
                    "worker_dispatcher_threads": 2,
                },
                "load_test": {
                    "shards": 2,
                    "workers": 1,
                    "base_tps": 100,
                },
                "run_plan": {
                    "topics": [
                        {
                            "name": "order",
                            "processing_mode": "AT_LEAST_ONCE_KEY_ORDERING",
                            "partitions": 4,
                            "worker_concurrency": 8,
                            "poll_loop_concurrency": 2,
                            "work_channel_capacity": 1024,
                        }
                    ]
                },
                "thread_stats_snapshots": {
                    "enabled": True,
                    "interval_seconds": 60,
                },
                "packet_captures": {
                    "enabled": True,
                },
                "environment_evidence": {
                    "environment": "internal-lab",
                    "platform": "K3s",
                    "kubernetes": {"version": "v1.33.0+k3s"},
                    "kafka": {"mode": "docker", "brokers": 1, "kafka_version": "4.3.1"},
                    "redis": {"mode": "Docker container", "version": "7.4"},
                    "nodes": [{
                        "name": "optilab",
                        "cpu": "8",
                        "memory": "32768000Ki",
                        "allocatable_cpu": "7",
                        "allocatable_memory": "30000000Ki",
                        "architecture": "amd64",
                    }],
                    "hardware": {
                        "cpu_model": "Example CPU",
                        "logical_cpus": "8",
                        "max_mhz": "3000.0000",
                        "memory_bytes": 32 * 1024 ** 3,
                        "frequency": {
                            "configured_max_mhz": 2000,
                            "hardware_max_mhz": 3000,
                            "governors": ["ondemand"],
                        },
                    },
                    "java": {
                        "application": "21.0.12",
                        "stubs": "21.0.12",
                        "load_generator": "21.0.12",
                        "kafka": "21.0.11",
                    },
                    "workloads": {
                        "application": ["optilab"],
                        "producer": ["optilab"],
                        "stubs": ["optilab"],
                        "kafka": ["optilab"],
                        "redis": ["optilab"],
                    },
                    "observability": {
                        "kubernetes": [
                            {"name": "Prometheus", "version": "3.3.1"},
                            {"name": "Grafana Alloy", "version": "1.5.1"},
                        ],
                        "docker": [
                            {"name": "Fluent Bit", "version": "4.2.3"},
                            {"name": "Loki", "version": "3.3.2"},
                            {"name": "Grafana", "version": "11.6.0"},
                        ],
                    },
                },
            },
        )
        self.write_json(
            run_dir / "run-status.json",
            {
                "status": "completed",
                "exit_code": 0,
                "started_at": "2026-08-07T10:00:00Z",
                "ended_at": "2026-08-07T10:02:00Z",
            },
        )
        self.write_yaml(
            run_dir / "audit" / "summary.yaml",
            {
                "audit": {
                    "totals": {
                        "published": 1000,
                        "processed": 1000 - missing_terminal,
                        "missing_terminal": missing_terminal,
                        "duplicates": {"processed": 0},
                        "without_publish": {"processed": 0, "failed": 0, "dropped": 0},
                    }
                }
            },
        )
        self.write_json(
            run_dir / "diagnostics" / "thread-stats" / "summary.json",
            {
                "schema_version": 1,
                "status": "completed",
                "configuration": {"interval_seconds": 60},
                "cycles": 2,
                "pod_discovery_failures": 0,
                "empty_pod_cycles": 0,
                "snapshot_attempts": 4,
                "successful_snapshots": 4,
                "partial_snapshots": 0,
                "failed_snapshots": 0,
                "coverage_percent": 100.0,
                "pods": {"ckc-demo-a": {}, "ckc-demo-b": {}},
            },
        )
        (run_dir / "diagnostics" / "thread-stats" / "index.jsonl").write_text(
            '{"status":"success"}\n', encoding="utf-8"
        )
        (run_dir / "diagnostics" / "thread-stats" / "collector.log").write_text(
            "collector stopped\n", encoding="utf-8"
        )
        self.write_json(
            run_dir / "diagnostics" / "tcpdump" / "summary.json",
            {
                "status": "success",
                "captures_attempted": 2,
                "captures_succeeded": 2,
                "captures_failed": 0,
                "captures": [
                    {"target": "application", "status": "success", "raw_size_bytes": 2048, "compressed_size_bytes": 1024},
                    {"target": "load-test", "status": "success", "raw_size_bytes": 4096, "compressed_size_bytes": 2048},
                ],
            },
        )
        (run_dir / "diagnostics" / "tcpdump" / "index.jsonl").write_text(
            '{"status":"success"}\n', encoding="utf-8"
        )
        (run_dir / "diagnostics" / "tcpdump" / "executor.log").write_text(
            "diagnostics completed\n", encoding="utf-8"
        )
        pcap_roles = {}
        pcap_captures = []
        for role, wire_bytes, messages, batches, records in (
            ("producer", 20_000, 16, 8, 79),
            ("consumer", 24_000, 108, 6, 55),
        ):
            role_summary = {
                "capture_count": 1,
                "connections": {"observed": 3},
                "network": {
                    "captured_wire_bytes": wire_bytes,
                    "network_header_bytes": 4_000,
                    "network_overhead_percent": 20.0,
                    "tcp_payload_bytes": wire_bytes - 4_000,
                },
                "protocol": {
                    "kafka_messages": messages,
                    "kafka_pdu_bytes": 12_000,
                    "api_types": {
                        "Produce" if role == "producer" else "Fetch": {
                            "requests": 4 if role == "producer" else 12,
                            "responses": 4 if role == "producer" else 12,
                            "request_bytes": 8_000 if role == "producer" else 1_200,
                            "response_bytes": 400 if role == "producer" else 9_600,
                        },
                    },
                    "topic_api_types": {
                        "order.events.v1": {
                            "Produce" if role == "producer" else "Fetch": {
                                "requests": 3 if role == "producer" else 8,
                                "responses": 3 if role == "producer" else 8,
                                "request_bytes": 6_000 if role == "producer" else 800,
                                "response_bytes": 300 if role == "producer" else 6_400,
                            },
                        },
                        "cauldron.events.v1": {
                            "Produce" if role == "producer" else "Fetch": {
                                "requests": 1 if role == "producer" else 4,
                                "responses": 1 if role == "producer" else 4,
                                "request_bytes": 2_000 if role == "producer" else 400,
                                "response_bytes": 100 if role == "producer" else 3_200,
                            },
                        },
                        "__multiple_topics__": {
                            "Produce" if role == "producer" else "Fetch": {
                                "requests": 1,
                                "responses": 1,
                                "request_bytes": 250 if role == "producer" else 110,
                                "response_bytes": 25 if role == "producer" else 21,
                            },
                        },
                        "__unattributed__": {
                            "Produce" if role == "producer" else "Fetch": {
                                "requests": 1,
                                "responses": 1,
                                "request_bytes": 250 if role == "producer" else 110,
                                "response_bytes": 25 if role == "producer" else 21,
                            },
                        },
                    },
                    "record_batches": {
                        "batches": batches, "records": records, "batch_wire_bytes": 8_000,
                        "batch_header_bytes": 488, "compressed_record_bytes": 7_512,
                        "compression_ratio_percent": 24.0, "space_saving_percent": 76.0,
                    },
                    "topics": {
                        "order.events.v1": {
                            "batches": 2,
                            "records": 10,
                            "parsed_records": 10 if role == "producer" else 0,
                            "wire_bytes": 3_000,
                            "captured_wire_bytes": 4_000,
                            "value_bytes": 2_000 if role == "producer" else 0,
                            "uncompressed_record_bytes": 2_500 if role == "producer" else 0,
                            "compressed_record_bytes": 1_000 if role == "producer" else 0,
                            "codecs": {"lz4": 1} if role == "producer" else {},
                        },
                        "cauldron.events.v1": {
                            "batches": 2,
                            "records": 10,
                            "parsed_records": 10 if role == "producer" else 0,
                            "wire_bytes": 3_000,
                            "captured_wire_bytes": 4_000,
                            "value_bytes": 2_000 if role == "producer" else 0,
                            "uncompressed_record_bytes": 2_500 if role == "producer" else 0,
                            "compressed_record_bytes": 1_000 if role == "producer" else 0,
                            "codecs": {"lz4": 1} if role == "producer" else {},
                        },
                    },
                },
            }
            pcap_roles[role] = role_summary
            pcap_captures.append({
                "role": role,
                "status": "success",
                "capture": {"name": "max-load", "duration_seconds": 5},
                **role_summary,
            })
        self.write_json(
            run_dir / "diagnostics" / "pcap-analysis" / "summary.json",
            {
                "status": "success",
                "tshark_version": "TShark test",
                "captures": pcap_captures,
                "roles": pcap_roles,
                "warnings": [],
            },
        )
        (run_dir / "diagnostics" / "pcap-analysis" / "summary.txt").write_text(
            "Kafka packet capture analysis\n", encoding="utf-8"
        )
        (run_dir / "diagnostics" / "pcap-analysis" / "analyzer.log").write_text(
            "analysis complete\n", encoding="utf-8"
        )
        experiment_dir = root / "results" / "experiments" / "set-a"
        self.write_json(
            experiment_dir / "summary.json",
            {
                "experiment_set_id": "set-a",
                "experiments": [
                    {
                        "experiment": "comparison",
                        "description": "Compare <one> & two.",
                        "experiment_file": str(experiment_path),
                        "test_definition": "smoke",
                        "resolved_test_path": str(lab_root / "experiments/smoke-materialized/ckc/resolved-test.yaml"),
                        "base_tps": 100,
                        "exit_code": 0,
                        "targets": [
                            {
                                "name": "target-a",
                                "run_dir": str(run_dir),
                                "exit_code": 0,
                                "started_at": "2026-08-07T10:00:00Z",
                                "ended_at": "2026-08-07T10:02:00Z",
                            }
                        ],
                    }
                ],
            },
        )
        return experiment_dir / "summary.json"

    def test_parse_load_profile(self) -> None:
        phases = parse_load_profile("0 -> (1m, warmup) -> 100 -> (30s, steady) -> 100")
        self.assertEqual([60, 30], [phase["duration_seconds"] for phase in phases])
        self.assertEqual(60, phases[1]["start_seconds"])

    def test_normalize_duration_based_chaos_scenario(self) -> None:
        scenarios = normalize_chaos_scenarios(
            [
                {
                    "at": "4m10s",
                    "duration": "3m20s",
                    "type": "service_outage",
                    "target": "redis",
                }
            ]
        )
        self.assertEqual(250, scenarios[0]["at_seconds"])
        self.assertEqual(200, scenarios[0]["duration_seconds"])
        self.assertEqual(450, scenarios[0]["end_seconds"])
        self.assertEqual("outage", scenarios[0]["action"])
        self.assertEqual("Pause Redis", scenarios[0]["title"])
        self.assertEqual("2m", svg_renderer.format_phase_duration(120))
        self.assertEqual("2m 5s", svg_renderer.format_phase_duration(125))
        self.assertEqual("0m", svg_renderer.format_duration(0))
        self.assertEqual("20s", svg_renderer.format_duration(20))
        self.assertEqual("1h 5m 2s", svg_renderer.format_duration(3902))
        self.assertEqual(60, svg_renderer.horizontal_tick_seconds(7 * 60))
        self.assertEqual(120, svg_renderer.horizontal_tick_seconds(15 * 60))

    def test_chaos_titles_describe_operation_target_and_parameters(self) -> None:
        scenarios = normalize_chaos_scenarios(
            [
                {
                    "at": "10s",
                    "type": "deployment_scale",
                    "target": "ckc-demo",
                    "params": {"replicas": 3},
                },
                {
                    "at": "20s",
                    "type": "deployment_scale",
                    "target": "ckc-demo",
                    "params": {"replicas": 2},
                },
                {"at": "30s", "type": "pod_crash", "target": "ckc-demo"},
                {
                    "at": "40s",
                    "duration": "45s",
                    "type": "service_outage",
                    "target": "kafka",
                    "params": {"broker_id": 1},
                },
                {
                    "at": "50s",
                    "duration": "90s",
                    "type": "service_crash",
                    "target": "kafka",
                    "params": {"brokerId": 2},
                },
                {
                    "at": "60s",
                    "duration": "10s",
                    "type": "network_degradation",
                    "target": "redis",
                    "params": {"delay_ms": 50, "jitter_ms": 10, "loss_percent": 2, "rate": "100mbit"},
                },
            ],
            initial_application_replicas=2,
        )
        self.assertEqual(
            [
                "Scale application: 2 → 3 replicas",
                "Scale application: 3 → 2 replicas",
                "Crash random application pod",
                "Pause Kafka broker 1",
                "Kill Kafka broker 2; start after 1m 30s",
                "Degrade Redis network: +50 ms ± 10 ms, 2% loss, limit 100mbit",
            ],
            [scenario["title"] for scenario in scenarios],
        )

    def test_repeating_sequence_is_one_compact_chaos_interval(self) -> None:
        scenarios = normalize_chaos_scenarios(
            [{
                "at": "10m",
                "duration": "30m",
                "type": "sequence",
                "name": "replica-churn",
                "steps": [
                    {"type": "deployment_scale", "params": {"replicas": 3}},
                    {"type": "delay", "duration": "30s"},
                    {"type": "deployment_scale", "params": {"replicas": 2}},
                    {"type": "delay", "duration": "30s"},
                ],
            }],
            initial_application_replicas=2,
        )

        self.assertEqual(1, len(scenarios))
        self.assertEqual(600, scenarios[0]["at_seconds"])
        self.assertEqual(1800, scenarios[0]["duration_seconds"])
        self.assertEqual("ckc-demo", scenarios[0]["target"])
        self.assertEqual(
            "Repeating chaos sequence • Replica churn",
            scenarios[0]["title"],
        )
        self.assertEqual(
            [
                "Scale application: 2 → 3 replicas",
                "Wait",
                "Scale application: 3 → 2 replicas",
                "Wait",
            ],
            [step["title"] for step in scenarios[0]["steps"]],
        )
        sequence_card_width, sequence_card_height = svg_renderer.chaos_card_dimensions(scenarios[-1])
        self.assertGreaterEqual(sequence_card_width, 300)
        self.assertGreater(sequence_card_height, 170)

    def test_repeating_sequence_card_renders_nested_icons_timing_and_degradation(self) -> None:
        baseline = {
            "error_rate_percent": 0,
            "eta": {"percentiles": {"p90": 25, "p95": 40, "p99": 160, "p100": 300}},
        }
        scenarios = normalize_chaos_scenarios(
            [{
                "at": "1m",
                "duration": "2m",
                "type": "sequence",
                "name": "eta-tail-degradation",
                "steps": [
                    {"type": "deployment_scale", "target": "ckc-demo", "params": {"replicas": 3}},
                    {"type": "delay", "duration": "30s"},
                    {
                        "type": "stubs_degradation",
                        "target": "demo-stubs",
                        "duration": "10s",
                        "params": {"eta": {"percentiles": {"p95": 150, "p99": 250}}},
                    },
                ],
            }],
            baseline,
            initial_application_replicas=2,
        )
        report = SimpleNamespace(test_definition={
            "base_tps": 5000,
            "load_phases": [{
                "name": "maximum",
                "start_seconds": 0,
                "duration_seconds": 180,
                "start_percent": 100,
                "end_percent": 100,
            }],
            "load_topics": [],
            "chaos_scenarios": scenarios,
            "measurement_windows": [],
            "diagnostic_steps": [],
        })

        root = ET.fromstring(svg_renderer.load_profile_svg(report))
        namespace = "{http://www.w3.org/2000/svg}"
        sequence_card = next(
            element
            for element in root.iter(f"{namespace}g")
            if element.attrib.get("data-chaos-card") == "sequence"
        )
        steps = [
            element
            for element in sequence_card.iter(f"{namespace}g")
            if element.attrib.get("data-sequence-step")
        ]
        self.assertEqual(
            ["deployment_scale", "delay", "stubs_degradation"],
            [step.attrib["data-scenario-type"] for step in steps],
        )
        self.assertEqual(
            {"sequence", "scale", "delay", "degradation"},
            {
                element.attrib["data-action"]
                for element in sequence_card.iter(f"{namespace}g")
                if element.attrib.get("data-icon-role") == "action"
            },
        )
        self.assertEqual(
            {"ckc-demo", "demo-stubs"},
            {
                element.attrib["data-service"]
                for element in sequence_card.iter(f"{namespace}g")
                if element.attrib.get("data-icon-role") == "service"
            },
        )
        rendered_labels = ["".join(element.itertext()) for element in sequence_card.iter(f"{namespace}text")]
        labels = set(rendered_labels)
        self.assertIn("ETA tail degradation", labels)
        self.assertIn("Scale application: 2 → 3 replicas", labels)
        self.assertIn("Wait", labels)
        self.assertIn("30s", labels)
        self.assertIn("Degrade downstream responses", labels)
        self.assertIn("10s", labels)
        self.assertTrue(any(
            element.attrib.get("data-stubs-layout") == "vertical"
            for element in sequence_card.iter(f"{namespace}g")
        ))

    def test_load_diagram_reuses_rows_and_wraps_cards_at_the_right_edge(self) -> None:
        long_title = "Wide action " + "WWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWW " * 2
        report = SimpleNamespace(test_definition={
            "base_tps": 5000,
            "load_phases": [{
                "name": "steady", "start_seconds": 0, "duration_seconds": 2700,
                "start_percent": 100, "end_percent": 100,
            }],
            "measurement_windows": [
                {"name": "sequential-scale-up", "start_seconds": 0, "duration_seconds": 1500},
                {"name": "peak-plateau", "start_seconds": 1500, "duration_seconds": 600},
                {"name": "cool-down", "start_seconds": 2100, "duration_seconds": 600},
            ],
            "chaos_scenarios": [
                {"type": "wide", "title": long_title, "at_seconds": 2699, "target": "kafka"},
                {"type": "short", "title": "Restart broker", "at_seconds": 2700},
            ],
        })
        root = ET.fromstring(svg_renderer.load_profile_svg(report))
        namespace = "{http://www.w3.org/2000/svg}"
        frame = root.find(f'{namespace}rect[@data-boundary="load-profile"]')
        self.assertGreater(float(frame.get("rx")), 0)
        self.assertEqual("1.5", frame.get("stroke-width"))
        background = root.find(f'{namespace}rect[@data-load-plot="background"]')
        first_grid_line = root.find(f'{namespace}line[@data-grid-axis="x"]')
        self.assertEqual("white", background.get("fill"))
        self.assertLess(list(root).index(background), list(root).index(first_grid_line))
        ranges = root.findall(f'{namespace}line[@data-duration-range="line"]')
        scale, peak, cooldown = [float(line.get("y1")) for line in ranges]
        self.assertEqual(scale, cooldown)
        self.assertLess(scale, peak)
        cards = root.findall(f"{namespace}g[@data-chaos-card]")
        top = min(float(card.find(f"{namespace}rect").get("y")) for card in cards)
        self.assertGreater(top, peak)
        self.assertTrue(any(
            float(card.find(f"{namespace}rect").get("y")) == top
            for card in cards[1:]
        ))
        wide, short = cards[-2:]
        wide_frame, short_frame = [card.find(f"{namespace}rect") for card in (wide, short)]
        wy, wh = (float(wide_frame.get(field)) for field in ("y", "height"))
        sy, sh = (float(short_frame.get(field)) for field in ("y", "height"))
        self.assertTrue(wy + wh < sy or sy + sh < wy)
        card_right = float(wide_frame.get("x")) + float(wide_frame.get("width"))
        self.assertLess(card_right, float(frame.get("x")) + float(frame.get("width")))
        titles = wide.findall(f'{namespace}text[@class="card-title"]')
        self.assertGreater(len(titles), 1)
        self.assertEqual("".join(long_title.split()), "".join("".join(title.text.split()) for title in titles))
        for title in titles:
            self.assertLess(
                float(title.get("x")) + svg_renderer.estimated_text_width(title.text, svg_renderer.LOAD_CARD_TITLE_FONT_SIZE),
                card_right,
            )
        time = wide.find(f'{namespace}text[@class="card-time"]')
        self.assertGreater(float(time.get("y")), float(titles[-1].get("y")))
        self.assertLess(float(time.get("y")), wy + wh)

    def test_timeline_aligns_legend_left_and_keeps_compact_card_text_inside(self) -> None:
        report = SimpleNamespace(test_definition={
            "base_tps": 5000,
            "load_phases": [{
                "name": "steady",
                "start_seconds": 0,
                "duration_seconds": 600,
                "start_percent": 100,
                "end_percent": 100,
            }],
            "load_topics": [],
            "chaos_scenarios": [],
            "measurement_windows": [{"name": "steady", "start_seconds": 0, "duration_seconds": 600}],
            "diagnostic_steps": [],
        })

        root = ET.fromstring(svg_renderer.load_profile_svg(report))
        namespace = "{http://www.w3.org/2000/svg}"
        card = next(
            element for element in root.iter(f"{namespace}g")
            if element.attrib.get("data-chaos-card") == "measurement"
        )
        frame = next(card.iter(f"{namespace}rect"))
        action = next(
            element for element in card.iter(f"{namespace}g")
            if element.attrib.get("data-icon-role") == "action"
        )
        action_frame = next(action.iter(f"{namespace}rect"))
        labels = list(card.iter(f"{namespace}text"))
        self.assertAlmostEqual(
            float(action_frame.attrib["x"]) + float(action_frame.attrib["width"]) + 8,
            float(labels[0].attrib["x"]),
        )
        title_end = float(labels[0].attrib["x"]) + svg_renderer.estimated_text_width("Steady", svg_renderer.LOAD_CARD_TITLE_FONT_SIZE)
        self.assertAlmostEqual(8, float(labels[1].attrib["x"]) - title_end, places=1)
        self.assertAlmostEqual(8, float(labels[2].attrib["x"]) - float(labels[1].attrib["x"]), places=1)
        self.assertAlmostEqual(16, float(labels[2].attrib["x"]) - title_end, places=1)
        time_end = float(labels[2].attrib["x"]) + svg_renderer.estimated_text_width("0m–10m", svg_renderer.LOAD_CARD_TIME_FONT_SIZE)
        self.assertAlmostEqual(
            svg_renderer.CARD_RIGHT_PADDING,
            float(frame.attrib["x"]) + float(frame.attrib["width"]) - time_end,
            places=1,
        )

        legend = root.find(f'{namespace}g[@data-event-legend="true"]')
        legend_frame = legend.find(f"{namespace}rect")
        profile_frame = root.find(f'{namespace}rect[@data-boundary="load-profile"]')
        profile_bottom = float(profile_frame.attrib["y"]) + float(profile_frame.attrib["height"])
        self.assertEqual(float(profile_frame.attrib["x"]), float(legend_frame.attrib["x"]))
        self.assertGreater(float(legend_frame.attrib["y"]), profile_bottom)
        self.assertLess(float(legend_frame.attrib["y"]) + float(legend_frame.attrib["height"]), float(root.attrib["height"]))
        self.assertEqual("#fffbeb", legend_frame.attrib["fill"])
        self.assertEqual("#64748b", legend_frame.attrib["stroke"])
        self.assertGreater(float(legend_frame.attrib["y"]), float(frame.attrib["y"]) + float(frame.attrib["height"]))
        legend_title = legend.find(f'{namespace}text[@class="legend-title"]')
        self.assertEqual("Experiment events and stages", legend_title.text)
        legend_icon = legend.find(f'{namespace}g[@data-icon-role="action-legend"]/{namespace}rect')
        self.assertEqual(legend_title.attrib["x"], legend_icon.attrib["x"])
        self.assertGreater(float(legend_title.attrib["x"]), float(legend_frame.attrib["x"]))
        legend_label = next(
            text for text in root.iter(f"{namespace}text")
            if "".join(text.itertext()) == "Measurement window"
        )
        self.assertEqual("legend-label", legend_label.attrib["class"])

        base = {
            "type": "measurement", "action": "measurement", "target": "",
            "at_seconds": 0, "duration_seconds": 600, "end_seconds": 600,
        }
        widths = [
            svg_renderer.chaos_card_dimensions({**base, "title": f"Measurement window • {name}"})[0]
            for name in ("ramp", "steady", "cool down")
        ]
        self.assertLess(widths[0], widths[1])
        self.assertLess(widths[1], widths[2])

    def test_timeline_without_cards_omits_legend_and_unused_card_space(self) -> None:
        report = SimpleNamespace(test_definition={
            "base_tps": 5000,
            "load_phases": [{
                "name": "steady",
                "start_seconds": 0,
                "duration_seconds": 600,
                "start_percent": 100,
                "end_percent": 100,
            }],
            "load_topics": [],
            "chaos_scenarios": [],
            "measurement_windows": [],
            "diagnostic_steps": [],
        })

        root = ET.fromstring(svg_renderer.load_profile_svg(report))
        namespace = "{http://www.w3.org/2000/svg}"
        self.assertFalse(any(element.attrib.get("data-chaos-card") for element in root.iter(f"{namespace}g")))
        self.assertFalse(any(element.attrib.get("data-icon-role") == "action-legend" for element in root.iter(f"{namespace}g")))
        self.assertLess(int(root.attrib["height"]), 350)

    def test_stubs_change_table_omits_unchanged_streams(self) -> None:
        baseline = {
            "error_rate_percent": 0,
            "eta": {"percentiles": {"p90": 25, "p95": 40, "p99": 160, "p100": 300}},
            "flavour": {"percentiles": {"p90": 4, "p95": 6, "p99": 8, "p100": 50}},
        }
        scenarios = normalize_chaos_scenarios(
            [
                {
                    "type": "stubs_degradation",
                    "params": {
                        "error_rate_percent": 0,
                        "eta": {"percentiles": {"p95": 150, "p99": 250, "p999": 300, "p100": 500}},
                    },
                }
            ],
            baseline,
        )
        rows = scenarios[0]["stubs_changes"]["rows"]
        self.assertEqual(["eta"], [row["id"] for row in rows])
        self.assertFalse(rows[0]["values"]["p90"]["changed"])
        self.assertTrue(rows[0]["values"]["p95"]["changed"])
        self.assertEqual(300, rows[0]["values"]["p999"]["base"])
        self.assertFalse(rows[0]["values"]["p999"]["changed"])

    def test_service_artwork_is_embedded_in_svg(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            icon_root = Path(directory)
            (icon_root / "redis.svg").write_text(
                '<svg xmlns="http://www.w3.org/2000/svg"><circle cx="5" cy="5" r="5"/></svg>',
                encoding="utf-8",
            )
            with patch.object(svg_renderer, "ICON_ROOT", icon_root):
                badge = svg_renderer.service_icon("redis", 0, 0)
        self.assertIn('href="data:image/svg+xml;base64,', badge)
        self.assertNotIn(str(icon_root), badge)
        for target in ("ckc-demo", "demo-stubs", "redis", "kafka", "audit"):
            _fallback, _color, _asset_name, data_uri = svg_renderer.service_icon_data(target)
            self.assertIsNotNone(data_uri, target)
            self.assertTrue(str(data_uri).startswith("data:image/svg+xml;base64,"), target)
        self.assertEqual("kubernetes", svg_renderer.service_icon_data("ckc-demo")[2])

    def test_aws_environment_topology_shows_workloads_managed_services_and_runner(self) -> None:
        report = SimpleNamespace(
            environment={
                "provider": "AWS",
                "region": "eu-central-1",
                "cluster_name": "ckc-load-lab-test",
                "kubernetes": {"platform": "Amazon EKS", "version": "v1.33"},
                "nodes": [
                    {
                        "name": "node-a",
                        "instance_type": "m7i.xlarge",
                        "allocatable_cpu": "3920m",
                        "allocatable_memory": "15064052Ki",
                    },
                    {
                        "name": "node-b",
                        "instance_type": "m7i.xlarge",
                        "allocatable_cpu": "3920m",
                        "allocatable_memory": "15064052Ki",
                    },
                ],
                "worker_group": {"instance_types": ["m7i.xlarge"], "disk_gib": 100},
                "kafka": {
                    "mode": "msk",
                    "brokers": 3,
                    "instance_type": "kafka.m7g.xlarge",
                    "disk_gib": 20,
                    "kafka_version": "3.7.x",
                },
                "redis": {
                    "mode": "elasticache",
                    "node_type": "cache.r7g.large",
                    "engine_version": "7.1",
                    "member_clusters": ["redis-001", "redis-002"],
                },
                "runner": {
                    "instance_type": "t3.small",
                    "root_volume_gib": 20,
                    "host_roles": ["SSM agent", "orchestration", "artifact staging"],
                    "container_runtime": "Docker",
                },
                "java": {
                    "application": "21.0.12.1",
                    "stubs": "21.0.12.1",
                    "load_generator": "21.0.12.1",
                },
                "workloads": {
                    "application": ["node-a", "node-b"],
                    "producer": ["node-a", "node-b"],
                    "stubs": ["node-a"],
                    "alloy": ["node-a"],
                    "kafka_exporter": ["node-b"],
                },
                "observability": {
                    "kubernetes": [
                        {
                            "name": "Grafana Alloy",
                            "version": "1.5.1",
                            "replicas": 1,
                            "resources": {
                                "requests": {"cpu": "100m", "memory": "512Mi"},
                                "limits": {"cpu": "500m", "memory": "2Gi"},
                            },
                        },
                        {
                            "name": "Kafka exporter",
                            "version": "1.8.0",
                            "replicas": 1,
                            "resources": {
                                "requests": {"cpu": "100m", "memory": "128Mi"},
                                "limits": {"cpu": "500m", "memory": "256Mi"},
                            },
                        },
                    ],
                    "runner": [
                        {"name": "VictoriaMetrics", "version": "1.102.1"},
                        {"name": "Loki", "version": "3.3.2"},
                        {"name": "Grafana", "version": "11.6.0"},
                        {"name": "Fluent Bit", "version": "4.2.3"},
                        {"name": "CloudWatch exporter", "version": "0.16.0"},
                        {"name": "vmagent", "version": "1.102.1"},
                    ],
                },
            },
            targets=[
                SimpleNamespace(
                    name="spring.fixed-12",
                    warmup={},
                    configuration={
                        "replicas": 12,
                        "resources": {
                            "requests": {"cpu": "500m", "memory": "1Gi"},
                            "limits": {"memory": "3Gi"},
                        },
                    },
                )
            ],
            test_definition={
                "base_tps": 50000,
                "load_test": {
                    "shards": 2,
                    "base_tps": 50000,
                    "cpu_request": "1",
                    "memory_request": "1Gi",
                    "memory_limit": "1280Mi",
                },
                "stubs": {
                    "deployment": {
                        "replicas": 4,
                        "resources": {
                            "requests": {"cpu": "1", "memory": "1Gi"},
                            "limits": {"memory": "1536Mi"},
                        },
                    }
                },
            },
        )

        svg = svg_renderer.environment_topology_svg(report)
        root = ET.fromstring(svg)
        namespace = "{http://www.w3.org/2000/svg}"

        self.assertEqual("1280", root.attrib["width"])
        self.assertEqual("945", root.attrib["height"])
        self.assertIn("AWS environment · eu-central-1", svg)
        for label in (
            "Load generator",
            "Measured application",
            "HTTP downstream stubs",
            "Amazon MSK",
            "Amazon ElastiCache for Redis",
            "Grafana Alloy 1.5.1",
            "Kafka exporter 1.8.0",
            "EC2 · Runner",
            "VictoriaMetrics",
            "Loki",
            "Grafana",
            "Fluent Bit",
            "CloudWatch",
            "exporter",
        ):
            self.assertIn(label, svg)
        self.assertIn("2 pods · indexed Job", svg)
        self.assertIn("3 brokers · Kafka 3.7.x", svg)
        self.assertIn("50000 aggregate TPS", svg)
        self.assertIn("12 pods", svg)
        self.assertIn("4 pods", svg)
        self.assertEqual(3, svg.count("Java 21.0.12.1"))
        self.assertIn("Offsets and consumer lag", svg)
        self.assertIn("2 nodes · cache.r7g.large", svg)
        self.assertIn("Redis 7.1", svg)
        self.assertIn("node-group details unavailable", svg)
        self.assertIn("EC2 · Runner", svg)
        self.assertIn("t3.small · 20 GiB root EBS", svg)
        self.assertIn("SSM agent · orchestration · artifact staging", svg)
        self.assertIn("Docker · 6 containers", svg)
        self.assertNotIn('data-boundary="managed-services"', svg)
        self.assertNotIn('data-service-card="cloudwatch"', svg)
        self.assertIn("requests 500m / 1Gi", svg)
        self.assertNotIn("None CPU", svg)
        self.assertNotIn("worker node", svg)
        self.assertNotIn("placement", svg)
        self.assertNotIn("shard", svg)
        self.assertNotIn("allocatable CPU", svg)
        boundaries = {
            element.attrib.get("data-boundary")
            for element in root.iter(f"{namespace}rect")
            if element.attrib.get("data-boundary")
        }
        self.assertEqual(
            {"aws", "eks", "support-workloads", "application-workloads", "runner", "runner-docker"},
            boundaries,
        )
        self.assertIn('data-boundary="support-workloads"', svg)
        self.assertIn('data-boundary="application-workloads"', svg)
        service_cards = {
            element.attrib.get("data-service-card"): element
            for element in root.iter(f"{namespace}rect")
            if element.attrib.get("data-service-card")
        }
        for name in ("alloy", "kafka-exporter"):
            self.assertNotIn(name, service_cards)
        alloy, exporter = (
            root.find(f'.//{namespace}g[@data-service="{name}"]/{namespace}image').attrib
            for name in ("alloy", "kafka-exporter")
        )
        self.assertEqual(alloy["x"], exporter["x"])
        self.assertLess(float(alloy["y"]) + float(alloy["height"]), float(exporter["y"]))
        self.assertNotIn("warmup-kafka", service_cards)

        warm_target = deepcopy(report.targets[0])
        warm_target.name = "ckc.warmup"
        warm_target.warmup = {
            "broker_enabled": True,
            "broker_version": "4.3.1",
            "broker_config": {
                "placement": "warmup",
                "heap": "512Mi",
                "resources": {
                    "requests": {"cpu": "300m", "memory": "768Mi"},
                    "limits": {"cpu": "1", "memory": "1Gi"},
                },
            },
        }
        mixed_report = deepcopy(report)
        mixed_report.targets.append(warm_target)
        mixed_report.environment["node_groups"] = {
            "warmup": {"instance_types": ["t4g.small"], "min_size": 1, "max_size": 1, "disk_size_gib": 20},
        }
        mixed_svg = svg_renderer.environment_topology_svg(mixed_report)
        for label in (
            "EKS workloads: Warmup", "t4g.small · 1 node · fixed capacity",
            "20 GiB EBS · Enabled for selected targets", "1 pod · Kafka 4.3.1",
            "requests 300m / 768Mi", "limits 1 / 1Gi", "JVM heap 512Mi",
        ):
            self.assertIn(label, mixed_svg)
        mixed_root = ET.fromstring(mixed_svg)
        card_path = f'.//{namespace}rect[@data-service-card="warmup-kafka"]'
        flow_path = f'.//{namespace}path[@data-flow="application-to-warmup-kafka"]'
        card = mixed_root.find(card_path)
        flow = mixed_root.find(flow_path)
        app = mixed_root.find(f'.//{namespace}rect[@data-boundary="application-workloads"]')
        warm_group = mixed_root.find(f'.//{namespace}rect[@data-boundary="warmup-workloads"]')
        self.assertGreater(int(warm_group.attrib["y"]), int(app.attrib["y"]) + int(app.attrib["height"]))
        self.assertGreater(int(card.attrib["y"]), int(warm_group.attrib["y"]))
        self.assertIn("stroke-dasharray", warm_group.attrib)
        self.assertEqual("M590 473.3 V537 H392 V737.5 H425", flow.attrib["d"])
        self.assertEqual("6 4", flow.attrib["stroke-dasharray"])
        self.assertEqual("6 4", card.attrib["stroke-dasharray"])
        for attribute in ("fill", "stroke", "stroke-width"):
            self.assertEqual(service_cards["msk"].get(attribute), card.get(attribute))
        warm_svg = svg_renderer.environment_topology_svg(mixed_report, target_names=[warm_target.name])
        warm_root = ET.fromstring(warm_svg)
        self.assertNotIn("stroke-dasharray", warm_root.find(card_path).attrib)
        self.assertNotIn("stroke-dasharray", warm_root.find(flow_path).attrib)
        self.assertIn(">20 GiB EBS</text>", warm_svg)
        self.assertNotIn("Enabled for selected targets", warm_svg)

        first_environment = deepcopy(report.environment)
        del first_environment["java"]["load_generator"]
        topology, = resolved_environment_topologies([
            (report.targets[0].name, first_environment), (warm_target.name, report.environment),
        ])
        self.assertEqual("21.0.12.1", topology["environment"]["java"]["load_generator"])
        self.assertEqual(
            {"130", "145", "150", "185", "190"},
            {
                service_cards[name].attrib["height"]
                for name in ("load-generator", "msk", "stubs", "application", "redis")
            },
        )
        aws_icon = next(
            element
            for element in root.iter(f"{namespace}g")
            if element.attrib.get("data-service") == "environment-aws"
        )
        self.assertEqual("aws", aws_icon.attrib["data-asset"])
        ec2_icon = next(
            element
            for element in root.iter(f"{namespace}g")
            if element.attrib.get("data-service") == "environment-ec2"
        )
        self.assertEqual("aws-ec2", ec2_icon.attrib["data-asset"])
        vmagent_icon = next(
            element
            for element in root.iter(f"{namespace}g")
            if element.attrib.get("data-service") == "vmagent"
        )
        self.assertEqual("prometheus", vmagent_icon.attrib["data-asset"])
        flows = {
            element.attrib.get("data-flow"): element
            for element in root.iter(f"{namespace}path")
            if element.attrib.get("data-flow")
        }
        self.assertEqual({
            "load-to-kafka",
            "kafka-to-application",
            "application-to-redis",
            "application-to-stubs",
        }, set(flows))
        self.assertEqual(
            {
                "load-to-kafka": "M355 302.5 H390 V245 H820 V195 H855",
                "kafka-to-application": "M1040 270 V300 H810 V346.6 H755",
                "application-to-redis": "M755 410 H855",
                "application-to-stubs": "M425 378.3 H390 V492.5 H355",
            },
            {name: element.attrib["d"] for name, element in flows.items()},
        )
        self.assertTrue(all(" L" not in element.attrib["d"] for element in flows.values()))
        self.assertTrue(all(element.attrib.get("stroke") == "#475569" for element in flows.values()))
        self.assertNotIn("#f97316", svg)
        self.assertNotIn("telemetry-arrow", svg)
        self.assertNotIn("Solid arrows", svg)
        self.assertEqual([], list(root.iter(f"{namespace}line")))
        self.assertGreaterEqual(
            len([
                element
                for element in root.iter(f"{namespace}g")
                if element.attrib.get("data-icon-role") == "service"
            ]),
            14,
        )
        report.targets[0].configuration["hpa"] = {
            "enabled": True,
            "min_replicas": 2,
            "max_replicas": 6,
        }
        self.assertIn("HPA 2–6 pods", svg_renderer.environment_topology_svg(report))

    def test_run_provenance_groups_targets_by_workload_image_identities(self) -> None:
        image_id = "sha256:" + "e" * 64
        image = {
            "service": "demo",
            "build": {"sha": "a" * 40, "digest": "sha256:" + "d" * 64},
            "containers": [{"pod": "demo-1", "image_id": image_id}],
        }
        stubs = {**image, "service": "demo-stubs"}
        same_image = {
            **image,
            "containers": [
                {"pod": "demo-2", "image_id": f"registry/demo@{image_id}"},
                {"pod": "demo-3", "image_id": f"containerd://{image_id}"},
            ],
        }
        report = SimpleNamespace(
            provenance={"revision": {"sha": "b" * 40}},
            targets=[
                SimpleNamespace(name="target-a", provenance={"images": [image, stubs]}),
                SimpleNamespace(name="target-b", provenance={"images": [stubs, same_image]}),
            ],
        )
        table_header = "| Lab image | Build commit | Published digest | Kubernetes image ID |"
        lines = provenance_block(report)
        self.assertEqual(1, lines.count(table_header))
        self.assertEqual(1, sum(line.startswith("| demo |") for line in lines))
        self.assertNotIn("**target-a, target-b**", lines)

        # Compare the full image IDs even when their displayed prefixes match.
        changed_image = {**image, "containers": [{"image_id": image_id[:-1] + "f"}]}
        report.targets.extend([
            SimpleNamespace(name="target-c", provenance={"images": [changed_image, stubs]}),
            SimpleNamespace(name="target-d", provenance={}),
        ])
        lines = provenance_block(report)
        self.assertEqual(2, lines.count(table_header))
        self.assertIn("**target-a, target-b**", lines)
        self.assertIn("**target-c**", lines)
        self.assertIn("- **target-d**. No workload image identities were recorded.", lines)

    def test_analyze_and_render_passed_report(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))["experiments"][0]
            resolved_experiment = root / "resolved-experiment.yaml"
            self.write_yaml(resolved_experiment, {
                "targets": [{
                    "name": "target-a",
                    "application": {"hpa": {
                        "enabled": True,
                        "min_replicas": 1,
                        "max_replicas": 12,
                        "hot_pod_cpu": {
                            "enabled": True,
                            "source": "thread_stats_excluding_jit",
                            "strategy": "replica_demand",
                            "replace_cpu_trigger": True,
                        },
                    }},
                }],
            })
            summary["resolved_experiment_path"] = str(resolved_experiment)
            run_dir = Path(summary["targets"][0]["run_dir"])
            revision = {"sha": "b" * 40, "branch": "test-branch", "tags": ["v1.0", "release&candidate"]}
            summary["provenance"] = {"revision": revision}
            image = {
                "reference": "192.0.2.10:5000/ckc-perf/demo@sha256:" + "d" * 64,
                "service": "demo",
                "build": {"sha": "a" * 40, "digest": "sha256:" + "d" * 64},
                "containers": [{"pod": "demo-1", "image_id": "sha256:" + "e" * 64}],
            }
            metadata = run_dir / "run-metadata.json"
            document = json.loads(metadata.read_text(encoding="utf-8"))
            document["provenance"] = {"revision": revision, "images": [image]}
            document["environment_evidence"]["kafka"]["instance_type"] = "kafka.m7g.xlarge"
            metadata.write_text(json.dumps(document), encoding="utf-8")
            (run_dir / "experiment-events.jsonl").write_text(
                json.dumps(
                    {
                        "eventId": "event-1",
                        "runId": "run-a",
                        "timestamp": "2026-08-07T10:00:30Z",
                        "source": "diagnostic",
                        "type": "tcpdump",
                        "status": "success",
                        "title": "Packet capture · kafka-steady",
                        "details": {"targets": "application,load-test", "durationSeconds": 5},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            measurements = {
                "latency_p95_ms": 125.5,
                "latency_p99_ms": 300.0,
                "freshness_gap_p95_ms": None,
                "throughput_average_rps": 98.5,
                "cpu_average_cores": 1.25,
            }
            with patch("experiment_report.analyze.collect_standard_measurements", return_value=measurements):
                report = analyze_experiment(
                    "set-a",
                    summary,
                    root / "lab",
                    "http://prometheus.invalid",
                    datetime(2026, 8, 7, 12, 0, tzinfo=timezone.utc),
                )
            self.assertEqual("PASS", report.evaluation_status)
            self.assertEqual("PASS", report.targets[0].criteria[0].status)
            self.assertEqual(125.5, report.targets[0].measurements["latency_p95_ms"])
            self.assertEqual(100.0, report.targets[0].thread_stats["coverage_percent"])
            self.assertEqual(2, report.targets[0].thread_stats["pod_count"])
            self.assertEqual(2, report.targets[0].packet_captures["succeeded"])
            self.assertEqual(6144, report.targets[0].packet_captures["raw_size_bytes"])
            self.assertEqual(79, report.targets[0].pcap_analysis["roles"]["producer"]["protocol"]["record_batches"]["records"])
            self.assertEqual(30.0, report.targets[0].events[0]["at_seconds"])
            self.assertEqual("target-a", report.targets[0].events[0]["target_name"])
            self.assertEqual([image], report.to_dict()["targets"][0]["provenance"]["images"])
            report_text = render_markdown(report)
            self.assertIn(
                "HPA + KEDA · 1–12 pods<br>Target CPU: 75% of request<br>Signal: Thread Stats CPU, excluding JIT",
                report_text,
            )
            self.assertIn("<summary>Autoscaling details</summary>", report_text)
            self.assertIn("Source: Prometheus<br>Trigger name: total-effective-cpu<br>Metric target type: AverageValue",
                          report_text)
            self.assertIn("Query unavailable", report_text)
            comparison = deepcopy(report)
            hpa_target = comparison.targets[0]
            hpa_target.configuration["hpa"] = {
                "enabled": True,
                "minReplicas": 1,
                "maxReplicas": 12,
                "targetCPUUtilizationPercentage": 75,
                "scaleDownStabilizationWindowSeconds": 120,
            }
            peer = deepcopy(hpa_target)
            peer.name = "target-b"
            peer.configuration["hpa"]["scaleDownStabilizationWindowSeconds"] = 60
            comparison.targets.append(peer)
            comparison_text = render_markdown(comparison)
            stabilization_row = next(line for line in comparison_text.splitlines()
                                     if ">Scale-down stabilization<" in line)
            self.assertIn("<td>120s</td><td>60s</td>", stabilization_row)
            self.assertIn('<td colspan="2">Kubernetes default</td>', comparison_text)

            for target in comparison.targets:
                target.configuration["hpa"]["enabled"] = False
            static_text = render_markdown(comparison)
            self.assertNotIn(">Autoscaling configuration<", static_text)
            self.assertNotIn("<summary>Autoscaling details</summary>", static_text)
            self.assertIn(">Static replicas<", static_text)

            self.assertIn("Experiment commit `bbbbbbbbbbbb` (test-branch)", report_text)
            self.assertIn("Git tags · <code>v1.0</code>, <code>release&amp;candidate</code>", report_text)
            self.assertIn('class="report-badge env-local">INTERNAL-LAB</span>', report_text)
            self.assertIn('class="report-badge execution-complete">COMPLETED</span>', report_text)
            self.assertIn("| demo | `aaaaaaaaaaaa` | `sha256:dddddddddddd` | `sha256:eeeeeeeeeeee` |", report_text)
            svg = svg_renderer.load_profile_svg(report)
            self.assertNotIn("Planned time from workload start", svg)
            self.assertIn(">Max load</text>", svg)

            report.environment["kafka"]["mode"] = "msk"
            report.environment["redis"]["mode"] = "elasticache"
            report.environment["environment"] = "aws"
            report.environment["provider"] = "AWS"
            report.execution_status = "INCOMPLETE"
            aws_markdown = render_markdown(report)
            self.assertIn('class="report-badge env-aws">AWS</span>', aws_markdown)
            self.assertIn('class="report-badge execution-problem">INCOMPLETE</span>', aws_markdown)
            self.assertNotIn("MSK CPU average", aws_markdown)
            self.assertNotIn("ElastiCache engine CPU maximum", aws_markdown)
            self.assertNotIn("Application nodes minimum", aws_markdown)
            self.assertNotIn("Application node-hours", aws_markdown)
            self.assertNotIn("Host Kafka CPU average", aws_markdown)
            self.assertEqual("kafka.m7g.xlarge", report.targets[0].configuration["msk_instance_type"])

            ckc = deepcopy(report.targets[0])
            ckc.name = "ckc"
            ckc.configuration["msk_instance_type"] = "kafka.t3.small"
            report.targets.append(ckc)
            self.assertIn(
                '<th scope="row">MSK broker type</th><td>kafka.m7g.xlarge</td><td>kafka.t3.small</td>',
                render_markdown(report),
            )

    def test_results_timeline_uses_per_target_time_with_shared_scales(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))["experiments"][0]
            report = analyze_experiment("set-a", summary, root / "lab", "http://prometheus.invalid")
        first = report.targets[0]
        short = deepcopy(first)
        short.name = "partial"
        short.execution_status = "FAILED"
        short.warmup["enabled"] = False
        legacy = deepcopy(first)
        legacy.name = "legacy & fallback"
        report.targets.extend((short, legacy))
        for target, end in ((first, 3598), (short, 101)):
            target.audit_timeline = {
                "observed_until_second": end,
                "points": [{"second": 90, "published": 80, "processed": 120}],
            }
            target.topic_evidence = {"order.events.v1": {"timeline": {
                "window_seconds": 5, "step_seconds": 1, "threshold_ms": 2000,
                "points": [
                    {"second": 90, "p99_ms": 30000},
                    {"second": 91, "p99_ms": None,
                     "p99_extended": {"window_seconds": 15, "samples": 101, "p99_ms": 1200}},
                    {"second": 92, "p99_ms": 600},
                    {"second": 93, "p99_ms": None,
                     "p99_extended": {"window_seconds": 30, "samples": 102, "p99_ms": 45000}},
                ],
                "episodes": [{"start_second": 90, "end_second": 91, "peak_p99_ms": 30000}],
            }}}
            target.events = [
                {
                    "source": "chaos", "status": status, "at_seconds": second,
                    "timestamp": "2026-08-07T10:01:30Z", "title": title, "details": {"phase": phase},
                }
                for title, phase, status, second in (
                    ("Scale up", "start", "started", 90),
                    ("Scale up", "start", "failed", 91),
                    ("Crash", "start", "started", 92),
                    ("Crash", "start", "completed", 93),
                    ("Restore", "end", "started", 94),
                    ("Restore", "end", "completed", 95),
                )
            ]
        first.time_series = {"application_ready_replicas": [
            {"at_seconds": 85, "value": 1}, {"at_seconds": 90, "value": 2},
        ]}
        short.time_series = {}
        legacy.time_series = {"application_replicas": [{"at_seconds": 80, "value": 1}]}
        legacy.events = []
        legacy.topic_evidence = {"order.events.v1": {"timeline": {
            "window_seconds": 5, "step_seconds": 1, "threshold_ms": 2_000,
            "points": [{"second": 79, "p99_ms": 900}, {"second": 80, "p99_ms": 1_400}],
        }}}
        report.test_definition["chaos_scenarios"] = [
            {"at_seconds": 10, "type": "pod_crash", "title": "Planned only for the treatment"},
        ]

        assets = results_timeline_svgs(report)
        self.assertEqual([f"results-timeline-{number}.svg" for number in (1, 2, 3)], list(assets))
        long_svg, short_svg, legacy_svg = assets.values()
        ns = {"svg": "http://www.w3.org/2000/svg"}
        published_xy = []
        for svg in (long_svg, short_svg):
            document = ET.fromstring(svg)
            panels = document.findall("svg:rect[@data-panel]", ns)
            self.assertEqual(["throughput", "latency", "latency-distribution"], [panel.get("data-panel") for panel in panels])
            self.assertEqual({("#f8fafc", "#64748b", "14")},
                             {(panel.get("fill"), panel.get("stroke"), panel.get("rx")) for panel in panels})
            backgrounds = document.findall('svg:rect[@data-plot-background="true"]', ns)
            self.assertGreater(len(backgrounds), 1)
            self.assertTrue(all(plot.get("fill") == "white" for plot in backgrounds))
            self.assertEqual({backgrounds[0].get("x")}, {plot.get("x") for plot in backgrounds})
            self.assertEqual({backgrounds[0].get("width")}, {plot.get("width") for plot in backgrounds})
            for heading, plot in zip(document.findall('svg:text[@class="topic-title"]', ns), backgrounds[1:], strict=True):
                self.assertEqual(float(heading.get("x")), float(plot.get("x")))
                self.assertLess(float(heading.get("y")), float(plot.get("y")))
                self.assertEqual("114", plot.get("height"))
            self.assertIsNone(document.find('svg:rect[@data-boundary="results-timeline"]', ns))
            time_axes = document.findall('svg:g[@data-time-axis="shared"]', ns)
            self.assertEqual(1, len(time_axes))
            throughput_axis = document.find('svg:g[@data-time-axis="throughput"]', ns)
            self.assertEqual([label.text for label in time_axes[0]], [label.text for label in throughput_axis])
            latency_panel_bottom = float(panels[1].get("y")) + float(panels[1].get("height"))
            self.assertTrue(all(float(label.get("y")) < latency_panel_bottom for label in time_axes[0]))
            processed = document.find('svg:g[@data-series="processed"]', ns)
            published = document.find('svg:g[@data-series="published"]', ns)
            self.assertLess(list(document).index(processed), list(document).index(published))
            self.assertEqual("audit", published.get("data-source"))
            self.assertEqual("audit", processed.get("data-source"))
            path = published.find("svg:path", ns).get("d")
            self.assertNotIn("stroke-dasharray", published.find("svg:path", ns).attrib)
            px, py = path.removeprefix("M").split("h")[0].split(",")
            published_xy.append((px, py))
            marker = document.find('svg:g[@data-event="Failed"]', ns)
            self.assertEqual("90", marker.get("data-second"))
            guides = marker.findall("svg:line", ns)
            self.assertEqual(len(backgrounds), len(guides))
            self.assertTrue(all(guide.get("x1") == px and guide.get("x2") == px for guide in guides))
            self.assertEqual("92", document.find('svg:g[@data-event="Applied"]', ns).get("data-second"))
            self.assertEqual("94", document.find('svg:g[@data-event="Recovered"]', ns).get("data-second"))
            latency = document.find('svg:g[@data-topic="order.events.v1"]', ns)
            self.assertEqual("audit", latency.get("data-source"))
            latency_path = latency.find("svg:path", ns).get("d")
            self.assertTrue(latency_path.startswith(f"M{px},"))
            self.assertEqual(2, latency_path.count("M"))
            self.assertIsNone(latency.find('svg:g[@data-series="p99-extended"]', ns))
            self.assertIsNone(latency.find("svg:circle", ns))
            self.assertIn("Latency distribution unavailable", svg)
        self.assertNotEqual(published_xy[0][0], published_xy[1][0])
        self.assertEqual(published_xy[0][1], published_xy[1][1])
        self.assertIn(">101</text>", short_svg)
        self.assertIn("Elapsed time · s", short_svg)
        self.assertIn("Elapsed time · min", long_svg)
        long_document = ET.fromstring(long_svg)
        minute_axis = long_document.find('svg:g[@data-time-axis="shared"]', ns)
        minute_labels = [label.text for label in minute_axis.findall("svg:text", ns)[:-1]]
        self.assertEqual("60", minute_labels[-1])
        self.assertTrue(all(label.isdecimal() for label in minute_labels))
        self.assertEqual(len(minute_labels), len(set(minute_labels)))
        worker = long_document.find('svg:g[@data-series="worker-pods"]', ns)
        self.assertEqual("prometheus", worker.get("data-source"))
        pod_trace = worker.find("svg:path", ns)
        self.assertEqual("#9a4a14", pod_trace.get("stroke"))
        self.assertNotIn("stroke-dasharray", pod_trace.attrib)
        badges = long_document.findall(".//svg:g[@data-metric-source]", ns)
        self.assertEqual(["audit", "audit", "audit", "audit", "prometheus", "audit"],
                         [badge.get("data-metric-source") for badge in badges])
        for badge in badges:
            source = badge.get("data-metric-source")
            circle = badge.find("svg:circle", ns)
            self.assertEqual(f"badge-{source}", circle.get("class"))
            self.assertEqual("9", circle.get("r"))
            self.assertEqual("A" if source == "audit" else "P", badge.find("svg:text", ns).text)

        titles = long_document.findall('.//svg:text[@class="panel-title"]', ns)
        self.assertEqual(3, len(titles))
        self.assertEqual(1, len({title.get("x") for title in titles}))
        source_labels = long_document.findall(".//svg:g[@data-source-label]", ns)
        self.assertEqual(6, len(source_labels))
        for source_label in source_labels:
            caption = source_label.find("svg:text", ns)
            circle = source_label.find("svg:g[@data-metric-source]/svg:circle", ns)
            caption_end = float(caption.get("x")) + float(caption.get("textLength"))
            font_size = 22 if caption.get("class") == "panel-title" else 15
            self.assertAlmostEqual(6, float(circle.get("cx")) - float(circle.get("r")) - caption_end, places=2)
            self.assertAlmostEqual(font_size * .714 / 2, float(caption.get("y")) - float(circle.get("cy")), places=2)
        header_details = [
            text for text in long_document.findall('svg:text[@class="legend-label"]', ns)
            if text.text in {"20 s average · 3-point curve filter", "seconds · 5 s window"}
        ]
        self.assertEqual(2, len(header_details))
        for detail, title in zip(header_details, titles, strict=False):
            self.assertEqual("end", detail.get("text-anchor"))
            self.assertEqual(float(long_document.get("width")) - float(title.get("x")), float(detail.get("x")))
            self.assertEqual(detail.get("y"), title.get("y"))

        groups = long_document.findall("svg:g[@data-legend-series]", ns)
        self.assertEqual(["published", "processed", "above", "pods"], [group.get("data-legend-series") for group in groups])
        self.assertEqual(
            ["Published", "Successfully processed", "Above E2E target unavailable", "Application pods"],
            [group.find("svg:g[@data-source-label]/svg:text", ns).text for group in groups],
        )
        for group in groups:
            caption = group.find("svg:g[@data-source-label]/svg:text", ns)
            self.assertEqual(12, float(caption.get("x")) - 22)
            self.assertEqual("spacingAndGlyphs", caption.get("lengthAdjust"))
        _, legend_y = groups[0].get("transform").removeprefix("translate(").removesuffix(")").split()
        topic_heading = long_document.find('svg:text[@class="topic-title"]', ns)
        distribution_notice = next(text for text in long_document.findall("svg:text", ns)
                                   if text.text == "Latency distribution unavailable")
        content_positions = (float(legend_y), float(topic_heading.get("y")), float(distribution_notice.get("y")))
        self.assertEqual({52}, {y - float(title.get("y")) for y, title in zip(content_positions, titles, strict=True)})
        processed_swatch = groups[1].find("svg:rect", ns)
        self.assertEqual("#e3f3e8", processed_swatch.get("fill"))
        self.assertIsNone(processed_swatch.get("stroke"))
        upper_edge = groups[1].find("svg:path", ns)
        self.assertEqual("#047857", upper_edge.get("stroke"))
        self.assertEqual("M0,-10h22", upper_edge.get("d"))
        self.assertIn("v-6", groups[3].find("svg:path", ns).get("d"))
        plot = long_document.find('svg:rect[@data-plot-background="true"]', ns)
        self.assertTrue(groups[0].get("transform").startswith(f'translate({float(plot.get("x")):.2f} '))
        self.assertIn("Ready application pods · 30 s lookback", worker.findtext("svg:title", namespaces=ns))
        legacy_document = ET.fromstring(legacy_svg)
        legacy_worker = legacy_document.find('svg:g[@data-series="worker-pods"]', ns)
        self.assertIn("Observed application containers · 60 s lookback", legacy_worker.findtext("svg:title", namespaces=ns))
        self.assertTrue(all("lookback" not in (label.text or "") for label in legacy_document.findall("svg:text", ns)))
        self.assertNotIn("Last publication", long_svg)
        self.assertIn("Application pod history unavailable", short_svg)
        self.assertIn("Audit throughput unavailable", legacy_svg)
        for document, peak_exceeds_target in ((long_document, True), (ET.fromstring(legacy_svg), False)):
            topic_plot = document.findall('svg:rect[@data-plot-background="true"]', ns)[1]
            order = document.find('svg:g[@data-topic="order.events.v1"]', ns)
            target_line = order.find('svg:line[@stroke-dasharray="6 4"]', ns)
            top_tick = next(label for label in document.findall("svg:text", ns)
                            if float(label.get("y")) == float(topic_plot.get("y")) + 5
                            and label.get("text-anchor") == "end")
            self.assertGreater(float(target_line.get("y1")), float(topic_plot.get("y")))
            if peak_exceeds_target:
                self.assertGreaterEqual(float(top_tick.text), 30)
                self.assertLess(float(top_tick.text), 45)
            else:
                self.assertEqual("3", top_tick.text)
        self.assertNotIn("data-event", legacy_svg)
        self.assertNotIn("Planned only for the treatment", legacy_svg)
        self.assertIn("E2E target · 2 s", long_svg)
        markdown = render_markdown(report)
        self.assertLess(markdown.index("</tbody></table>", markdown.index("## Results")), markdown.index("## Results timeline"))
        self.assertIn("\n### partial\n\n![Results timeline for partial]", markdown)
        self.assertIn("20 s average", long_svg)
        self.assertIn("seconds · 5 s window", long_svg)
        self.assertNotIn("p99 with a longer window", long_svg)
        self.assertNotIn("15- or 30-second window", markdown)
        self.assertNotIn("Planned load", long_svg)

    def test_results_timeline_renders_nested_areas_and_shared_exact_distribution(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))["experiments"][0]
            report = analyze_experiment("set-a", summary, root / "lab", "http://prometheus.invalid")
        first = report.targets[0]
        second, compliant, missing = deepcopy(first), deepcopy(first), deepcopy(first)
        report.targets.extend((second, compliant, missing))
        for target, histograms, violations in (
            (first, ({2_000: 80, 3_000: 300, 3_001: 20}, {3_000: 10, 4_000: 10, 7_000: 79, 10_000_014: 1}), 410),
            (second, ({2_000: 50, 5_000: 39, 8_000: 10, 500_000: 1}, {3_000: 400}), 50),
            (compliant, ({2_000: 400}, {3_000: 100}), 0),
        ):
            target.audit_timeline = {"points": [
                {"second": second, "published": 500, "processed": 500, "above_sla": violations}
                for second in range(60)
            ]}
            target.topic_evidence = {}
            assessed = sum(sum(histogram.values()) for histogram in histograms)
            target.delivery["e2e_latency"] = {"assessed": assessed, "exceeded": violations}
            for topic, limit, histogram in zip(
                ("order.events.v1", "batch.events.v1"), (2_000, 3_000), histograms, strict=True,
            ):
                target.topic_evidence[topic] = {
                    "processed": sum(histogram.values()),
                    "timeline": {"window_seconds": 60, "threshold_ms": limit, "points": [{"second": 30, "p99_ms": 3_000}]},
                    "e2e_latency": {
                        "histogram_ms": histogram, "limit_ms": limit, "assessed": sum(histogram.values()),
                        "count": sum(histogram.values()), "p999": 3_001, "max": max(histogram),
                        "exceeded": sum(count for latency, count in histogram.items() if latency > limit),
                    },
                }
        missing.topic_evidence = {}
        documents = [ET.fromstring(svg) for svg in results_timeline_svgs(report).values()]
        namespace = {"svg": "http://www.w3.org/2000/svg"}
        groups = [doc.findall('svg:g[@data-excess-bin]', namespace) for doc in documents]
        def labels(bins):
            return [group.findall("svg:text", namespace)[1].text for group in bins]
        self.assertEqual(labels(groups[0]), labels(groups[1]))
        self.assertEqual("0–1", labels(groups[0])[0])
        self.assertEqual("> 6", labels(groups[0])[-1])
        self.assertEqual([310, 20, 0, 79, 0, 0, 1], [int(group.get("data-count")) for group in groups[0]])
        segments = groups[0][0].findall("svg:rect", namespace)
        self.assertEqual(["#60a5fa", "#a78bfa"], [segment.get("fill") for segment in segments])
        self.assertEqual(["order.events.v1 · 300 messages", "batch.events.v1 · 10 messages"],
                         [segment.findtext("svg:title", namespaces=namespace) for segment in segments])
        self.assertEqual([0, 0, 39, 0, 0, 10, 1], [int(group.get("data-count")) for group in groups[1]])
        def bar_height(group):
            return sum(float(segment.get("height")) for segment in group.findall("svg:rect", namespace))

        self.assertAlmostEqual(310 / 39, bar_height(groups[0][0]) / bar_height(groups[1][2]), places=3)
        self.assertIn("(max +9997.01 s)", "".join(groups[0][-1].itertext()))
        self.assertIn("(max +498 s)", "".join(groups[1][-1].itertext()))
        for target, bins in zip((first, second), groups[:2], strict=True):
            self.assertEqual(target.delivery["e2e_latency"]["exceeded"], sum(int(group.get("data-count")) for group in bins))
        self.assertEqual([], groups[2])
        self.assertEqual([], groups[3])
        self.assertIn("No messages above target", "".join(documents[2].itertext()))
        self.assertIn("Latency distribution unavailable", "".join(documents[3].itertext()))
        document = documents[0]
        labels_in_chart = [text.text for text in document.findall(".//svg:text", namespace)]
        for caption in ("Delayed messages distribution", "Delay beyond E2E target · s",
                        "Within E2E target", "Above E2E target"):
            self.assertIn(caption, labels_in_chart)
        self.assertNotIn("messages", labels_in_chart)
        plot = document.find('svg:rect[@data-distribution-plot="true"]', namespace)
        self.assertEqual(176, float(plot.get("height")))
        panel_selector = 'svg:rect[@data-panel="latency-distribution"]'
        panel = document.find(panel_selector, namespace)
        self.assertEqual(panel.attrib, documents[1].find(panel_selector, namespace).attrib)
        self.assertEqual(plot.attrib, documents[1].find('svg:rect[@data-distribution-plot="true"]', namespace).attrib)
        axis_title = next(text for text in document.findall("svg:text", namespace)
                          if text.text == "Delay beyond E2E target · s")
        label_y = float(axis_title.get("y"))
        chart_bottom = float(plot.get("y")) + float(plot.get("height"))
        self.assertEqual(84, label_y - chart_bottom)
        self.assertEqual(20, float(panel.get("y")) + float(panel.get("height")) - label_y)
        maximum = groups[0][-1].find('svg:text[@class="histogram-max"]', namespace)
        self.assertEqual("(max +9997.01 s)", maximum.text)
        self.assertEqual(47, float(maximum.get("y")) - chart_bottom)
        metric = next(text for text in document.findall("svg:text", namespace)
                      if "target-within" in text.get("class", ""))
        legend = [text for text in document.findall('svg:text[@class="legend-label"]', namespace)
                  if text.text == "order.events.v1"][0]
        metric_y, legend_y, plot_y = (float(element.get("y")) for element in (metric, legend, plot))
        divider, = [line for line in document.findall("svg:line", namespace)
                    if metric_y < float(line.get("y1")) == float(line.get("y2")) < legend_y]
        self.assertGreaterEqual(float(divider.get("y1")) - metric_y, 27)
        self.assertGreaterEqual(legend_y - float(divider.get("y1")), 34)
        self.assertGreaterEqual(plot_y - legend_y, 46)
        areas = documents[0].findall('svg:path[@data-area]', namespace)
        self.assertEqual(["processed", "above_sla"], [area.get("data-area") for area in areas])
        green_path, red_path = (area.get("d") for area in areas)
        self.assertEqual(1, red_path.count("M"))
        self.assertIsNone(areas[1].get("stroke"))
        self.assertIsNone(documents[0].find('svg:g[@data-series="above_sla"]', namespace))
        self.assertIsNone(documents[2].find('svg:path[@data-area="above_sla"]', namespace))
        self.assertLess(float(green_path.split("V")[1].split("L")[0]), float(red_path.split("V")[1].split("L")[0]))
        self.assertIn("60 s window", "".join(documents[0].itertext()))
        markdown = render_markdown(report)
        full_run = markdown.split("### Full run", 1)[1]
        self.assertIn('10,000,014 ms<br><span class="delta">baseline</span>'
                      '<br><span class="delay-beyond-target">+9997.01 s above target</span>', full_run)
        self.assertIn("410 / 500 · 82.000%", markdown)
        self.assertIn("50 / 500 · 10.000%", markdown)
        self.assertIn("E2E latency p99.9", markdown)
        self.assertNotIn("Time when p99 was above", markdown)

    def test_measurement_tables_show_delay_beyond_each_topic_target(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))["experiments"][0]
            report = analyze_experiment("set-a", summary, root / "lab", "http://prometheus.invalid")
        baseline = report.targets[0]
        treatment, no_limit = deepcopy(baseline), deepcopy(baseline)
        treatment.name, no_limit.name = "treatment", "no limit"
        report.targets = [baseline, treatment, no_limit]
        topic = "order.events.v1"
        window = {"name": "Steady state", "start_seconds": 20, "duration_seconds": 30}
        for target, limit, metrics in (
            (baseline, 1_000, (1_005, 1_120, 2_200, 5_960, 28_814)),
            (treatment, 500, (499, 500, 500.1, 620, 5_460)),
            (no_limit, None, (2_000, 2_000, 2_000, 2_000, 7_000)),
        ):
            latency = dict(zip(("p50", "p95", "p99", "p999", "max"), metrics, strict=True))
            evidence = {topic: {"published": 1, "e2e_latency": {**latency, "limit_ms": limit}}}
            target.topic_evidence = evidence
            target.measurement_windows = [{**window, "topic_evidence": evidence}]

        markdown = render_markdown(report)
        window_table, full_run_table = markdown.split("### Steady state window", 1)[1].split("### Full run", 1)
        for table in (window_table, full_run_table):
            for percentile, expected in zip(
                ("p50", "p95", "p99", "p99.9", "max"),
                ("+0.005 s", "+0.12 s", "+1.2 s", "+4.96 s", "+27.81 s"),
                strict=True,
            ):
                row = next(line for line in table.splitlines() if f">E2E latency {percentile}<" in line)
                self.assertIn('<span class="delta">baseline</span>'
                              f'<br><span class="delay-beyond-target">{expected} above target</span>', row)
                if percentile in {"p50", "p95"}:
                    self.assertEqual(1, row.count('class="delay-beyond-target"'))
                else:
                    self.assertEqual(2, row.count('class="delay-beyond-target"'))
            self.assertIn('<span class="champion">5,460 ms<br><span class="delta">5.28× lower</span></span>'
                          '<br><span class="delay-beyond-target">+4.96 s above target</span>', table)
            self.assertIn('<span class="champion">500 ms<br><span class="delta">4.40× lower</span></span>'
                          '<br><span class="delay-beyond-target">&lt; +0.001 s above target</span>', table)
            self.assertNotIn('<th scope="row">E2E target', table)

    def test_delay_beyond_target_format_preserves_small_values(self) -> None:
        for milliseconds, display in ((0.1, "< +0.001 s"), (5, "+0.005 s"), (125, "+0.125 s"),
                                      (120, "+0.12 s"), (1_000, "+1 s"), (1_200, "+1.2 s"),
                                      (4_960, "+4.96 s"), (27_814, "+27.81 s")):
            with self.subTest(milliseconds=milliseconds):
                self.assertEqual(display, format_delay_beyond_target(milliseconds))

    def test_report_renders_saved_autoscaling_manifests_offline(self) -> None:
        query = (
            'avg_over_time((sum(rate(thread_stats_cpu_seconds_total'
            '{namespace="fixture", group!="native-jit"}[30s])))[1m:15s])'
        )
        other_query = 'sum(fixture_records_total{job="records"})'
        hpa = {
            "kind": "HorizontalPodAutoscaler",
            "spec": {"scaleTargetRef": {"name": "ckc-demo"}, "minReplicas": 1, "maxReplicas": 12,
                     "behavior": {"scaleDown": {"stabilizationWindowSeconds": 120}}, "metrics": [{
                "type": "ContainerResource",
                "containerResource": {"name": "cpu", "container": "demo",
                                      "target": {"type": "Utilization", "averageUtilization": 81}},
            }]},
        }
        scaled = {
            "kind": "ScaledObject",
            "spec": {"scaleTargetRef": {"name": "ckc-demo"}, "pollingInterval": 17,
                     "advanced": {"horizontalPodAutoscalerConfig": {"behavior": {
                         "scaleUp": {"policies": [{"type": "Pods", "value": 2, "periodSeconds": 60}],
                                     "tolerance": "0.1"},
                         "scaleDown": {"policies": [{"type": "Pods", "value": 1, "periodSeconds": 60}],
                                       "stabilizationWindowSeconds": 120},
                     }}}, "triggers": [
                {"type": "cpu", "metricType": "Utilization", "metadata": {"value": "77"}},
                {"type": "prometheus", "name": "total-effective-cpu", "metricType": "AverageValue",
                 "metadata": {"query": query, "threshold": "0.3", "activationThreshold": "0",
                              "ignoreNullValues": "false", "serverAddress": "http://secret-server:9090",
                              "password": "secret-password"}},
                {"type": "prometheus", "name": "records", "metricType": "Value",
                 "metadata": {"query": other_query, "threshold": "99"}},
                {"type": "kafka", "name": "lag", "metricType": "AverageValue",
                 "metadata": {"lagThreshold": "300", "activationLagThreshold": "5", "offsetResetPolicy": "earliest",
                              "bootstrapServers": "secret-broker"}},
            ]},
        }
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))["experiments"][0]
            target_summary = summary["targets"][0]
            run_dir = Path(target_summary["run_dir"])
            definition = Path(target_summary.get("resolved_test_path") or summary["resolved_test_path"])
            saved_config = Path(summary.get("result_dir") or definition.parent) / "config/prometheus.yml"
            saved_config.parent.mkdir(parents=True, exist_ok=True)
            saved_config.write_text(yaml.safe_dump({
                "global": {"scrape_interval": "11s"},
                "scrape_configs": [
                    {"job_name": "ckc-demo", "scrape_interval": "9s"}, {"job_name": "records"},
                ],
            }))
            adjacent = definition.with_name("project-deployment.yaml")
            adjacent.write_text(yaml.safe_dump(hpa))
            report_hpa = analyze_experiment("set", summary, root / "lab", "http://prometheus.invalid")
            generated = run_dir / "generated"
            generated.mkdir(exist_ok=True)
            (generated / "project-deployment.yaml").write_text(yaml.safe_dump(scaled))
            report_keda = analyze_experiment("set", summary, root / "lab", "http://prometheus.invalid")

        saved = report_keda.to_dict()
        restored = ExperimentReport.from_dict(saved)
        keda_target = restored.targets[0]
        keda_target.name = "KEDA"
        keda_target.configuration["dispatcher_threads"] = 2
        keda_target.configuration["resources"] = {"requests": {"cpu": "500m"}}
        keda_target.configuration["hpa"] = {
            "enabled": True,
            "scaling_policy": "kubernetes_default",
            "hot_pod_cpu": {"strategy": "replica_demand", "source": "container_cpu",
                            "averaging_window": "60s"},
        }
        hpa_target = report_hpa.targets[0]
        hpa_target.name = "HPA"
        hpa_target.configuration["dispatcher_threads"] = 1
        hpa_target.configuration["hpa"] = {
            "enabled": True, "targetCPUUtilizationPercentage": 75, "maxReplicas": 4,
            "scaleDownStabilizationWindowSeconds": 60,
        }
        restored.targets.insert(0, hpa_target)
        restored.environment["environment"] = "internal-lab"
        markdown = render_markdown(restored)
        for label, expected in {
            "Target CPU": "<td>81% of request</td><td>77% of request</td>",
            "CPU signal": "<td>Kubernetes container CPU</td><td>Kubernetes CPU + Thread Stats CPU, excluding JIT</td>",
            "Prometheus target CPU": "<td>—</td><td>60% of request</td>",
            "Target lag": "<td>—</td><td>300 messages</td>",
            "Scale-up policy": "<td>Kubernetes default</td><td>2 pods / 60s</td>",
            "Scale-down policy": "<td>Kubernetes default</td><td>1 pod / 60s</td>",
            "Scale-down stabilization": '<td colspan="2">120s</td>',
        }.items():
            summary_row = next(line for line in markdown.splitlines() if f">{label}<" in line)
            self.assertIn(expected, summary_row)
        pods = next(line for line in markdown.splitlines() if ">Pods<" in line)
        self.assertIn("<td>1–12</td>", pods)
        execution_row = next(line for line in markdown.splitlines() if ">Consumer execution model<" in line)
        self.assertIn("Coroutine dispatcher — 1 fixed platform thread</td>", execution_row)
        self.assertIn("Coroutine dispatcher — 2 fixed platform threads</td>", execution_row)
        details = markdown.split("<summary>Autoscaling details</summary>", 1)[1].split("</details>", 1)[0]
        hpa_details, keda_details = details.split("<strong>KEDA</strong>", 1)
        for label in (
            "Autoscaler: Kubernetes HPA", "HPA configuration: Direct",
            "Metric source type: ContainerResource<br>Metrics API: metrics.k8s.io<br>Metric provider: Metrics Server",
            "Source: Kubernetes Resource Metrics API", "Resource: cpu<br>Container: demo",
            "Metric target type: Utilization", "Target utilization: 81% of request",
            "Scale-up policy: Kubernetes default", "Scale-down policy: Kubernetes default",
        ):
            self.assertIn(label, hpa_details)
        self.assertNotIn("promql", hpa_details)
        self.assertNotIn("Query unavailable", hpa_details)
        self.assertNotIn("Metric provider: Metrics Server", render_markdown(
            ExperimentReport.from_dict({**restored.to_dict(), "environment": {}}),
        ))
        for label in (
            "Autoscaler: Kubernetes HPA", "HPA configuration: KEDA ScaledObject",
            "Target CPU: 77% of request", "Target lag: 300 messages",
            "Signal: Kubernetes CPU + Thread Stats CPU, excluding JIT",
            "Scale-up policy: 2 pods / 60s", "Scale-down policy: 1 pod / 60s", "Scale-up tolerance: 10%",
            "Prometheus target CPU: 60% of request",
            "Resource: cpu<br>Metric target type: Utilization",
            "Trigger name: total-effective-cpu<br>Metric target type: AverageValue",
            "Trigger name: records<br>Metric target type: Value",
            "Prometheus threshold: 0.3 CPU (300m per pod)",
            "Prometheus metrics: thread_stats_cpu_seconds_total", "Prometheus metrics: fixture_records_total",
            "Built-in CPU trigger: Enabled", "Scrape interval: 9s (ckc-demo)", "Scrape interval: 11s (records)",
            "CPU rate window: 30s", "Observation window: 1m (avg)",
            "Prometheus query step: 15s", "KEDA polling interval: 17s",
            "Source: Kafka<br>Trigger name: lag<br>Metric target type: AverageValue"
            "<br>Lag threshold: 300 messages<br>Activation lag: 5 messages<br>Offset reset policy: earliest",
        ):
            self.assertIn(label, keda_details)
        self.assertEqual(1, keda_details.count("Metric source type: Resource<br>Metrics API: metrics.k8s.io"))
        self.assertEqual(3, keda_details.count(
            "Metric source type: External<br>Metrics API: external.metrics.k8s.io<br>Metric provider: KEDA",
        ))
        self.assertIn(f"```promql\n{query}\n```", keda_details)
        self.assertIn(f"```promql\n{other_query}\n```", keda_details)
        self.assertEqual(2, keda_details.count("```promql"))
        self.assertNotIn("CPU rate window: 60s", keda_details)
        self.assertNotIn("Query unavailable", keda_details)
        self.assertNotIn("secret-", markdown + repr(saved["targets"][0]["autoscaling_evidence"]))

        no_scrape_interval = deepcopy(restored)
        old_settings = no_scrape_interval.targets[1].autoscaling_evidence["ckc-demo"]["prometheus_triggers"][0]["settings"]
        old_settings["Scrape interval"] = "Unknown"
        old_markdown = render_markdown(no_scrape_interval)
        self.assertNotIn("Scrape interval: Unknown", old_markdown)
        self.assertIn("Scrape interval: 11s (records)", old_markdown)
        self.assertIn(f"```promql\n{query}\n```", old_markdown)

        standard = deepcopy(restored)
        standard.targets[1].autoscaling_evidence["ckc-demo"]["behavior"] = {"scaleDown": {
            "stabilizationWindowSeconds": 120,
        }}
        third = deepcopy(standard.targets[1])
        third.name = "KEDA.no-jit"
        standard.targets.append(third)
        standard_markdown = render_markdown(standard)
        for label in ("Scale-up policy", "Scale-down policy"):
            self.assertIn(f'>{label}</th><td colspan="3">Kubernetes default</td>', standard_markdown)
        self.assertIn('>Scale-down stabilization</th><td colspan="3">120s</td>', standard_markdown)
        self.assertNotIn("2 pods / 60s", standard_markdown)
        self.assertNotIn("1 pod / 60s", standard_markdown)

        legacy = restored.to_dict()
        del legacy["targets"][1]["autoscaling_evidence"]
        legacy_report = ExperimentReport.from_dict(legacy)
        legacy_markdown = render_markdown(legacy_report)
        self.assertEqual(1, legacy_markdown.count("Query unavailable"))
        self.assertIn("Signal: Kubernetes CPU + Container CPU", legacy_markdown)
        legacy_report.targets[1].configuration.update(
            deployment_mode="per_topic", workloads={"order": {"hpa": {"enabled": True, "kafka_lag": {"lag_threshold": 1000}}}},
        )
        lag_markdown = render_markdown(legacy_report)
        self.assertIn("Source: Kafka<br>Trigger name: consumer-lag<br>Metric target type: AverageValue", lag_markdown)
        self.assertNotIn("Query unavailable", lag_markdown)

    def test_latency_excess_uses_strict_target_and_sparse_histogram_rank(self) -> None:
        topic = "order.events.v1"
        two = LatencyDistribution(2, {topic: Counter({2000: 1, 90000: 1})})
        self.assertEqual(2000, two.upper_range_ms())
        self.assertEqual([1000, 2000], shared_latency_boundaries([two]))
        self.assertEqual({topic: [0, 1, 1]}, two.bins([1000, 2000], True))
        only_large = LatencyDistribution(1, {topic: Counter({90000: 1})})
        only_small = LatencyDistribution(1, {topic: Counter({800: 1})})
        self.assertIsNone(only_large.upper_range_ms())
        self.assertEqual([1000], shared_latency_boundaries([only_large, only_small]))
        self.assertEqual([1000, 2000], shared_latency_boundaries([two, only_large, only_small]))
        for limit, exceeded in ((1000, 1), (1001, 0)):
            target = SimpleNamespace(name="fixture", topic_evidence={topic: {
                "processed": 3,
                "e2e_latency": {"limit_ms": limit, "assessed": 3, "exceeded": exceeded,
                                "histogram_ms": {999: 1, 1000: 1, 1001: 1}},
            }})
            self.assertEqual(exceeded, target_latency_distribution(target, [topic]).above_sla)

    def test_results_timeline_shares_pod_geometry_and_keeps_throughput_independent(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))["experiments"][0]
            report = analyze_experiment("set-a", summary, root / "lab", "http://prometheus.invalid")
        first = report.targets[0]
        first.test_definition.update(load_duration_seconds=150, load_profile="100 -> (150s, peak) -> 100")
        first.audit_timeline = {
            "observed_until_second": 150,
            "points": [{"second": second, "published": 1000, "processed": 500} for second in range(150)],
        }
        second = deepcopy(first)
        second.audit_timeline["observed_until_second"] = 120
        missing = deepcopy(first)
        missing.time_series = {}
        report.targets.extend([second, missing])
        for target, values in ((first, (10, 12)), (second, (8, 10))):
            target.time_series = {"application_ready_replicas": [
                {"at_seconds": -5, "value": 500},
                {"at_seconds": 115, "value": values[0]},
                {"at_seconds": 120, "value": values[1]},
                {"at_seconds": 155, "value": 500},
            ]}
        ns = {"svg": "http://www.w3.org/2000/svg"}

        def documents():
            return [ET.fromstring(svg) for svg in results_timeline_svgs(report).values()]

        def axis(document):
            return {
                int(tick.text): float(tick.get("y")) - 4
                for tick in document.findall('svg:g[@data-pod-axis]/svg:text[@class="axis-label"]', ns)
            }

        def pod_path(document):
            return document.find('svg:g[@data-series="worker-pods"]/svg:path', ns)

        def start_y(path):
            return float(path.get("d").split(",", 1)[1].split("h", 1)[0])

        def published(document):
            return document.find('svg:g[@data-series="published"]/svg:path', ns).get("d")

        original = documents()
        ticks = axis(original[0])
        self.assertEqual(list(range(0, 13, 2)), list(ticks))
        self.assertEqual(ticks, axis(original[1]))
        self.assertEqual(ticks, axis(original[2]))
        self.assertAlmostEqual(ticks[10], start_y(pod_path(original[0])), places=2)
        self.assertAlmostEqual(ticks[8], start_y(pod_path(original[1])), places=2)
        self.assertGreater(ticks[8], ticks[10])
        self.assertAlmostEqual(ticks[12], float(pod_path(original[0]).get("d").split("V")[-1]), places=2)
        self.assertAlmostEqual(ticks[10], float(pod_path(original[1]).get("d").split("V")[-1]), places=2)
        self.assertIsNone(pod_path(original[2]))
        self.assertIn("Application pod history unavailable", "".join(original[2].itertext()))

        first.time_series["application_ready_replicas"][2]["value"] = 83
        changed = documents()
        self.assertGreaterEqual(max(axis(changed[0])), 83)
        self.assertEqual([published(doc) for doc in original], [published(doc) for doc in changed])

        report.targets = [first]
        first.time_series = {"application_ready_replicas": [{"at_seconds": 0, "value": 0}]}
        (single,) = documents()
        self.assertEqual([0, 1], list(axis(single)))
        self.assertEqual(axis(single)[0], start_y(pod_path(single)))

    def test_main_report_pod_samples_use_window_boundaries_and_shared_sources(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))["experiments"][0]
            report = analyze_experiment("set-a", summary, root / "lab", "http://prometheus.invalid")
        ready = report.targets[0]
        ready.configuration.update(hpa={"enabled": True})
        ready.test_definition.update(load_duration_seconds=50)
        ready.audit_timeline = {"observed_until_second": 25}
        ready.time_series = {
            "application_ready_replicas": [
                {"at_seconds": -5, "value": 50}, {"at_seconds": 5, "value": 8},
                {"at_seconds": 10, "value": 0}, {"at_seconds": 10, "value": 0},
                {"at_seconds": 15, "value": None}, {"at_seconds": 20, "value": 4},
                {"at_seconds": 25, "value": 5}, {"at_seconds": 30, "value": 100},
            ],
            "application_replicas": [{"at_seconds": 15, "value": 50}],
        }
        fixed = deepcopy(ready)
        fixed.name = "fixed"
        fixed.configuration.update(hpa={"enabled": False}, replicas=2)
        fixed.time_series = {"application_replicas": [
            {"at_seconds": 10, "value": 2}, {"at_seconds": 15, "value": 2},
        ]}
        missing = deepcopy(fixed)
        missing.name = "missing"
        missing.time_series = {}
        report.targets.extend([fixed, missing])
        window = {"name": "peak", "start_seconds": 10, "duration_seconds": 10}
        report.test_definition["measurement_windows"] = [window]
        for target in report.targets:
            target.measurement_windows = [window]
        markdown = render_markdown(report)
        pod_rows = [line for line in markdown.splitlines() if "Application pods · min / avg / max" in line]
        self.assertEqual(2, len(pod_rows))
        self.assertRegex(pod_rows[0], r'>P</span></th><td>0 / 0.00 / 0</td>')
        self.assertIn("<td>0 / 4.25 / 8</td>", pod_rows[1])
        for row in pod_rows:
            self.assertIn("2 / 2.00 / 2<br>Observed application containers · 60 s lookback", row)
            self.assertIn("<td>—</td>", row)
            self.assertNotIn("champion", row)
        report.targets = [fixed]
        self.assertNotIn("Application pods · min / avg / max", render_markdown(report))
        (timeline,) = results_timeline_svgs(report).values()
        self.assertIn("Observed application containers · 60 s lookback", timeline)

    def test_main_report_shows_latency_measurements_independent_of_formal_verdicts(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))["experiments"][0]
            report = analyze_experiment("set-a", summary, root / "lab", "http://prometheus.invalid")
        target = report.targets[0]
        topic = "order.events.v1"
        target.topic_evidence = {topic: {
            "processed": 12,
            "e2e_latency": {"limit_ms": 1000, "assessed": 10, "exceeded": 2, "p99": 1800},
        }}
        target.delivery["e2e_latency"] = {"assessed": 10, "exceeded": 2}
        rule = LatencySlaResult(
            "custom", "Private SLA title", [topic], 2000, 2.5, 12, 10, 2, 10, 0, 0.0, 1800, 0, "PASS",
        )
        duplicate = deepcopy(rule)
        duplicate.id = "same-sample"
        duplicate.max_ms, duplicate.within_sla, duplicate.exceeded = 1000, 8, 2
        target.latency_sla = [rule, deepcopy(rule), duplicate]
        rendered = render_markdown(report)
        timelines = results_timeline_svgs(report)
        self.assertEqual(1, rendered.count("Messages above E2E target · order.events.v1 · 2,000 ms"))
        self.assertNotIn("Messages above E2E target · order.events.v1 · 1,000 ms", rendered)
        self.assertIn("2 / 10 · 20.000%", rendered)
        for status in ("PASS", "FAIL", "NOT_EVALUATED"):
            report.evaluation_status = status
            target.delivery_evaluation_status = target.latency_evaluation_status = target.evaluation_status = status
            for criterion in target.criteria:
                criterion.status = status
            for result in target.latency_sla:
                result.status = status
            self.assertEqual(rendered, render_markdown(report))
            self.assertEqual(timelines, results_timeline_svgs(report))
            self.assertNotIn(status, rendered)
        for label in ("Delivery contract", "E2E target criteria", "Private SLA title", "2.5%"):
            self.assertNotIn(label, rendered)
        target.latency_sla = [rule]
        rule.max_ms, rule.exceeded = 1500, 1
        updated = render_markdown(report)
        self.assertIn("Messages above E2E target · order.events.v1 · 1,500 ms", updated)
        self.assertIn("1 / 10 · 10.000%", updated)
        target.latency_sla = []
        self.assertNotIn("1,500 ms", render_markdown(report))

    def test_report_keeps_collection_diagnostics_in_the_yaml_model(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))["experiments"][0]
            report = analyze_experiment("set-a", summary, root / "lab", "http://prometheus.invalid")
            target = report.targets[0]
            target.thread_stats.update(snapshot_attempts=5, successful_snapshots=2, failed_snapshots=3)
            target.audit_collection = {"enabled": True, "analysis_error": True}
            target.time_series = {"application_ready_replicas": [{"at_seconds": 0, "value": 0}]}
            write_report(root / "report", report)
            output = root / "report"
            markdown = (output / "report.md").read_text(encoding="utf-8")
            self.assertNotIn("## Data completeness", markdown)
            self.assertNotIn("Thread Stats completeness", markdown)
            self.assertNotIn("Prometheus completeness", markdown)
            saved = yaml.safe_load((output / "report-model.yaml").read_text(encoding="utf-8"))
            archived = ExperimentReport.from_dict(saved).targets[0]
            self.assertEqual(target.thread_stats, archived.thread_stats)
            self.assertEqual(target.audit_collection, archived.audit_collection)
            self.assertEqual(target.time_series, archived.time_series)

    def test_flow_reduces_small_variations_without_averaging_or_bridging_gaps(self) -> None:
        flow = {"processed": [(0, 100), (1, 101), (2, 100), (3, 80), (4, 100), (5, None), (6, 100)]}
        simplified = simplify_flow(flow, tolerance=1)["processed"]
        self.assertNotIn((1, 101), simplified)
        self.assertIn((3, 80), simplified)
        self.assertIn((5, None), simplified)

    def test_flow_average_keeps_a_backlog_dip_and_recovery(self) -> None:
        raw = list(enumerate([100] * 20 + [80] * 10 + [120] * 20 + [100] * 20))
        raw.extend([(75, 135), (76, None), (77, 120)])
        averaged = dict(smooth_flow(raw))
        self.assertEqual(100, averaged[19])
        self.assertEqual(90, averaged[29])
        self.assertEqual(120, averaged[49])
        self.assertEqual(100, averaged[69])
        self.assertEqual(135, averaged[75])
        self.assertIsNone(averaged[76])
        self.assertEqual(120, averaged[77])

    def test_throughput_curve_filter_keeps_timing_and_respects_gaps(self) -> None:
        raw = list(enumerate((100, 100, 80, 60, 80, 100, 125, 150, 125, 100, None, 90, 110)))
        filtered = dict(filter_flow_curve(raw))
        observed = [(second, value) for second, value in filtered.items() if value is not None]
        self.assertEqual((3, 70), min(observed, key=lambda point: point[1]))
        self.assertEqual((7, 137.5), max(observed, key=lambda point: point[1]))
        self.assertIsNone(filtered[10])
        self.assertEqual(90, filtered[11])
        self.assertEqual(110, filtered[12])
        self.assertEqual(60, raw[3][1])
        ramp = [(second, 3 * second) for second in range(10)]
        self.assertEqual(ramp, filter_flow_curve(ramp))

    def test_throughput_floor_preserves_red_path_vertices(self) -> None:
        floor, anchors = processed_curve_floor([(0, 0), (2, 6), (4, 2), (5, None), (6, 8)])
        self.assertEqual({1: 3, 2: 6, 3: 4, 4: 2, 6: 8}, floor)
        self.assertEqual({0, 2, 4, 6}, anchors)
        curve = {"processed": [(second, 10.0) for second in range(7)]}
        self.assertEqual(anchors, {second for second, _ in simplify_flow(curve, 1, anchors=anchors)["processed"]})

    def test_above_target_uses_the_same_twenty_second_window_as_processed(self) -> None:
        processed = smooth_flow([(second, 1640 if second == 74 else 0) for second in range(100)])
        above = smooth_flow([(second, 1506 if second == 74 else 0) for second in range(100)])
        self.assertEqual((74, 82), processed[74])
        self.assertEqual((74, 75.3), above[74])
        self.assertEqual((93, 75.3), above[93])
        self.assertEqual((94, 0), above[94])
        self.assertTrue(all(red <= green for (_, red), (_, green) in zip(above, processed, strict=True)))

    def test_drain_uses_raw_events(self) -> None:
        raw = [{"second": 0, "published": 20, "processed": 0}, {"second": 82, "published": 0, "processed": 1}]
        target = SimpleNamespace(audit_timeline={"points": raw})
        self.assertIn("about 82 s", drain_description(target))
        raw[0]["processed"] = 15
        raw[-1]["processed"] = 0
        self.assertIn("within 1 s", drain_description(target))

    def test_generate_failed_report_and_svg_assets(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root, missing_terminal=2)
            with patch(
                "experiment_report.analyze.collect_standard_measurements",
                return_value={
                    "latency_p95_ms": 100.0,
                    "latency_p99_ms": 200.0,
                    "freshness_gap_p95_ms": None,
                    "throughput_average_rps": 90.0,
                    "cpu_average_cores": 1.0,
                    "application_memory_average_mib": 768.0,
                    "broker_cpu_average_cores": 0.75,
                    "broker_memory_average_mib": 1400.0,
                    "producer_cpu_average_cores": 0.5,
                    "producer_memory_average_mib": 320.0,
                    "producer_buffer_utilization_max_percent": 42.5,
                    "telemetry_poll_batch_average_records": 675.0,
                    "telemetry_poll_batch_max_records": 950.0,
                    "telemetry_active_workers_average": 20.0,
                    "telemetry_active_workers_max": 200.0,
                    "processing_worker_cpu_average_cores": 0.02,
                    "processing_worker_allocation_average_bytes_per_second": 6 * 1024 * 1024,
                    "voluntary_context_switches_average_per_second": 650.0,
                    "involuntary_context_switches_average_per_second": 50.0,
                },
            ):
                outputs = generate_experiment_reports(
                    summary_path,
                    root / "lab",
                    generated_at=datetime(2026, 8, 7, 12, 0, tzinfo=timezone.utc),
                )
            report_dir = outputs[0].parent
            markdown = outputs[0].read_text(encoding="utf-8")
            model = yaml.safe_load((report_dir / "report-model.yaml").read_text(encoding="utf-8"))
            svg = (report_dir / "load-profile.svg").read_text(encoding="utf-8")
            self.assertIn("![Results timeline for target-a](results-timeline-1.svg)", markdown)
            self.assertIn("Audit throughput unavailable", (report_dir / "results-timeline-1.svg").read_text())
            ET.parse(report_dir / "results-timeline-1.svg")
            self.assertEqual("FAIL", model["evaluation_status"])
            self.assertEqual("internal-lab", model["environment"]["environment"])
            self.assertTrue((report_dir / "environment-topology.svg").is_file())
            environment_root = ET.parse(report_dir / "environment-topology.svg").getroot()
            environment_svg = (report_dir / "environment-topology.svg").read_text(encoding="utf-8")
            self.assertIn('width="1280" height="1080" viewBox="0 0 1280 1080"', environment_svg)
            self.assertIn("Kubernetes server", environment_svg)
            self.assertIn("K3s v1.33.0+k3s", environment_svg)
            self.assertIn("Kubernetes node · 7 allocatable CPU · 29 GiB allocatable", environment_svg)
            self.assertIn("Docker host services", environment_svg)
            self.assertIn("CPU capped at 2 GHz", environment_svg)
            self.assertIn("Prometheus", environment_svg)
            self.assertIn("3.3.1", environment_svg)
            self.assertIn("Fluent Bit", environment_svg)
            self.assertIn("4.2.3", environment_svg)
            self.assertIn("Kubernetes workloads: Support", environment_svg)
            self.assertIn("Kubernetes workloads: Application", environment_svg)
            self.assertIn("Measured application", environment_svg)
            self.assertIn("HTTP downstream stubs", environment_svg)
            self.assertIn("2 pods · indexed Job", environment_svg)
            self.assertIn("100 aggregate TPS", environment_svg)
            self.assertIn("1 worker/pod", environment_svg)
            self.assertIn("Java 21.0.12", environment_svg)
            self.assertIn("requests 500m / 512Mi", environment_svg)
            self.assertIn("limits — / 1Gi", environment_svg)
            self.assertIn("1 pod · Java 21.0.12", environment_svg)
            self.assertIn("requests — / —", environment_svg)
            self.assertNotIn("host process", environment_svg)
            namespace = "{http://www.w3.org/2000/svg}"
            kubernetes_boundary = next(
                element for element in environment_root.iter(f"{namespace}rect")
                if element.attrib.get("data-boundary") == "kubernetes"
            )
            load_generator = next(
                element for element in environment_root.iter(f"{namespace}rect")
                if element.attrib.get("data-service-card") == "load-generator"
            )
            self.assertGreaterEqual(float(load_generator.attrib["x"]), float(kubernetes_boundary.attrib["x"]))
            self.assertGreaterEqual(float(load_generator.attrib["y"]), float(kubernetes_boundary.attrib["y"]))
            self.assertLessEqual(
                float(load_generator.attrib["x"]) + float(load_generator.attrib["width"]),
                float(kubernetes_boundary.attrib["x"]) + float(kubernetes_boundary.attrib["width"]),
            )
            self.assertLessEqual(
                float(load_generator.attrib["y"]) + float(load_generator.attrib["height"]),
                float(kubernetes_boundary.attrib["y"]) + float(kubernetes_boundary.attrib["height"]),
            )
            self.assertIn("Java 21.0.12", environment_svg)
            self.assertIn("Java 21.0.11", environment_svg)
            self.assertIn("Kafka exporter", environment_svg)
            self.assertIn("process-exporter", environment_svg)
            self.assertIn("data:image/svg+xml;base64,", environment_svg)
            self.assertNotRegex(environment_svg, r'<path d="M[^"]* C')
            self.assertIn("## Experiment conditions", markdown)
            self.assertIn("environment-topology.svg", markdown)
            self.assertEqual("Comparison <one> & two", model["full_name"])
            self.assertIn("<h1>Comparison &lt;one&gt; &amp; two</h1>", markdown)
            self.assertIn("<dt>Experiment ID</dt><dd>comparison</dd>", markdown)
            self.assertIn("<dt>Run ID</dt><dd>set-a</dd>", markdown)
            self.assertIn("<dt>Environment</dt><dd>internal-lab</dd>", markdown)
            self.assertIn("<dt>Execution</dt><dd>2026-08-07 10:00–10:02 UTC</dd>", markdown)
            self.assertIn("<dt>Duration</dt><dd>2m</dd>", markdown)
            self.assertIn("<dt>Generated</dt><dd>2026-08-07 12:00:00 UTC</dd>", markdown)
            self.assertIn("</header>\n\n## Experiment goal", markdown)
            del model["full_name"]
            model["experiment_set_id"] = "20260807T100001Z"
            legacy_markdown = render_markdown(ExperimentReport.from_dict(model))
            self.assertIn("<h1>comparison</h1>", legacy_markdown)
            self.assertIn("<dt>Run ID</dt><dd>20260807T1000Z</dd>", legacy_markdown)
            self.assertIn("## Experiment goal\n\nCompare &lt;one&gt; &amp; two.", markdown)
            self.assertIn("### Initial HTTP stub behavior", markdown)
            self.assertLess(markdown.index("## Experiment goal"), markdown.index("## Experiment conditions"))
            self.assertLess(markdown.index("### Environment"), markdown.index("### Application target configurations"))
            self.assertLess(markdown.index("### Application target configurations"), markdown.index("### Initial HTTP stub behavior"))
            self.assertLess(markdown.index("### Initial HTTP stub behavior"), markdown.index("### Planned load and experiment stages"))
            self.assertLess(markdown.index("### Planned load and experiment stages"), markdown.index("## Results"))
            self.assertIn('<div class="stub-cards">', markdown)
            self.assertEqual(3, markdown.count('<article class="stub-card"'))
            self.assertIn('<h4>Arcane ETA ML</h4>', markdown)
            self.assertIn('data-topic="cauldron.events.v1" style="--topic-fill:#ccfbf1;--topic-border:#2dd4bf;--topic-text:#134e4a"', markdown)
            self.assertIn('<code class="topic-badge">cauldron.events.v1</code><br>100% of messages', markdown)
            self.assertIn('<h4>Order flavour ML</h4>', markdown)
            self.assertIn('data-topic="order.events.v1" style="--topic-fill:#bfdbfe;--topic-border:#60a5fa;--topic-text:#1e3a8a"', markdown)
            self.assertIn('<code class="topic-badge">order.events.v1</code><br>25% of messages', markdown)
            self.assertIn('<h4>Legacy brewing registry</h4>', markdown)
            self.assertIn('data-topic="batch.events.v1" style="--topic-fill:#ddd6fe;--topic-border:#a78bfa;--topic-text:#4c1d95"', markdown)
            self.assertIn('<code class="topic-badge">batch.events.v1</code><br>≈41.6% of messages', markdown)
            self.assertIn('<dt>p50</dt><dd>10 ms</dd>', markdown)
            self.assertIn('<div><dt>p100</dt><dd>300 ms</dd></div>', markdown)
            self.assertNotIn('class="tail-bucket"', markdown)
            self.assertIn('<code>p999</code> means <code>0.999</code>', markdown)
            self.assertIn('gives the final 0.1% of calls a 60-second delay', markdown)
            self.assertIn('.stub-card{border:1px solid var(--topic-border);', markdown)
            self.assertNotIn('border-top:4px', markdown)
            self.assertNotIn("ORDER_CREATED", markdown)
            self.assertNotIn("BATCH_BREWING_STEP_COMPLETED", markdown)
            self.assertFalse((report_dir / "stub-latency.svg").exists())
            self.assertFalse((report_dir / "runtime-time-series.svg").exists())
            self.assertIn("## Results", markdown)
            self.assertLess(markdown.index("### Highlights"), markdown.index("## Results timeline"))
            self.assertNotIn("Runtime time series", markdown)
            self.assertNotIn("Baseline<br>", markdown)
            self.assertIn("Application CPU average", markdown)
            self.assertNotIn("Application nodes minimum", markdown)
            self.assertNotIn("Configured application node range", markdown)
            self.assertNotIn("Application node-hours", markdown)

            diagnostics = self.render_diagnostics(report_dir)
            self.assertNotIn("Kafka buffer utilization maximum", markdown)
            self.assertIn("Kafka buffer utilization maximum", diagnostics)
            self.assertIn("42.5%", diagnostics)
            self.assertNotIn('class="status-fail"', markdown)
            self.assertIn("<thead><tr><th></th>", markdown)
            self.assertNotIn("<th scope=\"row\">HTTP client</th>", markdown)
            self.assertNotIn("Sync HTTP client", markdown)
            self.assertIn("<th scope=\"row\">Business logic</th><td>Non-blocking</td>", markdown)
            self.assertNotIn("Processing architecture", markdown)
            self.assertIn("<th scope=\"row\">Dedicated processing workers</th><td>8</td>", markdown)
            self.assertIn('<th scope="row">Processing mode</th><td>At least once</td>', markdown)
            self.assertIn('<th scope="row">Ordering</th><td>By key</td>', markdown)
            self.assertNotIn("Control-plane network", markdown)
            self.assertTrue((report_dir / "raw" / "run-a-tcpdump-summary.json").is_file())
            self.assertTrue((report_dir / "raw" / "run-a-tcpdump-index.jsonl").is_file())
            self.assertTrue((report_dir / "raw" / "run-a-pcap-analysis.json").is_file())
            self.assertTrue((report_dir / "raw" / "run-a-pcap-analysis.txt").is_file())
            self.assertFalse((report_dir / "kafka-wire-breakdown.svg").exists())
            self.assertNotIn("### Total captured traffic and logical record payload", markdown)
            self.assertNotIn("](raw/", markdown)
            self.assertNotIn("Full evidence", markdown)
            self.assertNotIn("Detailed diagnostics", markdown)
            self.assertNotIn("audit archive", markdown)
            self.assertFalse((report_dir / "report-diagnostics.md").exists())
            self.assertNotIn("- Definition:", markdown)
            self.assertIn(">TPS</text>", svg)
            self.assertNotIn(">Load profile and planned chaos events</text>", svg)
            self.assertIn(">0m</text>", svg)
            self.assertIn(">1m</text>", svg)
            self.assertIn(">order.events.v1 · 60% · max 60 TPS</text>", svg)
            self.assertIn(">batch.events.v1 · 40% · max 40 TPS</text>", svg)
            self.assertIn('data-topic-legend="order.events.v1"', svg)
            self.assertIn('fill="#bfdbfe" stroke="#60a5fa"', svg)
            self.assertNotIn(">warmup · 10s</text>", svg)
            self.assertIn(">Max load</text>", svg)
            self.assertIn(">Delete random application pod</text>", svg)
            self.assertIn(">40s–50s</text>", svg)
            self.assertNotIn(">HTTP downstream</text>", svg)
            self.assertIn(">Arcane ETA ML</text>", svg)
            self.assertIn(">p999, ms</text>", svg)
            self.assertIn('data-stubs-layout="vertical"', svg)
            self.assertIn('data-stubs-stream="eta"', svg)
            self.assertNotIn('<tspan class="table-base">None</tspan>', svg)
            self.assertIn('<tspan class="table-base">300</tspan>', svg)
            self.assertIn('data-stubs-cell="changed"', svg)
            self.assertNotIn(">100%</text>", svg)
            root_element = ET.fromstring(svg)
            namespace = "{http://www.w3.org/2000/svg}"
            degradation_card = next(
                element
                for element in root_element.iter(f"{namespace}g")
                if element.attrib.get("data-chaos-card") == "stubs_degradation"
            )
            degradation_text = [
                element
                for element in degradation_card.iter(f"{namespace}text")
            ]
            degradation_streams = [
                element
                for element in degradation_text
                if element.attrib.get("data-stubs-stream")
            ]
            self.assertTrue(degradation_streams)
            self.assertEqual(1, len({element.attrib["y"] for element in degradation_streams}))
            eta_percentile_y = [
                float(element.attrib["y"])
                for element in degradation_text
                if "".join(element.itertext()) in {"p50, ms", "p90, ms", "p95, ms", "p99, ms", "p999, ms", "p100, ms"}
                and float(element.attrib["x"]) < float(degradation_streams[0].attrib["x"])
            ]
            self.assertEqual(sorted(eta_percentile_y), eta_percentile_y)
            self.assertGreater(len(set(eta_percentile_y)), 1)
            chronological_cards = [
                element
                for element in root_element.iter(f"{namespace}g")
                if element.attrib.get("data-chaos-card")
            ]
            self.assertEqual(
                ["pod_delete", "measurement", "tcpdump", "service_outage", "service_restart", "stubs_degradation"],
                [element.attrib["data-chaos-card"] for element in chronological_cards],
            )
            card_frames = [next(card.iter(f"{namespace}rect")) for card in chronological_cards]
            self.assertLess(len({frame.attrib["y"] for frame in card_frames}), len(card_frames))
            for index, frame in enumerate(card_frames):
                x, y, width, height = (float(frame.attrib[key]) for key in ("x", "y", "width", "height"))
                for neighbor in card_frames[index + 1:]:
                    nx, ny, nw, nh = (float(neighbor.attrib[key]) for key in ("x", "y", "width", "height"))
                    self.assertTrue(x + width < nx or nx + nw < x or y + height < ny or ny + nh < y)
            smoothed_paths = [
                element
                for element in root_element.iter(f"{namespace}path")
                if element.attrib.get("data-load-profile") == "smoothed"
            ]
            self.assertIn(" Q ", smoothed_paths[0].attrib["d"])
            self.assertEqual("3", smoothed_paths[0].attrib["stroke-width"])
            intervals = [
                element
                for element in root_element.iter(f"{namespace}rect")
                if element.attrib.get("data-chaos-kind") == "interval"
            ]
            measurement_interval = next(
                element
                for element in intervals
                if element.attrib.get("data-scenario-type") == "measurement"
            )
            self.assertEqual("url(#load-profile-area)", measurement_interval.attrib.get("clip-path"))
            self.assertTrue(
                all(
                    element.attrib.get("clip-path") == "url(#load-profile-area)"
                    for element in intervals
                )
            )
            duration_ranges = [
                element
                for element in root_element.iter(f"{namespace}line")
                if element.attrib.get("data-duration-range") == "line"
            ]
            self.assertEqual(len(intervals), len(duration_ranges))
            self.assertEqual(
                {element.attrib.get("data-scenario-type") for element in intervals},
                {element.attrib.get("data-scenario-type") for element in duration_ranges},
            )
            range_y_positions = [float(element.attrib["y1"]) for element in duration_ranges]
            for row_y in set(range_y_positions):
                spans = [
                    (float(element.attrib["x1"]), float(element.attrib["x2"]))
                    for element in duration_ranges if float(element.attrib["y1"]) == row_y
                ]
                self.assertTrue(all(previous[1] < current[0] for previous, current in zip(spans, spans[1:])))
            outage_interval = next(
                element
                for element in intervals
                if element.attrib.get("data-scenario-type") == "service_outage"
            )
            self.assertGreater(float(outage_interval.attrib["width"]), 0)
            self.assertEqual("0.38", outage_interval.attrib["fill-opacity"])
            interval_start = next(
                element
                for element in root_element.iter(f"{namespace}line")
                if element.attrib.get("data-chaos-boundary") == "start"
                and element.attrib.get("x1") == outage_interval.attrib["x"]
            )
            self.assertEqual(outage_interval.attrib["x"], interval_start.attrib["x1"])
            self.assertEqual(outage_interval.attrib["fill"], interval_start.attrib["stroke"])
            self.assertEqual("0.8", interval_start.attrib["stroke-width"])
            self.assertEqual("url(#load-profile-area)", interval_start.attrib["clip-path"])
            self.assertNotIn("stroke-dasharray", interval_start.attrib)
            interval_connector = next(
                element
                for element in root_element.iter(f"{namespace}line")
                if element.attrib.get("data-chaos-connector") == "interval-start"
                and element.attrib.get("data-scenario-type") == "service_outage"
            )
            self.assertEqual(interval_start.attrib["x1"], interval_connector.attrib["x1"])
            self.assertEqual("1.2", interval_connector.attrib["stroke-width"])
            self.assertIn("stroke-dasharray", interval_connector.attrib)
            interval_end_connector = next(
                element
                for element in root_element.iter(f"{namespace}line")
                if element.attrib.get("data-chaos-connector") == "interval-end"
                and element.attrib.get("data-scenario-type") == "service_outage"
            )
            self.assertIn("stroke-dasharray", interval_end_connector.attrib)
            interval_range = next(
                element
                for element in root_element.iter(f"{namespace}line")
                if element.attrib.get("data-duration-range") == "line"
                and element.attrib.get("data-scenario-type") == "service_outage"
            )
            self.assertEqual(interval_connector.attrib["x1"], interval_range.attrib["x1"])
            self.assertEqual(interval_end_connector.attrib["x1"], interval_range.attrib["x2"])
            self.assertEqual(interval_end_connector.attrib["y2"], interval_range.attrib["y2"])
            duration_arrows = [
                element
                for element in root_element.iter(f"{namespace}path")
                if element.attrib.get("data-duration-arrow") in {"start", "end"}
                and element.attrib.get("data-scenario-type") == "service_outage"
            ]
            self.assertEqual(["end"], [element.attrib["data-duration-arrow"] for element in duration_arrows])
            start_dot = next(
                element for element in root_element.iter(f"{namespace}circle")
                if element.get("data-duration-start") == "dot" and element.get("data-scenario-type") == "service_outage"
            )
            self.assertEqual(interval_range.attrib["x1"], start_dot.attrib["cx"])
            self.assertEqual(interval_range.attrib["y1"], start_dot.attrib["cy"])
            self.assertTrue(all(element.attrib["stroke-width"] == "1.4" for element in duration_arrows))
            outage_card = next(
                element
                for element in root_element.iter(f"{namespace}g")
                if element.attrib.get("data-chaos-card") == "service_outage"
            )
            outage_action = next(
                element
                for element in outage_card.iter(f"{namespace}g")
                if element.attrib.get("data-icon-role") == "action"
            )
            outage_action_rect = next(outage_action.iter(f"{namespace}rect"))
            action_center = float(outage_action_rect.attrib["x"]) + float(outage_action_rect.attrib["width"]) / 2
            self.assertAlmostEqual(float(interval_connector.attrib["x1"]), action_center, places=1)
            outage_card_frame = next(outage_card.iter(f"{namespace}rect"))
            self.assertEqual(interval_start.attrib["stroke"], outage_card_frame.attrib["stroke"])
            self.assertEqual(outage_card_frame.attrib["y"], interval_connector.attrib["y2"])
            card_frames = [
                next(card.iter(f"{namespace}rect"))
                for card in root_element.iter(f"{namespace}g")
                if card.attrib.get("data-chaos-card")
            ]
            self.assertLess(max(range_y_positions), min(float(frame.attrib["y"]) for frame in card_frames))
            self.assertGreater(
                min(range_y_positions),
                float(interval_connector.attrib["y1"]),
            )
            profile_fills = [
                element
                for element in root_element.iter(f"{namespace}polygon")
                if element.attrib.get("data-profile-fill") in {"normal", "topic"}
            ]
            self.assertEqual(2, len(profile_fills))
            self.assertTrue(all("clip-path" in element.attrib for element in profile_fills))
            self.assertEqual(
                {"order.events.v1", "batch.events.v1"},
                {element.attrib.get("data-topic") for element in profile_fills},
            )
            topic_legend = [
                element
                for element in root_element.iter(f"{namespace}rect")
                if element.attrib.get("data-topic-legend")
            ]
            self.assertEqual(2, len(topic_legend))
            self.assertEqual("overlay", intervals[0].attrib["data-range-background"])
            topic_boundaries = [
                element
                for element in root_element.iter(f"{namespace}path")
                if element.attrib.get("data-topic-boundary")
            ]
            self.assertEqual(1, len(topic_boundaries))
            self.assertEqual("1", topic_boundaries[0].attrib["stroke-width"])
            self.assertEqual(
                6,
                len(
                    [
                        element
                        for element in root_element.iter(f"{namespace}g")
                        if element.attrib.get("data-icon-role") == "action"
                    ]
                ),
            )
            self.assertEqual(
                {"measurement", "delete", "diagnostic", "outage", "restart", "degradation"},
                {
                    element.attrib["data-action"]
                    for element in root_element.iter(f"{namespace}g")
                    if element.attrib.get("data-icon-role") == "action-legend"
                },
            )
            service_images = list(root_element.iter(f"{namespace}image"))
            self.assertEqual(4, len(service_images))
            self.assertTrue(all(element.attrib["width"] == "28.0" for element in service_images))
            self.assertEqual(
                4,
                len(
                    [
                        element
                        for element in root_element.iter(f"{namespace}g")
                        if element.attrib.get("data-icon-role") == "service"
                    ]
                ),
            )
            service_groups = [
                element
                for element in root_element.iter(f"{namespace}g")
                if element.attrib.get("data-icon-role") == "service"
            ]
            self.assertTrue(
                all(not list(element.iter(f"{namespace}rect")) for element in service_groups)
            )
            self.assertTrue(
                any(
                    element.attrib.get("data-time-label-background") == "true"
                    and element.attrib.get("fill-opacity") == "0.82"
                    and float(element.attrib["y"]) > 226
                    for element in root_element.iter(f"{namespace}rect")
                )
            )
            vertical_grid = [
                element
                for element in root_element.iter(f"{namespace}line")
                if element.attrib.get("data-grid-axis") == "x"
            ]
            self.assertGreaterEqual(len(vertical_grid), 2)
            self.assertTrue(all(element.attrib.get("stroke") == "#e5e7eb" for element in vertical_grid))
            self.assertTrue(all("stroke-dasharray" not in element.attrib for element in vertical_grid))
            self.assertLess(svg.index('data-grid-axis="x"'), svg.index('data-profile-fill="topic"'))
            self.assertLess(svg.index('data-profile-fill="topic"'), svg.index('data-chaos-kind="interval"'))
            self.assertFalse(
                any(
                    element.attrib.get("data-chart-frame") == "true"
                    for element in root_element.iter(f"{namespace}rect")
                )
            )
            axis_labels = [
                element
                for element in root_element.iter(f"{namespace}text")
                if element.attrib.get("class") == "axis-label"
            ]
            self.assertGreaterEqual(len(axis_labels), 3)
            self.assertTrue(svg.startswith("<svg "))
            ET.parse(report_dir / "load-profile.svg")
            for name in (
                "experiment-set-summary.json",
                "experiment.yaml",
                "resolved-target.yaml",
                "run-a-metadata.json",
                "run-a-audit-summary.yaml",
                "run-a-thread-stats-summary.json",
                "run-a-thread-stats-index.jsonl",
                "run-a-thread-stats-collector.log",
            ):
                self.assertTrue((report_dir / "raw" / name).is_file())

    def test_environment_topology_separates_the_application_worker(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            metadata_path = root / "results/runs/run-a/run-metadata.json"
            metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
            environment = metadata["environment_evidence"]
            environment["provider"] = "bare metal"
            environment["cluster_name"] = "optilab"
            environment["nodes"].append({
                "name": "optilab2",
                "cpu": "6",
                "memory": "7962564Ki",
                "allocatable_cpu": "6",
                "allocatable_memory": "7962564Ki",
                "architecture": "amd64",
                "os_image": "Ubuntu 24.04 LTS",
            })
            environment["workloads"]["application"] = ["optilab2"]
            environment["hosts"] = [
                {
                    "name": "optilab",
                    "role": "controller",
                    "hardware": environment["hardware"],
                },
                {
                    "name": "optilab2",
                    "role": "application-worker",
                    "hardware": {
                        "cpu_model": "Intel(R) Core(TM) i5-8500T CPU @ 2.10GHz",
                        "logical_cpus": "6",
                        "memory_bytes": 8 * 1024 ** 3,
                        "frequency": {"configured_max_mhz": 2000, "hardware_max_mhz": 2100},
                    },
                },
            ]
            environment["inter_host_link"] = {
                "type": "direct",
                "medium": "ethernet",
                "speed_mbps": 1000,
                "duplex": "full",
                "on_link": True,
            }
            metadata_path.write_text(json.dumps(metadata), encoding="utf-8")

            with patch(
                "experiment_report.analyze.collect_standard_measurements",
                return_value={name: None for name in STANDARD_MEASUREMENTS},
            ):
                outputs = generate_experiment_reports(
                    summary_path,
                    root / "lab",
                    generated_at=datetime(2026, 8, 7, 12, 0, tzinfo=timezone.utc),
                )

            svg = (outputs[0].parent / "environment-topology.svg").read_text(encoding="utf-8")
            markdown = outputs[0].read_text(encoding="utf-8")
            root_element = ET.fromstring(svg)
            self.assertIn('width="1280"', svg)
            self.assertIn("Resolved two-host environment", svg)
            self.assertIn("Controller host · optilab", svg)
            self.assertIn("Application worker · optilab2", svg)
            self.assertIn("Docker host services", svg)
            self.assertIn("Kubernetes server", svg)
            self.assertIn("Kubernetes agent", svg)
            self.assertIn("i5-8500T CPU @", svg)
            self.assertIn("2.10GHz", svg)
            self.assertIn("6 logical CPUs · 8 GiB RAM", svg)
            self.assertEqual(2, svg.count("CPU capped at 2 GHz"))
            self.assertIn("Worker: measured application only", svg)
            self.assertNotIn("No Docker lab services", svg)
            self.assertNotIn("Configured IP network", svg)
            self.assertIn('data-boundary="controller-kubernetes" x="45" y="205" width="350" height="780"', svg)
            self.assertIn('data-service-card="load-generator" x="65" y="345" width="310" height="220"', svg)
            self.assertIn("2 pods · indexed Job", svg)
            self.assertIn("100 aggregate TPS", svg)
            self.assertIn("1 worker/pod", svg)
            self.assertIn("Java 21.0.12", svg)
            self.assertIn("1 pod · Java 21.0.12", svg)
            self.assertIn("HTTP downstream stubs", svg)
            self.assertIn("Telemetry inside Kubernetes", svg)
            self.assertIn("Telemetry inside Docker", svg)
            self.assertNotIn("host process", svg)
            namespace = "{http://www.w3.org/2000/svg}"
            controller_kubernetes = next(
                element for element in root_element.iter(f"{namespace}rect")
                if element.attrib.get("data-boundary") == "controller-kubernetes"
            )
            load_generator = next(
                element for element in root_element.iter(f"{namespace}rect")
                if element.attrib.get("data-service-card") == "load-generator"
            )
            self.assertGreaterEqual(float(load_generator.attrib["x"]), float(controller_kubernetes.attrib["x"]))
            self.assertGreaterEqual(float(load_generator.attrib["y"]), float(controller_kubernetes.attrib["y"]))
            self.assertLessEqual(
                float(load_generator.attrib["x"]) + float(load_generator.attrib["width"]),
                float(controller_kubernetes.attrib["x"]) + float(controller_kubernetes.attrib["width"]),
            )
            self.assertLessEqual(
                float(load_generator.attrib["y"]) + float(load_generator.attrib["height"]),
                float(controller_kubernetes.attrib["y"]) + float(controller_kubernetes.attrib["height"]),
            )
            self.assertIn('data-boundary="controller-docker" x="420" y="205" width="395" height="780"', svg)
            self.assertIn('<rect x="440" y="700" width="355" height="260"', svg)
            self.assertIn('data-flow="load-to-kafka" d="M375 455 H405 V420 H440"', svg)
            self.assertIn('data-flow="kafka-to-application" d="M795 420 H855 V450 H920"', svg)
            self.assertIn('data-flow="application-to-redis" d="M920 550 H855 V610 H795"', svg)
            self.assertIn('data-flow="application-to-stubs" d="M1065 570 V687.5 H410 V667.5 H375"', svg)
            self.assertNotIn("All shown components share this physical host", svg)
            self.assertIn("direct 1 Gbit/s full-duplex Ethernet link", markdown)

    def test_report_shows_snapshot_date_and_observed_generator_on_worker(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            metadata_path = root / "results/runs/run-a/run-metadata.json"
            metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
            environment = metadata["environment_evidence"]
            environment.update({
                "provider": "bare metal",
                "cluster_name": "controller",
                "hardware_snapshot_at": "2026-12-01T10:00:00Z",
                "hosts": [{"name": "controller"}, {"name": "worker"}],
                "workloads": {
                    "application": ["controller"], "stubs": ["controller"], "producer": ["worker"],
                    "kafka": ["controller"], "redis": ["controller"],
                },
            })
            metadata_path.write_text(json.dumps(metadata), encoding="utf-8")
            with patch(
                "experiment_report.analyze.collect_standard_measurements",
                return_value={name: None for name in STANDARD_MEASUREMENTS},
            ):
                report, *_ = generate_experiment_reports(summary_path, root / "lab")
            markdown = report.read_text(encoding="utf-8")
            self.assertIn("Hardware snapshot from `2026-12-01T10:00:00Z`", markdown)
            self.assertIn("Application on controller · stubs on controller · load generator on worker", markdown)
            svg = (report.parent / "environment-topology.svg").read_text(encoding="utf-8")
            self.assertIn("Load generator", svg)
            self.assertIn("worker", svg)
            self.assertNotIn("Resolved single-host environment", svg)

    def test_warmup_kafka_topology_uses_selected_targets_and_broker_placement(self) -> None:
        environment = {
            "cluster_name": "optilab",
            "kafka": {"mode": "docker"},
            "workloads": {"application": ["optilab2"]},
            "java": {"application": "21.0.12"},
        }
        configuration = {
            "hpa": {"enabled": True, "min_replicas": 1, "max_replicas": 4},
            "resources": {"requests": {"cpu": "950m"}, "limits": {"memory": "1280Mi"}},
        }
        warm = SimpleNamespace(
            name="ckc.warm", configuration=configuration,
            warmup={"broker_enabled": True, "broker_config": {"placement": "application"}},
        )
        cold = SimpleNamespace(name="ckc.cold", configuration=configuration, warmup={"broker_enabled": False})
        report = SimpleNamespace(environment=environment, test_definition={}, targets=[cold, warm])
        svg = svg_renderer.environment_topology_svg(report)
        self.assertNotIn("CPU HPA", svg)
        self.assertNotIn("950m", svg)
        self.assertNotIn("1280Mi", svg)
        self.assertIn("Java 21.0.12", svg)

        namespace = "{http://www.w3.org/2000/svg}"

        def cards(svg: str) -> list[ET.Element]:
            return [
                element for element in ET.fromstring(svg).iter(f"{namespace}rect")
                if element.get("data-service-card") == "warmup-kafka"
            ]

        self.assertIn("Enabled for selected targets", svg)
        broker, = cards(svg)
        self.assertEqual("920", broker.get("x"))
        self.assertEqual("6 4", broker.get("stroke-dasharray"))

        svg = svg_renderer.environment_topology_svg(report, target_names=[warm.name])
        broker, = cards(svg)
        self.assertNotIn("stroke-dasharray", broker.attrib)
        self.assertEqual([], cards(svg_renderer.environment_topology_svg(report, target_names=[cold.name])))

        warm.warmup["broker_config"]["placement"] = "support"
        broker, = cards(svg_renderer.environment_topology_svg(report))
        self.assertEqual("65", broker.get("x"))
        single_host = {**environment, "workloads": {"application": ["optilab"]}}
        broker, = cards(svg_renderer.environment_topology_svg(report, single_host))
        self.assertEqual("445", broker.get("x"))

        different_java = {**environment, "java": {"application": "25.0.1"}}
        topology, = resolved_environment_topologies([(cold.name, environment), (warm.name, different_java)])
        svg = svg_renderer.environment_topology_svg(report, topology["environment"], topology["targets"])
        self.assertNotIn("Java 21.0.12", svg)
        self.assertNotIn("Java 25.0.1", svg)
        self.assertEqual("21.0.12", environment["java"]["application"])

    def test_report_groups_targets_by_actual_application_topology(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            run_a = root / "results/runs/run-a"
            run_b = root / "results/runs/run-b"
            shutil.copytree(run_a, run_b)
            metadata_path = run_b / "run-metadata.json"
            metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
            environment = metadata["environment_evidence"]
            environment["cluster_name"] = "optilab"
            environment["workloads"]["application"] = ["optilab2"]
            environment["nodes"].append({"name": "optilab2", "cpu": "6", "memory": "8Gi"})
            environment["hosts"] = [
                {"name": "optilab", "role": "controller", "hardware": environment["hardware"]},
                {
                    "name": "optilab2",
                    "role": "application-worker",
                    "hardware": {
                        "cpu_model": "Worker CPU",
                        "logical_cpus": "6",
                        "memory_bytes": 8 * 1024 ** 3,
                    },
                },
            ]
            metadata_path.write_text(json.dumps(metadata), encoding="utf-8")
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
            target_b = dict(summary["experiments"][0]["targets"][0])
            target_b.update({"name": "target-b", "run_dir": str(run_b)})
            summary["experiments"][0]["targets"].append(target_b)
            summary_path.write_text(json.dumps(summary), encoding="utf-8")

            with patch(
                "experiment_report.analyze.collect_standard_measurements",
                return_value={name: None for name in STANDARD_MEASUREMENTS},
            ):
                outputs = generate_experiment_reports(
                    summary_path,
                    root / "lab",
                    generated_at=datetime(2026, 8, 7, 12, 0, tzinfo=timezone.utc),
                )

            report_dir = outputs[0].parent
            markdown = outputs[0].read_text(encoding="utf-8")
            self.assertTrue((report_dir / "environment-topology-1.svg").is_file())
            self.assertTrue((report_dir / "environment-topology-2.svg").is_file())
            self.assertFalse((report_dir / "environment-topology.svg").exists())
            self.assertIn("### Topology 1: target-a", markdown)
            self.assertIn("### Topology 2: target-b", markdown)
            self.assertIn("shares the controller host", markdown)
            self.assertIn("application worker runs the measured application", markdown)

    def test_measurement_sla_uses_standard_measurement(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            self.write_acceptance(
                root,
                {
                    "name": "latency",
                    "criteria": [
                        {
                            "id": "latency-p95",
                            "title": "Latency p95",
                            "source": "measurement",
                            "measurement": "latency_p95_ms",
                            "operator": "lte",
                            "threshold": 500,
                            "unit": "ms",
                        }
                    ],
                },
            )
            summary = json.loads(summary_path.read_text(encoding="utf-8"))["experiments"][0]
            measurements = {
                "latency_p95_ms": 600.0,
                "latency_p99_ms": 800.0,
                "freshness_gap_p95_ms": None,
                "throughput_average_rps": 98.5,
                "cpu_average_cores": 1.25,
            }
            with patch("experiment_report.analyze.collect_standard_measurements", return_value=measurements):
                report = analyze_experiment("set-a", summary, root / "lab", "http://prometheus.invalid")
            self.assertEqual("FAIL", report.evaluation_status)
            self.assertEqual("FAIL", report.targets[0].criteria[0].status)

    def test_report_surfaces_exact_audit_latency_misses(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            self.write_acceptance(
                root,
                {
                    "name": "consumer-baseline",
                    "criteria": [
                        {
                            "id": "no-loss",
                            "source": "audit",
                            "path": ["totals", "missing_terminal"],
                            "operator": "eq",
                            "threshold": 0,
                        }
                    ],
                    "latency": {
                        "rules": [
                            {
                                "id": "business-events",
                                "title": "Business events",
                                "topics": ["order.events.v1", "batch.events.v1"],
                                "max_ms": 2000,
                                "allowed_exceed_percent": 1.0,
                            }
                        ]
                    },
                },
            )
            run_dir = root / "results" / "runs" / "run-a"
            audit = yaml.safe_load((run_dir / "audit" / "summary.yaml").read_text(encoding="utf-8"))
            audit["audit"]["totals"]["latency_sla"] = {
                "rules": [
                    {
                        "id": "business-events",
                        "title": "Business events",
                        "topics": ["order.events.v1", "batch.events.v1"],
                        "max_ms": 2000,
                        "allowed_exceed_percent": 1.0,
                        "processed": 1000,
                        "measured": 1000,
                        "unmeasured": 0,
                        "within_sla": 988,
                        "exceeded": 12,
                        "exceeded_percent": 1.2,
                        "max_observed_ms": 300000,
                        "invalid_negative_latency": 0,
                        "status": "FAIL",
                    }
                ]
            }
            self.write_yaml(run_dir / "audit" / "summary.yaml", audit)
            with patch(
                "experiment_report.analyze.collect_standard_measurements",
                return_value={
                    "latency_p95_ms": 100.0,
                    "latency_p99_ms": 200.0,
                    "freshness_gap_p95_ms": None,
                    "throughput_average_rps": 90.0,
                    "cpu_average_cores": 1.0,
                },
            ):
                outputs = generate_experiment_reports(summary_path, root / "lab")
            markdown = outputs[0].read_text(encoding="utf-8")
            model = yaml.safe_load((outputs[0].parent / "report-model.yaml").read_text(encoding="utf-8"))
            self.assertEqual("PASS", model["targets"][0]["delivery_evaluation_status"])
            self.assertEqual("FAIL", model["targets"][0]["latency_evaluation_status"])
            self.assertEqual("FAIL", model["targets"][0]["evaluation_status"])
            self.assertNotIn("12 (1.20%)", markdown)
            self.assertIn("## Results", markdown)

    def test_old_audit_can_be_reanalyzed_with_latency_profile(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            self.write_acceptance(
                root,
                {
                    "name": "consumer-baseline",
                    "criteria": [
                        {
                            "id": "no-loss",
                            "source": "audit",
                            "path": ["totals", "missing_terminal"],
                            "operator": "eq",
                            "threshold": 0,
                        }
                    ],
                    "latency": {
                        "rules": [
                            {
                                "id": "business-events",
                                "topics": ["order.events.v1", "batch.events.v1"],
                                "max_ms": 1000,
                                "allowed_exceed_percent": 0,
                            },
                            {
                                "id": "order-events",
                                "topics": ["order.events.v1"],
                                "max_ms": 1000,
                                "allowed_exceed_percent": 60,
                            },
                        ]
                    },
                },
            )
            analyzer_source = Path(__file__).resolve().parents[2] / "shared" / "audit" / "analyze-audit.py"
            analyzer_target = root / "lab" / "helpers" / "audit" / "analyze-audit.py"
            analyzer_target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(analyzer_source, analyzer_target)
            run_dir = root / "results" / "runs" / "run-a"
            limits_path = root / "latency-limits.json"
            limits_path.write_text('{"order.events.v1": 3500}', encoding="utf-8")
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
            summary["experiments"][0]["latency_limits_file"] = str(limits_path)
            summary_path.write_text(json.dumps(summary), encoding="utf-8")
            (run_dir / "audit" / "audit-run-a.log").write_text(
                "\n".join(
                    [
                        "P|1|0|1|1000|1000|order-a",
                        "C|1|0|1|1500|order-a",
                        "P|1|0|2|2000|2000|order-b",
                        "C|1|0|2|5000|order-b",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            with patch(
                "experiment_report.analyze.collect_standard_measurements",
                return_value={
                    "latency_p95_ms": 100.0,
                    "latency_p99_ms": 200.0,
                    "freshness_gap_p95_ms": None,
                    "throughput_average_rps": 2.0,
                    "cpu_average_cores": 0.1,
                },
            ):
                outputs = generate_experiment_reports(
                    summary_path,
                    root / "lab",
                    reanalyze_audit=True,
                )
            model = yaml.safe_load((outputs[0].parent / "report-model.yaml").read_text(encoding="utf-8"))
            latency = model["targets"][0]["latency_sla"][0]
            self.assertEqual(2, latency["processed"])
            self.assertEqual("PASS", model["targets"][0]["latency_sla"][1]["status"])
            distribution = model["targets"][0]["topic_evidence"]["order.events.v1"]["e2e_latency"]
            self.assertEqual((3500, 0), (distribution["limit_ms"], distribution["exceeded"]))
            self.assertEqual({500: 1, 3000: 1}, distribution["histogram_ms"])
            self.assertEqual(1, latency["exceeded"])
            self.assertEqual(3000, latency["max_observed_ms"])
            self.assertEqual("FAIL", model["targets"][0]["evaluation_status"])
            self.assertEqual(0o644, (run_dir / "audit" / "summary.yaml").stat().st_mode & 0o777)
            self.assertEqual(0o644, (run_dir / "audit" / "analyzer-progress.log").stat().st_mode & 0o777)

    def test_window_report_keeps_terminal_before_publish_and_topic_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            experiment_path = root / "lab/experiments/comparison.yaml"
            experiment = yaml.safe_load(experiment_path.read_text(encoding="utf-8"))
            experiment["workload"] = {
                "topics": {
                    "order": {
                        "kafka_topic": "order.events.v1",
                        "max_e2e_latency_ms": 2000,
                        "contract": {"delivery": "at_least_once", "ordering": "per_key"},
                    }
                }
            }
            self.write_yaml(experiment_path, experiment)
            resolved_test_path = root / "lab/experiments/smoke-materialized/ckc/resolved-test.yaml"
            resolved_test = yaml.safe_load(resolved_test_path.read_text(encoding="utf-8"))
            resolved_test["load_test"]["base_tps"] = 100
            resolved_test["load_test"]["measurement_windows"] = [{
                "name": "steady-state",
                "start_seconds": 20,
                "duration_seconds": 30,
            }]
            self.write_yaml(resolved_test_path, resolved_test)
            analyzer_source = Path(__file__).resolve().parents[2] / "shared" / "audit" / "analyze-audit.py"
            run_dir = root / "results/runs/run-a"
            published_at = round(datetime(2026, 8, 7, 10, 0, 25, tzinfo=timezone.utc).timestamp() * 1000)
            audit_log = run_dir / "audit/audit-run-a.log"
            audit_log.write_text(
                f"C|1|0|1|{published_at + 500}|order-a\n"
                f"P|1|0|1|{published_at}|{published_at}|order-a\n",
                encoding="utf-8",
            )
            windows_file = run_dir / "audit/measurement-windows.json"
            windows_file.write_text(json.dumps([{
                "name": "steady-state",
                "published_from_ms": published_at - 5000,
                "published_until_ms": published_at + 25000,
            }]), encoding="utf-8")
            limits_file = run_dir / "audit/latency-limits.json"
            limits_file.write_text(json.dumps({"order.events.v1": 2000}), encoding="utf-8")
            analyzed = subprocess.run(
                [
                    sys.executable,
                    str(analyzer_source),
                    "--input-file",
                    str(audit_log),
                    "--measurement-windows-file",
                    str(windows_file),
                    "--latency-limits-file",
                    str(limits_file),
                ],
                text=True,
                capture_output=True,
                check=True,
            )
            (run_dir / "audit/summary.yaml").write_text(analyzed.stdout, encoding="utf-8")
            measurements = {
                "throughput_average_rps": 100.0,
                "cpu_average_cores": 1.0,
                "broker_cpu_average_cores": 0.25,
                "voluntary_context_switches_average_per_second": 45.0,
                "involuntary_context_switches_average_per_second": 5.0,
                "producer_records_sent_total": 3000.0,
                "producer_records_acked_total": 2999.0,
                "producer_records_failed_total": 1.0,
            }
            with patch("experiment_report.analyze.collect_standard_measurements", return_value=measurements):
                outputs = generate_experiment_reports(summary_path, root / "lab")
            model = yaml.safe_load((outputs[0].parent / "report-model.yaml").read_text(encoding="utf-8"))
            window = model["targets"][0]
            self.assertEqual(1, window["window_delivery"]["published"])
            self.assertEqual(1, window["window_delivery"]["processed"])
            self.assertEqual(0, window["window_delivery"]["missing_terminal"])
            self.assertEqual(2000, window["window_topic_evidence"]["order.events.v1"]["e2e_latency"]["limit_ms"])
            order_configuration = window["configuration"]["topics"][0]
            self.assertEqual(20, order_configuration["producer"]["linger_ms"])
            self.assertEqual(65536, order_configuration["producer"]["batch_size"])
            self.assertEqual("lz4", order_configuration["producer"]["compression_type"])
            self.assertEqual(33554432, order_configuration["producer"]["buffer_memory"])
            markdown = outputs[0].read_text(encoding="utf-8")
            self.assertIn("steady-state window · 20–50 s", markdown)
            window, full_run = markdown.split("## Measurement windows", 1)[1].split("### Full run", 1)
            for section in (window, full_run):
                self.assertNotIn('<th scope="row">E2E target', section)
                self.assertIn('<th scope="row">Messages above E2E target', section)
            self.assertIn('<span class="topic-name">order.events.v1</span>', window)
            self.assertIn(">E2E latency p99<span", window)
            self.assertRegex(window, r'Messages above E2E target<span[^>]+>A</span></th><td><span class="no-issues">0</span>')
            self.assertIn("Published throughput", window)
            self.assertIn("Successfully processed throughput", window)
            primary = markdown
            markdown = self.render_diagnostics(outputs[0].parent)
            self.assertIn("Processed within E2E target", markdown)
            self.assertNotIn("Published with on-time processed outcome", markdown)
            self.assertIn("100.00% within target · 1 measured", markdown)
            self.assertIn(
                'Published<span class="metric-source source-a" title="Audit records">A</span></th><td>1</td>',
                markdown,
            )
            self.assertIn("1 · 100.000% of published", markdown)
            self.assertNotIn("38 msg/s", markdown)
            self.assertIn("Full run completion", markdown)
            self.assertIn(
                '<span class="topic-name">order.events.v1</span><br><span class="topic-requirements">',
                markdown,
            )
            self.assertIn("E2E target ≤ 2,000 ms", markdown)
            self.assertNotIn("Consumer contract", markdown)
            self.assertNotIn("Consumer contract", primary)
            self.assertNotIn("delivery and ordering not guaranteed", primary)
            configuration_text, results_text = primary.split("## Results", 1)
            self.assertIn(">Ordering</th><td>By key</td>", configuration_text)
            self.assertNotIn(">Ordering</th>", results_text)
            self.assertNotIn(">Processing mode</th>", results_text)
            with_contracts = ExperimentReport.from_dict(yaml.safe_load(
                (outputs[0].parent / "report-model.yaml").read_text(encoding="utf-8")
            ))
            with_contracts.test_definition["topic_contracts"]["cauldron.events.v1"] = {"semantics": "freshness_first"}
            fragment = render_markdown(with_contracts)
            configuration_text, results_text = fragment.split("## Results", 1)
            self.assertIn(">Processing mode</th><td>Freshness first</td>", configuration_text)
            self.assertIn(">Ordering</th><td>By key</td>", configuration_text)
            self.assertNotIn("Consumer contract", fragment)
            self.assertNotIn(">Processing mode</th>", results_text)
            self.assertIn("Per-key ordering violations", markdown)
            self.assertIn("Lost messages", markdown)
            self.assertIn("Failed processing", markdown)
            self.assertIn("Processed duplicates", markdown)
            self.assertNotIn("Terminal outcomes without publish", markdown)
            self.assertNotIn("Conflicting terminal outcomes", markdown)
            self.assertIn(">E2E latency p99<span", primary)
            self.assertNotIn("Order E2E latency p99", markdown)
            self.assertNotIn("E2E latency p95 · all topics", markdown)
            self.assertIn("Intentionally dropped", markdown)
            self.assertNotIn("Skipped 0", markdown)
            self.assertNotIn("Delivery outcome", markdown)
            self.assertNotIn("PASS ·", markdown)
            self.assertNotIn("FAIL ·", markdown)
            self.assertNotIn('<span class="champion">', markdown)
            self.assertNotIn("MSK CPU average", markdown)
            self.assertNotIn("ElastiCache engine CPU maximum", markdown)
            self.assertIn(
                'Application CPU average (all pods)<span class="metric-source source-p" title="Prometheus time series">P</span></th><td>1.000 cores',
                markdown,
            )
            self.assertNotIn('<th scope="row">Execution</th>', markdown)
            self.assertNotIn("Run outcome", markdown)
            self.assertNotIn("Delivery evaluation", markdown)
            self.assertNotIn("Latency evaluation", markdown)
            self.assertIn('.champion{color:#15803d;font-weight:600}', markdown)
            self.assertNotIn('.champion{display:inline-block;background:', markdown)
            self.assertIn("JVM thread context switches", markdown)
            self.assertIn("Voluntary", markdown)
            self.assertIn("Involuntary", markdown)
            self.assertIn("## Measurement windows", primary)
            highlights = primary.split("## Measurement windows", 1)[1].split("## Network diagnostics", 1)[0]
            self.assertNotIn("context switches", highlights)
            self.assertIn("Successfully processed throughput", highlights)
            self.assertNotIn("Producer acknowledged rate", highlights)
            self.assertNotIn("Kafka broker metrics", markdown)
            self.assertNotIn("Application network receive average¹", markdown)
            self.assertEqual(1, markdown.count("¹ **Network metrics.**"))
            self.assertIn("Actual producer sent rate", markdown)
            self.assertNotIn("Audit published rate", markdown)
            self.assertNotIn("Audit E2E latency", markdown)
            self.assertNotIn("Prometheus processed throughput", markdown)
            self.assertIn('class="metric-source source-a"', markdown)
            self.assertIn('class="metric-source source-p"', markdown)
            self.assertIn('class="metric-source source-c"', markdown)
            self.assertIn('class="metric-source-legend"', markdown)
            self.assertIn('<strong>Metric sources</strong>', markdown)
            self.assertIn('<div><span class="metric-source source-a">A</span>Audit records</div>', markdown)
            self.assertIn('<div><span class="metric-source source-p">P</span>Prometheus time series</div>', markdown)
            self.assertIn('<div><span class="metric-source source-c">C</span>Network packet capture</div>', markdown)
            self.assertIn('title="Network packet capture">C</span>', markdown)
            self.assertNotIn('<th scope="row">Kafka traffic<span class="metric-source source-c"', markdown)
            self.assertLess(primary.index("## Experiment conditions"), primary.index("## Results"))
            configuration_start = primary.index("### Application target configurations")
            self.assertLess(configuration_start, primary.index('<th scope="row">Application</th>'))
            self.assertNotIn("Actual application nodes", primary)
            self.assertIn("Topics configuration", primary)
            self.assertLess(primary.index('<th scope="row">Application</th>'), primary.index("### Highlights"))
            steady_start = markdown.index("steady-state window · 20–50 s")
            full_start = markdown.index("Full run completion · 80 s")
            wire_start = markdown.index("Network diagnostics")
            self.assertLess(steady_start, full_start)
            self.assertLess(full_start, wire_start)
            self.assertEqual(1, markdown.count('<tr class="subsection"><th colspan="2">Run summary</th></tr>'))
            self.assertEqual(1, markdown.count('<tr class="subsection"><th colspan="2">Application scaling</th></tr>'))
            self.assertEqual(1, markdown.count('<tr class="subsection"><th colspan="2">Application resources</th></tr>'))
            self.assertNotIn("Kafka broker memory", markdown)
            self.assertIn("Load producer linger.ms", primary)
            self.assertIn("Load producer batch.size", primary)
            self.assertIn("effective values after shared defaults and per-topic overrides", primary)

    def test_aws_warmup_uses_saved_deployment_instead_of_source_definition(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))["experiments"][0]
            run_dir = Path(summary["targets"][0]["run_dir"])
            metadata_path = run_dir / "run-metadata.json"
            metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
            broker = {"enabled": True, "placement": "warmup", "resources": {"requests": {"cpu": "300m"}}}
            metadata["deployment"] = {"traffic_warmup_enabled": True, "warmup_kafka": broker}
            metadata["environment_evidence"]["kafka"]["mode"] = "msk"
            self.write_json(metadata_path, metadata)
            logs = run_dir / "logs"
            logs.mkdir(exist_ok=True)
            (logs / "ckc-app-ckc-warmup-kafka-example.log").write_text(
                "INFO Kafka version: 4.3.1 (org.apache.kafka.common.utils.AppInfoParser)\n", encoding="utf-8",
            )

            report = analyze_experiment("set-a", summary, root / "lab", "http://prometheus.invalid")

            self.assertEqual(
                {"enabled": True, "broker_enabled": True, "broker_config": broker},
                {key: report.targets[0].warmup[key] for key in ("enabled", "broker_enabled", "broker_config")},
            )
            self.assertIn(">Enabled · dedicated Kafka (K8s)</td>", render_markdown(report))
            self.assertIn(">1 pod · Kafka 4.3.1</text>", svg_renderer.environment_topology_svg(report))

    def test_warmup_requests_use_actual_elapsed_time_for_each_target(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
            experiment = summary["experiments"][0]
            target_a = experiment["targets"][0]
            run_a = Path(target_a["run_dir"])
            run_b = run_a.with_name("run-b")
            shutil.copytree(run_a, run_b)
            experiment["targets"].append({**target_a, "name": "target-b", "run_dir": str(run_b)})
            resolved_path = Path(experiment["resolved_test_path"])
            definition = yaml.safe_load(resolved_path.read_text(encoding="utf-8"))
            resolved_experiment = root / "resolved-experiment.yaml"
            experiment["resolved_experiment_path"] = str(resolved_experiment)
            self.write_yaml(resolved_experiment, {"targets": [
                {"name": target_a["name"], "runtime": {"env": {"TRAFFIC_WARMUP_ENABLED": False}}},
                {"name": "target-b", "runtime": {"env": {
                    "TRAFFIC_WARMUP_ENABLED": True,
                    "TRAFFIC_WARMUP_DURATION_SECONDS": "150",
                    "TRAFFIC_WARMUP_ORDER_QUOTA_PROFILE": "1 -> 300",
                    "TRAFFIC_WARMUP_BATCH_QUOTA_PROFILE": "2 -> 200",
                    "TRAFFIC_WARMUP_CAULDRON_QUOTA_PROFILE": "3 -> 100",
                    "TRAFFIC_WARMUP_PRODUCER_BATCH_SIZE": "32768",
                }}},
            ]})
            definition["deployment"] = {
                "warmup_kafka": {"enabled": True, "resources": {"requests": {"cpu": "500m", "memory": "768Mi"}}},
            }
            self.write_yaml(resolved_path, definition)
            for run_dir, preparation, end in (
                (run_a, "2026-08-07T09:58:00Z", "2026-08-07T10:02:00Z"),
                (run_b, "2026-08-07T10:03:00Z", "2026-08-07T10:09:00Z"),
            ):
                metadata_path = run_dir / "run-metadata.json"
                metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
                metadata["orchestration_started_at"] = preparation
                metadata["run_plan"]["topics"].extend([{"name": "batch"}, {"name": "telemetry"}])
                self.write_json(metadata_path, metadata)
                status = {"status": "completed", "ended_at": end}
                self.write_json(run_dir / "run-status.json", status)
            self.write_json(summary_path, summary)

            with (
                patch("experiment_report.analyze.collect_standard_measurements", return_value={}),
                patch("experiment_report.analyze.collect_target_application_resources", return_value={}),
                patch("experiment_report.analyze.broker_usage", return_value={"used_cpu": None, "average_memory": 256}),
                patch("experiment_report.analyze.warmup_summary", return_value={}),
            ):
                outputs = generate_experiment_reports(summary_path, root / "lab")

            model = yaml.safe_load((outputs[0].parent / "report-model.yaml").read_text(encoding="utf-8"))
            first, second = model["targets"]
            self.assertIs(first["warmup"]["enabled"], False)
            self.assertIs(second["warmup"]["enabled"], True)
            self.assertEqual(240, first["full_target_budget"]["duration_seconds"])
            self.assertEqual(360, second["full_target_budget"]["duration_seconds"])
            self.assertAlmostEqual(0.5 * 240 / 3600, first["full_target_budget"]["broker"]["requested_cpu"])
            self.assertAlmostEqual(0.75 * 360 / 3600, second["full_target_budget"]["broker"]["requested_memory"])
            self.assertEqual(
                first["resource_windows"][0]["resource_budget"]["broker"],
                second["resource_windows"][0]["resource_budget"]["broker"],
            )
            markdown = outputs[0].read_text(encoding="utf-8")
            self.assertIn(
                '<tr class="configuration-difference"><th scope="row">Warm-up</th>'
                '<td>Disabled</td><td>Enabled · dedicated Kafka (K8s)</td></tr>',
                markdown,
            )
            self.assertIn('<tr><th scope="row">Application</th><td colspan="2">ckc</td></tr>', markdown)
            self.assertNotIn('>Application warm-up</th>', markdown)
            self.assertNotIn('>Warm-up duration</th>', markdown)
            self.assertNotIn('>Warm-up producer batch size</th>', markdown)
            topics_start = markdown.index('>Topics configuration</th>')
            profile_rows = [
                line for line in markdown[topics_start:].splitlines()
                if '>Warm-up load profile</th>' in line
            ]
            self.assertEqual(3, len(profile_rows))
            for row, profile in zip(profile_rows, ["1 -&gt; 300", "2 -&gt; 200", "3 -&gt; 100"], strict=True):
                self.assertIn(f'<td>—</td><td>{profile}</td>', row)
                self.assertTrue(row.startswith('<tr class="configuration-difference">'))
            diagnostics = self.render_diagnostics(outputs[0].parent)
            self.assertIn("Full target including preparation · 240.0 s", diagnostics)
            self.assertIn("Full target including preparation · 360.0 s", diagnostics)
            self.assertIn("| Average memory working set (MiB) | no data | 256 | no data |", diagnostics)

    def test_highlights_report_exact_misses_and_ignore_archived_episodes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))["experiments"][0]
            report = analyze_experiment("set-a", summary, root / "lab", "http://prometheus.invalid")
        target = report.targets[0]
        target.topic_evidence = {
            "order.events.v1": {
                "e2e_latency": {"limit_ms": 2000, "count": 6_201_617, "exceeded": 91},
                "timeline": {"episodes": []},
            },
            "batch.events.v1": {"timeline": {"episodes": [
                {"start_second": 100, "end_second": 110, "duration_seconds": 10, "threshold_ms": 2000,
                 "peak_p99_ms": 4000, "peak_p99_samples": 200, "peak_p999_ms": None},
            ]}},
            "cauldron.events.v1": {"timeline": {"episodes": [
                {"start_second": 105, "end_second": 115, "duration_seconds": 10, "threshold_ms": 1000,
                 "peak_p99_ms": 3000, "peak_p99_samples": 1200, "peak_p999_ms": 5500,
                 "peak_p999_samples": 1250},
            ]}},
        }
        target.audit_timeline = {
            "status": "PARTIAL", "observed_from_second": 0, "observed_until_second": 120,
            "episodes": [{"start_second": 100, "end_second": 115, "duration_seconds": 15}],
        }
        target.full_target_budget = {"application": {"requested_cpu": 1.9237}, "broker": {"requested_cpu": 0.4282}}
        target.warmup["broker_enabled"] = True

        markdown = render_markdown(report)
        self.assertIn("91 / 6,201,617 · 0.001%", markdown)
        self.assertLess(markdown.index("### Planned load"), markdown.index("### End-to-end latency targets"))
        self.assertLess(markdown.index("### End-to-end latency targets"), markdown.index("## Results"))
        self.assertIn("≤ 2,000 ms", markdown)
        highlights = markdown.split("### Highlights", 1)[1].split("## Results timeline", 1)[0]
        topic_row = '<span class="topic-breakdown">order.events.v1</span><span class="metric-source'
        self.assertLess(highlights.index("Messages above E2E target"), highlights.index(topic_row))
        self.assertNotIn("2,000 ms", highlights)
        self.assertNotIn("detected interval", markdown)
        self.assertIn("2.3519 vCPU·h", markdown)
        self.assertIn(">End-to-end latency</th></tr>", markdown)
        self.assertIn(">Application CPU budget</th></tr>", markdown)
        self.assertRegex(markdown, r"Application · reserved CPU<span[^>]+>P</span></th><td>1.9237 vCPU·h</td>")
        self.assertIn("Warmup Kafka · reserved CPU (configured)</th><td>0.4282 vCPU·h</td>", markdown)
        self.assertNotIn("Latency SLA", markdown)
        self.assertNotIn("## Latency episodes", markdown)
        self.assertNotIn("Episode sample sizes", markdown)

        target.audit_timeline.update(status="AVAILABLE", episodes=[])
        target.topic_evidence["batch.events.v1"]["timeline"]["episodes"] = []
        target.topic_evidence["cauldron.events.v1"]["timeline"]["episodes"] = []
        target.topic_evidence["order.events.v1"]["timeline"]["unavailable_p99_seconds"] = 34
        target.topic_evidence["batch.events.v1"]["timeline"]["unavailable_p99_seconds"] = 34
        target.topic_evidence["unknown-topic-101"] = {"timeline": {"unavailable_p99_seconds": 120}}
        target.audit_timeline["diagnostic_topics"] = ["unknown-topic-101"]
        target.full_target_budget["broker"]["requested_cpu"] = None
        markdown = render_markdown(report)
        self.assertIn("91 / 6,201,617", markdown)
        self.assertNotIn("detected interval", markdown)
        self.assertNotIn("p99 unavailable", markdown)
        self.assertIn("Warmup Kafka · reserved CPU (configured)</th><td>unavailable</td>", markdown)
        self.assertIn("partial · application 1.9237 vCPU·h", markdown)

    def test_highlights_use_target_processing_modes_when_contracts_are_missing(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))["experiments"][0]
            report = analyze_experiment("set-a", summary, root / "lab", "http://prometheus.invalid")
        report.test_definition["topic_contracts"] = {"batch.events.v1": {"ordering": "per_partition"}}
        first = report.targets[0]
        second = deepcopy(first)
        second.name = "warmup"
        report.targets.append(second)
        for target in report.targets:
            target.delivery_evaluation_status = "NOT_EVALUATED"
            target.configuration["topics"] = [
                {"name": "order", "kafka_topic": "order.events.v1", "processing_mode": "AT_LEAST_ONCE_KEY_ORDERING"},
                {"name": "batch", "kafka_topic": "batch.events.v1", "processing_mode": "AT_LEAST_ONCE_KEY_ORDERING"},
                {"name": "telemetry", "kafka_topic": "cauldron.events.v1",
                 "processing_mode": "FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY"},
            ]
            target.topic_evidence = {
                "order.events.v1": {"ordering": {"by_key": {"out_of_order": 0}}, "missing_terminal": 0},
                "batch.events.v1": {"ordering": {"by_partition": {"out_of_order": 1}}},
                "cauldron.events.v1": {"published": 1_000, "dropped": 8, "missing_terminal": 0},
            }
        first.configuration["topics"][2]["processing_mode"] = "HARDCODED_FRESHNESS_FIRST_DROP_EXPIRED"
        second.configuration["topics"][0]["processing_mode"] = "AT_LEAST_ONCE_UNORDERED"
        second.topic_evidence["cauldron.events.v1"].update(dropped=4, missing_terminal=177)
        first.delivery.update(published=32_993_489, processed=10_000, missing_terminal=0)
        first.full_target_budget = {"application": {"requested_cpu": 1.5}}
        first.warmup["broker_enabled"] = False
        second.full_target_budget = {"application": {"requested_cpu": 1.0}, "broker": {"requested_cpu": 0.2}}
        second.warmup["broker_enabled"] = True
        second.delivery.update(published=32_993_489, processed=0, missing_terminal=177)
        first.topic_evidence["cauldron.events.v1"]["dropped"] = 6_237
        second.topic_evidence["cauldron.events.v1"]["dropped"] = 75
        report.environment_topologies = []
        report.environment["kafka"] = {"mode": "docker", "brokers": 3, "cpu_limit_per_broker": 2}
        first.measurements.update(broker_cpu_average_cores=1.5, broker_cpu_max_cores=3.0)
        second.measurements.update(broker_cpu_average_cores=2.0)
        first.network_counters = {"status": "success", "producer": {"total_bytes": 2**30, "bytes_per_message": 100}}
        second.network_counters = {"status": "unavailable", "producer": {"total_bytes": 0}}
        highlights = render_markdown(report).split("### Highlights", 1)[1].split("## Results timeline", 1)[0]
        rows = highlights.splitlines()
        self.assertNotIn("Delivery contract", highlights)
        self.assertTrue(next(row for row in rows if "order.events.v1</strong> · per-key" in row).endswith(
            '<td><span class="no-issues">0</span></td><td>—</td></tr>',
        ))
        self.assertTrue(next(row for row in rows if "batch.events.v1</strong> · per-partition" in row).endswith(
            '<td><span class="audit-anomaly">1</span></td><td><span class="audit-anomaly">1</span></td></tr>',
        ))
        self.assertNotIn("batch.events.v1</strong> · per-key", highlights)
        drops = next(row for row in rows if "cauldron.events.v1</strong> · freshness-first drops" in row)
        self.assertIn("6,237 · 0.019%", drops)
        self.assertIn('<span class="champion">75 · &lt;0.001%', drops)
        self.assertIn("83.16× lower", drops)
        delivery_rows = (
            "Published messages", "Successfully processed", "Lost messages",
            "Duplicate successful processing", "Processing failures",
        )
        self.assertEqual(sorted(delivery_rows, key=highlights.index), list(delivery_rows))
        self.assertRegex(highlights, r'Successfully processed<span[^>]+>A</span></th><td>10,000</td><td>0</td>')
        del second.delivery["processed"]
        self.assertRegex(
            render_markdown(report),
            r'Successfully processed<span[^>]+>A</span></th><td>10,000</td><td>—</td>',
        )
        self.assertIn('Warmup Kafka · reserved CPU (configured)</th><td>—</td><td>0.2000 vCPU·h</td>', highlights)
        self.assertIn('<span class="champion">1.2000 vCPU·h', highlights)
        self.assertIn("3 brokers · 6 cores available", highlights)
        self.assertRegex(highlights, r"Average broker CPU · % of capacity<span[^>]+>P</span></th><td>25.0%</td><td>33.3%</td>")
        self.assertRegex(highlights, r"Peak broker CPU<span[^>]+>P</span></th><td>3.000 cores</td><td>—</td>")
        self.assertRegex(highlights, r"Producer<span[^>]+>P</span></th><td>1.00 GiB</td><td>—</td>")
        self.assertRegex(highlights, r"Producer<span[^>]+>P</span></th><td>100 B</td><td>—</td>")
        first.network_counters["consumer"] = {"total_bytes": 2**31, "bytes_per_message": 50.3}
        second.network_counters = {
            "status": "success",
            "producer": {"total_bytes": 2**29, "bytes_per_message": 60.8},
            "consumer": {"total_bytes": 2**30, "bytes_per_message": 39.3},
        }
        first.topic_evidence["order.events.v1"]["e2e_latency"] = {"limit_ms": 2_000, "count": 1_000_000, "exceeded": 10}
        second.topic_evidence["order.events.v1"]["e2e_latency"] = {"limit_ms": 2_000, "count": 1_000_000, "exceeded": 1}
        highlights = render_markdown(report).split("### Highlights", 1)[1].split("## Results timeline", 1)[0]
        self.assertIn("10 / 1,000,000 · 0.001%", highlights)
        self.assertIn('1 / 1,000,000 · &lt;0.001%<br><span class="delta">10.00× lower', highlights)
        traffic = highlights.split(">Kafka network traffic</th>", 1)[1]
        volumes, rates = traffic.split(">Bytes per message</th>", 1)
        for group in (volumes, rates):
            self.assertLess(group.index(">Producer<span"), group.index(">Consumer<span"))
            self.assertLess(group.index(">Consumer<span"), group.index(">Total<span"))
        self.assertIn('1.50 GiB<br><span class="delta">2.00× lower', volumes)
        self.assertIn('61 B<br><span class="delta">1.64× lower', rates)
        self.assertIn('100 B<br><span class="delta">1.50× lower', rates)

        lost_rows = [row for row in highlights.splitlines() if "Lost messages" in row]
        self.assertEqual(2, len(lost_rows))
        self.assertIn("<strong>cauldron.events.v1</strong> · Lost messages", lost_rows[1])
        for row in lost_rows:
            self.assertTrue(row.endswith('<td><span class="no-issues">0</span></td><td><span title="Delivery evidence or processing contract unavailable for exact classification">N/A</span></td></tr>'))
        second.delivery["missing_terminal"] = 0
        second.topic_evidence["cauldron.events.v1"].update(missing_terminal=0, dropped=0)
        second.topic_evidence["order.events.v1"]["e2e_latency"]["exceeded"] = 0
        highlights = render_markdown(report).split("### Highlights", 1)[1].split("## Results timeline", 1)[0]
        self.assertEqual(1, highlights.count("Lost messages"))
        self.assertNotIn("lower than baseline", highlights)
        for line in highlights.splitlines():
            if "freshness-first drops" in line:
                self.assertTrue(line.endswith('<td><span class="no-issues">0</span></td></tr>'))
            if "Messages above E2E target" in line:
                self.assertIn('<span class="no-issues">0</span> / 1,000,000 · 0%', line)

    def test_report_collects_and_renders_multiple_measurement_windows(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            resolved_test_path = root / "lab/experiments/smoke-materialized/ckc/resolved-test.yaml"
            resolved_test = yaml.safe_load(resolved_test_path.read_text(encoding="utf-8"))
            resolved_test["load_test"]["measurement_windows"] = [
                {"name": "baseline", "start_seconds": 10, "duration_seconds": 10},
                {"name": "degraded", "start_seconds": 30, "duration_seconds": 10, "description": "Measure recovery"},
            ]
            self.write_yaml(resolved_test_path, resolved_test)
            run_dir = root / "results/runs/run-a"
            audit_path = run_dir / "audit/summary.yaml"
            audit_document = yaml.safe_load(audit_path.read_text(encoding="utf-8"))
            audit_document["audit"]["timeline"] = {
                "status": "AVAILABLE", "observed_until_second": 41, "step_seconds": 1,
                "points": [
                    {"second": second, "published": 0 if second in (10, 40) else 20,
                     "processed": 30 if second == 40 else 10}
                    for second in range(41)
                ],
            }
            audit_document["audit"]["measurement_windows"] = [
                {
                    "name": "baseline",
                    "published_from_ms": 1,
                    "published_until_ms": 2,
                    "totals": {"published": 1, "processed": 1},
                    "topics": {"order.events.v1": {"published": 1, "processed": 1}},
                    "timeline": {"status": "AVAILABLE", "episode_status": "HAS_EPISODES", "episodes": [{"start_second": 11, "end_second": 12}]},
                },
                {
                    "name": "degraded",
                    "published_from_ms": 3,
                    "published_until_ms": 4,
                    "totals": {"published": 1, "processed": 1},
                    "topics": {"order.events.v1": {"published": 1, "processed": 1}},
                    "timeline": {
                        "status": "AVAILABLE", "episode_status": "NO_EPISODES", "episodes": [],
                        "coverage_by_topic": {
                            "order.events.v1": {"unavailable_p99_seconds": 2},
                            "batch.events.v1": {"unavailable_p99_seconds": 2},
                        },
                    },
                },
            ]
            self.write_yaml(audit_path, audit_document)
            measurements = {
                "throughput_average_rps": 100.0,
                "cpu_average_cores": 1.0,
                "broker_cpu_average_cores": 0.25,
            }

            with patch(
                "experiment_report.analyze.collect_standard_measurements",
                return_value=measurements,
            ) as collect:
                outputs = generate_experiment_reports(summary_path, root / "lab")

            self.assertEqual(3, collect.call_count)
            model = yaml.safe_load((outputs[0].parent / "report-model.yaml").read_text(encoding="utf-8"))
            windows = model["targets"][0]["measurement_windows"]
            self.assertEqual(["baseline", "degraded"], [window["name"] for window in windows])
            self.assertEqual([1, 1], [window["delivery"]["published"] for window in windows])
            self.assertEqual(
                ["HAS_EPISODES", "NO_EPISODES"],
                [window["timeline"]["episode_status"] for window in windows],
            )
            markdown = outputs[0].read_text(encoding="utf-8")
            self.assertIn("baseline window · 10–20 s", markdown)
            self.assertIn("degraded window · 30–40 s", markdown)
            self.assertIn("Measure recovery", markdown)
            baseline, remainder = markdown.split("### baseline window · 10–20 s", 1)[1].split("### degraded window", 1)
            self.assertIn("0–20 msg/s<br>avg 18 msg/s", baseline)
            self.assertIn("10–10 msg/s<br>avg 10 msg/s", baseline)
            self.assertIn('<span class="topic-name">order.events.v1</span>', baseline)
            recovery, full_run = remainder.split("### Full run", 1)
            full_run = full_run.split("## Network diagnostics", 1)[0]
            for interval in (baseline, recovery, full_run):
                self.assertEqual(1, interval.count('<table class="comparison">'))
                self.assertEqual(1, interval.count('</tbody></table>'))
            self.assertIn("10–30 msg/s<br>avg 10 msg/s", full_run)

            self.assertNotIn("detected interval", markdown)
            self.assertNotIn("p99 unavailable", markdown)
            timeline = (outputs[0].parent / "load-profile.svg").read_text(encoding="utf-8")
            self.assertIn(">Baseline</text>", timeline)
            self.assertIn(">Degraded</text>", timeline)

            for collector in ("collect_standard_measurements", "collect_kafka_network_counters"):
                with self.subTest(failed_collector=collector), patch(
                    f"experiment_report.analyze.{collector}",
                    side_effect=ConnectionError("Prometheus offline"),
                ):
                    outputs = generate_experiment_reports(summary_path, root / "lab")
                    offline_model = yaml.safe_load(
                        (outputs[0].parent / "report-model.yaml").read_text(encoding="utf-8")
                    )
                    offline_windows = offline_model["targets"][0]["measurement_windows"]
                    self.assertEqual(
                        [{"start_second": 11, "end_second": 12}],
                        offline_windows[0]["timeline"]["episodes"],
                    )
                    self.assertEqual([], offline_windows[1]["timeline"]["episodes"])
                    self.assertEqual([1, 1], [window["delivery"]["published"] for window in offline_windows])

    def test_report_renders_cost_evidence_without_treating_pending_data_as_zero(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            document = json.loads(summary_path.read_text(encoding="utf-8"))
            document["experiments"][0]["cost_evidence"] = {
                "status": "pending",
                "attribution": {"tag_key": "SessionId", "tag_value": "s-example"},
                "requested_session_window": {"start": "2026-10-15T10:00:00Z", "end": "2026-10-15T11:00:00Z"},
                "cost_explorer_time_period": {"start": "2026-10-15", "end": "2026-10-16"},
                "reason": "Cost Explorer data has not settled.",
            }
            summary_path.write_text(json.dumps(document), encoding="utf-8")
            with patch("experiment_report.analyze.collect_standard_measurements", return_value={}):
                outputs = generate_experiment_reports(summary_path, root / "lab")
            markdown = outputs[0].read_text(encoding="utf-8")

        self.assertIn("AWS cost evidence", markdown)
        self.assertIn("SessionId=s-example", markdown)
        self.assertIn("Cost Explorer data has not settled.", markdown)
        self.assertNotIn("Attributed unblended cost", markdown)

    def test_report_separates_expected_freshness_drops_from_queue_rejections(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            experiment_path = root / "lab/experiments/comparison.yaml"
            experiment = yaml.safe_load(experiment_path.read_text(encoding="utf-8"))
            experiment["workload"] = {
                "topics": {
                    "telemetry": {
                        "kafka_topic": "cauldron.events.v1",
                        "contract": {"semantics": "freshness_first"},
                    }
                }
            }
            self.write_yaml(experiment_path, experiment)
            audit_path = root / "results/runs/run-a/audit/summary.yaml"
            audit = yaml.safe_load(audit_path.read_text(encoding="utf-8"))
            audit["audit"]["totals"].update({
                "processed": 994,
                "dropped": 6,
                "conflicting_terminal_outcomes": 2,
                "replay_dropped_after_processed": 2,
                "replay_dropped_after_processed_by_reason": {"stale_age": 2},
                "unexpected_terminal_outcomes": 0,
                "dropped_by_reason": {
                    "replaced_by_newer_key_record": 3,
                    "stale_age": 2,
                    "new_key_queue_full": 1,
                },
            })
            audit["audit"]["topics"] = {
                "cauldron.events.v1": {
                    **audit["audit"]["totals"],
                    "e2e_latency": {
                        "count": 994,
                        "exceeded": 4,
                        "limit_ms": 1000,
                        "p50": 100,
                        "p95": 200,
                        "p99": 300,
                        "max": 400,
                    },
                    "key_fairness": {
                        "keys": 1000,
                        "processed_max_gap_ms": {
                            "count": 1000,
                            "histogram_ms": {1000: 990, 3000: 10},
                        },
                        "freshness_gap": {
                            "dropped_before_processed_histogram": {0: 990, 1: 0, 2: 4},
                        }
                    },
                },
            }
            audit["audit"]["measurement_windows"] = [{
                "name": "max-load",
                "published_from_ms": 1,
                "published_until_ms": 2,
                "totals": dict(audit["audit"]["totals"]),
                "topics": dict(audit["audit"]["topics"]),
            }]
            self.write_yaml(audit_path, audit)
            with patch("experiment_report.analyze.collect_standard_measurements", return_value={}):
                outputs = generate_experiment_reports(summary_path, root / "lab")
            markdown = outputs[0].read_text(encoding="utf-8")
            self.assertIn("freshness-first drops", markdown)
            window = markdown.split("### max-load window", 1)[1].split("### Full run", 1)[0]
            self.assertLess(window.index('class="topic-name">cauldron.events.v1'), window.index("Temporal freshness"))
            self.assertRegex(window, r'Maximum completed gap &gt; 1 s<span[^>]*>A</span></th><td>10</td>')
            model = yaml.safe_load(outputs[0].with_name("report-model.yaml").read_text(encoding="utf-8"))
            model["targets"][0]["measurement_windows"][0]["topic_evidence"]["cauldron.events.v1"]["dropped"] = 0
            no_window_drops = render_markdown(ExperimentReport.from_dict(model))
            window, full_run = no_window_drops.split("### max-load window", 1)[1].split("### Full run", 1)
            self.assertNotIn("Temporal freshness", window)
            self.assertIn("Maximum completed gap &gt; 1 s", full_run)
            markdown = self.render_diagnostics(outputs[0].parent)
            self.assertIn("Intentionally dropped", markdown)
            self.assertIn("6 · 0.600%", markdown)
            self.assertIn("Replaced by newer record for key", markdown)
            self.assertIn("Dropped as stale", markdown)
            self.assertIn("New key rejected · queue full", markdown)
            self.assertIn("Replay dropped · freshness policy", markdown)
            self.assertNotIn("Conflicting terminal outcomes", markdown)
            self.assertNotIn(
                'Replay dropped · freshness policy<span class="metric-source source-a" '
                'title="Audit records">A</span></th><td><span class="champion">',
                markdown,
            )
            self.assertIn("Successfully processed", markdown)
            self.assertIn("994 · 99.400% of published", markdown)
            self.assertNotIn("Published with on-time processed outcome", markdown)
            topic_start = markdown.index('class="topic-name">cauldron.events.v1</span>')
            freshness_start = markdown.index("Temporal freshness", topic_start)
            self.assertLess(topic_start, freshness_start)
            self.assertIn("Temporal freshness", markdown)
            self.assertIn("Maximum completed gap &gt; 1 s", markdown)
            self.assertNotIn('class="comparison freshness-comparison"', markdown)
            self.assertNotIn("consecutive freshness skips", markdown)
            self.assertNotIn("FAIL ·", markdown)
            self.assertIn("Message payload average", markdown)
            self.assertIn("200 bytes/msg", markdown)
            self.assertIn("Kafka record average before compression", markdown)
            self.assertIn("250 bytes/msg", markdown)
            self.assertIn("lz4 · 2.50× · 60.0% saved", markdown)
            self.assertIn("<th colspan=\"2\">TCP dump</th>", markdown)
            self.assertIn("1.60 requests/s", markdown)
            self.assertIn("1.25 records", markdown)
            self.assertIn("0.60 requests/s", markdown)
            self.assertIn("3.33 records", markdown)
            self.assertNotIn("Request efficiency ·", markdown)
            self.assertNotIn('<tr class="detail-subsection">', markdown)
            network_start = markdown.index("<th colspan=\"2\">TCP dump</th>")
            self.assertIn(
                '<tr class="nested-subsection"><th colspan="2"><span class="topic-name">order.events.v1</span></th></tr>',
                markdown[network_start:],
            )
            self.assertNotIn("Produce requests", markdown[network_start:])
            self.assertNotIn("Fetch requests", markdown[network_start:])
            self.assertNotIn('<th scope="row">Decoded producer records', markdown)
            self.assertNotIn('<th scope="row">Decoded consumer records', markdown)
            self.assertNotIn('<th scope="row">Producer requests', markdown)
            self.assertNotIn('<th scope="row">Consumer fetch requests', markdown)
            self.assertNotIn("Producer request average", markdown)
            self.assertNotIn("Producer response average", markdown)
            self.assertNotIn("Consumer fetch request average", markdown)
            self.assertNotIn("Consumer fetch response average", markdown)
            ordered_metrics = [
                "Message payload average",
                "Kafka record average before compression",
                "Messages per Kafka record batch",
                "Batch compression",
                "Producer records per request",
                "Producer request rate",
                "Consumer fetch records per response",
                "Consumer fetch request rate",
                "Producer wire bytes per message",
                "Consumer wire bytes per message",
                "Total wire bytes per message",
            ]
            metric_positions = [markdown.index(metric, network_start) for metric in ordered_metrics]
            self.assertEqual(sorted(metric_positions), metric_positions)
            self.assertIn(
                'Message payload average<span class="metric-source source-c" title="Network packet capture">C</span></th><td>200 bytes/msg</td>',
                markdown,
            )
            self.assertIn(
                'Producer records per request<span class="metric-source source-c" title="Network packet capture">C</span></th><td>10.00 records</td>',
                markdown,
            )
            self.assertIn(
                'Messages per Kafka record batch<span class="metric-source source-c" title="Network packet capture">C</span></th><td>5.00 messages/batch',
                markdown,
            )
            self.assertIn("Multiple topics", markdown)
            self.assertIn("Unattributed / capture boundary", markdown)
            all_topics_start = markdown.index("All topics", network_start)
            self.assertGreater(all_topics_start, markdown.index("Unattributed / capture boundary", network_start))
            self.assertIn(
                'Producer wire bytes per message<span class="metric-source source-c" title="Network packet capture">C</span></th><td>400 bytes/msg',
                markdown[all_topics_start:],
            )
            self.assertIn(
                'Total wire bytes per message<span class="metric-source source-c" title="Network packet capture">C</span></th><td>800 bytes/msg',
                markdown[all_topics_start:],
            )
            self.assertNotIn("Request and response sizes exclude TCP/IP and link-layer headers", markdown)
            self.assertIn("Rates use the scheduled capture duration", markdown)

    def test_ordering_violations_use_contract_styling_in_every_report_section(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))["experiments"][0]
            report = analyze_experiment("set-a", summary, root / "lab", "http://prometheus.invalid")
        key_target = report.targets[0]
        partition_target = deepcopy(key_target)
        partition_target.name = "spring"
        for target, mode in (
            (partition_target, "AT_LEAST_ONCE_PARTITION_ORDERING"),
            (key_target, "AT_LEAST_ONCE_KEY_ORDERING"),
        ):
            target.configuration["topics"] = [
                {"name": "order", "kafka_topic": "order.events.v1", "processing_mode": mode},
            ]
        report.targets = [partition_target, key_target]
        for target, key, full, window in (
            (partition_target, "by_partition", 0, 8078),
            (key_target, "by_key", 2, 1),
        ):
            target.topic_evidence = {
                "order.events.v1": {"published": 100, "ordering": {key: {"out_of_order": full}}},
            }
            target.measurement_windows[0]["topic_evidence"] = {
                "order.events.v1": {"published": 50, "ordering": {key: {"out_of_order": window}}},
            }

        for diagnostics in (False, True):
            markdown = render_markdown(report, diagnostics=diagnostics)
            rows = [line for line in markdown.splitlines() if "ordering violations" in line]
            self.assertTrue(rows)
            self.assertTrue(all('class="champion"' not in row and ">baseline<" not in row for row in rows))
            self.assertTrue(any(
                'Per-partition ordering violations' in row
                and 'class="audit-anomaly">8,078</span>' in row
                and 'exceeds full-run audit count' in row
                for row in rows
            ))
            self.assertTrue(any('class="audit-anomaly">1</span>' in row for row in rows))
            if not diagnostics:
                self.assertTrue(any('class="no-issues">0</span>' in row for row in rows))
                self.assertTrue(any('class="audit-anomaly">2</span>' in row for row in rows))

    def test_report_only_shows_internal_audit_integrity_checks_when_nonzero(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            audit_path = root / "results/runs/run-a/audit/summary.yaml"
            audit = yaml.safe_load(audit_path.read_text(encoding="utf-8"))
            audit["audit"]["totals"].update({
                "without_publish": {"processed": 1, "failed": 0, "dropped": 0},
                "conflicting_terminal_outcomes": 2,
                "dropped_by_reason": {"already_processed": 1},
            })
            audit["audit"]["topics"] = {
                "order.events.v1": dict(audit["audit"]["totals"]),
            }
            self.write_yaml(audit_path, audit)
            with patch("experiment_report.analyze.collect_standard_measurements", return_value={}):
                outputs = generate_experiment_reports(summary_path, root / "lab")
            markdown = outputs[0].read_text(encoding="utf-8")
            self.assertNotIn("Terminal outcomes without publish", markdown)
            markdown = self.render_diagnostics(outputs[0].parent)
            self.assertIn("Terminal outcomes without publish", markdown)
            self.assertIn("Conflicting terminal outcomes", markdown)
            self.assertIn("Replay dropped · already processed", markdown)
            self.assertIn('class="audit-anomaly">1</span>', markdown)
            self.assertNotIn(
                'Replay dropped · already processed<span class="metric-source source-a" '
                'title="Audit records">A</span></th><td><span class="champion">',
                markdown,
            )
            self.assertNotIn("FAIL ·", markdown)

    def test_when_lifecycle_handoff_is_reprocessed_then_report_renders_neutral_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            audit_path = root / "results/runs/run-a/audit/summary.yaml"
            audit = yaml.safe_load(audit_path.read_text(encoding="utf-8"))
            audit["audit"]["totals"].update({
                "dropped": 1,
                "dropped_by_reason": {"lifecycle": 1},
                "lifecycle_handoff_reprocessed": 1,
                "conflicting_terminal_outcomes": 0,
                "unexpected_terminal_outcomes": 0,
            })
            audit["audit"]["topics"] = {
                "order.events.v1": dict(audit["audit"]["totals"]),
            }
            self.write_yaml(audit_path, audit)
            with patch("experiment_report.analyze.collect_standard_measurements", return_value={}):
                outputs = generate_experiment_reports(summary_path, root / "lab")
            markdown = outputs[0].read_text(encoding="utf-8")

            self.assertNotIn("Ownership handoff · reprocessed", markdown)
            markdown = self.render_diagnostics(outputs[0].parent)
            self.assertIn("Ownership handoff · reprocessed", markdown)
            self.assertIn(
                'Ownership handoff · reprocessed<span class="metric-source source-a" '
                'title="Audit records">A</span></th><td>1</td>',
                markdown,
            )
            self.assertNotIn("Conflicting terminal outcomes", markdown)
            self.assertNotIn(
                'Ownership handoff · reprocessed<span class="metric-source source-a" '
                'title="Audit records">A</span></th><td><span class="champion">',
                markdown,
            )

    def test_report_omits_network_analysis_without_configured_capture_steps(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            definition_path = root / "lab/experiments/smoke-materialized/ckc/resolved-test.yaml"
            definition = yaml.safe_load(definition_path.read_text(encoding="utf-8"))
            definition.pop("diagnostic_steps")
            self.write_yaml(definition_path, definition)
            with patch("experiment_report.analyze.collect_standard_measurements", return_value={}):
                outputs = generate_experiment_reports(summary_path, root / "lab")
            markdown = outputs[0].read_text(encoding="utf-8")
            self.assertNotIn("Kafka network traffic analysis", markdown)
            self.assertNotIn("Kafka request efficiency is calculated", markdown)
            self.assertIn('class="metric-source-legend"', markdown)
            self.assertIn("Metric sources", markdown)
            self.assertNotIn("Network packet capture", markdown)

    def test_report_renders_tcp_dump_without_capture_name_in_heading(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            definition_path = root / "lab/experiments/smoke-materialized/ckc/resolved-test.yaml"
            definition = yaml.safe_load(definition_path.read_text(encoding="utf-8"))
            definition["diagnostic_steps"].append({
                "at": "50s",
                "duration": "5s",
                "type": "tcpdump",
                "name": "after-load",
                "targets": ["application", "load-test"],
            })
            self.write_yaml(definition_path, definition)
            analysis_path = root / "results/runs/run-a/diagnostics/pcap-analysis/summary.json"
            analysis = json.loads(analysis_path.read_text(encoding="utf-8"))
            extra_captures = json.loads(json.dumps(analysis["captures"]))
            for capture in extra_captures:
                capture["capture"]["name"] = "after-load"
            analysis["captures"].extend(extra_captures)
            self.write_json(analysis_path, analysis)
            with patch("experiment_report.analyze.collect_standard_measurements", return_value={}):
                outputs = generate_experiment_reports(summary_path, root / "lab")
            markdown = outputs[0].read_text(encoding="utf-8")
            self.assertEqual(2, markdown.count(">TCP dump"))
            self.assertNotIn("Max load", markdown)
            self.assertNotIn("After load", markdown)

    def test_report_removes_stale_environment_svg_when_evidence_is_unavailable(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            run_metadata = root / "results/runs/run-a/run-metadata.json"
            metadata = json.loads(run_metadata.read_text(encoding="utf-8"))
            metadata.pop("environment_evidence")
            self.write_json(run_metadata, metadata)
            report_dir = root / "results/experiments/set-a/reports/comparison"
            report_dir.mkdir(parents=True)
            (report_dir / "environment-topology.svg").write_text("stale", encoding="utf-8")
            (report_dir / "throughput-average.svg").write_text("stale", encoding="utf-8")
            with patch("experiment_report.analyze.collect_standard_measurements", return_value={}):
                outputs = generate_experiment_reports(summary_path, root / "lab")
            self.assertFalse((report_dir / "environment-topology.svg").exists())
            self.assertFalse((report_dir / "throughput-average.svg").exists())
            self.assertIn(
                "Environment evidence is unavailable for this run.",
                outputs[0].read_text(encoding="utf-8"),
            )

    def test_from_model_regeneration_preserves_unowned_svg(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary_path = self.fixture(root)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))["experiments"][0]
            report = analyze_experiment("set-a", summary, root / "lab", "http://prometheus.invalid").to_dict()
            first, = report["targets"]
            report["targets"] = [{**first, "name": f"target-{number}"} for number in range(1, 4)]
            source = root / "saved-model.yaml"
            self.write_yaml(source, report)

            output = root / "output"
            output.mkdir()
            custom = output / "custom.svg"
            numbered_custom = output / "results-timeline-extra.svg"
            for illustration in (custom, numbered_custom):
                illustration.write_bytes(b"<svg>handwritten</svg>\n")
            command = [sys.executable, str(HELPERS / "generate-experiment-report.py"), "--from-model"]
            subprocess.run(
                [*command, str(source), "--output-dir", str(output)],
                check=True,
                capture_output=True,
            )
            stale = output / "results-timeline-3.svg"
            self.assertTrue(stale.is_file())

            saved_output = output / "report-model.yaml"
            stale_diagnostics = output / "report-diagnostics.md"
            stale_diagnostics.write_text("# Experiment diagnostics", encoding="utf-8")
            report["targets"].pop()
            self.write_yaml(saved_output, report)
            subprocess.run([*command, str(saved_output)], check=True, capture_output=True)

            self.assertFalse(stale.exists())
            self.assertFalse(stale_diagnostics.exists())
            for number in (1, 2):
                self.assertTrue((output / f"results-timeline-{number}.svg").is_file())
            for illustration in (custom, numbered_custom):
                self.assertEqual(b"<svg>handwritten</svg>\n", illustration.read_bytes())


if __name__ == "__main__":
    unittest.main()
