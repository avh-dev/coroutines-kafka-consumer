from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timezone
from importlib import import_module
from pathlib import Path
from unittest import mock

from .collect import create_prometheus_blocks, export_prometheus, log_window, run_window, warmup_metric_windows

collect_module = import_module(".collect", __package__)


class PrometheusBlockExportTest(unittest.TestCase):
    def test_exports_both_concentration_gauges_and_preserves_nan_intervals(self) -> None:
        dashboards = Path(__file__).resolve().parents[1] / "grafana/dashboards"
        names = {
            "thread_stats_category_cpu_concentration_threads",
            "thread_stats_group_cpu_concentration_threads",
        }
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "run-status.json").write_text(json.dumps({
                "started_at": "2026-09-25T10:04:00Z", "ended_at": "2026-09-25T10:05:00Z",
            }))
            timestamp = datetime(2026, 9, 25, 10, 4, tzinfo=timezone.utc).timestamp()

            def series(_url, name, _start, _end):
                if name not in names:
                    return []
                labels = {"job": "ckc-demo", "pod": "demo-1", "category": "1. business", "threshold": "0.9"}
                if name.startswith("thread_stats_group"):
                    labels["group"] = "ckc-worker"
                return [{"metric": labels, "values": [[timestamp, "0"], [timestamp + 15, "NaN"]]}]

            def blocks(openmetrics, _output_dir):
                lines = openmetrics.read_text().splitlines()
                for name in names:
                    samples = [line for line in lines if line.startswith(name + "{")]
                    self.assertEqual(["0", "NaN"], [line.rsplit(" ", 2)[1] for line in samples])
                return 1

            with (
                mock.patch.object(collect_module, "prometheus_series", side_effect=series),
                mock.patch.object(collect_module, "create_prometheus_blocks", side_effect=blocks),
            ):
                exported = export_prometheus(root, "http://prometheus", dashboards, [root])
            self.assertTrue(names <= set(exported["metric_names"]))
            self.assertEqual(4, exported["samples"])

    def test_exports_clock_and_frequency_changes_without_dashboard_queries(self) -> None:
        metrics = {
            "node_timex_sync_status": ("1", "0"),
            "node_timex_offset_seconds": ("0", "0.125"),
            "node_cpu_scaling_frequency_max_hertz": ("2000000000", "1600000000"),
        }
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "run-status.json").write_text(json.dumps({
                "started_at": "2026-09-25T10:04:00Z", "ended_at": "2026-09-25T10:05:00Z",
            }), encoding="utf-8")
            start = datetime(2026, 9, 25, 10, 4, tzinfo=timezone.utc)
            initial = start.timestamp() + 5
            changed = initial + 30

            def series(_url, name, metric_start, _end):
                if name not in metrics:
                    return []
                self.assertEqual(start, metric_start)
                labels = {"node": "worker", "job": "ckc-node-exporter"}
                if name == "node_cpu_scaling_frequency_max_hertz":
                    labels["cpu"] = "0"
                before, after = metrics[name]
                return [{"metric": labels, "values": [[initial, before], [changed, after]]}]

            def blocks(openmetrics, output_dir):
                self.assertEqual(root / "metrics/prometheus", output_dir)
                lines = [line for line in openmetrics.read_text().splitlines() if not line.startswith("#")]
                self.assertEqual(6, len(lines))
                for name, (before, after) in metrics.items():
                    samples = [line for line in lines if line.startswith(name + "{")]
                    self.assertTrue(all('node="worker"' in sample for sample in samples))
                    self.assertEqual(
                        [(float(before), initial), (float(after), changed)],
                        [tuple(map(float, sample.rsplit(" ", 2)[1:])) for sample in samples],
                    )
                return 1

            with (
                mock.patch.object(collect_module, "metric_names_from_dashboard", return_value=[]),
                mock.patch.object(collect_module, "prometheus_series", side_effect=series),
                mock.patch.object(collect_module, "create_prometheus_blocks", side_effect=blocks),
            ):
                exported = export_prometheus(root, "http://prometheus", root / "dashboards", [root])
            self.assertTrue(metrics.keys() <= set(exported["metric_names"]))
            self.assertEqual(6, exported["samples"])
            self.assertEqual(1, exported["blocks"])

    def test_metrics_exclude_pre_measurement_warmup_while_logs_keep_orchestration(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            run_dir = Path(directory)
            (run_dir / "run-metadata.json").write_text(json.dumps({
                "orchestration_started_at": "2026-09-25T10:00:00Z",
                "started_at": "2026-09-25T10:04:00Z",
            }), encoding="utf-8")
            (run_dir / "run-status.json").write_text(json.dumps({
                "started_at": "2026-09-25T10:04:00Z",
                "ended_at": "2026-09-25T10:05:00Z",
            }), encoding="utf-8")

            metrics_start, _ = run_window(run_dir)
            logs_start, _ = log_window(run_dir)

        self.assertEqual(datetime(2026, 9, 25, 10, 4, tzinfo=timezone.utc), metrics_start)
        self.assertEqual(datetime(2026, 9, 25, 10, 0, tzinfo=timezone.utc), logs_start)

    def test_warmup_evidence_covers_preparation_and_run_end(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            run_dir = Path(directory)
            (run_dir / "run-metadata.json").write_text(json.dumps({
                "orchestration_started_at": "2026-09-25T10:00:00Z",
            }), encoding="utf-8")
            start = datetime(2026, 9, 25, 10, 4, tzinfo=timezone.utc)
            end = datetime(2026, 9, 25, 10, 7, tzinfo=timezone.utc)

            windows = warmup_metric_windows([run_dir], start, end)
            self.assertEqual(
                (datetime(2026, 9, 25, 10, tzinfo=timezone.utc),
                 end),
                windows["container_cpu_usage_seconds_total"],
            )
            self.assertEqual(windows["kube_pod_labels"], windows["demo_warmup_recipient_records"])
            self.assertNotIn("kafka_consumergroup_lag", windows)

    @mock.patch.object(collect_module.os, "getgid", return_value=2345)
    @mock.patch.object(collect_module.os, "getuid", return_value=1234)
    @mock.patch.object(collect_module.subprocess, "run")
    def test_promtool_runs_as_the_calling_runtime_user(
        self,
        run: mock.Mock,
        _getuid: mock.Mock,
        _getgid: mock.Mock,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            openmetrics = root / "metrics.openmetrics"
            openmetrics.write_text("# EOF\n", encoding="utf-8")

            self.assertEqual(0, create_prometheus_blocks(openmetrics, root / "output"))

        command = run.call_args.args[0]
        self.assertEqual("1234:2345", command[command.index("-u") + 1])


if __name__ == "__main__":
    unittest.main()
