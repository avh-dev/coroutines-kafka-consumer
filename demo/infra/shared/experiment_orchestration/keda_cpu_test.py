from __future__ import annotations

import itertools
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

from .apply_workload import apply_workload
from .deployment_plan import _cpu_autoscaler


FALLBACK = {"failureThreshold": 3, "replicas": 6, "behavior": "currentReplicasIfHigher"}
STRATEGIES = ("replica_demand", "hot_pod_percentage")


def scaler(values, namespace="ckc-perf"):
    return _cpu_autoscaler(
        "ckc-demo", namespace, {"enabled": True, "max_replicas": 12, **values},
        {"requests": {"cpu": "400m"}}, "http://prometheus:9090",
    )


class KedaCpuTest(unittest.TestCase):
    def test_independent_combinations(self):
        for namespace, (total, hot, cpu) in itertools.product(
            ("ckc-perf", "ckc-app"), itertools.product((False, True), repeat=3),
        ):
            with self.subTest(namespace=namespace, total=total, hot=hot, cpu=cpu):
                values = {
                    "prometheus_cpu": {
                        "replica_demand": {"enabled": total},
                        "hot_pod_percentage": {"enabled": hot},
                    },
                    "cpu_trigger_enabled": cpu,
                    "target_cpu_utilization_percentage": 93,
                }
                if not any((total, hot, cpu)):
                    with self.assertRaisesRegex(ValueError, "at least one"):
                        scaler(values, namespace)
                elif not (total or hot):
                    self.assertEqual("HorizontalPodAutoscaler", scaler(values, namespace)["kind"])
                else:
                    spec = scaler({**values, "fallback": FALLBACK}, namespace)["spec"]
                    self.assertEqual(FALLBACK, spec["fallback"])
                    triggers = spec["triggers"]
                    if cpu:
                        self.assertEqual("93", triggers.pop(0)["metadata"]["value"])
                    expected = []
                    if total:
                        expected.append(("total-effective-cpu", "AverageValue", "0.3"))
                    if hot:
                        expected.append(("hot-pod-cpu", "Value", "100"))
                    self.assertEqual(expected, [
                        (t["name"], t["metricType"], t["metadata"]["threshold"]) for t in triggers
                    ])
                    for trigger in triggers:
                        self.assertEqual("false", trigger["metadata"]["ignoreNullValues"])
                        self.assertIn(f'namespace="{namespace}"', trigger["metadata"]["query"])

    def test_report_lists_all_signals_and_fallback(self):
        from experiment_report.autoscaling import describe_autoscaler, prometheus_cpu_signal, read_autoscaling_evidence
        from experiment_report.markdown import render_autoscaling_details

        hpa = {
            "enabled": True,
            "max_replicas": 12,
            "fallback": FALLBACK,
            "target_cpu_utilization_percentage": 95,
            "prometheus_cpu": {
                "startup_grace_period": "90s",
                "replica_demand": {"averaging_window": "60s", "aggregation": "average"},
                "hot_pod_percentage": {"observation_window": "3m", "query_step": "10s"},
            },
        }
        with tempfile.TemporaryDirectory() as directory:
            manifest = Path(directory) / "deployment.yaml"
            manifest.write_text(yaml.safe_dump(scaler(hpa)), encoding="utf-8")
            evidence = read_autoscaling_evidence(manifest)["ckc-demo"]
        for source in ({}, evidence):
            details = "\n".join(render_autoscaling_details(
                describe_autoscaler("", hpa, 0.4, source), metrics_server=True,
            ))
            for text in ("75% of request", "100% of request", "95% of request", "60s", "3m", "10s",
                         "CPU startup grace period: 90s", "currentReplicasIfHigher", "KEDA fallback failure threshold: 3",
                         "KEDA fallback replicas: 6"):
                self.assertIn(text, details)
            if source:
                self.assertEqual("Thread Stats CPU, excluding JIT", prometheus_cpu_signal(source["prometheus_triggers"]))
                self.assertIn('category!~"([0-9]+[.] )?jit"', details)
                self.assertIn("s1-prometheus", details)
                self.assertIn("s2-prometheus", details)
                self.assertNotIn("Pods using container CPU", details)
        # Historical report evidence still carries the old diagnostic annotation.
        item = scaler(hpa)
        item["metadata"]["annotations"]["ckc.dev/total-effective-cpu-container-fallback-query"] = "historical_query"
        with tempfile.TemporaryDirectory() as directory:
            manifest = Path(directory) / "deployment.yaml"
            manifest.write_text(yaml.safe_dump(item), encoding="utf-8")
            evidence = read_autoscaling_evidence(manifest)["ckc-demo"]
        self.assertEqual("historical_query", evidence["prometheus_triggers"][0]["container_fallback_query"])

    def test_invalid_startup_grace_period(self):
        for value in ("0s", "90sec", {"enabled": True}):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "startup_grace_period"):
                scaler({"prometheus_cpu": {"startup_grace_period": value, "replica_demand": {}}})

    def test_rate_only_report_uses_rate_window(self):
        from experiment_report.autoscaling import describe_autoscaler

        hpa = {"enabled": True, "prometheus_cpu": {"replica_demand": {
            "query_mode": "rate_only", "averaging_window": "60s",
        }}, "target_cpu_utilization_percentage": 200}
        report = describe_autoscaler("", hpa, 0.4, {})
        self.assertEqual("60s", report.settings["Total CPU excluding JIT rate window"])
        self.assertNotIn("Total CPU excluding JIT observation window", report.settings)
        self.assertNotIn("Total CPU excluding JIT query step", report.settings)

    @unittest.skipUnless(shutil.which("promtool"), "promtool is required for PromQL execution")
    def test_rate_only_sums_current_pods_without_jit_or_container_fallback(self):
        manifest = scaler({
            "cpu_trigger_enabled": True, "target_cpu_utilization_percentage": 200,
            "prometheus_cpu": {"replica_demand": {"query_mode": "rate_only", "averaging_window": "60s"}},
        })
        _, prometheus = manifest["spec"]["triggers"]
        query = prometheus["metadata"]["query"]
        namespace = 'namespace="ckc-perf"'
        jvm_cpu = 'thread_stats_cpu_seconds_total'

        def thread_cpu(pod, category, group, samples):
            return {"series": f'{jvm_cpu}{{{namespace},pod="{pod}",category="{category}",group="{group}"}}',
                    "values": samples}

        jit = [
            thread_cpu("ckc-demo-a-b", "6. jit", "c1", "0+12x8"),
            thread_cpu("ckc-demo-a-b", "6. jit", "c2", "0+15x8"),
            thread_cpu("ckc-demo-a-c", "jit", "other-compiler", "0+18x8"),
            thread_cpu("ckc-demo-a-c", "6. jit", "native-jit", "0+21x8"),
        ]
        container = {
            "series": f'container_cpu_usage_seconds_total{{{namespace},pod="ckc-demo-a-b",container="demo"}}',
            "values": "0+25x8",
        }
        cases = [
            ([
                thread_cpu("ckc-demo-a-b", "1. business", "worker", "0+3x8"),
                thread_cpu("ckc-demo-a-c", "7. gc", "native-gc", "0+6x8"),
                thread_cpu("unrelated-a-b", "1. business", "worker", "0+30x8"),
                *jit, container,
            ], [{"labels": "{}", "value": 0.6}]),
            ([*jit, container], []),
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "rate-only.yaml"
            path.write_text(yaml.safe_dump({"evaluation_interval": "15s", "tests": [
                {"interval": "15s", "input_series": samples, "promql_expr_test": [{
                    "expr": f"round({query}, 0.001)", "eval_time": "2m", "exp_samples": expected,
                }]} for samples, expected in cases
            ]}), encoding="utf-8")
            result = subprocess.run(["promtool", "test", "rules", str(path)], capture_output=True, text=True)
            self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_metrics_endpoint_outage_still_applies_scaler(self):
        manifest = scaler({
            "prometheus_cpu": {"replica_demand": {}},
            "fallback": FALLBACK,
        })
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "workload.yaml"
            path.write_text(yaml.safe_dump(manifest), encoding="utf-8")
            with (
                patch("experiment_orchestration.apply_workload.subprocess.run") as apply,
                patch("experiment_orchestration.apply_workload.subprocess.check_output",
                      return_value="2026-12-21T00:00:00Z"),
                patch("experiment_orchestration.apply_workload.time.monotonic",
                      side_effect=[0, 0, 0, 50, 50]),
                patch("experiment_orchestration.apply_workload.time.sleep"),
                patch("experiment_orchestration.apply_workload.urllib.request.urlopen",
                      side_effect=ConnectionRefusedError) as query,
            ):
                apply_workload(path)
            self.assertIn("ckc.dev/thread-stats-autoscaling!=true", apply.call_args_list[0].args[0])
            self.assertIn("ckc.dev/thread-stats-autoscaling=true", apply.call_args_list[1].args[0])
            self.assertIn("1797811200", query.call_args.args[0])

    @unittest.skipUnless(shutil.which("promtool"), "promtool is required for PromQL execution")
    def test_promql_startup_and_completeness(self):
        manifest = scaler({
            "prometheus_cpu": {strategy: {
                "averaging_window": "30s", "observation_window": "30s",
                "query_step": "10s", "aggregation": "average",
            } for strategy in STRATEGIES},
            "cpu_trigger_enabled": False,
        })

        def series(metric, values, labels):
            return {"series": f'{metric}{{namespace="ckc-perf",{labels}}}', "values": values}

        def deployment(metric, values):
            return series(f"kube_deployment_{metric}", values, 'deployment="ckc-demo"')

        def pod(metric, name, values, labels=""):
            return series(metric, values, f'pod="ckc-demo-abc-{name}"{labels}')

        def phase(name, values="1+0x24", phase="Running"):
            return pod("kube_pod_status_phase", name, values, f',phase="{phase}"')

        def started(name, values="1+0x24"):
            return pod("container_start_time_seconds", name, values, ',container="demo"')

        def cpu(name, values, group="worker", category="1. business"):
            return pod("thread_stats_cpu_seconds_total", name, values, f',group="{group}",category="{category}"')

        old = [phase("a"), started("a")]
        young = [phase("b", "_x14 1+0x9"), started("b", "_x14 150+0x9")]
        restart = [
            phase("a"), started("a", "1+0x14 150+0x9"),
            cpu("a", "0+2x14 0+40x8 322"), cpu("a", "0+20x24", "native-jit", "6. jit"),
        ]
        tests = []
        cases = [
            ("deployment before pods", 2, 0, "130+0x24", [], 200, (0.6, 100)),
            ("new deployment ignores cached pod from previous instance", 2, 0, "130+0x24", [
                *old, pod("kube_pod_created", "a", "1+0x24"), cpu("a", "0+12x24"),
            ], 200, (0.6, 100)),
            ("no inventory after grace", 2, 0, "130+0x24", [], 240, None),
            ("pending before cAdvisor", 1, 0, "1+0x24", [
                phase("b", "_x14 1+0x9", "Pending"), pod("kube_pod_created", "b", "_x14 150+0x9"),
            ], 200, (0.3, 100)),
            ("all warming with startup CPU", 1, 1, "1+0x24", [
                *young, cpu("b", "_x14 0+12x9"),
            ], 200, (0.3, 100)),
            ("partial warmup holds despite startup CPU", 2, 1, "1+0x24", [
                *old, *young, cpu("a", "0+2x24"), cpu("b", "_x14 0+40x9"),
            ], 200, (0.6, 100)),
            ("hot pod can scale up during warmup", 2, 1, "1+0x24", [
                *old, *young, cpu("a", "0+10x24"),
            ], 200, (1, 250)),
            ("Value metric cannot ask to scale down with fewer ready pods", 3, 1, "1+0x24", [
                *old, *young, cpu("a", "0+6x24"),
            ], 200, (0.9, 100)),
            ("restart excludes the same pod even with historical CPU", 1, 1, "1+0x24", restart, 160, (0.3, 100)),
            ("legacy and split JIT after grace", 1, 1, "1+0x24", [
                *old, cpu("a", "0+0x24"),
                cpu("a", "0+10x24", "native-jit", "6. jit"),
                cpu("a", "0+10x24", "c1", "6. jit"),
                cpu("a", "0+10x24", "c2", "7. jit"),
                cpu("a", "0+10x24", "other-compiler", "jit"),
            ], 200, (0, 0)),
            ("non-JIT CPU with numbered and unnumbered categories", 1, 1, "1+0x24", [
                *old, cpu("a", "0+1x24"),
                cpu("a", "0+2x24", "native-gc", "7. gc"),
                cpu("a", "0+1x24", "main", "other"),
            ], 200, (0.4, 100)),
            ("remaining JIT series do not mask missing application CPU", 1, 1, "1+0x24", [
                *old, cpu("a", "0+1x18 stale _ _ _ _ _"), cpu("a", "0+10x24", "c2", "6. jit"),
            ], 200, None),
            ("partial Thread Stats absence", 2, 2, "1+0x24", [
                *old, *young, cpu("b", "_x14 0+1x9"),
            ], 240, None),
            ("all Thread Stats absent despite container CPU", 1, 1, "1+0x24", [
                *old, pod("container_cpu_usage_seconds_total", "a", "0+40x24", ',container="demo"'),
            ], 200, None),
            ("Thread Stats disappears with a populated history", 1, 1, "1+0x24", [
                *old, cpu("a", "0+1x18 stale _ _ _ _ _"),
            ], 200, None),
            ("metrics store has no samples", None, None, None, [], 200, None),
            ("cached deployment inventory ages out", 1, 1, "1+0x24", [
                *old, cpu("a", "0+1x24"),
            ], 240, None),
        ]
        for name, replicas, ready, created, samples, seconds, expected in cases:
            if replicas is not None:
                replica_values = f"{replicas}+0x24"
                if name == "cached deployment inventory ages out":
                    replica_values = f"{replicas}+0x15"
                samples += [
                    deployment("spec_replicas", replica_values),
                    deployment("status_replicas_ready", f"{ready}+0x24"),
                    deployment("created", created),
                ]
            expressions = []
            for index, trigger in enumerate(manifest["spec"]["triggers"]):
                expressions.append({
                    "expr": f'round(({trigger["metadata"]["query"]}) * 1000) / 1000',
                    "eval_time": f"{seconds}s",
                    "exp_samples": [] if expected is None else [{"labels": "{}", "value": expected[index]}],
                })
            tests.append({"name": name, "interval": "10s", "input_series": samples, "promql_expr_test": expressions})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "cpu.test.yaml"
            path.write_text(yaml.safe_dump({"evaluation_interval": "10s", "tests": tests}), encoding="utf-8")
            result = subprocess.run(["promtool", "test", "rules", str(path)], capture_output=True, text=True)
            self.assertEqual(0, result.returncode, result.stdout + result.stderr)
