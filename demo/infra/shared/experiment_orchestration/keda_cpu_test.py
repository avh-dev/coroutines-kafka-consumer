from __future__ import annotations

import itertools
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml

from .deployment_plan import _combined_autoscaler


FALLBACK = {"failureThreshold": 3, "replicas": 6, "behavior": "currentReplicasIfHigher"}
STRATEGIES = ("replica_demand", "hot_pod_percentage")


def scaler(values, namespace="ckc-perf"):
    return _combined_autoscaler(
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

    @unittest.skipUnless(shutil.which("promtool"), "promtool is required for PromQL execution")
    def test_promql_fallback_and_completeness(self):
        manifest = scaler({
            "prometheus_cpu": {strategy: {
                "averaging_window": "30s", "observation_window": "30s",
                "query_step": "10s", "aggregation": "average",
            } for strategy in STRATEGIES},
            "cpu_trigger_enabled": False,
        })
        triggers = manifest["spec"]["triggers"]
        annotations = manifest["metadata"]["annotations"]

        def series(metric, pod, values, labels=""):
            return {
                "series": f'{metric}{{namespace="ckc-perf",pod="ckc-demo-abc-{pod}"{labels}}}',
                "values": values,
            }

        def thread(pod, values, group="worker"):
            return series("thread_stats_cpu_seconds_total", pod, values, f',group="{group}"')

        def container(pod, values):
            return series("container_cpu_usage_seconds_total", pod, values, ',container="demo"')

        running = [
            series("kube_pod_status_phase", pod, "1+0x9", ',phase="Running"')
            for pod in ("a", "b")
        ]
        both_containers = [container("a", "0+4x9"), container("b", "0+2x9")]
        tests = []
        for name, samples, expected, substituted in [
            ("Thread Stats and zero", [thread("a", "0+1x9"), thread("b", "0+0x9"),
                                      thread("a", "0+10x9", "native-jit"), *both_containers], (0.1, 25), {}),
            ("partial Thread Stats", [thread("a", "0+1x9"), *both_containers], (0.3, 50), {"b": 0.2}),
            ("missing Thread Stats", both_containers, (0.6, 100), {"a": 0.4, "b": 0.2}),
            ("pod loses both sources with history available",
             [container("a", "0+4x9"), thread("b", "0+1x6 stale _ _")], None, {"a": 0.4}),
            ("pod loses both sources from startup", [container("a", "0+4x9")], None, {"a": 0.4}),
            ("all CPU absent", [], None, {}),
            ("zero from container", [container("a", "0+0x9"), thread("b", "0+0x9")], (0, 0), {"a": 0}),
        ]:
            expressions = []
            for index, trigger in enumerate(triggers):
                fallback_query = annotations[f'ckc.dev/{trigger["name"]}-container-fallback-query']
                expressions.extend([
                    {"expr": f'round(({trigger["metadata"]["query"]}) * 1000) / 1000', "eval_time": "90s",
                     "exp_samples": [] if expected is None else [{"labels": "{}", "value": expected[index]}]},
                    {"expr": f'round(({fallback_query}) * 1000) / 1000',
                     "eval_time": "90s", "exp_samples": [
                         {"labels": f'{{namespace="ckc-perf",pod="ckc-demo-abc-{pod}"}}', "value": usage}
                         for pod, usage in substituted.items()
                     ]},
                ])
            tests.append({"name": name, "interval": "10s", "input_series": running + samples,
                          "promql_expr_test": expressions})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "cpu.test.yaml"
            path.write_text(yaml.safe_dump({"evaluation_interval": "10s", "tests": tests}), encoding="utf-8")
            result = subprocess.run(["promtool", "test", "rules", str(path)], capture_output=True, text=True)
            self.assertEqual(0, result.returncode, result.stdout + result.stderr)
