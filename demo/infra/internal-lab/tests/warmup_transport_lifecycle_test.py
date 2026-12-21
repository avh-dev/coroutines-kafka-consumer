from __future__ import annotations

import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[1]
PREPARE = ROOT / "assets/libexec/prepare-test.sh"
QUIESCE = ROOT / "assets/libexec/quiesce-application.sh"
RUN_TARGET = ROOT / "assets/libexec/run-target.sh"


class WarmupTransportLifecycleTest(unittest.TestCase):
    def test_state_scrape_keeps_worker_readiness_and_existing_broker_metrics(self) -> None:
        manifests = yaml.safe_load_all((ROOT / "assets/k8s/prometheus.yaml").read_text(encoding="utf-8"))
        config = next(item for item in manifests if item["kind"] == "ConfigMap")
        scrape = yaml.safe_load(config["data"]["prometheus.yml"])
        job = next(job for job in scrape["scrape_configs"] if job["job_name"] == "ckc-warmup-kafka-state")
        rule, = job["metric_relabel_configs"]
        self.assertEqual(["__name__", "pod"], rule["source_labels"])
        self.assertEqual("keep", rule["action"])
        allowed = re.compile(rule["regex"]).fullmatch
        self.assertIsNotNone(allowed("kube_pod_container_status_restarts_total;ckc-warmup-kafka-abc-123"))
        self.assertIsNotNone(allowed("kube_pod_status_ready;ckc-demo-abc-123"))
        self.assertIsNotNone(allowed("kube_pod_status_ready;ckc-demo-telemetry-abc-123"))
        self.assertIsNotNone(allowed("kube_pod_container_resource_requests;ckc-demo-order-abc-123"))
        self.assertIsNotNone(allowed("kube_deployment_status_replicas;"))
        self.assertIsNotNone(allowed("kube_horizontalpodautoscaler_info;"))
        self.assertIsNotNone(allowed("kube_horizontalpodautoscaler_spec_target_metric;"))
        self.assertIsNotNone(allowed("kube_horizontalpodautoscaler_status_target_metric;"))
        self.assertIsNone(allowed("kube_pod_status_ready;ckc-demo-stubs-abc-123"))
        self.assertIsNotNone(allowed("kube_pod_created;ckc-demo-abc-123"))
        self.assertIsNotNone(allowed("kube_deployment_created;"))
        self.assertIsNotNone(allowed("kube_deployment_spec_replicas;"))
        self.assertIsNotNone(allowed("kube_deployment_status_replicas_ready;"))

    def test_both_preparation_paths_write_target_specific_stub_evidence(self) -> None:
        script = RUN_TARGET.read_text(encoding="utf-8")

        self.assertEqual(
            2,
            script.count(
                'STUB_PREPARATION_EVIDENCE_FILE="${RESULTS_DIR}/runs/${RUN_ID}/diagnostics/stubs-preparation.json"'
            ),
        )

    def test_preparation_bounds_transport_wait_before_applying_application_manifest(self) -> None:
        script = PREPARE.read_text(encoding="utf-8")
        broker_apply = script.index('kubectl apply -f "${PROJECT_MANIFEST}" -l ckc.dev/component=warmup-kafka')
        ready = script.index("rollout status deployment/ckc-warmup-kafka --timeout=5m")
        stubs_apply = script.index('kubectl apply -f "${PROJECT_MANIFEST}" -l ckc.dev/component=stubs')
        stubs_prepare = script.index('"${LAB_ROOT}/libexec/configure-stubs.sh" "${STUB_SETTINGS_JSON}"')
        fallback = script.index("applications will start and use cold fallback")
        application_apply = script.index('/experiment_orchestration/apply_workload.py')

        self.assertLess(broker_apply, ready)
        self.assertLess(ready, stubs_apply)
        self.assertLess(stubs_apply, stubs_prepare)
        self.assertLess(ready, fallback)
        self.assertLess(stubs_prepare, fallback)
        self.assertLess(fallback, application_apply)

    def test_cold_preparation_removes_existing_transport_before_reset(self) -> None:
        script = PREPARE.read_text(encoding="utf-8")
        cold = script.index('if [[ "${WARMUP_KAFKA_ENABLED}" == "false" ]]')
        delete = script.index("delete deployment,service,pods -l ckc.dev/component=warmup-kafka", cold)
        reset = script.index('"${LAB_ROOT}/libexec/reset-kafka-redis.sh" --reset-target')
        self.assertLess(cold, delete)
        self.assertLess(delete, reset)

    def run_cleanup(self, mode: str) -> tuple[subprocess.CompletedProcess[str], list[str]]:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fake = root / "kubectl"
            fake.write_text(
                """#!/usr/bin/env python3
import os
import sys
from pathlib import Path
args = " ".join(sys.argv[1:])
root = Path(os.environ["FAKE_ROOT"])
with (root / "calls").open("a") as log:
    log.write(args + "\\n")
if "delete deployment,service" in args:
    sys.exit(1 if os.environ["FAKE_MODE"] == "delete-failure" else 0)
if "get deployment,service,pods" in args:
    if os.environ["FAKE_MODE"] == "read-failure":
        sys.exit(1)
    if not (root / "checked").exists():
        (root / "checked").touch()
        print("service/ckc-warmup-kafka")
""",
                encoding="utf-8",
            )
            fake.chmod(0o755)
            result = subprocess.run(
                ["sh", str(QUIESCE), "--timeout-seconds", "5"],
                env={
                    **os.environ,
                    "PATH": f"{root}:{os.environ['PATH']}",
                    "FAKE_ROOT": str(root),
                    "FAKE_MODE": mode,
                },
                text=True,
                capture_output=True,
                timeout=10,
            )
            return result, (root / "calls").read_text(encoding="utf-8").splitlines()

    def test_cleanup_removes_transport_after_application_workloads(self) -> None:
        result, calls = self.run_cleanup("success")

        self.assertEqual(0, result.returncode, result.stderr)
        delete = next(i for i, call in enumerate(calls) if "delete deployment,service" in call)
        application_lookup = next(
            i for i, call in enumerate(calls)
            if "get deployment -l ckc.dev/component=application" in call
        )
        self.assertLess(application_lookup, delete)
        self.assertFalse(any("ckc-demo-stubs" in call for call in calls))
        self.assertIn("persistent demo stubs remain available", result.stdout)
        self.assertEqual(2, sum("get deployment,service,pods" in call for call in calls))

    def test_cleanup_reports_delete_and_verification_failures(self) -> None:
        for mode in ("delete-failure", "read-failure"):
            with self.subTest(mode=mode):
                result, _ = self.run_cleanup(mode)
                self.assertNotEqual(0, result.returncode)
                self.assertNotIn("workloads are stopped", result.stdout)


if __name__ == "__main__":
    unittest.main()
