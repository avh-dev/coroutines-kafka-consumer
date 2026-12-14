from __future__ import annotations

import hashlib
import gzip
import importlib.util
import io
import json
import os
import re
import subprocess
import sys
import tarfile
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timezone
from html import unescape
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import yaml


AWS_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = AWS_ROOT.parents[2]


def load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


session_module = load_module("ckc_aws_session", AWS_ROOT / "scripts" / "run-experiment.py")
warmup_comparison = load_module("ckc_aws_warmup_comparison", AWS_ROOT / "scripts" / "compare-warmup-placement.py")
run_test_module = load_module(
    "ckc_aws_run_test",
    REPO_ROOT / "demo" / "infra" / "shared" / "test-orchestration" / "run-test.py",
)
export_loki_module = load_module(
    "ckc_export_loki",
    REPO_ROOT / "demo" / "infra" / "shared" / "result_bundle" / "export-loki.py",
)
stream_telemetry_module = load_module(
    "ckc_stream_telemetry",
    AWS_ROOT / "runner-assets/bin/stream-telemetry.py",
)
finalize_result_module = load_module(
    "ckc_prepare_result",
    REPO_ROOT / "demo/infra/shared/result_bundle/prepare.py",
)


class AwsSessionTest(unittest.TestCase):
    def test_warmup_image_packaging_uses_shared_launcher_rules_and_versioned_agent(self) -> None:
        build = (AWS_ROOT / "scripts/libexec/build-and-push.sh").read_text()
        self.assertIn(":stageThreadStatsAgent", build)
        self.assertIn('cp -R demo/infra/shared/warmup-kafka/. "${warmup_context}/"', build)
        self.assertIn("s/^threadStatsVersion=//p' gradle.properties", build)
        self.assertIn('build/internal-lab/thread-stats-agent/${thread_stats_version}/thread-stats-agent.jar', build)

    def test_hourly_warmup_candidate_stretches_the_control_and_only_changes_intended_inputs(self) -> None:
        experiments = REPO_ROOT / "demo/infra/experiments"
        control = yaml.safe_load((experiments / "aws-ckc-hpa-50k-30m.yaml").read_text())
        candidate = yaml.safe_load((experiments / "aws-ckc-hpa-50k-arm-warmup-60m.yaml").read_text())
        self.assertEqual(60, candidate["targets"][0]["application"]["hpa"]["target_cpu_utilization_percentage"])
        self.assertEqual(
            control["workload"]["load"]["load_profile"].replace("(5m,", "(10m,"),
            candidate["workload"]["load"]["load_profile"],
        )
        self.assertEqual(
            [{"name": "steady-state", "start": "50m", "duration": "10m"}],
            candidate["workload"]["measurement_windows"],
        )
        broker = candidate["environments"]["aws"].pop("warmup_kafka")
        self.assertTrue(broker["enabled"])
        self.assertEqual("warmup", broker["placement"])
        self.assertEqual("512Mi", broker["heap"])
        self.assertEqual({"cpu": "300m", "memory": "768Mi"}, broker["resources"]["requests"])
        self.assertEqual({"cpu": "1", "memory": "1Gi"}, broker["resources"]["limits"])
        for definition in (control, candidate):
            definition.pop("name")
            definition.pop("description")
            definition["workload"].pop("measurement_windows")
            definition["workload"]["load"].pop("load_profile")
            target, = definition["targets"]
            env = target["runtime"]["env"]
            self.assertEqual("DEBUG", env["LOGGING_LEVEL_AVH_CKC_WARMUP_LIFECYCLE"])
            self.assertNotIn("LOGGING_LEVEL_AVH_CKC_WARMUP_FORWARDING", env)
            target.pop("annotation_label")
            target["application"]["hpa"].pop("target_cpu_utilization_percentage")
        self.assertEqual(control, candidate)

    def test_warmup_comparison_uses_closed_cloudwatch_buckets_and_per_broker_initial_balance(self) -> None:
        phases = {name: datetime.fromisoformat(value) for name, value in {
            "ramp start": "2026-12-03T10:00:30+00:00",
            "plateau start": "2026-12-03T10:50:30+00:00",
            "plateau end": "2026-12-03T11:00:30+00:00",
        }.items()}
        timestamps = ["2026-12-03T11:00:00Z", "2026-12-03T10:59:00Z", "2026-12-03T10:49:00Z", "2026-12-03T09:59:00Z"]
        rows = [
            {"Id": f"b1_{metric}", "StatusCode": "Complete", "Timestamps": timestamps, "Values": series}
            for metric, series in {"cpu_user": [100, 8, 12, 2], "cpu_system": [100, 3, 5, 1], "credits": [100, 3, 4, 6]}.items()
        ]
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory) / "cloudwatch.json"
            cache.write_text(json.dumps({"MetricDataResults": rows}))
            data = warmup_comparison.cloudwatch(cache, False, "eu-central-1", "msk", 2, phases)
        end = data["1"]["plateau end"]
        self.assertEqual(11, end["cpu_percent"])
        self.assertEqual(3, end["credits"]["value"])
        self.assertEqual(-90, end["credits"]["offset_s"])
        self.assertEqual(-3, end["credit_net_change"])
        self.assertEqual(-6, end["phase_credit_change_per_hour"])
        self.assertIsNone(data["2"]["plateau end"]["credits"])

    def test_warmup_comparison_reports_separate_broker_startup_and_session_peaks(self) -> None:
        start = datetime.fromisoformat("2026-12-03T10:00:00+00:00")
        timestamps = [int(start.timestamp() + offset) * 1000 for offset in range(0, 76, 15)]
        with tempfile.TemporaryDirectory() as directory:
            run = Path(directory)
            (run / "logs").mkdir()
            (run / "warmup-kafka").mkdir()
            (run / "run-status.json").write_text(json.dumps({"warmup_broker_started_at": start.isoformat()}))
            (run / "logs/ckc-app-ckc-warmup-kafka-test.log").write_text(
                "2026-12-03T10:00:30Z event=broker_prewarm_completed\n"
            )
            for name, values in (
                ("cpu", [0, 12, 18, 19, 28, 29]),
                ("memory", [512, 700, 600, 400, 800, 700]),
            ):
                if name == "memory":
                    values = [value * 2**20 for value in values]
                (run / f"warmup-kafka/warmup_broker_{name}.json").write_text(
                    json.dumps([{"timestamps": timestamps, "values": values}])
                )
            warmup_session = (
                datetime.fromisoformat("2026-12-03T10:00:45+00:00"),
                datetime.fromisoformat("2026-12-03T10:01:15+00:00"),
            )
            peaks = warmup_comparison.warmup_peaks(run, [warmup_session])

        self.assertEqual({"startup_cpu": 0.8, "startup_memory": 700.0, "sessions_cpu": 0.6, "sessions_memory": 800.0}, peaks)

    def test_warmup_broker_rollout_failure_prevents_application_deploy(self) -> None:
        warmup = {"enabled": True, "bootstrap_timeout_seconds": 120, "prewarm_timeout_seconds": 180}
        with patch.object(run_test_module, "run", side_effect=["", SystemExit(1)]) as command:
            with self.assertRaisesRegex(RuntimeError, "preparation failed"):
                run_test_module.deploy_workloads(Path("project.yaml"), warmup)
        self.assertEqual(2, command.call_count)
        self.assertIn("ckc.dev/component=warmup-kafka", command.call_args_list[0].args[0])
        self.assertIn("deployment/ckc-warmup-kafka", command.call_args_list[1].args[0])

    def test_estimate_uses_separate_instance_and_ebs_lifetimes(self) -> None:
        def price(sku: str, usage_type: str, unit: str, usd: str) -> str:
            return json.dumps({
                "product": {"sku": sku, "attributes": {"usagetype": usage_type}},
                "terms": {"OnDemand": {"term": {
                    "effectiveDate": "2026-12-01T00:00:00Z",
                    "priceDimensions": {sku: {
                        "unit": unit, "beginRange": "0", "rateCode": f"{sku}.rate",
                        "pricePerUnit": {"USD": usd},
                    }},
                }}},
            })

        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.config["region"] = "eu-central-1"
            tags = [{"Key": "CkcNodeRole", "Value": "warmup"}]
            instances = {"Reservations": [{"Instances": [{
                "InstanceId": "i-warmup", "InstanceType": "t4g.small", "Tags": tags,
                "State": {"Name": "running"}, "LaunchTime": "2026-12-03T10:00:00Z",
            }]}]}
            volumes = {"Volumes": [{
                "VolumeId": "vol-warmup", "VolumeType": "gp3", "Size": 20, "Tags": tags,
                "CreateTime": "2026-12-03T10:00:00Z",
            }]}
            with patch.object(session_module, "utc_text", return_value="2026-12-03T10:30:00Z"):
                controller.observe_warmup_resources(instances, volumes)
            with patch.object(session_module, "utc_text", return_value="2026-12-03T11:00:00Z"):
                controller.observe_warmup_resources({}, volumes)
            with patch.object(session_module, "utc_text", return_value="2026-12-03T12:00:00Z"):
                controller.observe_warmup_resources({}, {})
            with patch.object(controller, "aws_json", side_effect=[
                {"PriceList": [price("instance", "EUC1-BoxUsage:t4g.small", "Hrs", "0.02")]},
                {"PriceList": [
                    price("multi-az", "EUC1-EBS:VolumeUsage.gp3.multi-az-1", "GB-Mo", "0.1904"),
                    price("regional-gp3", "EUC1-EBS:VolumeUsage.gp3", "GB-Mo", "0.0952"),
                ]},
            ]):
                estimate = controller.estimate_warmup_cost()
        self.assertEqual("available", estimate["status"])
        self.assertEqual([3600, 7200], [item["lifetime_seconds"] for item in estimate["charges"]])
        self.assertEqual("regional-gp3", estimate["charges"][1]["price"]["sku"])
        self.assertEqual("0.025289", estimate["total_estimated_usd"])

    def test_collection_requires_warmup_metrics_coverage_independently_of_workload_result(self) -> None:
        start = datetime(2026, 12, 3, 10, tzinfo=timezone.utc)
        covered = list(range(5, 120, 15))
        cases = {
            "complete": (covered, covered),
            "empty_cpu": ([], covered),
            "memory_export_failed": (covered, None),
            "late_cpu": ([65, 80, 95, 110], covered),
            "short_memory": (covered, [5, 20, 35, 50]),
            "interior_gap": (covered, [5, 20, 95, 110]),
        }
        for case, (cpu, memory) in cases.items():
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                controller = self.controller(root)
                definition = root / "resolved-test.yaml"
                definition.write_text("deployment: {warmup_kafka: {enabled: true}}\n")
                target = {"id": "ckc", "name": "ckc", "run_id": "run-ckc", "local_definition": str(definition)}
                controller.config.update(
                    experiment_name="warmup", targets=[target],
                    terraform_lab_inputs={"warmup_node_group_enabled": True},
                )
                controller.state.update(test_status="Success", target_results=[{**target, "status": "Success"}])
                run = root / "result/runs/run-ckc"
                evidence = run / "warmup-kafka"
                evidence.mkdir(parents=True)
                (run / "COMPLETE").touch()
                (run / "run-status.json").write_text(json.dumps({
                    "warmup_broker_started_at": start.isoformat(), "ended_at": "2026-12-03T10:02:00Z",
                }))
                (evidence / "pods.json").write_text(json.dumps({"items": [{"status": {"containerStatuses": [{
                    "name": "kafka", "restartCount": 0, "state": {"running": {"startedAt": start.isoformat()}},
                }]}}]}))
                for name, offsets in (("warmup_broker_cpu", cpu), ("warmup_broker_memory", memory)):
                    if offsets is None:
                        (evidence / f"{name}-error.txt").write_text("VictoriaMetrics timed out")
                        continue
                    rows = [{
                        "timestamps": [int((start.timestamp() + offset) * 1000) for offset in offsets],
                        "values": [1.0] * len(offsets),
                    }] if offsets else []
                    (evidence / f"{name}.json").write_text(json.dumps(rows))
                files = [
                    {"path": str(path.relative_to(run)), "size": path.stat().st_size,
                     "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
                    for path in run.rglob("*") if path.is_file()
                ]
                (run / "artifact-manifest.json").write_text(json.dumps({"files": files}))
                with (
                    patch.object(controller, "ssm", return_value={"Status": "Success"}),
                    patch.object(controller, "run"),
                    patch.object(controller, "materialize_target_audit_stream"),
                    patch.object(controller, "materialize_target_telemetry_stream"),
                ):
                    if case == "complete":
                        controller.collect()
                    else:
                        with self.assertRaisesRegex(session_module.CommandError, "warm-up broker metrics"):
                            controller.collect()
                expected = "complete" if case == "complete" else "incomplete"
                coverage = json.loads((evidence / "metrics-coverage.json").read_text())
                self.assertEqual(expected, coverage["status"])
                self.assertEqual(expected, controller.state["artifact_collection_status"])
                self.assertEqual(case == "complete", controller.state["artifacts_verified"])
                self.assertEqual("Success", controller.state["test_status"])

    def test_incomplete_aws_evidence_preserves_target_grafana_restore_files(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            controller = self.controller(root)
            controller.config["experiment_name"] = "warmup"
            controller.state.update(artifact_collection_status="incomplete", artifacts_verified=False)
            run = root / "result/runs/run-ckc"
            (run / "metrics").mkdir(parents=True)
            (run / "config").mkdir()
            (run / "warmup-kafka").mkdir()
            snapshot = run / "metrics/victoriametrics-data.tar.gz"
            with tarfile.open(snapshot, "w:gz") as archive:
                marker = tarfile.TarInfo("prometheus/")
                marker.type = tarfile.DIRTYPE
                archive.addfile(marker)
            (run / "config/ckc-experiment.json").write_text('{"title":"CKC run-ckc"}')
            (run / "warmup-kafka/metrics-coverage.json").write_text('{"status":"incomplete"}')

            controller.finalize_canonical_artifacts("failed")

            evidence = Path(controller.state["canonical_artifacts"]["evidence"])
            with tarfile.open(evidence, "r:gz") as archive:
                prefix = evidence.name.removesuffix("-evidence.tar.gz")
                with archive.extractfile(f"{prefix}/restore/victoriametrics-data.tar.gz") as metrics:
                    self.assertEqual(snapshot.read_bytes(), metrics.read())
                with archive.extractfile(f"{prefix}/restore/dashboard/ckc-experiment.json") as dashboard:
                    self.assertEqual("CKC run-ckc", json.load(dashboard)["title"])
                with archive.extractfile(f"{prefix}/diagnostics/targets/run-ckc/warmup-kafka/metrics-coverage.json") as coverage:
                    self.assertEqual("incomplete", json.load(coverage)["status"])
            self.assertFalse(controller.state["artifacts_verified"])
            self.assertEqual("incomplete", controller.state["artifact_collection_status"])

    def test_warmup_coverage_requires_evidence_of_the_first_container_attempt(self) -> None:
        first = "2026-12-03T10:00:00Z"
        second = "2026-12-03T10:02:00Z"
        third = "2026-12-03T10:04:00Z"

        def pods(restarts: int, current: str, previous: str | None = None) -> dict:
            return {"items": [{"status": {"containerStatuses": [{
                "name": "kafka", "restartCount": restarts, "state": {"running": {"startedAt": current}},
                "lastState": {"terminated": {"startedAt": previous}} if previous else {},
            }]}}]}

        self.assertEqual(first, run_test_module.warmup_broker_start(pods(0, first)))
        self.assertEqual(first, run_test_module.warmup_broker_start(pods(1, second, first)))
        self.assertIsNone(run_test_module.warmup_broker_start(pods(1, second)))
        self.assertIsNone(run_test_module.warmup_broker_start(pods(2, third, second)))
        for scenario in ("missing_startup", "known_startup", "retry_empty_startup"):
            with self.subTest(scenario=scenario), tempfile.TemporaryDirectory() as directory:
                run = Path(directory)
                evidence = run / "warmup-kafka"
                evidence.mkdir()
                (evidence / "pods.json").write_text(json.dumps(pods(2, third, second)))
                startup_snapshot = pods(0, first)
                if scenario == "retry_empty_startup":
                    with patch.object(run_test_module, "kubectl_json", side_effect=[{}, startup_snapshot]) as read_pods:
                        startup_snapshot = run_test_module.warmup_broker_pods()
                    self.assertEqual(2, read_pods.call_count)
                    (evidence / "pods.json").write_text(json.dumps(pods(0, first)))
                if scenario != "missing_startup":
                    (evidence / "startup-pods.json").write_text(json.dumps(startup_snapshot))
                reported_start = second if scenario == "missing_startup" else first
                ended_at = second if scenario == "retry_empty_startup" else "2026-12-03T10:06:00Z"
                (run / "run-status.json").write_text(json.dumps({
                    "warmup_broker_started_at": reported_start, "ended_at": ended_at,
                }))
                start = int(session_module.parse_utc(reported_start).timestamp())
                end = int(session_module.parse_utc(ended_at).timestamp())
                timestamps = [epoch * 1000 for epoch in range(start, end + 1, 15)]
                samples = [{"timestamps": timestamps, "values": [1.0] * len(timestamps)}]
                for metric in ("warmup_broker_cpu", "warmup_broker_memory"):
                    (evidence / f"{metric}.json").write_text(json.dumps(samples))

                if scenario == "missing_startup":
                    with self.assertRaisesRegex(RuntimeError, "Cannot verify the first broker container start"):
                        session_module.SessionController.verify_warmup_metrics(run)
                else:
                    session_module.SessionController.verify_warmup_metrics(run)
                coverage = json.loads((evidence / "metrics-coverage.json").read_text())
                self.assertEqual("incomplete" if scenario == "missing_startup" else "complete", coverage["status"])

    def controller(self, directory: Path) -> object:
        state = {
            "schema_version": 1,
            "phase": "NEW",
            "config": {
                "session_id": "s-20260829-120000-abcdef",
                "aws_environment": "s-1234567890",
                "region": "us-east-1",
            },
            "terraform": {},
            "artifact_bucket": "artifact-bucket",
        }
        return session_module.SessionController(directory, state)

    def test_generated_session_id_is_terraform_and_s3_safe(self) -> None:
        value = session_module.generated_session_id()
        self.assertRegex(value, r"^s-[0-9]{8}-[0-9]{6}-[a-f0-9]{6}$")
        self.assertLessEqual(len(value), 35)

    def test_cost_evidence_uses_active_session_tag_and_preserves_raw_cost_explorer_responses(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state["created_at"] = "2026-10-15T10:15:00Z"
            calls: list[list[str]] = []

            def aws_json(arguments: list[str], **_kwargs: object) -> dict[str, object]:
                calls.append(arguments)
                if arguments[1] == "list-cost-allocation-tags":
                    return {"CostAllocationTags": [{"TagKey": "SessionId", "Type": "User", "Status": "Active"}]}
                return {
                    "ResultsByTime": [{
                        "TimePeriod": {"Start": "2026-10-15", "End": "2026-10-16"},
                        "Groups": [{
                            "Keys": ["Amazon Elastic Compute Cloud - Compute"],
                            "Metrics": {"UnblendedCost": {"Amount": "1.250000", "Unit": "USD"}},
                        }],
                    }],
                }

            with patch.object(controller, "aws_json", side_effect=aws_json):
                evidence = controller.collect_cost_evidence()

            self.assertEqual("available", evidence["status"])
            self.assertEqual("1.250000", evidence["summary"]["total_unblended_cost"])
            self.assertEqual("2026-10-15", evidence["cost_explorer_time_period"]["start"])
            self.assertTrue((Path(directory) / "cost-evidence/cost-allocation-tags.json").is_file())
            self.assertTrue((Path(directory) / "cost-evidence/cost-and-usage.json").is_file())
            cost_call = next(call for call in calls if call[1] == "get-cost-and-usage")
            self.assertIn('"SessionId"', cost_call[cost_call.index("--filter") + 1])
            self.assertIn("s-20260829-120000-abcdef", cost_call[cost_call.index("--filter") + 1])

    def test_cost_evidence_does_not_query_costs_until_session_tag_is_active(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            with patch.object(
                controller,
                "aws_json",
                return_value={"CostAllocationTags": [{"TagKey": "SessionId", "Status": "Inactive"}]},
            ) as aws_json:
                evidence = controller.collect_cost_evidence()

            self.assertEqual("tag_not_active", evidence["status"])
            self.assertIn("not active", evidence["reason"])
            self.assertEqual(1, aws_json.call_count)

    def test_target_watchdog_covers_full_lifecycle_with_one_hour_minimum(self) -> None:
        self.assertEqual(3600, session_module.target_watchdog_seconds({
            "duration_seconds": 1380,
            "consumer_drain_timeout_seconds": 60,
            "telemetry_settle_seconds": 180,
        }))
        self.assertEqual(10080, session_module.target_watchdog_seconds({
            "duration_seconds": 7200,
            "consumer_drain_timeout_seconds": 900,
            "telemetry_settle_seconds": 180,
        }))
        self.assertEqual(12000, session_module.target_watchdog_seconds({
            "duration_seconds": 7200,
            "consumer_drain_timeout_seconds": 900,
            "telemetry_settle_seconds": 180,
        }, configured_floor_seconds=12000))

    def test_hour_aligned_target_watchdog_covers_the_full_wait_to_next_hour(self) -> None:
        self.assertEqual(9240, session_module.target_watchdog_seconds({
            "start_alignment": "utc_hour",
            "minimum_lead_time_seconds": 300,
            "duration_seconds": 3600,
            "consumer_drain_timeout_seconds": 60,
            "telemetry_settle_seconds": 180,
        }))

    def test_aws_alloy_collects_fine_grained_metrics_and_continuous_labeled_logs(self) -> None:
        script = (AWS_ROOT / "runner-assets/bin/create-lab.sh").read_text(encoding="utf-8")
        export_script = (AWS_ROOT / "runner-assets/bin/export-run-artifacts.sh").read_text(encoding="utf-8")
        self.assertGreaterEqual(len(re.findall(r'scrape_interval\s*=\s*"15s"', script)), 4)
        self.assertIn('loki.source.kubernetes "workload_logs"', script)
        self.assertIn('target_label  = "application"', script)
        self.assertIn('target_label  = "pod"', script)
        self.assertIn('target_label  = "container"', script)
        self.assertIn('target_label  = "profile"', script)
        self.assertIn('discovery.relabel "ckc_demo"', script)
        self.assertIn('source_labels = ["__meta_kubernetes_pod_label_ckc_dev_test_run_id"]\n        target_label  = "run_id"', script)
        self.assertIn('discovery.relabel "ckc_kafka_network"', script)
        warmup_stats = script.split('discovery.relabel "warmup_kafka_thread_stats"', 1)[1].split(
            'discovery.kubernetes "ckc_load_test_pods"', 1
        )[0]
        self.assertIn('regex         = "9404"', warmup_stats)
        self.assertIn('target_label  = "pod"', warmup_stats)
        self.assertIn('replacement  = "ckc-warmup-kafka-thread-stats"', warmup_stats)
        self.assertIn('metrics_path = "/prometheus"', warmup_stats)
        self.assertIn('target_label = "role"\n        replacement = "producer"', script)
        self.assertIn('regex = "ckc-app;application"\n        target_label = "role"\n        replacement = "consumer"', script)
        alloy_config = script.split("deploy_observability_agent()", 1)[1].split(
            "deploy_kafka_exporter()", 1
        )[0]
        self.assertNotIn("#", alloy_config)
        self.assertIn(
            'prometheus.scrape "ckc_kafka_network" {\n'
            '      targets = discovery.relabel.ckc_kafka_network.output\n'
            '      scrape_interval = "5s"\n'
            '      scrape_timeout = "4s"',
            script,
        )
        self.assertNotIn('rule { source_labels = ["__meta_kubernetes_pod_container_port_number"];', script)
        self.assertNotIn("; action =", script)
        self.assertNotIn("export-loki.py", export_script)
        self.assertIn("memory: 512Mi", script)
        self.assertIn("memory: 2Gi", script)

    def test_cluster_autoscaler_has_leader_election_lease_permissions(self) -> None:
        script = (AWS_ROOT / "runner-assets/bin/create-lab.sh").read_text(encoding="utf-8")
        self.assertRegex(
            script,
            r'apiGroups: \["coordination\.k8s\.io"\]\s+'
            r'resources: \["leases"\]\s+'
            r'verbs: \["create"\]',
        )
        self.assertRegex(
            script,
            r'apiGroups: \["coordination\.k8s\.io"\]\s+'
            r'resources: \["leases"\]\s+'
            r'resourceNames: \["cluster-autoscaler"\]\s+'
            r'verbs: \["get", "update"\]',
        )

    def test_cluster_autoscaler_has_kubernetes_1_35_resource_capacity_permissions(self) -> None:
        script = (AWS_ROOT / "runner-assets/bin/create-lab.sh").read_text(encoding="utf-8")
        self.assertRegex(
            script,
            r'apiGroups: \["resource\.k8s\.io"\]\s+'
            r'resources: \["resourceclaims", "resourceslices", "deviceclasses"\]\s+'
            r'verbs: \["watch", "list", "get"\]',
        )

    def test_cluster_autoscaler_role_uses_a_bounded_name_prefix(self) -> None:
        terraform = (AWS_ROOT / "assets/terraform/load-lab/main.tf").read_text(encoding="utf-8")
        self.assertIn(
            'name_prefix        = "ckc-ca-${substr(sha256(var.environment), 0, 12)}-"',
            terraform,
        )
        rendered_prefix = "ckc-ca-" + hashlib.sha256(b"s-998561dd7c").hexdigest()[:12] + "-"
        self.assertLessEqual(len(rendered_prefix), 38)

    def test_eks_tooling_uses_the_same_supported_minor_version(self) -> None:
        variables = (AWS_ROOT / "assets/terraform/load-lab/variables.tf").read_text(encoding="utf-8")
        runner_bootstrap = (AWS_ROOT / "terraform/runner/user_data.sh.tftpl").read_text(encoding="utf-8")

        self.assertIn('default     = "1.35"', variables)
        self.assertIn(
            'registry.k8s.io/autoscaling/cluster-autoscaler:v1.35.2',
            variables,
        )
        self.assertIn('https://dl.k8s.io/release/v1.35.0/bin/linux/amd64/kubectl', runner_bootstrap)

    def test_msk_security_group_admits_plaintext_and_tls_listeners(self) -> None:
        terraform = (AWS_ROOT / "assets/terraform/load-lab/main.tf").read_text(encoding="utf-8")
        msk_security_group = terraform.split('resource "aws_security_group" "msk"', 1)[1].split(
            'resource "aws_security_group" "elasticache"', 1
        )[0]
        self.assertIn('from_port   = 9092', msk_security_group)
        self.assertIn('from_port   = 9094', msk_security_group)
        self.assertIn('description = "Kafka TLS from inside the load-lab VPC"', msk_security_group)

    def test_aws_environment_evidence_captures_every_kubernetes_role(self) -> None:
        commands: list[list[str]] = []
        java_commands: list[list[str]] = []

        def kubectl_json(command: list[str]) -> dict[str, object]:
            commands.append(command)
            if command[1] == "version":
                return {"serverVersion": {"gitVersion": "v1.35"}}
            if command[1:4] == ["get", "nodes", "-o"]:
                return {"items": []}
            if any("app.kubernetes.io/instance=" in value for value in command):
                return {"items": []}
            selector = command[command.index("-l") + 1]
            role = re.sub(r"[^a-z]+", "-", selector.lower()).strip("-")
            return {"items": [{"metadata": {"name": f"{role}-pod"}, "spec": {"nodeName": "node-a"}}]}

        def java_version(command: list[str]) -> str:
            java_commands.append(command)
            return "21.0.8"

        with (
            patch.object(run_test_module, "kubectl_json", side_effect=kubectl_json),
            patch.object(run_test_module, "java_version", side_effect=java_version),
        ):
            evidence = run_test_module.environment_evidence(
                {
                    "environment": "aws",
                    "region": "eu-central-1",
                    "cluster_name": "cluster-a",
                    "kafka_mode": "msk",
                    "redis_mode": "elasticache",
                },
                "load-job-a",
            )

        self.assertEqual(
            {"application", "stubs", "alloy", "kafka_exporter", "cluster_autoscaler", "producer"},
            set(evidence["workloads"]),
        )
        self.assertEqual(
            {"application": "21.0.8", "stubs": "21.0.8", "load_generator": "21.0.8"},
            evidence["java"],
        )
        self.assertEqual(3, len(java_commands))
        self.assertTrue(all(command[-2:] == ["java", "-version"] for command in java_commands))
        rendered = [" ".join(command) for command in commands]
        self.assertTrue(any("app.kubernetes.io/name=ckc-demo-stubs" in command for command in rendered))
        self.assertTrue(any("app.kubernetes.io/name=ckc-alloy" in command for command in rendered))
        self.assertTrue(any("app.kubernetes.io/name=ckc-kafka-exporter" in command for command in rendered))
        self.assertTrue(any("app.kubernetes.io/name=cluster-autoscaler" in command for command in rendered))

    def test_java_version_parses_modern_and_legacy_output(self) -> None:
        for output, expected in (
            ("openjdk 21.0.8 2025-07-15 LTS\n", "21.0.8"),
            ('openjdk version "21.0.7" 2025-04-15 LTS\n', "21.0.7"),
        ):
            with patch.object(
                run_test_module.subprocess,
                "run",
                return_value=subprocess.CompletedProcess(["java", "-version"], 0, "", output),
            ):
                self.assertEqual(expected, run_test_module.java_version(["java", "-version"]))

    def test_aws_lab_context_describes_runner_and_cluster_observability(self) -> None:
        script = (AWS_ROOT / "runner-assets/bin/create-lab.sh").read_text(encoding="utf-8")
        runner_outputs = (AWS_ROOT / "terraform/runner/outputs.tf").read_text(encoding="utf-8")
        controller = (AWS_ROOT / "scripts/run-experiment.py").read_text(encoding="utf-8")
        for component in (
            "Grafana Alloy",
            "Kafka exporter",
            "VictoriaMetrics",
            "Loki",
            "Grafana",
            "Fluent Bit",
            "CloudWatch exporter",
            "vmagent",
        ):
            self.assertIn(f'"name": "{component}"', script)
        self.assertIn('"node_type": "${ELASTICACHE_NODE_TYPE}"', script)
        self.assertIn('"engine_version": "${ELASTICACHE_ENGINE_VERSION}"', script)
        self.assertIn('"replicas": 1', script)
        self.assertIn('"cpu": "100m", "memory": "128Mi"', script)
        self.assertIn('"instance_type": "${RUNNER_INSTANCE_TYPE}"', script)
        self.assertIn('"root_volume_gib": ${RUNNER_ROOT_VOLUME_SIZE}', script)
        self.assertIn('"host_roles": ["SSM agent", "orchestration", "artifact staging"]', script)
        self.assertIn('output "instance_type"', runner_outputs)
        self.assertIn('output "root_volume_size"', runner_outputs)
        self.assertIn('lab_outputs["runner_instance_type"]', controller)
        self.assertIn('lab_outputs["runner_root_volume_size"]', controller)

    def test_live_dashboard_is_materialized_for_the_aws_kafka_mode(self) -> None:
        create_script = (AWS_ROOT / "runner-assets/bin/create-lab.sh").read_text(encoding="utf-8")
        sync_script = (AWS_ROOT / "scripts/libexec/sync-runner-assets.sh").read_text(encoding="utf-8")
        user_data = (AWS_ROOT / "terraform/runner/user_data.sh.tftpl").read_text(encoding="utf-8")
        runner_terraform = (AWS_ROOT / "terraform/runner/main.tf").read_text(encoding="utf-8")

        self.assertIn("result_bundle/dashboard.py", create_script)
        self.assertIn("--environment aws", create_script)
        self.assertIn('--kafka-mode "${KAFKA_MODE}"', create_script)
        self.assertIn("result_bundle/dashboard.py", sync_script)
        self.assertIn("--kafka-mode-context-dir /opt/ckc-runner/config", sync_script)
        self.assertNotIn(
            'cp "${REPO_TARGET}/demo/infra/shared/grafana/dashboards/ckc-overview.json"',
            sync_script,
        )
        self.assertIn("systemctl restart ckc-runner-observability.service", sync_script)
        self.assertNotIn("grafana_ckc_overview_dashboard", user_data)
        self.assertNotIn("grafana_dashboard_provider_config", user_data)
        self.assertIn("runner_user_data_bytes_upper_bound <= 16384", runner_terraform)

    def test_runner_grafana_uses_session_scoped_anonymous_access(self) -> None:
        runner_terraform = (AWS_ROOT / "terraform/runner/main.tf").read_text(encoding="utf-8")
        compose = (AWS_ROOT / "terraform/runner/templates/docker-compose.yml.tftpl").read_text(encoding="utf-8")

        self.assertIn('grafana_cookie_name       = "ckc_${replace(var.session_id, "-", "_")}"', runner_terraform)
        self.assertIn("GF_SECURITY_COOKIE_NAME: ${grafana_cookie_name}", compose)
        self.assertIn('GF_AUTH_ANONYMOUS_ENABLED: "true"', compose)
        self.assertIn("GF_AUTH_ANONYMOUS_ORG_ROLE: Editor", compose)
        self.assertIn('GF_AUTH_DISABLE_LOGIN_FORM: "true"', compose)

    def test_aws_cloudwatch_exporter_captures_dependency_capacity(self) -> None:
        script = (AWS_ROOT / "runner-assets/bin/create-lab.sh").read_text(encoding="utf-8")
        outputs = (AWS_ROOT / "assets/terraform/load-lab/outputs.tf").read_text(encoding="utf-8")

        for metric in (
            "CpuUser",
            "CpuSystem",
            "CPUCreditBalance",
            "NetworkProcessorAvgIdlePercent",
            "RequestHandlerAvgIdlePercent",
            "BytesInPerSec",
            "BytesOutPerSec",
            "ProduceTotalTimeMsMean",
            "FetchConsumerTotalTimeMsMean",
            "ProduceThrottleTime",
            "FetchThrottleTime",
            "VolumeReadBytes",
            "VolumeWriteBytes",
            "KafkaDataLogsDiskUsed",
            "UnderReplicatedPartitions",
            "OfflinePartitionsCount",
        ):
            self.assertIn(f"aws_metric_name: {metric}", script)
        for metric in (
            "EngineCPUUtilization",
            "NetworkBytesIn",
            "NetworkBytesOut",
            "CurrConnections",
            "Evictions",
        ):
            self.assertIn(f"aws_metric_name: {metric}", script)
        self.assertIn('"CacheClusterId": ${elasticache_member_clusters}', script)
        self.assertIn('output "elasticache_member_clusters"', outputs)
        self.assertIn('output "elasticache_node_type"', outputs)
        self.assertIn('output "elasticache_engine_version"', outputs)
        self.assertIn("ckc-aws-cloudwatch-exporter", script)
        self.assertIn('enhanced_monitoring    = "PER_BROKER"', (
            AWS_ROOT / "assets/terraform/load-lab/main.tf"
        ).read_text(encoding="utf-8"))

    def test_generated_helm_inputs_and_commands_are_exported_as_lab_evidence(self) -> None:
        create_script = (AWS_ROOT / "runner-assets/bin/create-lab.sh").read_text(encoding="utf-8")
        export_script = (AWS_ROOT / "runner-assets/bin/export-run-artifacts.sh").read_text(encoding="utf-8")
        self.assertIn('HELM_EVIDENCE_DIR="${LAB_EVIDENCE_DIR}/helm"', create_script)
        self.assertIn('KAFKA_VALUES_FILE="${HELM_EVIDENCE_DIR}/kafka-values.yaml"', create_script)
        self.assertIn('REDIS_VALUES_FILE="${HELM_EVIDENCE_DIR}/redis-values.yaml"', create_script)
        self.assertIn("memory: 512Mi", create_script)
        self.assertIn("memory: 1Gi", create_script)
        self.assertIn('"${HELM_EVIDENCE_DIR}/commands.log"', create_script)
        self.assertIn('cp -a "${RUNNER_HOME}/config/lab-evidence"', export_script)

    def test_loki_export_preserves_stream_labels_and_adds_run_id(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            result = Path(directory)
            (result / "run-status.json").write_text(json.dumps({
                "run_id": "run-a",
                "orchestration_started_at": "2026-09-01T06:58:00Z",
                "started_at": "2026-09-01T07:00:00Z",
                "ended_at": "2026-09-01T07:01:00Z",
            }), encoding="utf-8")
            page = [{
                "stream": {"application": "ckc-demo", "namespace": "ckc-app", "pod": "demo-abc"},
                "values": [["1788246000000000000", "hello"]],
            }]
            with patch.object(export_loki_module, "query_range", return_value=page) as query:
                count = export_loki_module.export(result, "http://loki", '{namespace="ckc-app"}', 5000)
            record = json.loads((result / "logs/loki/kubernetes.jsonl").read_text(encoding="utf-8"))
        self.assertEqual(1, count)
        self.assertEqual(export_loki_module.instant_ns("2026-09-01T06:58:00Z"), query.call_args.args[2])
        self.assertEqual("run-a", record["labels"]["run_id"])
        self.assertEqual("ckc-demo", record["labels"]["application"])
        self.assertEqual("demo-abc", record["labels"]["pod"])

    def test_loki_export_reports_missing_required_application_streams(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            result = Path(directory)
            source = result / "logs/loki/kubernetes.jsonl"
            source.parent.mkdir(parents=True)
            source.write_text(json.dumps({
                "ts": "1", "labels": {"application": "ckc-load-test"}, "line": "started",
            }) + "\n", encoding="utf-8")
            coverage = export_loki_module.validate_applications(
                result, ["ckc-demo", "ckc-demo-stubs", "ckc-load-test"]
            )

            persisted = json.loads((result / "logs/loki/coverage.json").read_text(encoding="utf-8"))

        self.assertEqual("FAIL", coverage["status"])
        self.assertEqual(["ckc-demo", "ckc-demo-stubs"], coverage["missing_applications"])
        self.assertEqual({"ckc-load-test": 1}, persisted["records_by_application"])

    def test_archived_log_timestamps_preserve_kubectl_nanoseconds(self) -> None:
        parse = finalize_result_module.line_timestamp_ns
        self.assertEqual(1796375875855665981, parse("2026-12-04T09:17:55.855665981Z broker started"))
        self.assertEqual(1796375875855000000, parse("2026-12-04T09:17:55.855Z broker started"))
        self.assertEqual(1796375875000000000, parse("2026-12-04T09:17:55Z broker started"))

    def test_archived_file_logs_have_filterable_loki_labels(self) -> None:
        labels = finalize_result_module.log_labels(
            Path("/tmp/logs/ckc-app-ckc-demo-abc.log"), Path("/tmp/logs"), "run-a"
        )
        self.assertEqual("ckc-demo", labels["application"])
        self.assertEqual("ckc-demo-abc", labels["pod"])
        self.assertEqual("demo", labels["container"])

    def test_aws_runner_consumes_shared_plan_without_compound_aws_profile(self) -> None:
        deployment = {
            "profile": "ckc",
            "values": {
                "replicaCount": 3,
                "env": {"processingDispatcherType": "FIXED", "workerDispatcherThreads": 1},
                "resources": {"requests": {"cpu": "500m"}},
                "lab": {"kafkaTopics": [{"name": "order.events.v1", "partitions": 12}]},
            },
            "run_plan": {"profile": "ckc", "replica_count": 3, "topics": []},
        }
        metadata = run_test_module.normalized_application_metadata(deployment)
        self.assertEqual("ckc", metadata["profile"])
        self.assertEqual(3, metadata["replica_count"])
        self.assertEqual(1, metadata["worker_dispatcher_threads"])

    def test_aws_runner_uses_internal_lab_stub_settings_contract(self) -> None:
        definition_path = REPO_ROOT / "demo/infra/experiments/aws-smoke.yaml"
        experiment = yaml.safe_load(definition_path.read_text(encoding="utf-8"))
        definition = {"stubs": experiment["workload"]["stubs"]}
        settings = run_test_module.normalized_stub_settings(REPO_ROOT, definition, definition_path)

        self.assertEqual(0, settings["errorRatePercent"])
        self.assertEqual(20, settings["eta"]["percentiles"]["p90"])
        self.assertEqual(80, settings["flavour"]["percentiles"]["p99"])

    def test_aws_runner_refuses_to_silently_skip_chaos_steps(self) -> None:
        definition_path = REPO_ROOT / "demo/infra/experiments/aws-smoke.yaml"
        definition = {"chaos_steps": [{"at": "1s", "type": "pod_delete"}]}

        with self.assertRaisesRegex(ValueError, "AWS chaos execution is not implemented yet"):
            run_test_module.validate_aws_chaos_capabilities(definition, definition_path)

    def test_new_state_materializes_shared_aws_experiment_targets(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(
                experiment="demo/infra/experiments/aws-smoke.yaml",
                experiment_id=None,
                max_session_hours=12,
                region="eu-central-1",
                owner="tester",
                image_environment="dev",
                lab_profile=None,
                test_timeout_seconds=1800,
            )
            state = session_module.new_state(args, "s-20260829-120000-abcdef", Path(directory))
            target = state["config"]["targets"][0]
            definition = Path(target["local_definition"])
            self.assertTrue(definition.is_file())

        self.assertEqual("experiment", state["config"]["mode"])
        self.assertNotIn("lab_profile", state["config"])
        self.assertEqual("ckc", target["profile"])
        self.assertTrue(target["remote_definition"].endswith("/ckc/resolved-test.yaml"))
        self.assertEqual(1, target["replicas"])
        self.assertEqual(10, target["base_tps"])
        self.assertEqual(80, target["duration_seconds"])
        self.assertEqual(80, state["config"]["expected_duration_seconds"])
        self.assertEqual({
            "implementation": "apache-kafka",
            "topology": "cluster",
            "brokers": 3,
            "replication_factor": 3,
            "mode": "kubernetes",
        }, state["config"]["kafka"])

    def test_aws_warms_new_kafka_once_with_notification(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state["config"].update({
                "experiment_name": "comparison",
                "kafka": {"replication_factor": 3},
            })
            with patch.object(controller, "notify") as notify, patch.object(controller, "ssm") as ssm:
                controller.warm_kafka()

        notify.assert_called_once()
        self.assertEqual("kafka_warmup_started", notify.call_args.args[0])
        command = ssm.call_args.args[0]
        self.assertIn("demo/infra/shared/kafka_warmup/run.py", command)
        self.assertIn("'--backend', 'kubernetes'", command)
        self.assertNotIn("--grafana-url", command)
        self.assertNotIn("find /opt/ckc-runner/prometheus -mindepth 1 -delete", command)
        self.assertNotIn("docker stop", command)
        self.assertIn("curl -fsS http://127.0.0.1:8428/health", command)
        self.assertNotIn("warmup_completed", command)
        self.assertEqual("completed", controller.state["kafka_warmup"]["status"])

    def test_aws_notifies_when_target_execution_starts(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state["config"].update({
                "experiment_name": "sizing",
                "targets": [{
                    "id": "ckc", "name": "ckc.fixed-12", "profile": "ckc",
                    "run_id": "run-ckc", "remote_definition": "/tmp/test.yaml",
                    "replicas": 12, "duration_seconds": 1200, "audit_log_enabled": False,
                }],
                "test_timeout_seconds": 1800,
            })
            with (
                patch.object(controller, "notify") as notify,
                patch.object(controller, "ssm", return_value={"Status": "Success"}) as ssm,
                patch.object(controller, "sync_target_telemetry_stream", return_value={"chunks": 2, "bytes": 42}),
            ):
                controller.execute_test()

        self.assertEqual("target_generator_preparing", notify.call_args_list[0].args[0])
        self.assertEqual(12, notify.call_args_list[0].args[1]["replicas"])
        self.assertEqual(1200, notify.call_args_list[0].args[1]["expected_duration_seconds"])
        self.assertEqual("target_workload_finished", notify.call_args_list[1].args[0])
        self.assertEqual("Success", notify.call_args_list[1].args[1]["status"])
        self.assertEqual("measurements_finished", notify.call_args_list[2].args[0])
        workload_call = next(call for call in ssm.call_args_list if "run AWS experiment workload" in call.args[1])
        self.assertEqual(3600, workload_call.args[2])

    def test_target_progress_reports_only_a_long_active_consumer_drain(self) -> None:
        progress = session_module.TargetRunProgress()
        active_output = "\n".join([
            'CKC_RUN_PHASE {"phase":"workload_finished","timestamp":"1970-01-01T00:01:40Z"}',
            'CKC_RUN_PHASE {"lag":1875,"phase":"consumer_drain_started","timestamp":"1970-01-01T00:01:40Z"}',
        ])

        self.assertEqual(
            [{"event": "workload_finished"}],
            progress.observe(active_output, now=120),
        )
        self.assertEqual(
            [{"event": "consumer_drain_waiting", "elapsed_seconds": 31.0, "lag": 1875}],
            progress.observe(active_output, now=131),
        )
        finished_output = active_output + (
            '\nCKC_RUN_PHASE {"lag":0,"phase":"consumer_drain_finished",'
            '"status":"DRAINED","timestamp":"1970-01-01T00:02:15Z"}'
        )
        self.assertEqual([], progress.observe(finished_output, now=140))

    def test_target_progress_reports_the_resolved_aligned_start_once(self) -> None:
        progress = session_module.TargetRunProgress()
        output = (
            'CKC_RUN_PHASE {"phase":"target_waiting_for_start",'
            '"scheduled_start":"2026-10-18T08:00:00Z","wait_seconds":2741}'
        )

        self.assertEqual([{
            "event": "target_waiting_for_start",
            "scheduled_start": "2026-10-18T08:00:00Z",
            "wait_seconds": 2741,
        }], progress.observe(output))
        self.assertEqual([], progress.observe(output))

    def test_target_progress_reports_actual_target_start_once(self) -> None:
        progress = session_module.TargetRunProgress()
        output = (
            'CKC_RUN_PHASE {"phase":"target_started",'
            '"scheduled_start":"2026-10-18T08:00:00Z"}'
        )

        self.assertEqual([{
            "event": "target_started",
            "scheduled_start": "2026-10-18T08:00:00Z",
        }], progress.observe(output))
        self.assertEqual([], progress.observe(output))

    def test_aligned_load_job_deadline_includes_the_actual_wait_to_the_hour(self) -> None:
        now = datetime(2026, 10, 18, 18, 16, 48, tzinfo=timezone.utc)
        scheduled = run_test_module.scheduled_start_at(now, "utc_hour", 300)

        self.assertEqual(datetime(2026, 10, 18, 19, 0, tzinfo=timezone.utc), scheduled)
        self.assertEqual(2592, run_test_module.scheduled_wait_seconds(scheduled, now))
        self.assertEqual(
            6312,
            run_test_module.load_job_deadline_seconds(scheduled, now, 3600, 120),
        )

    def test_configure_stubs_forwards_the_declared_service_port(self) -> None:
        class Response:
            def __enter__(self) -> "Response":
                return self

            def __exit__(self, *_args: object) -> None:
                return None

        with tempfile.TemporaryDirectory() as directory:
            process = SimpleNamespace(
                poll=lambda: None,
                terminate=lambda: None,
                wait=lambda **_kwargs: None,
            )
            with (
                patch.object(run_test_module.subprocess, "Popen", return_value=process) as popen,
                patch.object(run_test_module.urllib.request, "urlopen", return_value=Response()),
            ):
                run_test_module.configure_stubs({"errorRatePercent": 0}, Path(directory) / "stubs.log")

        self.assertEqual(
            f"18081:{run_test_module.STUB_SERVICE_PORT}",
            popen.call_args.args[0][5],
        )

    def test_runner_phase_events_are_mirrored_to_the_dedicated_progress_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            progress_file = Path(directory) / "phases.jsonl"
            with (
                patch.dict(run_test_module.os.environ, {"CKC_RUN_PHASE_FILE": str(progress_file)}),
                redirect_stdout(io.StringIO()),
            ):
                run_test_module.emit_run_phase("workload_finished", run_id="run-ckc")

            line = progress_file.read_text(encoding="utf-8").strip()

        self.assertTrue(line.startswith("CKC_RUN_PHASE "))
        self.assertEqual("workload_finished", json.loads(line.split(" ", 1)[1])["phase"])

    def test_runner_phase_hook_publishes_each_updated_progress_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            progress_file = Path(directory) / "phases.jsonl"
            with (
                patch.dict(run_test_module.os.environ, {
                    "CKC_RUN_PHASE_FILE": str(progress_file),
                    "CKC_RUN_PHASE_HOOK": "/opt/bin/publish-phases",
                }),
                patch.object(
                    run_test_module.subprocess,
                    "run",
                    return_value=SimpleNamespace(returncode=0),
                ) as run_hook,
                redirect_stdout(io.StringIO()),
            ):
                run_test_module.emit_run_phase("workload_finished", run_id="run-ckc")

        run_hook.assert_called_once_with(["/opt/bin/publish-phases"], text=True, check=False)

    def test_aws_reads_live_target_progress_from_s3_while_ssm_is_running(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state["config"].update({
                "experiment_name": "sizing",
                "targets": [{
                    "id": "ckc", "name": "ckc.fixed-12", "profile": "ckc",
                    "run_id": "run-ckc", "remote_definition": "/tmp/test.yaml",
                    "replicas": 12, "duration_seconds": 1200, "audit_log_enabled": False,
                }],
                "test_timeout_seconds": 1800,
            })

            def ssm(command: str, comment: str, *_args: object, **kwargs: object) -> dict[str, str]:
                if "run AWS experiment workload" in comment:
                    self.assertIn("publish-run-phases.sh", command)
                    self.assertIn("s3://artifact-bucket/sessions/s-20260829-120000-abcdef/progress/run-ckc.jsonl", command)
                    kwargs["progress"]({"Status": "InProgress"})
                return {"Status": "Success"}

            with (
                patch.object(controller, "notify") as notify,
                patch.object(controller, "ssm", side_effect=ssm),
                patch.object(
                    controller,
                    "read_target_phase_events",
                    return_value='CKC_RUN_PHASE {"phase":"workload_finished","timestamp":"2026-10-01T08:57:00Z"}',
                ),
                patch.object(controller, "sync_target_telemetry_stream", return_value={"chunks": 2, "bytes": 42}),
            ):
                controller.execute_test()

        events = [call.args[0] for call in notify.call_args_list]
        self.assertEqual(1, events.count("target_workload_finished"))

    def test_aws_notifies_when_audit_finalization_exceeds_thirty_seconds(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state["artifact_bucket"] = "audit-bucket"
            controller.state["config"].update({
                "experiment_name": "sizing",
                "targets": [{
                    "id": "ckc", "name": "ckc.fixed-12", "profile": "ckc",
                    "run_id": "run-ckc", "remote_definition": "/tmp/test.yaml",
                    "replicas": 12, "duration_seconds": 1200, "audit_log_enabled": True,
                }],
                "test_timeout_seconds": 1800,
            })

            def ssm(_command: str, comment: str, *_args: object, **kwargs: object) -> dict[str, str]:
                if "finalize AWS audit stream" in comment:
                    kwargs["progress"]({"Status": "InProgress"})
                return {"Status": "Success"}

            with (
                patch.object(controller, "notify") as notify,
                patch.object(controller, "ssm", side_effect=ssm),
                patch.object(controller, "sync_target_audit_stream", return_value={"chunks": 3, "bytes": 42}),
                patch.object(controller, "sync_target_telemetry_stream", return_value={"chunks": 2, "bytes": 42}),
                patch.object(session_module.time, "monotonic", side_effect=[0.0, 1.0, 2.0, 33.0]),
            ):
                controller.execute_test()

        self.assertIn("target_audit_waiting", [call.args[0] for call in notify.call_args_list])

    def test_aws_streams_and_prefetches_audit_while_target_runs(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state["artifact_bucket"] = "audit-bucket"
            controller.state["config"].update({
                "experiment_name": "sizing",
                "targets": [{
                    "id": "ckc", "name": "ckc.fixed-12", "profile": "ckc",
                    "run_id": "run-ckc", "remote_definition": "/tmp/test.yaml",
                    "replicas": 12, "duration_seconds": 1200, "audit_log_enabled": True,
                }],
                "test_timeout_seconds": 1800,
            })
            with (
                patch.object(controller, "notify"),
                patch.object(controller, "ssm", return_value={"Status": "Success"}) as ssm,
                patch.object(
                    controller, "sync_target_audit_stream", return_value={"chunks": 3, "bytes": 42}
                ) as sync,
                patch.object(
                    controller, "sync_target_telemetry_stream", return_value={"chunks": 2, "bytes": 21}
                ) as telemetry_sync,
            ):
                controller.execute_test()

        self.assertEqual(5, ssm.call_count)
        commands = [call.args[0] for call in ssm.call_args_list]
        configure = next(command for command in commands if "configure-audit-stream.sh" in command)
        execute = next(command for command in commands if "run-test.sh" in command)
        finalize = next(command for command in commands if "finalize-audit-stream.sh" in command)
        self.assertIn("configure-audit-stream.sh", configure)
        self.assertTrue(any("configure-telemetry-stream.sh" in command for command in commands))
        self.assertIn("s3://", f"s3://{controller.state['artifact_bucket']}")
        self.assertNotIn("finalize-audit-stream.sh", execute)
        self.assertIn("finalize-audit-stream.sh", finalize)
        self.assertTrue(any("finalize-telemetry-stream.sh" in command for command in commands))
        self.assertGreaterEqual(sync.call_count, 1)
        self.assertGreaterEqual(telemetry_sync.call_count, 1)
        self.assertEqual(3, controller.state["audit_prefetch"]["ckc"]["chunks"])
        self.assertEqual(2, controller.state["telemetry_prefetch"]["ckc"]["chunks"])

    def test_workload_completion_is_not_hidden_by_audit_finalization_failure(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state["artifact_bucket"] = "audit-bucket"
            controller.state["config"].update({
                "experiment_name": "sizing",
                "targets": [{
                    "id": "ckc", "name": "ckc.fixed-12", "profile": "ckc",
                    "run_id": "run-ckc", "remote_definition": "/tmp/test.yaml",
                    "replicas": 12, "duration_seconds": 1200, "audit_log_enabled": True,
                }],
                "test_timeout_seconds": 1800,
            })
            with (
                patch.object(controller, "notify") as notify,
                patch.object(controller, "ssm", side_effect=[
                    {"Status": "Success"}, {"Status": "Success"}, {"Status": "Success"},
                    {"Status": "Failed"}, {"Status": "Success"},
                ]),
                patch.object(controller, "sync_target_audit_stream", return_value={"chunks": 3, "bytes": 42}),
                patch.object(controller, "sync_target_telemetry_stream", return_value={"chunks": 2, "bytes": 42}),
            ):
                with self.assertRaisesRegex(session_module.CommandError, "target 'ckc.fixed-12' failed"):
                    controller.execute_test()

        self.assertEqual(
            ["target_generator_preparing", "target_workload_finished"],
            [call.args[0] for call in notify.call_args_list],
        )
        self.assertEqual("Success", notify.call_args_list[1].args[1]["status"])

    def test_streamed_audit_marker_verifies_size_and_etag(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state["artifact_bucket"] = "audit-bucket"
            target = {"id": "ckc", "run_id": "run-ckc", "audit_log_enabled": True}
            chunks = Path(directory) / "audit-prefetch/run-ckc"
            chunks.mkdir(parents=True)
            payload = b"compressed-audit"
            name = "audit-20260930T100000-example.log.gz"
            (chunks / name).write_bytes(payload)
            (chunks / "STREAM_COMPLETE.json").write_text(json.dumps({
                "schema_version": 1,
                "s3_prefix": controller.audit_stream_prefix(target),
                "chunks": [{
                    "name": name,
                    "size": len(payload),
                    "etag": hashlib.md5(payload, usedforsecurity=False).hexdigest(),
                }],
            }), encoding="utf-8")
            with patch.object(controller, "sync_target_audit_stream", return_value={"chunks": 1, "bytes": len(payload)}):
                controller.materialize_target_audit_stream(target, Path(directory) / "result")
            self.assertEqual(payload, (Path(directory) / "result/audit/chunks" / name).read_bytes())
            (chunks / name).write_bytes(b"x" * len(payload))
            with self.assertRaisesRegex(RuntimeError, "checksum mismatch"):
                with patch.object(controller, "sync_target_audit_stream", return_value={"chunks": 1, "bytes": 7}):
                    controller.materialize_target_audit_stream(target, Path(directory) / "result")

    def test_target_prefetch_pruning_removes_only_the_selected_run(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            controller = self.controller(root)
            for cache_name in ("audit-prefetch", "telemetry-prefetch"):
                selected = root / cache_name / "run-selected"
                sibling = root / cache_name / "run-sibling"
                selected.mkdir(parents=True)
                sibling.mkdir(parents=True)
                (selected / "chunk").write_text("selected", encoding="utf-8")
                (sibling / "chunk").write_text("sibling", encoding="utf-8")

            controller.prune_target_prefetch({"id": "selected", "run_id": "run-selected"})

            for cache_name in ("audit-prefetch", "telemetry-prefetch"):
                self.assertFalse((root / cache_name / "run-selected").exists())
                self.assertTrue((root / cache_name / "run-sibling/chunk").is_file())
            self.assertEqual(
                2,
                len(controller.state["prefetch_pruned"]["selected"]["paths"]),
            )

    def test_runner_audit_stream_uses_only_immutable_gzip_chunks(self) -> None:
        configure = (AWS_ROOT / "runner-assets/bin/configure-audit-stream.sh").read_text(encoding="utf-8")
        finalize = (AWS_ROOT / "runner-assets/bin/finalize-audit-stream.sh").read_text(encoding="utf-8")
        export = (AWS_ROOT / "runner-assets/bin/export-run-artifacts.sh").read_text(encoding="utf-8")
        bootstrap = (AWS_ROOT / "terraform/runner/user_data.sh.tftpl").read_text(encoding="utf-8")
        self.assertIn("upload_timeout: 1m", configure)
        self.assertIn("use_put_object: on", configure)
        self.assertIn("compression: gzip", configure)
        self.assertIn("$UUID.log.gz", configure)
        self.assertIn("s3_key_format: '/${PREFIX}/", configure)
        self.assertIn("aws s3api put-object", configure)
        self.assertIn('${PREFIX}/WRITE_PROBE', configure)
        self.assertIn('WRITE_PROBE="$(mktemp)"', configure)
        self.assertIn('--body "${WRITE_PROBE}"', configure)
        self.assertNotIn("--body /dev/null", configure)
        self.assertIn("state_after", configure)
        self.assertNotIn("name: file", configure)
        self.assertNotIn("file: audit.log", configure)
        self.assertIn('--prefix "${PREFIX}/"', finalize)
        self.assertIn('s3://${BUCKET}/${PREFIX}/STREAM_COMPLETE.json', finalize)
        self.assertIn("STREAM_COMPLETE.json", finalize)
        self.assertNotIn("streamed-to-s3", export)
        self.assertNotIn("AUDIT_SOURCE", export)
        self.assertNotIn("gzip -c", export)
        self.assertIn("- name: null", bootstrap)
        self.assertNotIn("file: audit.log", bootstrap)

    def test_runner_telemetry_stream_exports_bounded_native_and_loki_windows(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            loki = root / "loki.jsonl.gz"
            metrics = root / "metrics.bin"
            target_selector = '{run_id="run-a"}'
            stubs_selector = '{run_id="shared",application="ckc-demo-stubs"}'
            target_page = [{
                "stream": {"application": "ckc-demo", "run_id": "run-a"},
                "values": [["5000000001", "target started"]],
            }]
            stubs_page = [{
                "stream": {"application": "ckc-demo-stubs", "run_id": "shared"},
                "values": [["1000000001", "stubs started"]],
            }]
            with patch.object(stream_telemetry_module, "query_loki", side_effect=[target_page, stubs_page]) as query:
                count = stream_telemetry_module.export_loki(
                    loki, "http://loki", {target_selector: 5, stubs_selector: 1}, 61,
                )
            with patch.object(
                stream_telemetry_module.urllib.request,
                "urlopen",
                return_value=io.BytesIO(b"native-metrics"),
            ) as urlopen:
                stream_telemetry_module.export_metrics(metrics, "http://metrics", 1, 61)

            with gzip.open(loki, "rt", encoding="utf-8") as source:
                records = [json.loads(line) for line in source]
            metrics_payload = metrics.read_bytes()

        self.assertEqual(2, count)
        self.assertEqual(
            [("shared", "stubs started"), ("run-a", "target started")],
            [(record["labels"]["run_id"], record["line"]) for record in records],
        )
        self.assertEqual(
            [
                ("http://loki", target_selector, 5_000_000_000, 60_999_999_999),
                ("http://loki", stubs_selector, 1_000_000_000, 60_999_999_999),
            ],
            [call.args for call in query.call_args_list],
        )
        request = urlopen.call_args.args[0]
        self.assertIn("/api/v1/export/native?", request.full_url)
        self.assertIn("match%5B%5D=", request.full_url)
        self.assertEqual(b"native-metrics", metrics_payload)

    def test_later_target_backfills_shared_stub_history_once(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            state_dir = Path(directory)
            stop = state_dir / "STOP"
            stop.touch()
            os.utime(stop, (140, 140))
            args = SimpleNamespace(
                state_dir=state_dir,
                session_start=10,
                bucket="bucket",
                prefix="telemetry/run-later",
                region="us-east-1",
                run_id="run-later",
            )
            chunks = [[{"name": "loki-70-130.jsonl.gz"}], [{"name": "loki-130-140.jsonl.gz"}]]
            with (
                patch.object(stream_telemetry_module.time, "time", return_value=100),
                patch.object(stream_telemetry_module, "aws_upload"),
                patch.object(stream_telemetry_module, "upload_window", side_effect=chunks) as export,
            ):
                stream_telemetry_module.run(args)

        self.assertEqual(
            [(70, 130, 10), (130, 140, 130)],
            [(*call.args[2:], call.kwargs["shared_start_seconds"]) for call in export.call_args_list],
        )

    def test_streamed_telemetry_materializes_loki_and_native_metrics(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state["artifact_bucket"] = "artifact-bucket"
            target = {"id": "ckc", "run_id": "run-ckc"}
            root = Path(directory) / "telemetry-prefetch/run-ckc"
            (root / "loki").mkdir(parents=True)
            (root / "metrics").mkdir(parents=True)
            loki = root / "loki/loki-1-61.jsonl.gz"
            with gzip.open(loki, "wt", encoding="utf-8") as output:
                for index, application in enumerate(("ckc-demo", "ckc-demo-stubs", "ckc-load-test"), start=2):
                    output.write(json.dumps({
                        "ts": str(index), "labels": {"application": application}, "line": "ready",
                    }) + "\n")
            metrics = root / "metrics/victoriametrics-1-61.bin"
            metrics.write_bytes(b"native")

            def entry(stream: str, path: Path) -> dict[str, object]:
                return {
                    "stream": stream,
                    "name": path.name,
                    "size": path.stat().st_size,
                    "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                }

            (root / "STREAM_COMPLETE.json").write_text(json.dumps({
                "schema_version": 1,
                "s3_prefix": controller.telemetry_stream_prefix(target),
                "chunks": [entry("loki", loki), entry("metrics", metrics)],
            }), encoding="utf-8")
            result = Path(directory) / "result"
            with patch.object(
                controller, "sync_target_telemetry_stream", return_value={"chunks": 2, "bytes": 12},
            ):
                controller.materialize_target_telemetry_stream(target, result)

            exported = [
                json.loads(line)
                for line in (result / "logs/loki/kubernetes.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            native = result / "metrics/victoriametrics-native/victoriametrics-1-61.bin"
            native_payload = native.read_bytes()
            marker_exists = (result / "logs/loki/chunks/STREAM_COMPLETE.json").is_file()

        self.assertEqual(3, len(exported))
        self.assertTrue(all(record["line"] == "ready" for record in exported))
        self.assertEqual(b"native", native_payload)
        self.assertTrue(marker_exists)

    def test_final_artifact_export_does_not_requery_full_loki_range(self) -> None:
        export = (AWS_ROOT / "runner-assets/bin/export-run-artifacts.sh").read_text(encoding="utf-8")
        configure = (AWS_ROOT / "runner-assets/bin/configure-telemetry-stream.sh").read_text(encoding="utf-8")
        finalize = (AWS_ROOT / "runner-assets/bin/finalize-telemetry-stream.sh").read_text(encoding="utf-8")
        self.assertNotIn("export-loki.py", export)
        self.assertIn("stream-telemetry.py", configure)
        self.assertIn('touch "${STATE_DIR}/STOP"', finalize)
        streamer = (AWS_ROOT / "runner-assets/bin/stream-telemetry.py").read_text()
        self.assertIn("stop_path.stat().st_mtime", streamer)
        self.assertIn("closed_until - cursor < WINDOW_SECONDS", streamer)
        materializer = (AWS_ROOT / "scripts/run-experiment.py").read_text()
        self.assertIn('metrics_archive = result_dir / "metrics/victoriametrics-data.tar.gz"', materializer)
        self.assertEqual(
            [{"name": "loki-10-20.jsonl.gz"}],
            stream_telemetry_module.entries_through([
                {"name": "loki-10-20.jsonl.gz"},
                {"name": "victoriametrics-20-31.bin"},
            ], 30),
        )
        self.assertIn('"${STATE_DIR}/COMPLETE"', finalize)

    def test_failed_runner_export_still_materializes_prefetched_streams(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state.update({
                "artifact_bucket": "artifact-bucket",
                "target_results": [{"id": "ckc", "name": "ckc", "run_id": "run-ckc"}],
            })
            controller.state["config"].update({
                "experiment_name": "streaming",
                "targets": [{"id": "ckc", "name": "ckc", "run_id": "run-ckc"}],
            })
            with (
                patch.object(controller, "notify"),
                patch.object(controller, "phase"),
                patch.object(controller, "ssm", return_value={"Status": "Failed"}),
                patch.object(controller, "run"),
                patch.object(controller, "materialize_target_audit_stream") as audit,
                patch.object(controller, "materialize_target_telemetry_stream") as telemetry,
            ):
                with self.assertRaisesRegex(session_module.CommandError, "runner artifact export: Failed"):
                    controller.collect()

        audit.assert_called_once()
        telemetry.assert_called_once()
        self.assertFalse(controller.state["artifacts_verified"])
        self.assertIn("ckc", controller.state["local_result_dirs"])

    def test_audit_prefetch_uses_the_object_key_returned_by_s3(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state["artifact_bucket"] = "audit-bucket"
            target = {"id": "ckc", "run_id": "run-ckc"}
            with patch.object(controller, "run") as run:
                controller.sync_target_audit_stream(target)

        command = run.call_args.args[0]
        self.assertEqual(
            "s3://audit-bucket/sessions/s-20260829-120000-abcdef/result/runs/run-ckc/audit/streaming/",
            command[3],
        )

    def test_missing_stream_marker_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state["artifact_bucket"] = "audit-bucket"
            target = {"id": "ckc", "run_id": "run-ckc", "audit_log_enabled": True}
            result = Path(directory) / "result"
            with self.assertRaisesRegex(RuntimeError, "stream marker is missing"):
                with patch.object(controller, "sync_target_audit_stream", return_value={"chunks": 0, "bytes": 0}):
                    controller.materialize_target_audit_stream(target, result)

    def test_runner_asset_bundle_contains_shared_warmup(self) -> None:
        sync_script = (AWS_ROOT / "scripts/libexec/sync-runner-assets.sh").read_text(encoding="utf-8")
        self.assertIn("demo/infra/shared/kafka_warmup", sync_script)

    def test_new_state_rejects_unsafe_session_name(self) -> None:
        base = SimpleNamespace(
            experiment="demo/infra/experiments/aws-smoke.yaml",
            experiment_id=None,
            max_session_hours=12,
            region="eu-central-1",
            owner="tester",
            image_environment="dev",
            lab_profile="default",
            test_timeout_seconds=1800,
        )
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(ValueError, "session-id"):
                session_module.new_state(base, "x", Path(directory))

    def test_new_state_uses_canonical_environment(self) -> None:
        args = SimpleNamespace(
            experiment="demo/infra/shared/experiment_orchestration/examples/portable-smoke.yaml",
            experiment_id=None,
            max_session_hours=12,
            region="us-east-1",
            owner="tester",
            image_environment="dev",
            lab_profile=None,
            test_timeout_seconds=1800,
        )
        with tempfile.TemporaryDirectory() as directory:
            state = session_module.new_state(args, "safe-session", Path(directory))

        config = state["config"]
        self.assertEqual("eu-central-1", config["region"])
        self.assertEqual(["m7i.large"], config["terraform_lab_inputs"]["node_instance_types"])
        self.assertEqual(2000, config["latency_limits"]["order.events.v1"])

    def test_new_state_exposes_concrete_aws_resource_types_for_notifications(self) -> None:
        args = SimpleNamespace(
            experiment="demo/infra/experiments/aws-ckc-msk-sizing-50k.yaml",
            experiment_id=None,
            max_session_hours=12,
            region="eu-central-1",
            owner="tester",
            image_environment="dev",
            lab_profile=None,
            test_timeout_seconds=3600,
        )
        with tempfile.TemporaryDirectory() as directory:
            state = session_module.new_state(args, "safe-session", Path(directory))

        config = state["config"]
        self.assertEqual("kafka.m7g.large", config["kafka"]["instance_type"])
        self.assertEqual({
            "implementation": "Amazon ElastiCache",
            "mode": "elasticache",
            "node_type": "cache.r7g.large",
            "nodes": 2,
        }, config["redis"])
        self.assertEqual({"instance_types": ["m7i.xlarge"], "nodes": 8}, config["eks"])
        self.assertEqual(3600, config["target_watchdog_floor_seconds"])
        self.assertEqual(60, config["targets"][0]["consumer_drain_timeout_seconds"])
        self.assertEqual(180, config["targets"][0]["telemetry_settle_seconds"])
        self.assertEqual(3600, config["targets"][0]["watchdog_seconds"])

    def test_spring_sizing_state_uses_independent_larger_msk_lab(self) -> None:
        args = SimpleNamespace(
            experiment="demo/infra/experiments/aws-spring-msk-sizing-50k.yaml",
            experiment_id=None,
            max_session_hours=12,
            region="eu-central-1",
            owner="tester",
            image_environment="dev",
            lab_profile=None,
            test_timeout_seconds=3600,
        )
        with tempfile.TemporaryDirectory() as directory:
            state = session_module.new_state(args, "safe-session", Path(directory))

        config = state["config"]
        self.assertEqual("aws-spring-msk-sizing-50k", config["experiment_id"])
        self.assertEqual("kafka.m7g.xlarge", config["kafka"]["instance_type"])
        self.assertEqual(["spring-kafka.fixed-12"], [target["name"] for target in config["targets"]])

    def test_autoscaling_state_exposes_dedicated_node_groups(self) -> None:
        args = SimpleNamespace(
            experiment="demo/infra/experiments/aws-ckc-hpa-50k-ramp.yaml",
            experiment_id=None,
            max_session_hours=12,
            region="eu-central-1",
            owner="tester",
            image_environment="dev",
            lab_profile=None,
            test_timeout_seconds=5400,
        )
        with tempfile.TemporaryDirectory() as directory:
            state = session_module.new_state(args, "safe-session", Path(directory))

        config = state["config"]
        self.assertEqual(["ckc.hpa-1-12"], [target["name"] for target in config["targets"]])
        self.assertEqual("kafka.t3.small", config["kafka"]["instance_type"])
        self.assertEqual({
            "node_groups": {
                "support": {
                    "instance_types": ["m7i.xlarge"],
                    "desired_size": 2,
                    "min_size": 2,
                    "max_size": 2,
                    "disk_size_gib": 100,
                },
                "application": {
                    "instance_types": ["m7i.large"],
                    "desired_size": 1,
                    "min_size": 1,
                    "max_size": 8,
                    "disk_size_gib": 100,
                },
            }
        }, config["eks"])
        self.assertTrue(config["terraform_lab_inputs"]["dedicated_node_groups"])
        self.assertEqual(8, config["terraform_lab_inputs"]["application_node_max_size"])

    def test_spring_autoscaling_state_exposes_independent_topic_target(self) -> None:
        args = SimpleNamespace(
            experiment="demo/infra/experiments/aws-spring-keda-50k-ramp.yaml",
            experiment_id=None,
            max_session_hours=12,
            region="eu-central-1",
            owner="tester",
            image_environment="dev",
            lab_profile=None,
            test_timeout_seconds=5400,
        )
        with tempfile.TemporaryDirectory() as directory:
            state = session_module.new_state(args, "safe-session", Path(directory))

        config = state["config"]
        self.assertEqual(
            ["spring-kafka.per-topic-keda-1-5"],
            [target["name"] for target in config["targets"]],
        )
        self.assertEqual("kafka.m7g.xlarge", config["kafka"]["instance_type"])
        self.assertEqual(8, config["eks"]["node_groups"]["application"]["max_size"])
        self.assertEqual(3000, config["targets"][0]["duration_seconds"])

    def test_hourly_tls_qualification_materializes_spring_then_ckc_with_smaller_msk(self) -> None:
        args = SimpleNamespace(
            experiment="demo/infra/experiments/aws-hourly-50k-tls-qualification.yaml",
            experiment_id=None,
            max_session_hours=12,
            region="eu-central-1",
            owner="tester",
            image_environment="dev",
            lab_profile=None,
            test_timeout_seconds=7200,
        )
        source = REPO_ROOT / args.experiment
        resolved = session_module.resolve_experiment_definition(source, environment="aws")
        with tempfile.TemporaryDirectory() as directory:
            state = session_module.new_state(args, "safe-session", Path(directory))

        config = state["config"]
        self.assertEqual("tls", resolved.environment_definition["lab"]["kafka"]["transport"])
        self.assertEqual(
            "0 -> (5m, normal-ramp-1) -> 1 -> (5m, normal-ramp-2) -> 6 -> "
            "(5m, normal-ramp-3) -> 28 -> (5m, normal-ramp-4) -> 73 -> "
            "(5m, normal-ramp-5) -> 100 -> (10m, steady) -> 100 -> "
            "(5m, normal-cool-down-1) -> 73 -> (5m, normal-cool-down-2) -> 28 -> "
            "(5m, normal-cool-down-3) -> 6 -> (5m, normal-cool-down-4) -> 1 -> "
            "(5m, normal-cool-down-5) -> 0",
            resolved.test.definition["load_test"]["load_profile"],
        )
        self.assertEqual([{"name": "steady-state", "start_seconds": 1500, "duration_seconds": 600}], resolved.test.definition["load_test"]["measurement_windows"])
        self.assertEqual("kafka.m7g.xlarge", config["kafka"]["instance_type"])
        self.assertEqual(
            ["spring-kafka.per-topic-keda-1-5", "ckc.hpa-1-6"],
            [target["name"] for target in config["targets"]],
        )
        spring, ckc = config["targets"]
        self.assertEqual("kafka.m7g.xlarge", spring["lab"]["kafka"]["msk_instance_type"])
        self.assertEqual("kafka.t3.small", ckc["lab"]["kafka"]["msk_instance_type"])
        spring_load, ckc_load = [target.test.definition["load_test"] for target in resolved.targets]
        self.assertEqual((2, 1), (spring_load["shards"], ckc_load["shards"]))
        self.assertEqual((2, 4), (spring_load["dispatcher_threads"], ckc_load["dispatcher_threads"]))
        self.assertEqual(10000, spring_load["producer_capacity_tps"]["telemetry"])
        self.assertEqual(spring_load["producer_capacity_tps"], ckc_load["producer_capacity_tps"])
        self.assertTrue(all(target["duration_seconds"] == 3600 for target in config["targets"]))
        self.assertTrue(all(target["start_alignment"] == "utc_hour" for target in config["targets"]))

    def test_spring_tls_requalification_starts_without_hour_alignment(self) -> None:
        args = SimpleNamespace(
            experiment="demo/infra/experiments/aws-spring-keda-50k-tls-requalification.yaml",
            experiment_id=None,
            max_session_hours=12,
            region="eu-central-1",
            owner="tester",
            image_environment="dev",
            lab_profile=None,
            test_timeout_seconds=7200,
        )
        source = REPO_ROOT / args.experiment
        resolved = session_module.resolve_experiment_definition(source, environment="aws")
        with tempfile.TemporaryDirectory() as directory:
            state = session_module.new_state(args, "safe-session", Path(directory))

        self.assertEqual("tls", resolved.environment_definition["lab"]["kafka"]["transport"])
        self.assertEqual("4.1.x.kraft", resolved.environment_definition["lab"]["kafka"]["msk_version"])
        self.assertEqual(["spring-kafka.per-topic-keda-1-5"], [target["name"] for target in state["config"]["targets"]])
        target = state["config"]["targets"][0]
        self.assertEqual("kafka.m7g.xlarge", target["lab"]["kafka"]["msk_instance_type"])
        self.assertEqual(3600, target["duration_seconds"])
        self.assertEqual("none", target["start_alignment"])
        self.assertEqual(0, target["minimum_lead_time_seconds"])

    def test_msk_broker_transitions_upgrade_but_recreate_for_downgrade(self) -> None:
        self.assertEqual("preserve", session_module.msk_broker_transition_action("kafka.t3.small", "kafka.t3.small"))
        self.assertEqual("upgrade", session_module.msk_broker_transition_action("kafka.t3.small", "kafka.m7g.xlarge"))
        self.assertEqual("recreate", session_module.msk_broker_transition_action("kafka.m7g.xlarge", "kafka.t3.small"))
        self.assertEqual("recreate", session_module.msk_broker_transition_action("kafka.unknown.small", "kafka.m7g.xlarge"))

        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state["config"]["kafka"] = {"mode": "msk", "instance_type": "kafka.m7g.xlarge"}
            target = {"id": "ckc", "name": "CKC", "lab": {"kafka": {"msk_instance_type": "kafka.t3.small"}}}
            with patch.object(controller, "recreate_msk_for_target", return_value=True) as recreate:
                self.assertTrue(controller.transition_msk_for_target(target))

        recreate.assert_called_once_with(target, "kafka.m7g.xlarge", "kafka.t3.small")

    def test_local_audit_analysis_materializes_latency_limits_as_json(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            session_dir = Path(directory) / "session"
            run_dir = session_dir / "result/runs/run-ckc"
            chunks = run_dir / "audit/chunks"
            chunks.mkdir(parents=True)
            (chunks / "audit-000001.log.gz").write_bytes(b"placeholder")
            (run_dir / "run-metadata.json").write_text(
                json.dumps({"started_at": "2026-09-26T08:00:00Z"}), encoding="utf-8"
            )
            resolved_test = session_dir / "resolved-test.yaml"
            resolved_test.write_text(yaml.safe_dump({"load_test": {
                "measurement_windows": [
                    {"name": "steady", "start_seconds": 60, "duration_seconds": 120},
                ]
            }}), encoding="utf-8")
            state = {
                "schema_version": 1,
                "phase": "ANALYZING_AUDIT",
                "config": {
                    "session_id": "safe-session",
                    "region": "eu-central-1",
                    "experiment": "demo/infra/experiments/aws-smoke.yaml",
                    "latency_limits": {"order.events.v1": 2000},
                    "targets": [{"id": "ckc", "local_test_definition": str(resolved_test)}],
                },
                "terraform": {},
                "local_result_dirs": {"ckc": str(run_dir)},
                "local_result_dir": str(run_dir),
            }
            controller = session_module.SessionController(session_dir, state)
            completed = subprocess.CompletedProcess([], 0, stdout="totals: {}\n", stderr="")
            with patch.object(session_module.subprocess, "run", return_value=completed) as run_command:
                controller.analyze_local_audit()

            limits_path = run_dir / "audit/latency-limits.json"
            limits = json.loads(limits_path.read_text(encoding="utf-8"))
            windows_path = run_dir / "audit/measurement-windows.json"
            windows = json.loads(windows_path.read_text(encoding="utf-8"))
            command = run_command.call_args.args[0]

        self.assertEqual(2000, limits["order.events.v1"])
        self.assertEqual(str(limits_path), command[command.index("--latency-limits-file") + 1])
        self.assertEqual("steady", windows[0]["name"])
        self.assertEqual(str(windows_path), command[command.index("--measurement-windows-file") + 1])

    def test_local_audit_analysis_skips_audit_disabled_target(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            session_dir = Path(directory) / "session"
            run_dir = session_dir / "result/runs/run-ckc"
            run_dir.mkdir(parents=True)
            (run_dir / "resolved-test.json").write_text(
                json.dumps({"load_test": {"audit_log_enabled": False}}),
                encoding="utf-8",
            )
            controller = self.controller(session_dir)
            controller.state["local_result_dirs"] = {"ckc": str(run_dir)}
            controller.state["local_result_dir"] = str(run_dir)
            controller.analyze_local_audit()

        self.assertEqual(["ckc"], controller.state["audit_analysis_skipped_targets"])
        self.assertEqual({}, controller.state["audit_summaries"])
        self.assertIsNone(controller.state["audit_summary"])

    def test_manifest_verification_checks_size_and_sha256(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            payload = root / "logs" / "test.log"
            payload.parent.mkdir()
            payload.write_text("payload\n", encoding="utf-8")
            digest = hashlib.sha256(payload.read_bytes()).hexdigest()
            (root / "artifact-manifest.json").write_text(
                json.dumps({"files": [{"path": "logs/test.log", "size": payload.stat().st_size, "sha256": digest}]}),
                encoding="utf-8",
            )
            (root / "COMPLETE").write_text("complete\n", encoding="utf-8")
            session_module.SessionController.verify_manifest(root)
            payload.write_text("corrupt\n", encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "verification failed"):
                session_module.SessionController.verify_manifest(root)

    def test_shared_prepare_and_final_manifest_are_self_contained(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            result = Path(directory) / "run-1"
            (result / "metrics").mkdir(parents=True)
            (result / "metrics" / "victoriametrics-data.tar.gz").write_bytes(b"metrics")
            (result / "COMPLETE").write_text("complete\n", encoding="utf-8")
            (result / "run-metadata.json").write_text(json.dumps({
                "run_id": "run-1", "test_name": "smoke", "started_at": "2026-09-01T10:00:00Z",
            }), encoding="utf-8")
            (result / "run-status.json").write_text(json.dumps({
                "run_id": "run-1", "status": "COMPLETED",
                "started_at": "2026-09-01T10:00:00Z", "ended_at": "2026-09-01T10:01:00Z",
            }), encoding="utf-8")
            subprocess.run(
                [
                    sys.executable,
                    str(REPO_ROOT / "demo/infra/shared/result_bundle/prepare.py"),
                    str(result), "--repo-root", str(REPO_ROOT), "--environment", "aws",
                ],
                check=True,
                stdout=subprocess.DEVNULL,
            )
            subprocess.run(
                [
                    sys.executable,
                    str(AWS_ROOT / "runner-assets" / "bin" / "build-artifact-manifest.py"),
                    str(result),
                    "--run-id", "run-1",
                ],
                check=True,
            )
            session_module.SessionController.verify_manifest(result)
            manifest = json.loads((result / "artifact-manifest.json").read_text(encoding="utf-8"))
            paths = {item["path"] for item in manifest["files"]}
            dashboard = json.loads((result / "config" / "ckc-experiment.json").read_text(encoding="utf-8"))
            overview = dashboard["spec"]["layout"]["spec"]["tabs"][0]["spec"]["layout"]
            placement = overview["spec"]["items"][0]["spec"]
            panel = dashboard["spec"]["elements"][placement["element"]["name"]]["spec"]
            panel_html = panel["vizConfig"]["spec"]["options"]["content"]
        self.assertIn("config/ckc-experiment.json", paths)
        self.assertIn("config/ckc-annotations.json", paths)
        self.assertIn("config/result-capabilities.json", paths)
        self.assertIn(">Reset Experiment Timeline</a>", panel_html)
        self.assertIn(">Logs</a>", panel_html)
        self.assertNotIn("<table", panel_html)
        self.assertNotIn("MSK CloudWatch Time Lag", json.dumps(dashboard))

    def test_experiment_bundle_uses_shared_multi_target_grafana_panel(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            result = Path(directory) / "experiment"
            run_dirs = []
            for index, profile in enumerate(("spring-kafka", "ckc"), start=1):
                run_dir = result / "runs" / f"run-{index}"
                run_dir.mkdir(parents=True)
                (run_dir / "run-metadata.json").write_text(json.dumps({
                    "run_id": run_dir.name,
                    "target_name": profile,
                    "test_name": "smoke",
                    "kafka_mode": "msk",
                    "application": {"profile": profile, "run_profile": profile, "replica_count": index},
                    "run_plan": {"topics": []},
                    "started_at": f"2026-09-01T10:0{index}:00Z",
                }), encoding="utf-8")
                (run_dir / "run-status.json").write_text(json.dumps({
                    "status": "COMPLETED",
                    "started_at": f"2026-09-01T10:0{index}:00Z",
                    "ended_at": f"2026-09-01T10:0{index + 1}:00Z",
                }), encoding="utf-8")
                run_dirs.append(run_dir)
            (result / "summary.json").write_text(json.dumps({
                "experiment_set_id": "set-a",
                "experiments": [{
                    "experiment": "comparison",
                    "test_definition": "smoke",
                    "base_tps": 5000,
                    "targets": [
                        {
                            "name": profile,
                            "run_dir": str(result / "old-runs" / run_dir.name) if profile == "ckc" else str(run_dir),
                            "run_status": {"status": "COMPLETED"},
                            "exit_code": 0,
                        }
                        for profile, run_dir in zip(("spring-kafka", "ckc"), run_dirs)
                    ],
                }],
            }), encoding="utf-8")
            subprocess.run([
                sys.executable,
                str(REPO_ROOT / "demo/infra/shared/result_bundle/prepare.py"),
                str(result),
                "--repo-root", str(REPO_ROOT),
                "--environment", "aws",
            ], check=True)
            dashboard = json.loads((result / "config/ckc-experiment.json").read_text(encoding="utf-8"))
            markers = json.loads((result / "config/ckc-annotations.json").read_text(encoding="utf-8"))
        overview = dashboard["spec"]["layout"]["spec"]["tabs"][0]["spec"]["layout"]
        items = overview["spec"]["items"]
        placement = items[0]["spec"]
        panel = dashboard["spec"]["elements"][placement["element"]["name"]]["spec"]
        options = panel["vizConfig"]["spec"]["options"]
        self.assertEqual("html", options["mode"])
        self.assertEqual(3, placement["height"])
        self.assertEqual([0, 3, 3], [item["spec"]["y"] for item in items])
        panel_html = options["content"]
        self.assertTrue(panel_html.split(">", 1)[1].startswith("<code>smoke</code>, base TPS <code>5000</code> | "))
        self.assertIn(">spring-kafka</a>", panel_html)
        self.assertIn(">ckc</a>", panel_html)
        self.assertNotIn("<table", panel_html)

        reset_url, all_logs, spring_url, spring_logs, ckc_url, ckc_logs = (
            unescape(url) for url in re.findall(r'href="([^"]+)"', panel_html)
        )
        self.assertNotEqual(reset_url, spring_url)
        self.assertNotEqual(spring_url, ckc_url)
        for url, expression in (
            (all_logs, '{run_id=~".+"}'),
            (spring_logs, '{run_id="run-1"}'),
            (ckc_logs, '{run_id="run-2"}'),
        ):
            params = parse_qs(urlsplit(url).query)
            pane = json.loads(params["panes"][0])["logs"]
            self.assertEqual(expression, pane["queries"][0]["expr"])

        annotation_specs = [query["spec"] for query in dashboard["spec"]["annotations"]]
        spring, ckc = [query for query in annotation_specs if not query.get("builtIn")]
        self.assertEqual(["#6D1F62", "#705DA0"], [spring["iconColor"], ckc["iconColor"]])
        for query, marker in zip((spring, ckc), markers, strict=True):
            self.assertEqual([query["name"]], marker["tags"])
            self.assertEqual(query["query"]["spec"]["tags"], marker["tags"])
            self.assertEqual("measurement started", marker["text"])
            self.assertIn(f'background-color:{query["iconColor"]};color:#fff', panel_html)

    def test_controller_builds_portable_experiment_root_from_target_results(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            session_dir = Path(directory) / "session"
            experiment_path = "demo/infra/experiments/aws-smoke.yaml"
            target_definition = session_dir / "materialized/ckc/resolved-test.yaml"
            target_test = target_definition.with_name("resolved-test-source.yaml")
            target_definition.parent.mkdir(parents=True)
            target_definition.write_text("name: smoke\n", encoding="utf-8")
            target_test.write_text("name: smoke\nload_test:\n  base_tps: 10\n", encoding="utf-8")
            run_dir = session_dir / "result/runs/run-ckc"
            (run_dir / "metrics").mkdir(parents=True)
            (run_dir / "logs/loki").mkdir(parents=True)
            (run_dir / "metrics/victoriametrics-data.tar.gz").write_bytes(b"metrics")
            (run_dir / "logs/loki/kubernetes.jsonl").write_text("{}\n", encoding="utf-8")
            (run_dir / "experiment-events.jsonl").write_text('{"type":"run_started"}\n', encoding="utf-8")
            (run_dir / "run-metadata.json").write_text(json.dumps({
                "run_id": "run-ckc", "started_at": "2026-09-01T10:00:00Z",
            }), encoding="utf-8")
            (run_dir / "run-status.json").write_text(json.dumps({
                "status": "COMPLETED", "started_at": "2026-09-01T10:00:00Z", "ended_at": "2026-09-01T10:01:00Z",
            }), encoding="utf-8")
            state = {
                "schema_version": 1,
                "phase": "ANALYZING_AUDIT",
                "config": {
                    "session_id": "safe-session",
                    "mode": "experiment",
                    "experiment": experiment_path,
                    "experiment_name": "aws-smoke",
                    "experiment_description": "Smoke",
                    "base_test_definition": "smoke",
                    "base_tps": 10,
                    "targets": [{
                        "id": "ckc", "name": "ckc", "profile": "ckc", "run_id": "run-ckc",
                        "local_definition": str(target_definition), "local_test_definition": str(target_test),
                    }],
                },
                "terraform": {},
                "target_results": [{"id": "ckc", "status": "Success"}],
                "local_result_dirs": {"ckc": str(run_dir)},
                "local_result_dir": str(run_dir),
                "source": {"commit": "a" * 40, "tags": ["v1.0"], "dirty": False},
            }
            controller = session_module.SessionController(session_dir, state)
            controller.prepare_experiment_bundle()
            summary = json.loads((session_dir / "result/summary.json").read_text(encoding="utf-8"))
            self.assertTrue((session_dir / "result/metrics/victoriametrics-data.tar.gz").is_file())
            self.assertTrue((session_dir / "result/logs/loki/ckc-kubernetes.jsonl").is_file())
            self.assertTrue((session_dir / "result/COMPLETE").is_file())

        self.assertEqual("aws-smoke", summary["experiments"][0]["experiment"])
        self.assertEqual(
            {"revision": {"sha": "a" * 40, "tags": ["v1.0"]}},
            summary["experiments"][0]["provenance"],
        )
        self.assertEqual(str(run_dir), summary["experiments"][0]["targets"][0]["run_dir"])

    def test_terraform_state_and_provider_data_stay_in_the_session_directory(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            with patch.object(controller, "run", return_value="") as run_command:
                controller.terraform(
                    "lab",
                    REPO_ROOT / "demo/infra/aws/assets/terraform/load-lab",
                    "apply",
                    {"environment": "test", "availability_zones": ["a", "b", "c"]},
                )

            self.assertEqual(2, run_command.call_count)
            apply_call = run_command.call_args_list[1]
            apply_command = apply_call.args[0]
            apply_env = apply_call.kwargs["env"]
            self.assertIn(f"-state={Path(directory).resolve() / 'terraform/lab.tfstate'}", apply_command)
            self.assertIn('-var=availability_zones=["a","b","c"]', apply_command)
            self.assertEqual(str(Path(directory).resolve() / "terraform-data/lab"), apply_env["TF_DATA_DIR"])
            self.assertTrue(apply_call.kwargs["tee"])

    def test_tee_command_streams_and_preserves_combined_output(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            terminal = io.StringIO()
            with redirect_stdout(terminal):
                controller.run([
                    sys.executable,
                    "-c",
                    "import sys; print('terraform stdout'); print('terraform stderr', file=sys.stderr)",
                ], tee=True)

            command_log = controller.command_log.read_text(encoding="utf-8")
            self.assertIn("terraform stdout", terminal.getvalue())
            self.assertIn("terraform stderr", terminal.getvalue())
            self.assertIn("terraform stdout", command_log)
            self.assertIn("terraform stderr", command_log)

    def test_preflight_ecr_image_checks_are_non_interactive(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.config["image_environment"] = "test"
            with (
                patch.object(session_module.shutil, "which", return_value="/usr/bin/tool"),
                patch.object(controller, "aws_json", side_effect=[
                    {"Account": "123456789012"},
                    ["us-east-1a", "us-east-1b", "us-east-1c"],
                ]),
                patch.object(controller, "ensure_ecr"),
                patch.object(controller, "run", return_value="sha256:digest") as run_command,
            ):
                controller.preflight(build_images=False)

            image_checks = [
                call for call in run_command.call_args_list
                if call.args[0][:3] == ["aws", "ecr", "describe-images"]
            ]
            self.assertEqual(3, len(image_checks))
            for call in image_checks:
                self.assertIn("--no-cli-pager", call.args[0])
                self.assertTrue(call.kwargs["capture"])

    def test_preflight_records_profile_and_rejects_static_credentials(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            with (
                patch.dict(os.environ, {
                    "AWS_PROFILE": "ckc-lab-operator-sso-process",
                    "AWS_ACCESS_KEY_ID": "must-not-win",
                }, clear=False),
                self.assertRaisesRegex(RuntimeError, "AWS_ACCESS_KEY_ID"),
            ):
                controller.preflight(build_images=False)

            self.assertEqual(
                "ckc-lab-operator-sso-process",
                controller.state["aws_credential_source"]["profile"],
            )
            self.assertEqual(
                ["AWS_ACCESS_KEY_ID"],
                controller.state["aws_credential_source"]["static_environment_credentials_present"],
            )

    def test_child_commands_inherit_the_selected_aws_profile(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            completed = subprocess.CompletedProcess(["true"], 0, "", "")
            with (
                patch.dict(os.environ, {"AWS_PROFILE": "ckc-lab-operator-sso-process"}, clear=False),
                patch.object(session_module.subprocess, "run", return_value=completed) as run_command,
            ):
                controller.run(["true"], env={"TF_DATA_DIR": "/tmp/terraform-data"})

            command_environment = run_command.call_args.kwargs["env"]
            self.assertEqual("ckc-lab-operator-sso-process", command_environment["AWS_PROFILE"])
            self.assertEqual("/tmp/terraform-data", command_environment["TF_DATA_DIR"])

    def test_cleanup_attempts_every_stack_in_dependency_order(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            actions: list[str] = []
            controller.cleanup_remote_lab = lambda: actions.append("remote")
            controller.prepare_lab_destroy = lambda: actions.append("prepare")
            controller.delete_session_eks_cluster = lambda: actions.append("cluster")
            controller.destroy_stack = lambda stack, variables=None: actions.append(stack)
            controller.delete_cloudwatch_log_group = lambda: actions.append("logs")
            controller.verify_cleanup = lambda: actions.append("verify")
            controller.prune_terraform_cache = lambda: actions.append("prune")
            failures = controller.cleanup()
        self.assertEqual([], failures)
        self.assertEqual(["remote", "prepare", "cluster", "lab", "runner", "artifacts", "logs", "verify", "prune"], actions)

    def test_cleanup_preparation_failure_is_warning_when_verification_is_clean(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.cleanup_remote_lab = lambda: None
            controller.prepare_lab_destroy = lambda: (_ for _ in ()).throw(RuntimeError("temporary EKS outage"))
            controller.delete_session_eks_cluster = lambda: None
            controller.destroy_stack = lambda _stack, variables=None: None
            controller.delete_cloudwatch_log_group = lambda: None
            controller.verify_cleanup = lambda: None
            controller.prune_terraform_cache = lambda: None
            failures = controller.cleanup()

        self.assertEqual([], failures)
        self.assertEqual("CLEAN", controller.state["cleanup_status"])
        self.assertEqual(
            ["EKS node-group pre-cleanup: temporary EKS outage"],
            controller.state["cleanup_warnings"],
        )

    def test_cleanup_keeps_runner_when_lab_destroy_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            actions: list[str] = []
            controller.cleanup_remote_lab = lambda: None
            controller.prepare_lab_destroy = lambda: None
            controller.delete_session_eks_cluster = lambda: None

            def destroy_stack(stack: str, variables: dict[str, object] | None = None) -> None:
                actions.append(stack)
                if stack == "lab":
                    raise RuntimeError("subnet still has a dependency")

            controller.destroy_stack = destroy_stack
            controller.delete_cloudwatch_log_group = lambda: actions.append("logs")
            controller.verify_cleanup = lambda: actions.append("verify")
            controller.prune_terraform_cache = lambda: actions.append("prune")
            failures = controller.cleanup()

        self.assertEqual(["lab", "logs", "verify"], actions)
        self.assertIn("lab destroy: subnet still has a dependency", failures)

    def test_cleanup_disables_runner_peering_when_runner_was_already_removed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state["terraform"] = {
                "lab": {"created": True, "variables": {"enable_runner_observability_peering": True}},
                "runner": {"created": False},
            }
            received_variables: list[dict[str, object] | None] = []
            controller.cleanup_remote_lab = lambda: None
            controller.prepare_lab_destroy = lambda: None
            controller.delete_session_eks_cluster = lambda: None

            def destroy_stack(stack: str, variables: dict[str, object] | None = None) -> None:
                if stack == "lab":
                    received_variables.append(variables)

            controller.destroy_stack = destroy_stack
            controller.delete_cloudwatch_log_group = lambda: None
            controller.verify_cleanup = lambda: None
            controller.prune_terraform_cache = lambda: None
            failures = controller.cleanup()

        self.assertEqual([], failures)
        self.assertEqual([{"enable_runner_observability_peering": False}], received_variables)
        self.assertTrue(controller.state["lab_destroy_without_runner"])

    def test_cleanup_removes_tagged_eks_cluster_outside_terraform_state(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            cluster_name = "ckc-load-lab-s-1234567890"
            with (
                patch.object(controller, "aws_json", return_value={"cluster": {
                    "arn": "arn:aws:eks:us-east-1:123456789012:cluster/ckc-load-lab-s-1234567890",
                    "tags": {"SessionId": controller.config["session_id"]},
                }}),
                patch.object(controller, "run") as run_command,
            ):
                controller.delete_session_eks_cluster()

        self.assertEqual(cluster_name, controller.state["deleted_session_eks_cluster"])
        self.assertEqual([
            ["aws", "eks", "delete-cluster", "--region", "us-east-1", "--name", cluster_name],
            ["aws", "eks", "wait", "cluster-deleted", "--region", "us-east-1", "--name", cluster_name],
        ], [call.args[0] for call in run_command.call_args_list])

    def test_cleanup_refuses_eks_cluster_with_another_session_tag(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            with (
                patch.object(controller, "aws_json", return_value={"cluster": {
                    "arn": "arn:aws:eks:us-east-1:123456789012:cluster/foreign",
                    "tags": {"SessionId": "another-session"},
                }}),
                patch.object(controller, "run") as run_command,
            ):
                with self.assertRaisesRegex(RuntimeError, "SessionId tag"):
                    controller.delete_session_eks_cluster()

        run_command.assert_not_called()

    def test_lab_destroy_removes_only_detached_vpc_cni_interfaces(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state["terraform"] = {"lab": {"created": True}}
            responses = [
                {"nodegroups": ["default"]},
                {"nodegroups": []},
                {"NetworkInterfaces": [
                    {
                        "NetworkInterfaceId": "eni-orphan",
                        "TagSet": [{"Key": "eks:eni:owner", "Value": "amazon-vpc-cni"}],
                    },
                    {
                        "NetworkInterfaceId": "eni-other",
                        "TagSet": [{"Key": "eks:eni:owner", "Value": "other"}],
                    },
                ]},
            ]
            with (
                patch.object(controller, "aws_json", side_effect=responses),
                patch.object(controller, "run") as run_command,
            ):
                controller.prepare_lab_destroy(timeout_seconds=1)
        commands = [call.args[0] for call in run_command.call_args_list]
        self.assertTrue(any(command[1:3] == ["eks", "delete-nodegroup"] for command in commands))
        self.assertIn("eni-orphan", commands[-1])
        self.assertNotIn("eni-other", commands[-1])
        self.assertEqual(["eni-orphan"], controller.state["deleted_orphaned_cni_enis"])

    def test_aws_json_retries_transient_read_failure(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            with (
                patch.object(
                    controller,
                    "run",
                    side_effect=[session_module.CommandError("network"), '{"Account":"123"}'],
                ) as run_command,
                patch.object(session_module.time, "sleep") as sleep,
            ):
                result = controller.aws_json(["sts", "get-caller-identity"])
        self.assertEqual({"Account": "123"}, result)
        self.assertEqual(2, run_command.call_count)
        sleep.assert_called_once_with(1)

    def test_runner_wait_polls_ec2_status_then_waits_for_ssm(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            ready = {"InstanceStatuses": [{
                "InstanceState": {"Name": "running"},
                "InstanceStatus": {"Status": "ok"},
                "SystemStatus": {"Status": "ok"},
            }]}
            with (
                patch.object(controller, "aws_json", return_value=ready) as aws_json,
                patch.object(controller, "run", return_value="Online") as run_command,
            ):
                controller.wait_for_runner("i-test", timeout_seconds=1)
            self.assertEqual(1, aws_json.call_count)
            self.assertEqual(1, run_command.call_count)
            self.assertEqual("aws", run_command.call_args.args[0][0])
            self.assertEqual("ssm", run_command.call_args.args[0][1])

    def test_cleanup_verification_ignores_stale_ec2_tagging_records(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            controller.state["artifact_bucket"] = "deleted-bucket"
            tagged = {
                "ResourceTagMappingList": [
                    {"ResourceARN": "arn:aws:ec2:us-east-1:123:instance/i-deleted", "Tags": []},
                    {"ResourceARN": "arn:aws:ec2:us-east-1:123:volume/vol-deleted", "Tags": []},
                    {"ResourceARN": "arn:aws:ec2:us-east-1:123:subnet/subnet-deleted", "Tags": []},
                    {"ResourceARN": "arn:aws:ec2:us-east-1:123:network-interface/eni-deleted", "Tags": []},
                    {"ResourceARN": "arn:aws:ec2:us-east-1:123:natgateway/nat-deleted", "Tags": []},
                    {"ResourceARN": "arn:aws:ec2:us-east-1:123:security-group/sg-deleted", "Tags": []},
                    {"ResourceARN": "arn:aws:ec2:us-east-1:123:vpc-peering-connection/pcx-deleted", "Tags": []},
                    {
                        "ResourceARN": (
                            "arn:aws:eks:us-east-1:123:podidentityassociation/"
                            "ckc-load-lab-s-deleted/a-deleted"
                        ),
                        "Tags": [],
                    },
                ]
            }

            def aws_response(command: list[str]) -> object:
                operation = command[1]
                if operation == "get-resources":
                    return tagged
                if operation == "describe-instances":
                    return {"Reservations": []}
                if operation == "list-buckets":
                    return []
                if operation == "describe-log-groups":
                    return {"logGroups": []}
                if operation == "list-clusters":
                    return {"clusters": []}
                collection = {
                    "describe-volumes": "Volumes",
                    "describe-subnets": "Subnets",
                    "describe-network-interfaces": "NetworkInterfaces",
                    "describe-nat-gateways": "NatGateways",
                    "describe-security-groups": "SecurityGroups",
                    "describe-vpc-peering-connections": "VpcPeeringConnections",
                    "describe-vpcs": "Vpcs",
                    "describe-vpc-endpoints": "VpcEndpoints",
                    "describe-addresses": "Addresses",
                }[operation]
                return {collection: []}

            with patch.object(controller, "aws_json", side_effect=aws_response):
                controller.verify_cleanup(timeout_seconds=0)
            report = json.loads((Path(directory) / "cleanup-report.json").read_text(encoding="utf-8"))
        self.assertEqual("CLEAN", report["status"])
        self.assertEqual([], report["remaining_resources"])
        self.assertEqual(8, len(report["tagged_resources"]))
        self.assertEqual([], report["active_eks_clusters"])
        self.assertTrue(all(not values for values in report["active_ec2"].values()))

    def test_cleanup_verification_keeps_pod_identity_for_an_active_eks_cluster(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            cluster = "ckc-load-lab-s-active"
            association = (
                f"arn:aws:eks:us-east-1:123:podidentityassociation/{cluster}/a-active"
            )

            def aws_response(command: list[str]) -> object:
                operation = command[1]
                if operation == "get-resources":
                    return {"ResourceTagMappingList": [{"ResourceARN": association, "Tags": []}]}
                if operation == "list-clusters":
                    return {"clusters": [cluster]}
                if operation == "describe-instances":
                    return {"Reservations": []}
                if operation == "list-buckets":
                    return []
                if operation == "describe-log-groups":
                    return {"logGroups": []}
                collection = {
                    "describe-volumes": "Volumes",
                    "describe-subnets": "Subnets",
                    "describe-network-interfaces": "NetworkInterfaces",
                    "describe-nat-gateways": "NatGateways",
                    "describe-security-groups": "SecurityGroups",
                    "describe-vpc-peering-connections": "VpcPeeringConnections",
                    "describe-vpcs": "Vpcs",
                    "describe-vpc-endpoints": "VpcEndpoints",
                    "describe-addresses": "Addresses",
                }[operation]
                return {collection: []}

            with patch.object(controller, "aws_json", side_effect=aws_response):
                with self.assertRaisesRegex(RuntimeError, "1 live tagged resource"):
                    controller.verify_cleanup(timeout_seconds=0)
            report = json.loads((Path(directory) / "cleanup-report.json").read_text(encoding="utf-8"))

        self.assertEqual("RESOURCES_REMAIN", report["status"])
        self.assertEqual([cluster], report["active_eks_clusters"])
        self.assertEqual([association], [item["ResourceARN"] for item in report["remaining_resources"]])

    def test_cleanup_deletes_the_exact_eks_log_group(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            controller = self.controller(Path(directory))
            name = "/aws/eks/ckc-load-lab-s-1234567890/cluster"
            with (
                patch.object(controller, "aws_json", return_value={"logGroups": [{"logGroupName": name}]}),
                patch.object(controller, "run") as run_command,
            ):
                controller.delete_cloudwatch_log_group()
        run_command.assert_called_once_with([
            "aws", "logs", "delete-log-group", "--region", "us-east-1",
            "--log-group-name", name,
        ])

    def test_load_job_receives_the_runner_audit_endpoint(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            definition_path = root / "resolved-test.yaml"
            definition_path.write_text("name: smoke\n", encoding="utf-8")
            (root / "deployment-plan.yaml").write_text(yaml.safe_dump({
                "target": {"name": "smoke", "implementation": "ckc"},
                "application": {"configuration": {}, "runtime": {}, "generated_values": {}},
                "workload": {"load": {
                    "shards": 1,
                    "load_profile": "0 -> (10s, smoke) -> 0",
                    "cpu_request": "1",
                    "memory_request": "1Gi",
                    "cpu_limit": "2",
                    "memory_limit": "2Gi",
                }},
            }), encoding="utf-8")
            with patch.object(run_test_module, "run") as run_command:
                job_name, manifest_path = run_test_module.deploy_load_workload(
                    definition_path,
                    {
                        "kafka_bootstrap": "kafka:9092",
                        "redis_host": "redis",
                        "audit_tcp_host": "10.52.0.10",
                        "audit_tcp_port": 5170,
                        "image_pull_policy": "Always",
                    },
                    "example",
                    False,
                    False,
                    "s-20260829-120000-abcdef",
                    "2026-08-29T12:00:00Z",
                    120,
                    root / "generated",
                )
            manifest = manifest_path.read_text(encoding="utf-8")
        self.assertEqual("ckc-load-test-s-20260829-120000-abcdef", job_name)
        run_command.assert_called_once_with(["kubectl", "apply", "-f", str(manifest_path)])
        self.assertIn("AUDIT_TCP_HOST", manifest)
        self.assertIn("10.52.0.10", manifest)
        self.assertIn("AUDIT_TCP_PORT", manifest)
        self.assertIn("TEST_RUN_STARTED_AT", manifest)
        self.assertIn("containerPort: 9405", manifest)
        self.assertIn("cpu: '1'", manifest)
        self.assertIn("memory: 2Gi", manifest)

    def test_kubernetes_kafka_keeps_cpu_for_the_smoke_generator_and_has_safe_ephemeral_storage(self) -> None:
        create_lab = (AWS_ROOT / "runner-assets" / "bin" / "create-lab.sh").read_text(encoding="utf-8")
        self.assertIn("controller:\n  replicaCount: ${KAFKA_BROKERS}\n  # The Kubernetes Kafka lab", create_lab)
        self.assertIn("cpu: 250m", create_lab)
        self.assertIn("ephemeral-storage: 10Gi", create_lab)

    def test_report_regeneration_runs_victoriametrics_as_the_operator(self) -> None:
        controller_source = (AWS_ROOT / "scripts" / "run-experiment.py").read_text(encoding="utf-8")
        self.assertIn('"--user", f"{os.getuid()}:{os.getgid()}"', controller_source)

    def test_failed_load_job_is_reported_without_waiting_for_the_outer_timeout(self) -> None:
        failed_job = {"status": {"conditions": [{
            "type": "Failed", "status": "True", "reason": "DeadlineExceeded", "message": "Job was active too long",
        }]}}
        with tempfile.TemporaryDirectory() as directory:
            with (
                patch.object(run_test_module, "kubectl_json", return_value=failed_job),
                patch.object(run_test_module, "collect_job_failure_diagnostics", return_value=Path(directory) / "job-diagnostics") as collect,
            ):
                with self.assertRaisesRegex(RuntimeError, "DeadlineExceeded"):
                    run_test_module.wait_for_job("smoke", 120, Path(directory))
        collect.assert_called_once_with("smoke", Path(directory))

    def test_telemetry_coverage_requires_early_samples_for_every_capability(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "coverage.json"
            timestamp = int(datetime(2026, 8, 31, 10, 0, 30, tzinfo=timezone.utc).timestamp() * 1000)
            with patch.object(
                run_test_module,
                "victoria_export",
                return_value=[{"metric": {"pod": "demo-1"}, "timestamps": [timestamp], "values": [1]}],
            ):
                run_test_module.validate_telemetry_coverage(
                    "http://metrics",
                    report,
                    "2026-08-31T10:00:00Z",
                    "2026-08-31T10:10:00Z",
                )
            document = json.loads(report.read_text(encoding="utf-8"))
        self.assertEqual("PASS", document["status"])
        self.assertEqual(30.0, document["coverage"]["pod_cpu"]["first_sample_delay_seconds"])
        self.assertIn("kafka_network_rules", document["coverage"])
        self.assertIn("kafka_network_counter_reads", document["coverage"])

    def test_telemetry_readiness_uses_profile_neutral_application_metric(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "readiness.json"
            with patch.object(run_test_module, "prometheus_scalar", return_value=1.0):
                run_test_module.wait_for_telemetry_ready("http://metrics", report, timeout_seconds=0, run_id="run-1")
            document = json.loads(report.read_text(encoding="utf-8"))

        self.assertEqual("READY", document["status"])
        self.assertEqual(
            'count(ckc_demo_consumer_profile_info{job="ckc-demo"})',
            document["checks"]["application_metrics"],
        )
        self.assertEqual(
            'min(ckc_kafka_network_counter_read_success{run_id="run-1"})',
            document["checks"]["kafka_network_counter_reads"],
        )

    def test_optional_consumer_drain_records_timeout_without_failing(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "drain.json"
            with (
                patch.object(run_test_module, "prometheus_scalar", return_value=42.0),
                patch.object(run_test_module.time, "monotonic", side_effect=[0.0, 1.0]),
            ):
                drained = run_test_module.wait_for_consumer_drain(
                    "http://metrics", report, timeout_seconds=0, required=False,
                )
            document = json.loads(report.read_text(encoding="utf-8"))
        self.assertFalse(drained)
        self.assertEqual("TIMEOUT", document["status"])

    def test_consumer_drain_queries_only_selected_groups(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "drain.json"
            with (
                patch.object(run_test_module, "prometheus_scalar", side_effect=[0.0, 100.0]),
                patch.object(run_test_module.time, "monotonic", side_effect=[0.0, 1.0]),
            ):
                run_test_module.wait_for_consumer_drain(
                    "http://metrics",
                    report,
                    timeout_seconds=0,
                    consumer_groups=["ckc-demo-order", "ckc-demo-batch", "ckc-demo-telemetry"],
                )
            document = json.loads(report.read_text(encoding="utf-8"))

        self.assertIn(
            'consumergroup=~"^(?:ckc-demo-order|ckc-demo-batch|ckc-demo-telemetry)$"',
            document["query"],
        )

    def test_deployment_consumer_groups_reads_per_topic_plan(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            definition = root / "resolved-test.yaml"
            definition.write_text("name: test\n", encoding="utf-8")
            (root / "deployment-plan.yaml").write_text(yaml.safe_dump({
                "application": {
                    "configuration": {
                        "deployment_mode": "per_topic",
                        "workloads": {
                            "order": {"group_id": "orders"},
                            "batch": {"group_id": "batches"},
                            "telemetry": {"group_id": "telemetry"},
                        },
                    },
                },
            }), encoding="utf-8")

            groups = run_test_module.deployment_consumer_groups(definition)

        self.assertEqual(["orders", "batches", "telemetry"], groups)

    def test_consumer_drain_accepts_zero_lag_observed_at_deadline(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "drain.json"
            with (
                patch.object(run_test_module, "prometheus_scalar", side_effect=[0.0, 100.0]),
                patch.object(run_test_module.time, "monotonic", side_effect=[0.0, 1.0]),
            ):
                drained = run_test_module.wait_for_consumer_drain(
                    "http://metrics", report, timeout_seconds=0, required=True,
                )
            document = json.loads(report.read_text(encoding="utf-8"))

        self.assertTrue(drained)
        self.assertEqual("DRAINED", document["status"])

    def test_consumer_drain_stops_after_processing_is_idle(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "drain.json"
            with (
                patch.object(
                    run_test_module,
                    "prometheus_scalar",
                    side_effect=[42.0, 100.0, 42.0, 100.0],
                ),
                patch.object(run_test_module.time, "monotonic", side_effect=[0.0, 0.0, 60.0]),
                patch.object(run_test_module.time, "sleep"),
            ):
                drained = run_test_module.wait_for_consumer_drain(
                    "http://metrics",
                    report,
                    timeout_seconds=300,
                    required=True,
                    idle_seconds=60,
                    poll_seconds=60,
                )
            document = json.loads(report.read_text(encoding="utf-8"))
        self.assertFalse(drained)
        self.assertEqual("IDLE", document["status"])
        self.assertEqual(60, document["idle_threshold_seconds"])

    def test_cluster_health_reports_container_restarts_and_last_termination(self) -> None:
        report = run_test_module.summarize_cluster_pod_health([{
            "metadata": {"namespace": "ckc-app", "name": "ckc-demo-1"},
            "spec": {"nodeName": "node-1"},
            "status": {
                "phase": "Running",
                "containerStatuses": [{
                    "name": "demo",
                    "ready": True,
                    "restartCount": 1,
                    "lastState": {"terminated": {"reason": "OOMKilled", "exitCode": 137}},
                }],
            },
        }])
        self.assertEqual("FAIL", report["status"])
        self.assertIn("ckc-app/ckc-demo-1/demo: 1 restart(s)", report["failures"])
        self.assertEqual("OOMKilled", report["pods"][0]["containers"][0]["last_termination_reason"])


if __name__ == "__main__":
    unittest.main()
