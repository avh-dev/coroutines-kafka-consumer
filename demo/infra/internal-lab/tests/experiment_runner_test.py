from __future__ import annotations

import argparse
import copy
import fcntl
import importlib.util
import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import yaml


HELPERS = Path(__file__).resolve().parents[1] / "assets/helpers"
sys.path.insert(0, str(HELPERS))
SPEC = importlib.util.spec_from_file_location("run_experiment_for_test", HELPERS / "run-experiment.py")
if SPEC is None or SPEC.loader is None:
    raise RuntimeError("Could not load run-experiment.py")
RUNNER = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = RUNNER
SPEC.loader.exec_module(RUNNER)


class ExperimentRunnerTest(unittest.TestCase):
    def test_experiment_lock_rejects_concurrent_shared_stub_configuration(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = RUNNER.acquire_experiment_lock(root)
            try:
                with self.assertRaisesRegex(ValueError, "another experiment runner is active"):
                    RUNNER.acquire_experiment_lock(root)
            finally:
                fcntl.flock(first.fileno(), fcntl.LOCK_UN)
                first.close()

    def test_experiments_starting_in_the_same_second_use_separate_result_directories(self) -> None:
        with tempfile.TemporaryDirectory() as directory, patch.object(RUNNER, "datetime") as clock:
            clock.now.return_value = datetime(2026, 11, 22, tzinfo=timezone.utc)
            root = Path(directory)
            first = RUNNER.create_experiment_result_dir(root)
            (first / "summary.json").write_text("first result", encoding="utf-8")
            second = RUNNER.create_experiment_result_dir(root)

            self.assertEqual("20261122T000000Z", first.name)
            self.assertEqual("20261122T000000Z-2", second.name)
            self.assertEqual("first result", (first / "summary.json").read_text(encoding="utf-8"))

    def test_runner_copies_hardware_snapshot_before_the_first_target(self) -> None:
        class TargetStarted(Exception):
            pass

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / RUNNER.SNAPSHOT_PATH
            source.parent.mkdir()
            original = b'{"version":1,"captured_at":"2026-12-01T10:00:00Z","hosts":[{"name":"lab"}]}\n'
            source.write_bytes(original)
            experiment = root / "smoke.yaml"
            accepted = {"revision": {"sha": "a" * 40}, "definitions": {experiment.name: {}}}
            arguments = argparse.Namespace(
                lab_root=str(root), experiment_dir=str(root), result_dir=str(root / "results"),
                experiments=[experiment.name], all=False, env=[], notify_hook="",
            )

            def start_target(*_args):
                copy = RUNNER.FAILURE_NOTIFICATION_CONTEXT["hardware_snapshot"]
                self.assertEqual(root / "results", copy.parent.parent)
                self.assertEqual(original, copy.read_bytes())
                source.write_text("refreshed", encoding="utf-8")
                self.assertEqual(original, copy.read_bytes())
                raise TargetStarted

            with (
                patch.object(RUNNER, "parse_args", return_value=arguments),
                patch.object(RUNNER.signal, "signal"),
                patch.object(RUNNER, "EXPERIMENT_LOCK", None),
                patch.object(RUNNER, "FAILURE_NOTIFICATION_CONTEXT", {}),
                patch.object(RUNNER, "PROGRESS_WRITER", None),
                patch.object(RUNNER, "check_checkout_launch"),
                patch.object(RUNNER, "resolve_experiment", return_value=experiment),
                patch.object(RUNNER, "accept_checkout", return_value=accepted),
                patch.object(RUNNER, "selected_experiment_env", return_value={}),
                patch.object(RUNNER, "read_ledger", return_value={"current": {}}),
                patch.object(RUNNER, "run_experiment", side_effect=start_target),
            ):
                try:
                    with self.assertRaises(TargetStarted):
                        RUNNER.run_main()
                finally:
                    RUNNER.EXPERIMENT_LOCK.close()

    def test_jvm_options_starting_with_a_dash_use_equals_form(self) -> None:
        expected = ["--demo-java-tool-options=-XX:+UseSerialGC -Xmx768m"]

        self.assertEqual(
            expected,
            RUNNER.helm_override_args({"env": {"javaToolOptions": "-XX:+UseSerialGC -Xmx768m"}}),
        )
        self.assertEqual(
            expected,
            RUNNER.application_override_args({"java_tool_options": "-XX:+UseSerialGC -Xmx768m"}),
        )

    def test_notification_environment_describes_configured_host_topology(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            lab_root = Path(directory)
            config = lab_root / "config"
            config.mkdir()
            (config / "lab.env").write_text(
                "LAB_TOPOLOGY=split-application\nLAB_APPLICATION_LINK=direct\n",
                encoding="utf-8",
            )

            self.assertEqual(
                {"name": "internal-lab", "detail": "split-host · 2 nodes"},
                RUNNER.internal_lab_notification_environment(lab_root),
            )

    def test_workload_placement_is_passed_to_target_process(self) -> None:
        self.assertEqual(
            {
                "EXPERIMENT_APPLICATION_PLACEMENT": "controller",
                "EXPERIMENT_STUBS_PLACEMENT": "controller",
                "EXPERIMENT_GENERATOR_PLACEMENT": "worker",
            },
            RUNNER.workload_placement_environment({
                "application": {"replicas": 1},
                "placement": {"application": "controller", "stubs": "controller", "generator": "worker"},
            }),
        )
        self.assertEqual({}, RUNNER.workload_placement_environment({"application": {"replicas": 1}}))
        with self.assertRaisesRegex(ValueError, "controller or worker"):
            RUNNER.workload_placement_environment({"placement": {"generator": "invalid"}})

    def test_audit_analysis_workers_defaults_to_half_the_cpus_capped_at_three(self) -> None:
        with (
            patch.dict(RUNNER.os.environ, {}, clear=True),
            patch.object(RUNNER.os, "cpu_count", return_value=6),
        ):
            self.assertEqual(3, RUNNER.audit_analysis_workers(5))
            self.assertEqual(2, RUNNER.audit_analysis_workers(2))

    def test_audit_analysis_workers_accepts_bounded_override(self) -> None:
        with patch.dict(RUNNER.os.environ, {"CKC_AUDIT_ANALYSIS_WORKERS": "2"}, clear=True):
            self.assertEqual(2, RUNNER.audit_analysis_workers(3))
            self.assertEqual(1, RUNNER.audit_analysis_workers(1))
        with patch.dict(RUNNER.os.environ, {"CKC_AUDIT_ANALYSIS_WORKERS": "zero"}, clear=True):
            with self.assertRaisesRegex(ValueError, "positive integer"):
                RUNNER.audit_analysis_workers(3)

    def test_measurement_windows_file_uses_run_start_and_resolved_test(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            audit_dir = root / "run-a/audit"
            audit_dir.mkdir(parents=True)
            (audit_dir.parent / "run-metadata.json").write_text(
                json.dumps({"started_at": "2026-09-26T08:00:00Z"}), encoding="utf-8"
            )
            resolved_test = root / "resolved-test.yaml"
            resolved_test.write_text(
                yaml.safe_dump({"load_test": {"measurement_windows": [
                    {"name": "baseline", "start_seconds": 60, "duration_seconds": 120},
                    {"name": "degraded", "start_seconds": 240, "duration_seconds": 180},
                ]}}),
                encoding="utf-8",
            )

            path = RUNNER.measurement_windows_file(
                {"resolved_test_path": str(resolved_test)}, audit_dir
            )

            self.assertEqual(audit_dir / "measurement-windows.json", path)
            windows = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(["baseline", "degraded"], [window["name"] for window in windows])
            self.assertEqual(120_000, windows[0]["published_until_ms"] - windows[0]["published_from_ms"])
            self.assertEqual(180_000, windows[1]["published_until_ms"] - windows[1]["published_from_ms"])

    def test_managed_stop_signal_requests_graceful_target_cleanup(self) -> None:
        RUNNER.STOP_REQUESTED.clear()
        context = dict(RUNNER.FAILURE_NOTIFICATION_CONTEXT)
        RUNNER.FAILURE_NOTIFICATION_CONTEXT.clear()
        try:
            RUNNER.request_managed_stop(2, None)
            self.assertTrue(RUNNER.STOP_REQUESTED.is_set())
        finally:
            RUNNER.STOP_REQUESTED.clear()
            RUNNER.FAILURE_NOTIFICATION_CONTEXT.update(context)

    def test_managed_stop_interrupts_non_target_processing(self) -> None:
        RUNNER.STOP_REQUESTED.clear()
        context = dict(RUNNER.FAILURE_NOTIFICATION_CONTEXT)
        RUNNER.FAILURE_NOTIFICATION_CONTEXT.clear()
        RUNNER.FAILURE_NOTIFICATION_CONTEXT["experiment"] = "comparison"
        try:
            with self.assertRaisesRegex(InterruptedError, "cancelled"):
                RUNNER.request_managed_stop(2, None)
            self.assertTrue(RUNNER.STOP_REQUESTED.is_set())
        finally:
            RUNNER.STOP_REQUESTED.clear()
            RUNNER.FAILURE_NOTIFICATION_CONTEXT.clear()
            RUNNER.FAILURE_NOTIFICATION_CONTEXT.update(context)

    def test_managed_stop_during_target_launch_leaves_process_available_for_cleanup(self) -> None:
        child = object()

        def launch(*_args, **_kwargs):
            RUNNER.request_managed_stop(2, None)
            return child

        RUNNER.STOP_REQUESTED.clear()
        try:
            with (
                patch.object(RUNNER, "TARGET_PROCESS_ACTIVE", False),
                patch.dict(RUNNER.FAILURE_NOTIFICATION_CONTEXT, {"experiment": "comparison"}),
                patch.object(RUNNER.subprocess, "Popen", side_effect=launch),
            ):
                self.assertIs(child, RUNNER.start_target_process(["stub target"], {}))
                self.assertTrue(RUNNER.STOP_REQUESTED.is_set())
        finally:
            RUNNER.STOP_REQUESTED.clear()

    def test_application_cleanup_reports_verified_idle_state(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            helper = root / "libexec/quiesce-application.sh"
            helper.parent.mkdir()
            helper.write_text("#!/bin/sh\n", encoding="utf-8")
            with patch.object(RUNNER.subprocess, "run", return_value=RUNNER.subprocess.CompletedProcess(
                [str(helper)], 0, "Internal-lab application workloads are stopped.\n", ""
            )) as run:
                result = RUNNER.quiesce_application(root)

        self.assertEqual({"status": "clean", "application_state": "stopped (0 replicas)"}, result)
        run.assert_called_once_with([str(helper)], text=True, capture_output=True, check=False)

    def test_cancelled_run_skips_reports_bundles_and_success_summary(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            experiment_dir = root / "experiments"
            experiment_dir.mkdir()
            (experiment_dir / "comparison.yaml").write_text("name: comparison\n", encoding="utf-8")
            args = argparse.Namespace(
                experiments=["comparison"], all=False, env=[], lab_root=str(root),
                result_dir=str(root / "results"), prometheus_url="http://prometheus",
                experiment_dir=str(experiment_dir),
                notify_hook="", skip_archives=False,
            )
            cancelled = {
                "experiment": "comparison",
                "targets": [{"name": "spring", "interrupted": True, "exit_code": 130}],
                "exit_code": 130,
                "cancelled": True,
            }
            with (
                patch.object(RUNNER, "parse_args", return_value=args),
                patch.object(RUNNER, "selected_experiment_env", return_value={}),
                patch.object(RUNNER, "interactive_global_env", return_value={}),
                patch.object(RUNNER, "notify_hook_path", return_value=Path("/notify")),
                patch.object(RUNNER, "run_experiment", return_value=cancelled),
                patch.object(RUNNER, "quiesce_application", return_value={"status": "clean", "application_state": "stopped (0 replicas)"}) as cleanup,
                patch.object(RUNNER, "generate_experiment_reports", side_effect=AssertionError("reports must be skipped")),
                patch.object(RUNNER, "collect_evidence", side_effect=AssertionError("evidence must be skipped")),
                patch.object(RUNNER, "finalize_artifacts", side_effect=AssertionError("bundles must be skipped")),
                patch.object(RUNNER, "notify") as notify,
            ):
                self.assertEqual(130, RUNNER.main())

            result_dir = next((root / "results").iterdir())
            self.assertFalse((result_dir / "summary.json").exists())
            document = json.loads((result_dir / "cancelled.json").read_text(encoding="utf-8"))
            self.assertEqual("cancelled", document["status"])
            self.assertEqual(130, document["exit_code"])
            cleanup.assert_called_once_with(root, 30)
            self.assertEqual(["experiment_cancelled"], [call.args[1] for call in notify.call_args_list])

    def test_cancelled_measurement_records_cpu_restoration_failure(self) -> None:
        repository = Path(__file__).resolve().parents[4]
        experiment = repository / "demo/infra/experiments/smoke.yaml"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            args = argparse.Namespace(
                experiments=[str(experiment)], all=False, env=[], lab_root=str(root),
                result_dir=str(root / "results"), experiment_dir=str(experiment.parent), notify_hook="",
            )

            def cancel_target(*_args):
                with patch.object(RUNNER, "TARGET_PROCESS_ACTIVE", True):
                    RUNNER.request_managed_stop(RUNNER.signal.SIGINT, None)
                return {"exit_code": 130, "interrupted": True}

            with (
                patch.object(RUNNER, "parse_args", return_value=args),
                patch.object(RUNNER, "prepare_experiment_runtime"),
                patch.object(RUNNER, "run_one", side_effect=cancel_target),
                patch.object(RUNNER, "change_performance_policy", side_effect=[None, RuntimeError("sysfs write failed")]),
                patch.object(RUNNER, "quiesce_application", return_value={"status": "clean", "application_state": "stopped"}),
                patch.object(RUNNER, "notify"),
                patch.object(RUNNER.sys, "stderr") as stderr,
            ):
                try:
                    self.assertEqual(1, RUNNER.main())
                finally:
                    RUNNER.STOP_REQUESTED.clear()

            result_path, = (root / "results").glob("*/cancelled.json")
            document = json.loads(result_path.read_text(encoding="utf-8"))
            progress = json.loads((root / "state/experiment/progress.json").read_text(encoding="utf-8"))
            restoration = {"status": "failed", "error": "sysfs write failed"}
            self.assertEqual("failed", document["status"])
            self.assertEqual(1, document["exit_code"])
            self.assertEqual(restoration, document["cpu_restoration"])
            self.assertEqual(restoration, progress["details"]["cpu_restoration"])
            stderr.write.assert_any_call("Controller CPU restoration failed: sysfs write failed")

    def test_application_cleanup_failure_is_terminal_and_not_retried(self) -> None:
        context: dict = {}
        failure = {
            "status": "incomplete",
            "application_state": "cleanup incomplete",
            "exit_code": 1,
            "error": "pods remain",
        }
        with patch.object(RUNNER, "quiesce_application", return_value=failure) as cleanup:
            first = RUNNER.ensure_application_quiesced(context, Path("/opt/ckc-lab"))
            second = RUNNER.ensure_application_quiesced(context, Path("/opt/ckc-lab"))

        self.assertIs(first, second)
        cleanup.assert_called_once()

    def test_report_only_run_notifies_after_generation_and_skips_archive_work(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            experiment_dir = root / "experiments"
            experiment_dir.mkdir()
            (experiment_dir / "comparison.yaml").write_text("name: comparison\n", encoding="utf-8")
            report = root / "reports/comparison/report.md"
            args = argparse.Namespace(
                experiments=["comparison"],
                all=False,
                env=[],
                lab_root=str(root),
                experiment_dir=str(experiment_dir),
                result_dir=str(root / "results"),
                prometheus_url="http://prometheus",
                notify_hook="",
                skip_archives=True,
            )
            completed = {
                "experiment": "comparison",
                "targets": [],
                "exit_code": 0,
            }
            with (
                patch.object(RUNNER, "parse_args", return_value=args),
                patch.object(RUNNER, "selected_experiment_env", return_value={}),
                patch.object(RUNNER, "interactive_global_env", return_value={}),
                patch.object(RUNNER, "notify_hook_path", return_value=Path("/notify")),
                patch.object(RUNNER, "run_experiment", return_value=completed),
                patch.object(RUNNER, "generate_experiment_reports", return_value=[report]),
                patch.object(RUNNER, "quiesce_application", return_value={"status": "clean", "application_state": "stopped (0 replicas)"}),
                patch.object(RUNNER, "notify") as notify,
                patch.object(RUNNER, "collect_evidence", side_effect=AssertionError("collection must be skipped")),
                patch.object(RUNNER, "finalize_artifacts", side_effect=AssertionError("finalization must be skipped")),
            ):
                self.assertEqual(0, RUNNER.main())

            ready = [call for call in notify.call_args_list if call.args[1] == "report_ready"]
            self.assertEqual(1, len(ready))
            self.assertEqual([str(report)], ready[0].args[2]["reports"])
            events = [call.args[1] for call in notify.call_args_list]
            self.assertEqual(["report_ready", "experiment_completed"], events)
            summary = next((root / "results").glob("*/summary.json"))
            self.assertEqual(["evidence", "audit"], json.loads(summary.read_text())["archives_skipped"])

    def test_bundle_ready_precedes_terminal_completion(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            experiment_dir = root / "experiments"
            experiment_dir.mkdir()
            (experiment_dir / "comparison.yaml").write_text("name: comparison\n", encoding="utf-8")
            report = root / "reports/comparison/report.md"
            args = argparse.Namespace(
                experiments=["comparison"], all=False, env=[], lab_root=str(root),
                experiment_dir=str(experiment_dir),
                result_dir=str(root / "results"), prometheus_url="http://prometheus",
                notify_hook="", skip_archives=False,
            )
            completed = {"experiment": "comparison", "targets": [], "exit_code": 0}
            artifacts = {
                "root": root / "final",
                "report": root / "final/report.md",
                "evidence": root / "final/evidence.tar.gz",
                "audit": root / "final/audit.tar.gz",
            }
            with (
                patch.object(RUNNER, "parse_args", return_value=args),
                patch.object(RUNNER, "selected_experiment_env", return_value={}),
                patch.object(RUNNER, "interactive_global_env", return_value={}),
                patch.object(RUNNER, "notify_hook_path", return_value=Path("/notify")),
                patch.object(RUNNER, "run_experiment", return_value=completed),
                patch.object(RUNNER, "generate_experiment_reports", return_value=[report]),
                patch.object(RUNNER, "collect_evidence", return_value={"errors": []}),
                patch.object(RUNNER, "finalize_artifacts", return_value=artifacts),
                patch.object(RUNNER, "quiesce_application", return_value={"status": "clean", "application_state": "stopped (0 replicas)"}),
                patch.object(RUNNER, "notify") as notify,
            ):
                self.assertEqual(0, RUNNER.main())

            self.assertEqual(
                ["report_ready", "bundle_ready", "experiment_completed"],
                [call.args[1] for call in notify.call_args_list],
            )
            self.assertEqual(
                str(artifacts["evidence"]),
                next(call for call in notify.call_args_list if call.args[1] == "bundle_ready").args[2]["artifacts"]["evidence"],
            )

    def test_artifact_failure_emits_terminal_failure(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            experiment_dir = root / "experiments"
            experiment_dir.mkdir()
            (experiment_dir / "comparison.yaml").write_text("name: comparison\n", encoding="utf-8")
            args = argparse.Namespace(
                experiments=["comparison"], all=False, env=[], lab_root=str(root),
                experiment_dir=str(experiment_dir),
                result_dir=str(root / "results"), prometheus_url="http://prometheus",
                notify_hook="", skip_archives=False,
            )
            with (
                patch.object(RUNNER, "parse_args", return_value=args),
                patch.object(RUNNER, "selected_experiment_env", return_value={}),
                patch.object(RUNNER, "interactive_global_env", return_value={}),
                patch.object(RUNNER, "notify_hook_path", return_value=Path("/notify")),
                patch.object(RUNNER, "run_experiment", return_value={"experiment": "comparison", "targets": [], "exit_code": 0}),
                patch.object(RUNNER, "generate_experiment_reports", return_value=[root / "report.md"]),
                patch.object(RUNNER, "collect_evidence", side_effect=RuntimeError("collection failed")),
                patch.object(RUNNER, "quiesce_application", return_value={"status": "clean", "application_state": "stopped (0 replicas)"}),
                patch.object(RUNNER, "notify") as notify,
            ):
                with self.assertRaisesRegex(RuntimeError, "collection failed"):
                    RUNNER.main()

            self.assertEqual("experiment_failed", notify.call_args_list[-1].args[1])
            self.assertEqual("collection failed", notify.call_args_list[-1].args[2]["error"])

    def test_generated_deployment_plan_owns_stub_replicas(self) -> None:
        command = RUNNER.command_for_run(
            Path("/opt/ckc-lab/libexec/run-target.sh"),
            {
                "profile": "ckc",
                "deployment_plan_path": "/tmp/deployment-plan.yaml",
                "stub_replicas": 3,
            },
            "resolved-test.yaml",
            {},
        )

        self.assertNotIn("--stub-replicas", command)

    def test_kafka_topology_is_passed_as_a_runner_flag(self) -> None:
        command = RUNNER.command_for_run(
            Path("/opt/ckc-lab/libexec/run-target.sh"),
            {"deployment": "ckc.yaml"},
            "smoke.yaml",
            {"LAB_KAFKA_TOPOLOGY": "cluster"},
        )
        self.assertIn("--kafka-topology", command)
        self.assertEqual("cluster", command[command.index("--kafka-topology") + 1])

    def test_kafka_cluster_configuration_becomes_fixed_runner_environment(self) -> None:
        kafka, environment = RUNNER.kafka_lab_environment({"kafka": {
            "implementation": "apache-kafka",
            "topology": "cluster",
            "brokers": 3,
            "replication_factor": 2,
            "min_insync_replicas": 2,
            "resources": {"cpu_per_broker": 0.5, "memory_per_broker": "1536Mi", "heap_per_broker": "1Gi"},
        }})

        self.assertEqual(2, kafka["replication_factor"])
        self.assertEqual("3", environment["LAB_KAFKA_BROKER_COUNT"])
        self.assertEqual("0.5", environment["LAB_KAFKA_CPU_PER_BROKER"])
        self.assertEqual("1536Mi", environment["LAB_KAFKA_MEMORY_PER_BROKER"])
        self.assertEqual("1Gi", environment["LAB_KAFKA_HEAP_PER_BROKER"])

        _, legacy_environment = RUNNER.kafka_lab_environment({"kafka_topology": "single"})
        self.assertEqual({"LAB_KAFKA_TOPOLOGY": "single"}, legacy_environment)

    def test_kafka_transport_becomes_fixed_runner_environment(self) -> None:
        kafka, environment = RUNNER.kafka_lab_environment({"kafka": {
            "implementation": "apache-kafka",
            "topology": "single",
            "transport": "tls",
            "brokers": 1,
            "replication_factor": 1,
            "min_insync_replicas": 1,
            "resources": {"cpu_per_broker": 2, "memory_per_broker": "4Gi", "heap_per_broker": "2Gi"},
        }})

        self.assertEqual("tls", kafka["transport"])
        self.assertEqual("tls", environment["LAB_KAFKA_TRANSPORT"])

    def test_target_scheduling_becomes_runner_start_flags(self) -> None:
        command = RUNNER.command_for_run(
            Path("/opt/ckc-lab/libexec/run-target.sh"),
            {
                "profile": "ckc",
                "scheduling": {"alignment": "utc_hour", "minimum_lead_time": "5m"},
            },
            "tls-smoke.yaml",
            {},
        )

        self.assertEqual("utc_hour", command[command.index("--start-alignment") + 1])
        self.assertEqual("300", command[command.index("--minimum-lead-time-seconds") + 1])

    def test_target_executor_accepts_scheduling_flags(self) -> None:
        executor = (HELPERS.parent / "libexec/run-target.sh").read_text(encoding="utf-8")

        self.assertIn("--start-alignment)", executor)
        self.assertIn("--minimum-lead-time-seconds)", executor)
        self.assertIn('start-alignment must be none or utc_hour', executor)
        self.assertIn('Creating load-test Job for scheduled start at ${LOAD_TEST_STARTED_AT}', executor)
        self.assertIn('Load-test generator ready; waiting for scheduled start at ${LOAD_TEST_STARTED_AT}', executor)
        self.assertNotIn('sleep "${LOAD_TEST_WAIT_SECONDS}"', executor)

    def test_shared_application_contract_maps_to_target_runner_planner_flags(self) -> None:
        command = RUNNER.command_for_run(
            Path("/opt/ckc-lab/libexec/run-target.sh"),
            {
                "profile": "ckc",
                "planning_latency": {"order_ms": 50, "batch_ms": 50, "telemetry_ms": 150},
                "application": {
                    "replicas": 2,
                    "resources": {"requests": {"cpu": "500m", "memory": "768Mi"}},
                    "hpa": {"enabled": True, "min_replicas": 2, "max_replicas": 6},
                },
            },
            "smoke.yaml",
            {},
        )

        self.assertIn("--replicas", command)
        self.assertIn("--demo-cpu-request", command)
        self.assertIn("--hpa-enabled", command)
        self.assertIn("--hpa-min-replicas", command)
        self.assertIn("--hpa-max-replicas", command)

    def test_each_target_runs_with_its_own_resolved_test_snapshot(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repository = Path(__file__).resolve().parents[4]
            source = yaml.safe_load(
                (repository / "demo/infra/experiments/smoke.yaml").read_text(encoding="utf-8")
            )
            source["name"] = "comparison"
            source["environments"] = {"internal-lab": {"lab": {"profile": "installed", "kafka": {
                "topology": "cluster",
                "brokers": 3,
                "replication_factor": 2,
                "min_insync_replicas": 2,
                "resources": {"cpu_per_broker": 0.5, "memory_per_broker": "1536Mi", "heap_per_broker": "1Gi"},
            }}}}
            source["workload"]["load"].update({"base_tps": 1000, "workers": 4})
            source["workload"]["chaos"] = [
                {"at": "30s", "duration": "10s", "type": "service_crash", "target": "kafka"}
            ]
            baseline = copy.deepcopy(source["targets"][0])
            baseline["name"] = "baseline"
            ckc = copy.deepcopy(baseline)
            ckc["name"] = "ckc"
            source["targets"] = [
                baseline,
                {**ckc, "workload": {"load": {"base_tps": 2000, "workers": 20}}},
            ]
            experiment = root / "comparison.yaml"
            experiment.write_text(yaml.safe_dump(source, sort_keys=False), encoding="utf-8")
            calls: list[dict] = []
            global_envs: list[dict] = []

            def run_one(*args, **kwargs):
                global_envs.append(args[3])
                target = args[4]
                calls.append(target)
                return {
                    "target": target["id"],
                    "resolved_test_path": target["resolved_test_path"],
                    "exit_code": 0,
                    "interrupted": False,
                    "env": {"AUDIT_LOG_ENABLED": "false"},
                    "audit_dir": "",
                }

            with (
                patch.object(RUNNER, "run_one", side_effect=run_one),
                patch.object(RUNNER, "prepare_experiment_runtime") as prepare_runtime,
                patch.object(RUNNER, "change_performance_policy") as cpu,
                patch.object(RUNNER, "notify") as notify,
            ):
                summary = RUNNER.run_experiment(
                    experiment,
                    root / "run-target.sh",
                    root,
                    root / "results",
                    "set-a",
                    {},
                    None,
                )

            self.assertEqual([1000, 2000], [call["base_tps"] for call in calls])
            self.assertEqual(["acquire", "release"], [call.args[1] for call in cpu.call_args_list])
            prepare_runtime.assert_called_once()
            self.assertEqual("cluster", prepare_runtime.call_args.args[2]["LAB_KAFKA_TOPOLOGY"])
            self.assertEqual("3", prepare_runtime.call_args.args[2]["LAB_KAFKA_BROKER_COUNT"])
            self.assertEqual(["cluster", "cluster"], [env["LAB_KAFKA_TOPOLOGY"] for env in global_envs])
            self.assertNotIn("CKC_ALLOW_KAFKA_CHAOS_RESTART", global_envs[0])
            self.assertEqual("true", global_envs[1]["CKC_ALLOW_KAFKA_CHAOS_RESTART"])
            self.assertEqual(["2", "2"], [env["LAB_KAFKA_REPLICATION_FACTOR"] for env in global_envs])
            self.assertEqual(["0.5", "0.5"], [env["LAB_KAFKA_CPU_PER_BROKER"] for env in global_envs])
            self.assertEqual("cluster", summary["kafka_topology"])
            self.assertEqual(2, summary["kafka"]["replication_factor"])
            self.assertNotEqual(calls[0]["resolved_test_path"], calls[1]["resolved_test_path"])
            self.assertEqual(4, yaml.safe_load(Path(calls[0]["resolved_test_path"]).read_text())["load_test"]["workers"])
            self.assertEqual(20, yaml.safe_load(Path(calls[1]["resolved_test_path"]).read_text())["load_test"]["workers"])
            self.assertEqual(2, len(summary["target_resolved_tests"]))
            start = next(call for call in notify.call_args_list if call.args[1] == "experiment_started")
            self.assertEqual("internal-lab", start.args[2]["environment"]["name"])
            self.assertEqual("cluster", start.args[2]["kafka"]["topology"])
            self.assertEqual(["baseline", "ckc"], [target["name"] for target in start.args[2]["targets"]])
            self.assertEqual(240, start.args[2]["expected_duration_seconds"])
            events = [call.args[1] for call in notify.call_args_list]
            self.assertIn("measurements_finished", events)
            self.assertNotIn("experiment_finished", events)

    def test_only_kafka_restart_chaos_authorizes_runtime_timestamp_change(self) -> None:
        self.assertTrue(RUNNER.target_restarts_kafka({
            "chaos_steps": [{"type": "service_crash", "target": "kafka"}],
        }))
        self.assertTrue(RUNNER.target_restarts_kafka({
            "chaos_steps": [{"type": "service_restart", "target": "kafka"}],
        }))
        self.assertFalse(RUNNER.target_restarts_kafka({
            "chaos_steps": [{"type": "service_outage", "target": "kafka"}],
        }))
        self.assertFalse(RUNNER.target_restarts_kafka({
            "chaos_steps": [{"type": "service_crash", "target": "redis"}],
        }))

    def test_each_experiment_restores_cpu_and_quiesces_application_before_analysis(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repository = Path(__file__).resolve().parents[4]
            source = yaml.safe_load(
                (repository / "demo/infra/experiments/smoke.yaml").read_text(encoding="utf-8")
            )
            source["targets"] = [source["targets"][0]]
            experiment = root / "comparison.yaml"
            experiment.write_text(yaml.safe_dump(source, sort_keys=False), encoding="utf-8")
            events: list[str] = []

            def run_one(*args, **_kwargs):
                events.append("load and drain")
                target = args[4]
                run_dir = root / "runs" / f"run-{events.count('load and drain')}"
                audit_dir = run_dir / "audit"
                audit_dir.mkdir(parents=True)
                (audit_dir / "audit-run-a.log").write_text("P|1|0|1|1|1|order-a\n", encoding="utf-8")
                return {
                    "target": target["id"],
                    "name": target["name"],
                    "resolved_test_path": target["resolved_test_path"],
                    "run_dir": str(run_dir),
                    "audit_dir": str(audit_dir),
                    "exit_code": 0,
                    "interrupted": False,
                    "env": {"AUDIT_LOG_ENABLED": "true"},
                }

            def quiesce(*_args, **_kwargs):
                events.append("quiesce")
                return {"status": "clean", "application_state": "stopped (0 replicas)"}

            def analyze(*_args, **_kwargs):
                self.assertEqual(["release", "quiesce"], events[-2:])
                events.append("analyze")
                return {"exit_code": 0}

            with (
                patch.object(RUNNER, "run_one", side_effect=run_one),
                patch.object(RUNNER, "prepare_experiment_runtime", side_effect=lambda *_: events.append("warm-up")),
                patch.object(RUNNER, "ensure_application_quiesced", side_effect=quiesce),
                patch.object(
                    RUNNER,
                    "change_performance_policy",
                    side_effect=lambda _root, action: events.append(action),
                ),
                patch.object(RUNNER, "analyze_one", side_effect=analyze),
                patch.object(RUNNER, "notify"),
            ):
                for index in range(2):
                    summary = RUNNER.run_experiment(
                        experiment, root / "run-target.sh", root, root / f"results-{index}", "set-a", {}, None,
                    )
                    self.assertEqual(0, summary["exit_code"])

            self.assertEqual(["acquire", "warm-up", "load and drain", "release", "quiesce", "analyze"] * 2, events)

    def test_warmup_qualification_failure_overrides_successful_load_execution(self) -> None:
        repository = Path(__file__).resolve().parents[4]
        experiment = repository / "demo/infra/experiments/ckc-spring-boot-warmup-scale-up-local.yaml"
        for has_audit in (True, False):
            with self.subTest(has_audit=has_audit), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                audit = root / "run-a" / "audit"
                audit.mkdir(parents=True)
                if has_audit:
                    (audit / "audit-run-a.log").write_text("P|1|0|1|1|1|order-a\n", encoding="utf-8")
                target_result = {
                    "target": "ckc-spring-boot", "name": "ckc-spring-boot", "resolved_test_path": str(experiment),
                    "run_dir": str(audit.parent), "audit_dir": str(audit), "interrupted": False,
                    "exit_code": 0, "run_status": {"status": "completed"}, "env": {"AUDIT_LOG_ENABLED": "true"},
                }

                with (
                    patch.object(RUNNER, "run_one", return_value=target_result),
                    patch.object(RUNNER, "prepare_experiment_runtime"),
                    patch.object(RUNNER, "ensure_application_quiesced", return_value={"status": "clean"}),
                    patch.object(RUNNER, "change_performance_policy"),
                    patch.object(RUNNER, "analyze_one", return_value={"exit_code": 2}) as analyze,
                    patch.object(RUNNER, "notify"),
                ):
                    summary = RUNNER.run_experiment(
                        experiment, root / "run-target.sh", root, root / "results", "set-a", {}, None
                    )

                self.assertEqual(2 if has_audit else 1, summary["exit_code"])
                self.assertEqual(int(has_audit), analyze.call_count)
                target, = summary["targets"]
                self.assertTrue(target["verify_warmup_scale_up"])
                self.assertEqual("failed", target["run_status"]["status"])
                self.assertEqual(1, target["exit_code"])

    def test_interrupted_target_restores_cpu_and_skips_audit_analysis(self) -> None:
        repository = Path(__file__).resolve().parents[4]
        experiment = repository / "demo/infra/experiments/smoke.yaml"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result = {
                "target": "baseline", "resolved_test_path": str(experiment),
                "exit_code": 130, "interrupted": True,
            }
            with (
                patch.object(RUNNER, "run_one", return_value=result) as target,
                patch.object(RUNNER, "prepare_experiment_runtime"),
                patch.object(RUNNER, "change_performance_policy") as cpu,
                patch.object(RUNNER, "analyze_one") as analyze,
                patch.object(RUNNER, "notify"),
            ):
                summary = RUNNER.run_experiment(
                    experiment, root / "run-target.sh", root, root / "results", "set-a", {}, None,
                )

        target.assert_called_once()
        analyze.assert_not_called()
        self.assertEqual(["acquire", "release"], [call.args[1] for call in cpu.call_args_list])
        self.assertTrue(summary["cancelled"])

    def test_failed_application_quiesce_aborts_before_audit_analysis(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repository = Path(__file__).resolve().parents[4]
            source = yaml.safe_load(
                (repository / "demo/infra/experiments/smoke.yaml").read_text(encoding="utf-8")
            )
            source["targets"] = [source["targets"][0]]
            experiment = root / "comparison.yaml"
            experiment.write_text(yaml.safe_dump(source, sort_keys=False), encoding="utf-8")

            def run_one(*args, **_kwargs):
                target = args[4]
                run_dir = root / "runs/run-a"
                audit_dir = run_dir / "audit"
                audit_dir.mkdir(parents=True)
                (audit_dir / "audit-run-a.log").write_text("P|1|0|1|1|1|order-a\n", encoding="utf-8")
                return {
                    "target": target["id"], "name": target["name"],
                    "resolved_test_path": target["resolved_test_path"],
                    "run_dir": str(run_dir), "audit_dir": str(audit_dir),
                    "exit_code": 0, "interrupted": False,
                    "env": {"AUDIT_LOG_ENABLED": "true"},
                }

            with (
                patch.object(RUNNER, "run_one", side_effect=run_one),
                patch.object(RUNNER, "prepare_experiment_runtime"),
                patch.object(RUNNER, "change_performance_policy"),
                patch.object(RUNNER, "ensure_application_quiesced", return_value={
                    "status": "incomplete", "application_state": "cleanup incomplete", "error": "pod remains"
                }),
                patch.object(RUNNER, "analyze_one", side_effect=AssertionError("analysis must not start")),
                patch.object(RUNNER, "notify") as notify,
            ):
                with self.assertRaisesRegex(RuntimeError, "could not be stopped"):
                    RUNNER.run_experiment(
                        experiment, root / "run-target.sh", root, root / "results", "set-a", {}, None
                    )

            self.assertNotIn("measurements_finished", [call.args[1] for call in notify.call_args_list])

    def test_target_preparation_failure_aborts_remaining_targets(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repository = Path(__file__).resolve().parents[4]
            source = yaml.safe_load(
                (repository / "demo/infra/experiments/smoke.yaml").read_text(encoding="utf-8")
            )
            first = copy.deepcopy(source["targets"][0])
            first["name"] = "first"
            second = copy.deepcopy(source["targets"][0])
            second["name"] = "second"
            source["targets"] = [first, second]
            experiment = root / "comparison.yaml"
            experiment.write_text(yaml.safe_dump(source, sort_keys=False), encoding="utf-8")
            failed = {
                "name": "first",
                "exit_code": 1,
                "interrupted": False,
                "preparation_failed": True,
            }

            with (
                patch.object(RUNNER, "run_one", return_value=failed) as run_one,
                patch.object(RUNNER, "prepare_experiment_runtime"),
                patch.object(RUNNER, "change_performance_policy") as cpu,
                patch.object(RUNNER, "notify"),
            ):
                with self.assertRaisesRegex(RuntimeError, "failed during preparation"):
                    RUNNER.run_experiment(
                        experiment,
                        root / "run-target.sh",
                        root,
                        root / "results",
                        "set-a",
                        {},
                        None,
                    )

            run_one.assert_called_once()
            self.assertEqual(["acquire", "release"], [call.args[1] for call in cpu.call_args_list])


if __name__ == "__main__":
    unittest.main()
