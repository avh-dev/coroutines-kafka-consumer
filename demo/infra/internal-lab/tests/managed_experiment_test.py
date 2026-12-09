from __future__ import annotations

import importlib.util
import io
import json
import os
import shutil
import signal
import subprocess
import subprocess
import sys
import tempfile
import unittest
from contextlib import contextmanager, redirect_stdout
from pathlib import Path
from unittest import mock

import yaml


ROOT = Path(__file__).resolve().parents[1]
ENTRYPOINT = ROOT / "assets/libexec/experiment-service.py"
UNIT = ROOT / "assets/systemd/ckc-experiment.service.in"
SPEC = importlib.util.spec_from_file_location("managed_experiment_for_test", ENTRYPOINT)
assert SPEC and SPEC.loader
MANAGED = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = MANAGED
SPEC.loader.exec_module(MANAGED)


class ManagedExperimentTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.manager = MANAGED.ManagedExperiment(self.root)
        self.manager.state_dir.mkdir(parents=True)
        (self.root / "helpers").symlink_to(ROOT / "assets/helpers", target_is_directory=True)
        catalog = self.root / "experiments"
        catalog.mkdir()
        self.paths = [catalog / name for name in ("baseline.yaml", "ckc.yaml", "repeat.yaml")]
        for path in self.paths:
            shutil.copyfile(ROOT.parent / "experiments/smoke.yaml", path)
        signals = mock.patch.object(MANAGED.signal, "signal")
        signals.start()
        self.addCleanup(signals.stop)

    def request(self, *, legacy=False) -> dict:
        request = {
            "experiment": self.paths[0].name,
            "env": ["AUDIT_LOG_ENABLED=true"],
            "skip_archives": True,
        }
        if not legacy:
            request["experiments"] = [path.name for path in self.paths]
            request["queue"] = MANAGED.new_queue(self.paths)
        self.manager.save(request)
        return request

    def queue(self) -> dict:
        return MANAGED.load_document(self.manager.request_path)["queue"]

    def run_queue(self, *codes: int) -> tuple[mock.Mock, int, str]:
        expected = iter(codes)

        def launch(command, **_kwargs):
            self.assertFalse(self.manager.progress_path.exists())
            self.manager.progress_path.write_text(
                json.dumps({"experiment_set_id": Path(command[1]).stem + "-run"}), encoding="utf-8",
            )
            child = mock.Mock()
            child.wait.return_value = next(expected)
            return child

        with mock.patch.object(MANAGED.subprocess, "Popen", side_effect=launch) as popen:
            with redirect_stdout(io.StringIO()) as output:
                result = self.manager.run()
        return popen, result, output.getvalue()

    def test_unit_retains_a_locked_cpu_restore_fallback(self) -> None:
        unit = UNIT.read_text(encoding="utf-8")

        self.assertNotIn("cluster-performance-acquire.sh", unit)
        self.assertIn("ExecStart=@EXPERIMENT_SERVICE@ run", unit)
        self.assertIn("ExecStopPost=-@LAB_ROOT@/libexec/quiesce-application.sh --timeout-seconds 30", unit)
        self.assertIn("ExecStopPost=@EXPERIMENT_SERVICE@ finalize", unit)
        self.assertIn("KillSignal=SIGINT", unit)
        self.assertIn("KillMode=mixed", unit)
        self.assertIn("StandardOutput=append:@LAB_ROOT@/logs/managed-experiment.log", unit)

    def submit_checkout(self) -> tuple[list[str], str]:
        catalog = self.root / "experiments"
        subprocess.run(["git", "init", "-q", str(catalog)], check=True)
        git = ["git", "-C", str(catalog), "-c", "user.name=Unit Test", "-c", "user.email=unit@example.com"]
        subprocess.run([*git, "add", "."], check=True)
        subprocess.run([*git, "commit", "-qm", "submit smoke"], check=True)
        subprocess.run([*git, "tag", "test-lightweight"], check=True)
        subprocess.run([*git, "tag", "-am", "release", "test-annotated"], check=True)
        sha = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()
        (self.root / "config").mkdir()
        (self.root / "config/kubeconfig").touch()
        with (
            mock.patch("run_provenance.check_checkout_launch"),
            mock.patch.object(MANAGED, "systemctl", side_effect=[
                "inactive", f"{{ path={self.manager.state_dir}/experiment-service.py ; }}", "", "",
            ]),
        ):
            self.manager.start({"experiments": [path.name for path in self.paths]})
        return git, sha

    def test_checkout_queue_pins_resolved_definition_and_rejects_a_new_commit(self) -> None:
        git, sha = self.submit_checkout()
        accepted = MANAGED.load_document(self.manager.request_path)["accepted_checkout"]
        self.assertEqual(sha, accepted["revision"]["sha"])
        self.assertTrue(accepted["revision"]["branch"])
        self.assertEqual(["test-annotated", "test-lightweight"], accepted["revision"]["tags"])
        definition = accepted["definitions"][self.paths[0].name]
        self.assertEqual("smoke", definition["experiment"]["name"])
        self.assertTrue(definition["targets"])

        self.paths[0].unlink()
        subprocess.run([*git, "add", "-u"], check=True)
        subprocess.run([*git, "commit", "-qm", "remove smoke"], check=True)
        with mock.patch.object(MANAGED.subprocess, "Popen", wraps=subprocess.Popen) as popen:
            self.assertEqual(1, self.manager.run())
        self.assertEqual("failed", self.queue()["status"])
        self.assertIn("Checkout changed after submission", self.queue()["error"])
        self.assertIn(sha, self.queue()["error"])
        self.assertFalse(any("run-experiment.sh" in str(call) for call in popen.call_args_list))
        progress = MANAGED.load_document(self.manager.progress_path)
        self.assertEqual(self.queue()["error"], progress["label"])

    def test_runner_reports_head_change_after_queue_service_check(self) -> None:
        git, accepted_sha = self.submit_checkout()
        (self.root / "bin").mkdir()
        (self.root / "bin/run-experiment.sh").symlink_to(ROOT / "assets/bin/run-experiment.sh")
        wrapper = self.root / "bin/with-docker-group.sh"
        wrapper.write_text('#!/bin/sh\nexec "$@"\n', encoding="utf-8")
        wrapper.chmod(0o755)
        real_popen = subprocess.Popen
        actual_sha = None

        def launch(command, **kwargs):
            nonlocal actual_sha
            if command[0] == str(wrapper):
                # The manager has already checked HEAD. Change it before the runner starts.
                self.paths[0].unlink()
                subprocess.run([*git, "add", "-u"], check=True)
                subprocess.run([*git, "commit", "-qm", "remove the queued experiment"], check=True)
                actual_sha = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()
                kwargs["stdout"] = subprocess.DEVNULL
                kwargs["stderr"] = subprocess.DEVNULL
            return real_popen(command, **kwargs)

        with (
            mock.patch.dict(os.environ, {"LAB_ROOT": str(self.root)}),
            mock.patch.object(MANAGED.subprocess, "Popen", side_effect=launch),
        ):
            self.assertEqual(1, self.manager.run())

        with mock.patch.object(MANAGED, "systemctl", return_value="Result=exit-code"):
            _, request, progress = self.manager.snapshot()
        queue = request["queue"]
        self.assertEqual("failed", queue["status"])
        self.assertEqual("failed", queue["experiments"][0]["status"])
        self.assertEqual(queue["error"], progress["details"]["error"])
        self.assertIsNotNone(actual_sha)
        self.assertIn(f"expected {accepted_sha}, found {actual_sha}", queue["error"])
        self.assertFalse((self.root / "results").exists())

    def test_installed_service_rejects_queue_after_switch_to_unchecked_entrypoints(self) -> None:
        # Track the executable paths and experiment definition in the same checkout.
        checkout = self.root / "experiments"
        assets = checkout / "assets"
        assets.mkdir()
        for part in ("bin", "libexec", "systemd"):
            shutil.copytree(ROOT / "assets" / part, assets / part)
            (self.root / part).symlink_to(assets / part, target_is_directory=True)
        git, accepted_sha = self.submit_checkout()

        fake_systemctl = self.root / "systemctl"
        fake_systemctl.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        fake_systemctl.chmod(0o755)
        environment = {**os.environ, "LAB_ROOT": str(self.root), "HOME": str(self.root),
                       "PATH": f"{self.root}:{os.environ['PATH']}"}
        subprocess.run([self.root / "libexec/install-user-service.sh"], env=environment, check=True, stdout=subprocess.DEVNULL)
        unit = (self.root / ".config/systemd/user/ckc-experiment.service").read_text(encoding="utf-8")
        self.assertIn(f"ExecStart={self.manager.state_dir}/experiment-service.py run", unit)
        self.assertFalse((self.manager.state_dir / "experiment-service.py").is_symlink())

        # This revision would invoke its runner without checking the accepted request.
        marker = self.root / "runner-started"
        (assets / "libexec/experiment-service.py").write_text(
            f'#!/bin/sh\nexec "{self.root}/bin/run-experiment.sh"\n', encoding="utf-8",
        )
        (assets / "bin/run-experiment.sh").write_text(f'#!/bin/sh\ntouch "{marker}"\n', encoding="utf-8")
        self.paths[0].write_text("name: changed\n", encoding="utf-8")
        subprocess.run([*git, "add", "."], check=True)
        subprocess.run([*git, "commit", "-qm", "revision without checkout guards"], check=True)
        previous_sha = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()
        subprocess.run([*git, "switch", "--quiet", "--detach", accepted_sha], check=True)
        subprocess.run([*git, "switch", "--quiet", "--detach", previous_sha], check=True)

        command = next(line.removeprefix("ExecStart=") for line in unit.splitlines() if line.startswith("ExecStart="))
        clean_environment = environment.copy()
        clean_environment.pop("PYTHONPATH", None)
        result = subprocess.run(command.split(), env=clean_environment, capture_output=True, text=True)
        self.assertEqual(1, result.returncode, result.stderr)
        self.assertFalse(marker.exists())
        self.assertIn(f"expected {accepted_sha}, found {previous_sha}", self.queue()["error"])
        self.assertEqual(self.queue()["error"], MANAGED.load_document(self.manager.progress_path)["label"])

    @mock.patch.object(MANAGED, "systemctl")
    def test_start_validates_installed_files_and_starts_the_unit_once(self, systemctl: mock.Mock) -> None:
        systemctl.return_value = "inactive"
        self.manager.start({"experiments": [path.name for path in reversed(self.paths)]})
        self.assertEqual(
            [
                mock.call("show", "--property=ActiveState", "--value", MANAGED.UNIT, capture=True),
                mock.call("reset-failed", MANAGED.UNIT, capture=True, check=False),
                mock.call("start", MANAGED.UNIT),
            ],
            systemctl.call_args_list,
        )
        self.assertEqual(
            [path.name for path in reversed(self.paths)],
            [entry["experiment"] for entry in self.queue()["experiments"]],
        )

        systemctl.reset_mock()
        broken = yaml.safe_load(self.paths[1].read_text(encoding="utf-8"))
        broken["targets"][0]["annotation_label"] = ""
        self.paths[1].write_text(yaml.safe_dump(broken), encoding="utf-8")
        previous = self.manager.request_path.read_bytes()
        with self.assertRaisesRegex(ValueError, r"ckc\.yaml: .*annotation_label must not be blank"):
            self.manager.start({"experiments": [path.name for path in self.paths]})
        systemctl.assert_not_called()
        self.assertEqual(previous, self.manager.request_path.read_bytes())

    def test_legacy_request_executes_one_experiment_with_existing_options(self) -> None:
        self.request(legacy=True)
        popen, result, _ = self.run_queue(0)
        self.assertEqual(0, result)

        command = popen.call_args.args[0]
        self.assertEqual(str(self.root / "bin/run-experiment.sh"), command[0])
        self.assertIn(str(self.paths[0]), command)
        self.assertIn("AUDIT_LOG_ENABLED=true", command)
        self.assertIn("--skip-archives", command)
        self.assertEqual("succeeded", self.queue()["status"])

    def test_queue_runs_all_experiments_in_order(self) -> None:
        self.request()
        popen, result, output = self.run_queue(0, 0, 0)

        self.assertEqual(0, result)
        self.assertEqual([str(path) for path in self.paths], [call.args[0][1] for call in popen.call_args_list])
        self.assertEqual(popen.call_args_list[0].kwargs["env"], popen.call_args_list[1].kwargs["env"])
        self.assertLess(output.index("baseline.yaml succeeded"), output.index("ckc.yaml starting"))
        queue = self.queue()
        self.assertEqual("succeeded", queue["status"])
        self.assertEqual(["baseline-run", "ckc-run", "repeat-run"], [entry["run_id"] for entry in queue["experiments"]])

    def test_queue_preserves_failure_code_and_leaves_later_experiments_unstarted(self) -> None:
        self.request()
        popen, result, _ = self.run_queue(0, 7)

        self.assertEqual(7, result)
        self.assertEqual(2, popen.call_count)
        queue = self.queue()
        self.assertEqual("failed", queue["status"])
        self.assertEqual(7, queue["exit_code"])
        self.assertEqual(
            [
                ("baseline.yaml", "succeeded", 0, "baseline-run"),
                ("ckc.yaml", "failed", 7, "ckc-run"),
                ("repeat.yaml", "not_started", None, None),
            ],
            [tuple(entry[key] for key in ("experiment", "status", "exit_code", "run_id"))
             for entry in queue["experiments"]],
        )

    @mock.patch.object(MANAGED, "systemctl")
    def test_stop_accepted_between_experiments_preserves_success_without_launching_next(self, systemctl: mock.Mock) -> None:
        self.request()
        lock = self.manager.lock
        controller = MANAGED.ManagedExperiment(self.root)

        @contextmanager
        def stop_after_first_completion(name):
            with lock(name):
                yield
            queue = self.queue()
            if queue["status"] == "running" and queue["current_index"] is None:
                self.assertEqual("succeeded", queue["experiments"][0]["status"])
                controller.stop()

        with mock.patch.object(self.manager, "lock", side_effect=stop_after_first_completion):
            popen, result, _ = self.run_queue(0)

        self.assertEqual(130, result)
        popen.assert_called_once()
        systemctl.assert_called_once_with("stop", MANAGED.UNIT)
        queue = self.queue()
        self.assertEqual("cancelled", queue["status"])
        self.assertEqual(["succeeded", "not_started", "not_started"], [e["status"] for e in queue["experiments"]])
        self.assertEqual([0, None, None], [e["exit_code"] for e in queue["experiments"]])
        self.assertEqual(["baseline-run", None, None], [e["run_id"] for e in queue["experiments"]])

    @mock.patch.object(MANAGED, "systemctl")
    @mock.patch.object(MANAGED.subprocess, "Popen")
    def test_stop_after_launch_waits_until_the_runner_can_handle_sigint(
        self, popen: mock.Mock, systemctl: mock.Mock,
    ) -> None:
        self.request()
        child = popen.return_value
        waits = iter(range(3))
        controller = MANAGED.ManagedExperiment(self.root)

        def wait(timeout):
            attempt = next(waits)
            if attempt == 0:
                self.assertEqual(1, self.queue()["current_index"])
                controller.stop()
            elif attempt == 1:
                child.send_signal.assert_not_called()
                self.manager.progress_path.write_text('{"experiment_set_id": "baseline-run"}', encoding="utf-8")
            else:
                child.send_signal.assert_called_once_with(signal.SIGINT)
                self.manager.progress_path.write_text(json.dumps({
                    "experiment_set_id": "baseline-run",
                    "details": {"cpu_restoration": {"status": "restored"}},
                }), encoding="utf-8")
                return 130
            raise subprocess.TimeoutExpired("stub runner", timeout)

        child.wait.side_effect = wait
        with redirect_stdout(io.StringIO()):
            self.assertEqual(130, self.manager.run())

        popen.assert_called_once()
        systemctl.assert_called_once_with("stop", MANAGED.UNIT)
        queue = self.queue()
        self.assertEqual("cancelled", queue["status"])
        self.assertEqual({"status": "restored"}, queue["cpu_restoration"])
        self.assertEqual(["cancelled", "not_started", "not_started"], [e["status"] for e in queue["experiments"]])

    @mock.patch.object(MANAGED.subprocess, "Popen")
    def test_cancellation_without_cpu_confirmation_uses_finalizer_result(self, popen: mock.Mock) -> None:
        for retry_code, expected_status in ((0, "cancelled"), (1, "failed")):
            with self.subTest(retry_code=retry_code):
                self.request()

                def cancelled_child(timeout):
                    request = MANAGED.load_document(self.manager.request_path)
                    request["queue"]["status"] = "cancelling"
                    self.manager.save(request)
                    self.manager.progress_path.write_text('{"experiment_set_id": "baseline-run"}', encoding="utf-8")
                    return 1

                popen.return_value.wait.side_effect = cancelled_child
                with redirect_stdout(io.StringIO()):
                    self.assertEqual(130, self.manager.run())
                    self.assertEqual("cancelling", self.queue()["status"])
                    completed = subprocess.CompletedProcess([], retry_code, "", "retry write failed")
                    with mock.patch.object(MANAGED.subprocess, "run", return_value=completed) as release:
                        self.assertEqual(retry_code, self.manager.finalize())
                    release.assert_called_once_with(
                        [str(self.root / "libexec/cluster-performance-release.sh")], text=True, capture_output=True,
                    )

                queue = self.queue()
                self.assertEqual(expected_status, queue["status"])
                self.assertEqual(1 if retry_code else 130, queue["exit_code"])
                self.assertEqual(expected_status, queue["experiments"][0]["status"])
                expected_restoration = {"status": "failed", "error": "retry write failed"} if retry_code else {"status": "restored"}
                self.assertEqual(expected_restoration, queue["cpu_restoration"])

    @mock.patch.object(MANAGED.subprocess, "Popen")
    def test_cancellation_publishes_final_cpu_restoration_result(self, popen: mock.Mock) -> None:
        for retry_code in (0, 1):
            with self.subTest(retry_code=retry_code):
                self.request()

                def cancelled_child(timeout):
                    request = MANAGED.load_document(self.manager.request_path)
                    request["queue"]["status"] = "cancelling"
                    self.manager.save(request)
                    self.manager.progress_path.write_text(json.dumps({
                        "experiment_set_id": "baseline-run",
                        "details": {"cpu_restoration": {"status": "failed", "error": "first write failed"}},
                    }), encoding="utf-8")
                    return 1

                popen.return_value.wait.side_effect = cancelled_child
                with redirect_stdout(io.StringIO()):
                    self.assertEqual(130, self.manager.run())
                    self.assertEqual("cancelling", self.queue()["status"])
                    completed = subprocess.CompletedProcess([], retry_code, "", "retry write failed")
                    with mock.patch.object(MANAGED.subprocess, "run", return_value=completed) as release:
                        self.assertEqual(retry_code, self.manager.finalize())
                    release.assert_called_once_with(
                        [str(self.root / "libexec/cluster-performance-release.sh")], text=True, capture_output=True,
                    )

                queue = self.queue()
                if retry_code:
                    self.assertEqual("failed", queue["status"])
                    self.assertEqual(1, queue["exit_code"])
                    self.assertEqual({
                        "status": "failed", "error": "retry write failed", "initial_error": "first write failed",
                    }, queue["cpu_restoration"])
                else:
                    self.assertEqual("cancelled", queue["status"])
                    self.assertEqual(130, queue["exit_code"])
                    self.assertEqual({
                        "status": "restored", "initial_error": "first write failed",
                    }, queue["cpu_restoration"])
                self.assertEqual(queue["status"], queue["experiments"][0]["status"])
                self.assertEqual("not_started", queue["experiments"][1]["status"])

    @mock.patch.object(MANAGED.subprocess, "Popen")
    def test_runner_killed_during_cancellation_still_checks_cpu(self, popen: mock.Mock) -> None:
        self.request()

        def killed_child(timeout):
            request = MANAGED.load_document(self.manager.request_path)
            request["queue"]["status"] = "cancelling"
            self.manager.save(request)
            return -signal.SIGKILL

        popen.return_value.wait.side_effect = killed_child
        with redirect_stdout(io.StringIO()):
            self.assertEqual(130, self.manager.run())
            self.assertEqual("cancelling", self.queue()["status"])
            with mock.patch.object(self.manager, "restore_cpu", return_value={"status": "restored"}) as restore:
                self.assertEqual(0, self.manager.finalize())

        restore.assert_called_once_with()
        self.assertEqual("cancelled", self.queue()["status"])
        self.assertEqual({"status": "restored"}, self.queue()["cpu_restoration"])

    def test_entrypoint_rejects_path_traversal(self) -> None:
        self.manager.save({"experiment": "../smoke.yaml"})
        with self.assertRaisesRegex(ValueError, "invalid managed experiment"):
            self.manager.run()


if __name__ == "__main__":
    unittest.main()
