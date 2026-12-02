from __future__ import annotations

import importlib.util
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

import hardware_snapshot


LAB_SCRIPT = Path(__file__).resolve().parents[1] / "scripts/lab.py"
BOOTSTRAP_SCRIPT = Path(__file__).resolve().parents[1] / "scripts/bootstrap-host.sh"
SPEC = importlib.util.spec_from_file_location("ckc_lab_cli", LAB_SCRIPT)
assert SPEC and SPEC.loader
LAB = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = LAB
SPEC.loader.exec_module(LAB)


class LabCliTest(unittest.TestCase):
    def test_help_before_installing_pyyaml(self) -> None:
        for arguments in (["help"], ["--help"], ["setup", "--help"]):
            with self.subTest(arguments=arguments):
                result = subprocess.run(
                    [sys.executable, "-I", "-S", str(LAB_SCRIPT), *arguments],
                    capture_output=True,
                    text=True,
                    check=True,
                )
                self.assertIn("usage:", result.stdout)
                self.assertIn("setup", result.stdout)
                self.assertEqual("", result.stderr)

    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        self.public_key = self.root / "operator.pub"
        self.public_key.write_text("ssh-ed25519 test-key operator\n", encoding="utf-8")

    def tearDown(self) -> None:
        self.temporary_directory.cleanup()

    def write_config(self, *, topology: str = "single-host") -> Path:
        application_node = ""
        controller_roles = "[controller, k3s-server, services, application]"
        if topology == "split-application":
            controller_roles = "[controller, k3s-server, services]"
            application_node = """
  application:
    host: 192.0.2.11
    admin_user: alexey
    lab_address: 198.51.100.11
    k3s_name: app-node
    roles: [k3s-agent, application]
"""
        path = self.root / "lab.yaml"
        path.write_text(
            f"""version: 1
topology: {topology}
network:
  application_link: {"direct" if topology == "split-application" else "local"}
operator:
  public_key: {self.public_key}
runtime:
  user: ckc-lab
  root: /opt/ckc-lab
nodes:
  infra:
    host: 192.0.2.10
    admin_user: alexey
    lab_address: 192.0.2.10
    roles: {controller_roles}
{application_node}
""",
            encoding="utf-8",
        )
        return path

    def test_loads_single_host_configuration(self) -> None:
        config = LAB.load_config(self.write_config())

        self.assertEqual("ckc-lab", config.runtime_user)
        self.assertEqual("192.0.2.10", config.infra.lab_address)
        self.assertEqual("alexey", config.infra.admin_user)
        self.assertEqual(0, config.performance_cpu_khz)

    def checkout_config(self) -> Path:
        config_path = self.root / "checkout-state/lab.yaml"
        args = LAB.parser().parse_args([
            "--config", str(config_path), "init", "--checkout", "--non-interactive",
            "--lab-address", "192.0.2.10",
        ])
        with redirect_stdout(io.StringIO()):
            args.handler(args)
        return config_path

    @mock.patch.object(LAB, "run")
    def test_checkout_bootstrap_uses_current_user_and_local_state_without_a_key(self, run: mock.Mock) -> None:
        path = self.checkout_config()
        config = LAB.load_config(path)
        self.assertTrue(config.checkout)
        self.assertEqual(LAB.getpass.getuser(), config.runtime_user)
        self.assertEqual(path.parent, config.lab_root)
        self.assertIsNone(config.public_key)

        args = LAB.parser().parse_args(["--config", str(path), "bootstrap"])
        args.handler(args)

        command = run.call_args.args[0]
        self.assertEqual(["sudo", str(BOOTSTRAP_SCRIPT)], command[:2])
        self.assertIn("--checkout-controller", command)
        self.assertNotIn("--authorized-key-file", command)
        self.assertEqual(str(path.parent), command[command.index("--lab-root") + 1])

    def test_setup_resumes_worker_join_and_activates_topology_only_after_registry_check(self) -> None:
        path = self.checkout_config()
        root = path.parent
        token = root / "config/k3s-join-token"
        token.parent.mkdir()
        token.touch()
        old_result = root / "results/existing/summary.json"
        old_result.parent.mkdir(parents=True)
        old_result.write_text('{"status":"complete"}', encoding="utf-8")
        original_env = LAB.write_compatibility_environment(LAB.load_config(path)).read_bytes()
        digest = "sha256:" + "1" * 64
        image = f"192.0.2.10:5000/ckc-perf/demo-stubs@{digest}"
        version = "v1.31.6+k3s1"
        command = ["--config", str(path), "setup", "--add-worker"]
        with (
            mock.patch.object(LAB, "clean_head"),
            mock.patch.object(LAB, "bindings", return_value={"LAB_IMAGE_STUBS": image}),
            mock.patch.object(LAB, "manifest_digest", side_effect=[digest, None, digest]),
            mock.patch.object(LAB, "capture", return_value=mock.Mock(
                stdout=json.dumps({"clientVersion": {"gitVersion": "v1.32.0+k3s1"},
                                   "serverVersion": {"gitVersion": version}}),
            )) as capture,
            mock.patch.object(LAB.subprocess, "check_output", return_value="inactive\n"),
            mock.patch.object(LAB.subprocess, "run") as update,
            mock.patch.object(LAB, "prompt", side_effect=["worker-ssh", "operator", "192.0.2.11", "worker-node", "direct", "2000000"]) as prompt,
            mock.patch.object(LAB, "run") as run,
            mock.patch.object(LAB, "bootstrap_node") as bootstrap,
            mock.patch.object(LAB, "verify_worker_registry", side_effect=[ValueError("pull failed"), None]) as verify,
            mock.patch.object(LAB, "save_hardware_snapshot") as hardware,
            redirect_stdout(io.StringIO()) as output,
        ):
            start = LAB.parser().parse_args(command)
            with self.assertRaisesRegex(ValueError, "pull failed"):
                start.handler(start)
            self.assertFalse(LAB.load_config(path).split)
            pending = path.with_name(LAB.PENDING_WORKER_CONFIG)
            saved_request = pending.read_bytes()
            self.assertFalse((root / "config/lab.env").exists())
            hardware.assert_not_called()

            resume = LAB.parser().parse_args(["--config", str(path), "setup"])
            with self.assertRaisesRegex(ValueError, "Run 'lab up' and then retry 'lab setup'"):
                resume.handler(resume)
            repair = LAB.parser().parse_args(["--config", str(path), "up"])
            self.assertEqual(0, repair.handler(repair))
            self.assertEqual([str(LAB.UPDATE_SCRIPT), "--repair-images"], update.call_args.args[0][-2:])
            self.assertEqual(saved_request, pending.read_bytes())
            self.assertEqual(original_env, (root / "lab.env").read_bytes())
            start_experiment = LAB.parser().parse_args([
                "--config", str(path), "experiment", "start", "smoke.yaml", "--no-update",
            ])
            with self.assertRaisesRegex(ValueError, "Worker setup is pending"):
                start_experiment.handler(start_experiment)
            self.assertEqual(0, resume.handler(resume))
            self.assertEqual(6, prompt.call_count)
            self.assertEqual(2, verify.call_count)
            self.assertEqual(image, verify.call_args.args[1])
            self.assertEqual("agent", bootstrap.call_args.kwargs["node_role"])
            self.assertEqual(token, bootstrap.call_args.kwargs["token_file"])
            self.assertEqual(version, bootstrap.call_args.kwargs["k3s_version"])
            self.assertEqual(2, bootstrap.call_count)
            self.assertEqual(2, capture.call_count)
            hardware.assert_called_once()
            self.assertTrue(hardware.call_args.args[0].split)
            update.assert_called_once()
            self.assertTrue(all(call.args[0][2].endswith("configure-controller-peer.sh") for call in run.call_args_list))
        config = LAB.load_config(path)
        self.assertTrue(config.split)
        self.assertEqual(0, config.performance_cpu_khz)
        self.assertEqual(2_000_000, config.worker_cpu_khz)
        self.assertFalse(path.with_name(LAB.PENDING_WORKER_CONFIG).exists())
        self.assertIn("will restart k3s.service", output.getvalue())
        self.assertIn("LAB_TOPOLOGY=split-application", (root / "config/lab.env").read_text())
        self.assertIn("LAB_APPLICATION_TARGET=operator@worker-ssh", (root / "config/lab.env").read_text())
        self.assertEqual('{"status":"complete"}', old_result.read_text())

    def test_setup_restarts_controller_before_querying_version_on_resume(self) -> None:
        path = self.checkout_config()
        root = path.parent
        token = root / "config/k3s-join-token"
        token.parent.mkdir()
        token.write_text("test-token\n", encoding="utf-8")
        with mock.patch.object(LAB, "prompt", side_effect=[
            "worker-ssh", "operator", "192.0.2.11", "worker-node", "direct", "2000000",
        ]):
            topology = LAB.worker_candidate(LAB.load_config(path))
        pending = path.with_name(LAB.PENDING_WORKER_CONFIG)
        pending.write_text(LAB.yaml.safe_dump(topology), encoding="utf-8")

        digest = "sha256:" + "1" * 64
        image = f"192.0.2.10:5000/ckc-perf/demo-stubs@{digest}"
        version = "v1.31.6+k3s1"
        api_available = False

        def configure_peer(command: list[str]) -> None:
            nonlocal api_available
            self.assertEqual(["sudo", "bash", str(LAB.SCRIPT_DIR / "configure-controller-peer.sh"),
                              str(root), "192.0.2.11", "direct"], command)
            self.assertTrue(pending.is_file())
            api_available = True

        def kubectl_version(command: list[str]) -> subprocess.CompletedProcess[str]:
            if not api_available:
                raise subprocess.CalledProcessError(1, command, stderr="connection refused")
            self.assertEqual(["kubectl", "--kubeconfig", str(root / "config/kubeconfig"), "version", "-o", "json"], command)
            return subprocess.CompletedProcess(command, 0, stdout=json.dumps({"serverVersion": {"gitVersion": version}}))

        with (
            mock.patch.object(LAB, "clean_head"),
            mock.patch.object(LAB, "bindings", return_value={"LAB_IMAGE_STUBS": image}),
            mock.patch.object(LAB, "manifest_digest", return_value=digest),
            mock.patch.object(LAB.subprocess, "check_output", return_value="inactive\n"),
            mock.patch.object(LAB, "prompt") as prompt,
            mock.patch.object(LAB, "run", side_effect=configure_peer) as restart,
            mock.patch.object(LAB, "capture", side_effect=kubectl_version) as capture,
            mock.patch.object(LAB, "bootstrap_node") as bootstrap,
            mock.patch.object(LAB, "verify_worker_registry") as verify,
            mock.patch.object(LAB, "save_hardware_snapshot"),
            redirect_stdout(io.StringIO()),
        ):
            self.assertEqual(0, LAB.main(["--config", str(path), "setup"]))
            prompt.assert_not_called()
            restart.assert_called_once()
            capture.assert_called_once()
            bootstrap.assert_called_once()
            self.assertEqual(version, bootstrap.call_args.kwargs["k3s_version"])
            verify.assert_called_once()
        self.assertFalse(pending.exists())
        self.assertTrue(LAB.load_config(path).split)

    def test_setup_writes_hardware_snapshot_and_failed_refresh_preserves_it(self) -> None:
        path = self.checkout_config()
        snapshot_file = path.parent / LAB.SNAPSHOT_PATH
        snapshot = {"version": 1, "captured_at": "2026-12-01T10:00:00Z", "hosts": [{"name": "controller"}]}
        with (
            mock.patch.object(LAB, "clean_head"),
            mock.patch.object(LAB, "bootstrap_command") as bootstrap,
            mock.patch.object(LAB, "up_command", return_value=0) as up,
            mock.patch.object(LAB.subprocess, "check_output", return_value="inactive\n"),
            mock.patch.object(LAB, "collect_hardware_snapshot", side_effect=[snapshot, ValueError("invalid link")]),
            redirect_stdout(io.StringIO()),
        ):
            setup = LAB.parser().parse_args(["--config", str(path), "setup"])
            self.assertEqual(0, setup.handler(setup))
            bootstrap.assert_called_once()
            up.assert_called_once()
            self.assertEqual(snapshot, json.loads(snapshot_file.read_text()))
            refresh = LAB.parser().parse_args(["--config", str(path), "hardware", "refresh"])
            with self.assertRaisesRegex(ValueError, "invalid link"):
                refresh.handler(refresh)
            self.assertEqual(snapshot, json.loads(snapshot_file.read_text()))

    def test_setup_configures_bash_kubeconfig_without_overriding_operator_config(self) -> None:
        path = self.checkout_config()
        home = self.root / "operator-home"
        home.mkdir()
        bashrc = home / ".bashrc"
        bashrc.write_text("# existing settings\n", encoding="utf-8")
        kubeconfig = path.parent / "config/kubeconfig"
        kubeconfig.parent.mkdir()
        kubeconfig.write_text("test config\n", encoding="utf-8")
        kubeconfig.chmod(0o600)
        with (
            mock.patch.object(Path, "home", return_value=home),
            mock.patch.object(LAB, "clean_head"),
            mock.patch.object(LAB, "bootstrap_command"),
            mock.patch.object(LAB, "hardware_refresh_command"),
            mock.patch.object(LAB, "up_command", return_value=0),
            mock.patch.object(LAB.sys.stdin, "isatty", return_value=False),
            redirect_stdout(io.StringIO()),
        ):
            setup = LAB.parser().parse_args(["--config", str(path), "setup"])
            self.assertEqual(0, setup.handler(setup))
            first = bashrc.read_text(encoding="utf-8")
            self.assertTrue(first.startswith("# existing settings\n"))
            self.assertEqual(0, setup.handler(setup))
            self.assertEqual(first, bashrc.read_text(encoding="utf-8"))

        def loaded_kubeconfig(selected: str = "") -> str:
            return subprocess.check_output(
                ["bash", "--noprofile", "--norc", "-c", '. "$HOME/.bashrc"; printf "%s" "${KUBECONFIG:-}"'],
                env={**os.environ, "HOME": str(home), "KUBECONFIG": selected},
                text=True,
            )

        self.assertEqual(str(kubeconfig), loaded_kubeconfig())
        self.assertEqual("/another/cluster.yaml", loaded_kubeconfig("/another/cluster.yaml"))
        personal_config = home / ".kube/config"
        personal_config.parent.mkdir()
        personal_config.write_text("personal config\n", encoding="utf-8")
        self.assertEqual("", loaded_kubeconfig())
        self.assertEqual("personal config\n", personal_config.read_text(encoding="utf-8"))
        self.assertEqual(0o600, kubeconfig.stat().st_mode & 0o777)

    def test_refresh_preserves_snapshot_if_ethtool_omits_carrier(self) -> None:
        path = self.checkout_config()
        with mock.patch.object(LAB, "prompt", side_effect=[
            "worker-ssh", "operator", "192.0.2.11", "worker-node", "direct", "2000000",
        ]):
            topology = LAB.worker_candidate(LAB.load_config(path))
        path.write_text(LAB.yaml.safe_dump(topology), encoding="utf-8")
        snapshot_file = path.parent / LAB.SNAPSHOT_PATH
        snapshot_file.parent.mkdir()
        previous = b'{"version":1,"captured_at":"2026-12-01T10:00:00Z","hosts":[{"name":"controller","role":"controller"}]}\n'
        snapshot_file.write_bytes(previous)
        responses = [
            '[{"dev":"eno1","prefsrc":"192.0.2.10"}]',
            "Speed: 1000Mb/s\nDuplex: Full\nLink detected: yes\n",
            '[{"dev":"eno2","prefsrc":"192.0.2.11"}]',
            "Speed: 1000Mb/s\nDuplex: Full\n",
        ]
        with (
            mock.patch.object(LAB.subprocess, "check_output", return_value="inactive\n"),
            mock.patch.object(hardware_snapshot, "hardware_evidence"),
            mock.patch.object(hardware_snapshot, "network_inventory"),
            mock.patch.object(hardware_snapshot, "validate_worker_cpu"),
            mock.patch.object(hardware_snapshot, "command_text", side_effect=responses) as probe,
            redirect_stdout(io.StringIO()),
        ):
            args = LAB.parser().parse_args(["--config", str(path), "hardware", "refresh"])
            with self.assertRaisesRegex(ValueError, "confirmed carrier"):
                args.handler(args)
            self.assertEqual(4, probe.call_count)
        self.assertEqual(previous, snapshot_file.read_bytes())

    def test_lan_worker_clock_access_is_retained_by_controller_bootstrap(self) -> None:
        path = self.checkout_config()
        with mock.patch.object(LAB, "prompt", side_effect=[
            "worker-ssh", "operator", "192.0.2.11", "worker-node", "lan", "2000000",
        ]):
            topology = LAB.worker_candidate(LAB.load_config(path))
        path.write_text(LAB.yaml.safe_dump(topology), encoding="utf-8")

        with mock.patch.object(LAB, "run") as run:
            args = LAB.parser().parse_args(["--config", str(path), "bootstrap"])
            args.handler(args)
            run.assert_called_once()
            controller = run.call_args.args[0]
            self.assertEqual("192.0.2.11", controller[controller.index("--chrony-client-address") + 1])
            self.assertNotIn("--network-peer-address", controller)
            run.reset_mock()
            config = LAB.load_config(path)
            LAB.bootstrap_node(
                config, config.application, None, node_role="agent", token_file=self.root / "token",
                dry_run=True, k3s_version="v1.31.6+k3s1",
            )
            worker = run.call_args.args[0][-1]
            self.assertIn("--k3s-version v1.31.6+k3s1", worker)
            self.assertNotIn("--network-peer-address", worker)

    def test_worker_setup_lock_rejects_an_active_queue(self) -> None:
        config = LAB.load_config(self.checkout_config())
        with mock.patch.object(LAB.subprocess, "check_output", return_value="active\n"):
            with self.assertRaisesRegex(ValueError, "Stop the active experiment queue"):
                with LAB.worker_setup_lock(config):
                    self.fail("worker setup must wait until the queue stops")

    @mock.patch.object(LAB, "print_managed_status", return_value=0)
    @mock.patch.object(LAB.subprocess, "run")
    @mock.patch.object(LAB, "clean_head")
    def test_checkout_start_and_logs_use_local_entrypoints(self, _head: mock.Mock, run: mock.Mock, _status: mock.Mock) -> None:
        path = self.checkout_config()
        installed = path.parent / "state/experiment/experiment-service.py"
        installed.parent.mkdir(parents=True)
        installed.touch()
        args = LAB.parser().parse_args([
            "--config", str(path), "experiment", "start", "smoke.yaml", "--no-update",
        ])
        args.handler(args)
        command = run.call_args.args[0]
        self.assertEqual(
            ["env", f"LAB_ROOT={path.parent}", str(path.parent / "state/experiment/experiment-service.py"), "start"],
            command,
        )
        self.assertEqual(["smoke.yaml"], json.loads(run.call_args.kwargs["input"])["experiments"])

        args = LAB.parser().parse_args(["--config", str(path), "experiment", "logs", "--follow"])
        args.handler(args)
        self.assertEqual(["tail", "-f", "-n", "100", str(path.parent / "logs/managed-experiment.log")], run.call_args.args[0])

    def test_checkout_can_inspect_and_stop_an_active_queue_before_service_upgrade(self) -> None:
        config_path = self.checkout_config()
        root = config_path.parent
        assets = LAB_SCRIPT.parents[1] / "assets"
        (root / "libexec").symlink_to(assets / "libexec", target_is_directory=True)
        state = root / "state/experiment"
        state.mkdir(parents=True)
        request = state / "request.json"
        request.write_text(json.dumps({
            "experiment": "smoke.yaml",
            "queue": {
                "status": "running", "current_index": 1, "exit_code": None,
                "experiments": [{"experiment": "smoke.yaml", "status": "running", "exit_code": None}],
            },
        }), encoding="utf-8")
        systemctl = self.root / "systemctl"
        systemctl.write_text(
            """#!/bin/sh
case "$2" in
  show) printf 'ActiveState=active\nSubState=running\nResult=success\n' ;;
  stop) printf '%s\n' "$3" > "$LAB_ROOT/stop-requested" ;;
  *) exit 1 ;;
esac
""", encoding="utf-8",
        )
        systemctl.chmod(0o755)
        command = ["--config", str(config_path), "experiment"]
        with mock.patch.dict(os.environ, {"PATH": f"{self.root}:{os.environ['PATH']}"}):
            with redirect_stdout(io.StringIO()) as output:
                self.assertEqual(0, LAB.main([*command, "status", "--json"]))
            self.assertEqual("running", json.loads(output.getvalue())["queue"]["status"])
            with redirect_stdout(io.StringIO()):
                self.assertEqual(0, LAB.main([*command, "stop"]))
            self.assertEqual("cancelling", json.loads(request.read_text(encoding="utf-8"))["queue"]["status"])
            self.assertEqual("ckc-experiment.service", (root / "stop-requested").read_text().strip())

        with mock.patch.object(LAB, "clean_head"), mock.patch.object(LAB, "up_command") as up:
            for options in ([], ["--no-update"]):
                with self.subTest(options=options), self.assertRaisesRegex(ValueError, "Run 'lab up'"):
                    args = LAB.parser().parse_args([*command, "start", *options, "smoke.yaml"])
                    args.handler(args)
            up.assert_not_called()

    def test_dirty_checkout_blocks_update_and_start_with_existing_images(self) -> None:
        config = self.checkout_config()
        repo = self.root / "repo"
        repo.mkdir()
        subprocess.run(["git", "init", "--quiet", str(repo)], check=True)
        (repo / "changes.txt").touch()
        with (
            mock.patch.object(LAB, "REPO_ROOT", repo),
            mock.patch.object(LAB, "write_compatibility_environment") as write_config,
            mock.patch.object(LAB, "managed_command") as launch,
        ):
            for command in (["up"], ["experiment", "start", "--no-update", "smoke.yaml"]):
                with self.subTest(command=command), self.assertRaisesRegex(ValueError, r"\?\? changes.txt"):
                    args = LAB.parser().parse_args(["--config", str(config), *command])
                    args.handler(args)
        write_config.assert_not_called()
        launch.assert_not_called()

    def test_loads_split_application_topology(self) -> None:
        config = LAB.load_config(self.write_config(topology="split-application"))

        self.assertTrue(config.split)
        self.assertEqual("198.51.100.11", config.application.lab_address)
        self.assertEqual("app-node", config.application.k3s_name)
        self.assertEqual("direct", config.application_link)
        self.assertEqual(2_000_000, config.performance_cpu_khz)

    def test_rejects_unknown_topology(self) -> None:
        with self.assertRaisesRegex(ValueError, "single-host or split-application"):
            LAB.load_config(self.write_config(topology="split-sut"))

    def test_writes_compatibility_environment_for_unprivileged_sync(self) -> None:
        config = LAB.load_config(self.write_config())

        environment = LAB.write_compatibility_environment(config).read_text(encoding="utf-8")

        self.assertIn("LAB_SSH_HOST=192.0.2.10", environment)
        self.assertIn("LAB_USER=ckc-lab", environment)
        self.assertIn("LAB_ROOT=/opt/ckc-lab", environment)
        self.assertIn("LAB_REDIS_ADDRESS=192.0.2.10\n", environment)

    def test_redis_address_overrides_only_the_redis_endpoint(self) -> None:
        path = self.write_config(topology="split-application")
        path.write_text(
            path.read_text(encoding="utf-8").replace(
                "  application_link: direct\n",
                "  application_link: direct\n  redis_address: 10.77.0.1\n",
            ),
            encoding="utf-8",
        )

        config = LAB.load_config(path)
        environment = LAB.write_compatibility_environment(config).read_text(encoding="utf-8")

        self.assertIn("LAB_REDIS_ADDRESS=10.77.0.1\n", environment)
        self.assertIn("LAB_NODE_IP=192.0.2.10\n", environment)
        self.assertIn("LAB_APPLICATION_HOST=198.51.100.11\n", environment)

        path.write_text(
            path.read_text(encoding="utf-8").replace("10.77.0.1", "redis.local"),
            encoding="utf-8",
        )
        with self.assertRaisesRegex(ValueError, "network.redis_address must be an IPv4 address"):
            LAB.load_config(path)

    def test_writes_split_worker_runtime_environment(self) -> None:
        config = LAB.load_config(self.write_config(topology="split-application"))

        environment = LAB.write_compatibility_environment(config).read_text(encoding="utf-8")

        self.assertIn("LAB_APPLICATION_TARGET=ckc-lab@198.51.100.11", environment)
        self.assertIn("LAB_APPLICATION_NODE_SELECTOR=ckc.dev/role=application", environment)
        self.assertIn("LAB_CONTROLLER_NODE_SELECTOR=ckc.dev/role=controller", environment)
        self.assertIn("LAB_APPLICATION_LINK=direct", environment)

    def test_split_bootstrap_uses_server_and_agent_roles(self) -> None:
        config = LAB.load_config(self.write_config(topology="split-application"))

        server = LAB.bootstrap_arguments(
            config, config.infra, self.public_key, node_role="server",
        )
        agent = LAB.bootstrap_arguments(
            config, config.application, self.public_key, node_role="agent", token_file=Path("/tmp/token"),
        )

        self.assertIn("server", server)
        self.assertIn("agent", agent)
        self.assertIn("192.0.2.10", agent)
        self.assertIn("app-node", agent)
        self.assertIn("/tmp/token", agent)
        self.assertEqual("198.51.100.11", server[server.index("--network-peer-address") + 1])
        self.assertEqual("192.0.2.10", agent[agent.index("--network-peer-address") + 1])

    def test_bootstrap_limits_passwordless_sudo_to_exact_helpers(self) -> None:
        script = BOOTSTRAP_SCRIPT.read_text(encoding="utf-8")

        self.assertIn("NOPASSWD: /usr/local/libexec/ckc-lab/import-k3s-images", script)
        self.assertIn("/usr/local/libexec/ckc-lab/cpu-performance-acquire", script)
        self.assertIn("/usr/local/libexec/ckc-lab/cpu-performance-release", script)
        self.assertNotIn("NOPASSWD: ALL", script)

    def test_cpu_policy_wait_checks_delayed_readback_and_rejects_mismatches(self) -> None:
        bootstrap = BOOTSTRAP_SCRIPT.read_text(encoding="utf-8")
        wait_helper = bootstrap.split("cpu-policy-wait.sh <<'EOF'\n", 1)[1].split("\nEOF", 1)[0]
        policy = self.root / "policy0"
        policy.mkdir()
        script = self.root / "cpu-policy-wait.sh"
        script.write_text(wait_helper, encoding="utf-8")
        for name, value in {
            "scaling_min_freq": "800000\n",
            "scaling_max_freq": "2100000\n",
            "scaling_governor": "schedutil\n",
        }.items():
            (policy / name).write_text(value, encoding="utf-8")

        result = subprocess.run(
            ["bash", "-ec", """
                source "$1"
                policy=$2
                sleep() {
                    echo 2000000 > "$policy/scaling_min_freq"
                    echo 2000000 > "$policy/scaling_max_freq"
                    echo performance > "$policy/scaling_governor"
                }
                wait_for_cpu_policy "$policy" 2000000 2000000 performance
                sleep() { :; }
                wait_for_cpu_policy "$policy" 800000 2100000 schedutil
            """, "cpu-policy-test", str(script), str(policy)],
            text=True,
            capture_output=True,
        )
        self.assertEqual(1, result.returncode)
        self.assertIn("expected min=800000, max=2100000, governor=schedutil", result.stderr)
        self.assertIn("read min=2000000, max=2000000, governor=performance", result.stderr)

    def test_bootstrap_imports_images_into_the_cri_namespace(self) -> None:
        script = BOOTSTRAP_SCRIPT.read_text(encoding="utf-8")

        self.assertIn("apt-get install -y acl openjdk-21-jdk-headless", script)
        self.assertIn('k3s ctr --namespace k8s.io images import "${archive}"', script)
        self.assertNotIn("cpupower frequency-set", script)
        self.assertNotIn("intel_pstate/no_turbo", script)
        self.assertIn("cpu-policy.snapshot", script)
        self.assertIn('usermod -aG docker "${RUNTIME_USER}"', script)
        self.assertIn('K3S_URL="https://${SERVER_ADDRESS}:6443"', script)
        self.assertIn("ckc.dev/role=application", script)
        self.assertIn("ethtool", script)
        self.assertIn("flannel-iface:", script)
        self.assertIn('ip -o route get "${NETWORK_PEER_ADDRESS}"', script)

    def test_worker_agent_depends_on_applied_cpu_policy(self) -> None:
        script = BOOTSTRAP_SCRIPT.read_text(encoding="utf-8")
        drop_in = "/etc/systemd/system/k3s-agent.service.d/20-ckc-worker-cpu.conf"
        self.assertIn(f"{drop_in} <<'EOF'\n[Unit]\nBindsTo=ckc-worker-cpu.service\nAfter=ckc-worker-cpu.service", script)
        stop = script.index("systemctl stop k3s-agent.service")
        apply = script.index("systemctl restart ckc-worker-cpu.service")
        start = script.index("systemctl enable --now k3s-agent.service")
        self.assertLess(stop, apply)
        self.assertLess(apply, start)

    def test_bootstrap_route_parser_extracts_interface_with_ubuntu_awk(self) -> None:
        route = "10.10.20.3 dev eno1 src 10.10.20.2 uid 0 cache\n"
        parser = (
            "{for (field = 1; field <= NF; field++) "
            'if ($field == "dev") {print $(field + 1); exit}}'
        )

        result = subprocess.run(
            ["awk", parser], input=route, text=True, capture_output=True, check=True,
        )

        self.assertEqual("eno1", result.stdout.strip())

    @mock.patch.object(LAB, "print_managed_status", return_value=0)
    @mock.patch.object(LAB.subprocess, "run")
    def test_start_submits_one_ordered_request(self, run: mock.Mock, _status: mock.Mock) -> None:
        config_path = self.write_config()
        args = LAB.parser().parse_args([
            "--config", str(config_path), "experiment", "start",
            "smoke.yaml", "ckc-spring-boot-smoke.yaml", "smoke.yaml",
            "--no-update", "--env", "AUDIT_LOG_ENABLED=true", "--skip-archives",
        ])

        self.assertEqual(0, LAB.experiment_start_command(args))

        run.assert_called_once()
        self.assertIn("/libexec/experiment-service.py start", run.call_args.args[0][-1])
        request = json.loads(run.call_args.kwargs["input"])
        self.assertEqual(
            ["smoke.yaml", "ckc-spring-boot-smoke.yaml", "smoke.yaml"], request["experiments"],
        )
        self.assertEqual(["AUDIT_LOG_ENABLED=true"], request["env"])
        self.assertTrue(request["skip_archives"])

    @mock.patch.object(LAB, "up_command")
    @mock.patch.object(LAB.subprocess, "run")
    def test_start_rejects_existing_invalid_yaml_before_updating_or_starting(
        self, run: mock.Mock, up: mock.Mock,
    ) -> None:
        config_path = self.write_config()
        catalog = self.root / "demo/infra/experiments"
        catalog.mkdir(parents=True)
        shutil.copyfile(LAB.REPO_ROOT / "demo/infra/experiments/smoke.yaml", catalog / "smoke.yaml")
        broken = LAB.yaml.safe_load((catalog / "smoke.yaml").read_text(encoding="utf-8"))
        broken["targets"][0]["annotation_label"] = ""
        (catalog / "broken.yaml").write_text(LAB.yaml.safe_dump(broken), encoding="utf-8")

        with mock.patch.object(LAB, "REPO_ROOT", self.root):
            with self.assertRaisesRegex(ValueError, r"broken\.yaml: .*annotation_label must not be blank"):
                args = LAB.parser().parse_args([
                    "--config", str(config_path), "experiment", "start", "smoke.yaml", "broken.yaml",
                ])
                LAB.experiment_start_command(args)

        run.assert_not_called()
        up.assert_not_called()

    def test_management_commands_do_not_invoke_legacy_runner(self) -> None:
        config = self.write_config()
        lab_root = self.root / "installed"
        config.write_text(
            config.read_text(encoding="utf-8").replace("/opt/ckc-lab", str(lab_root)), encoding="utf-8",
        )
        legacy = lab_root / "libexec/managed-experiment.py"
        legacy.parent.mkdir(parents=True)
        marker = legacy.parent / "legacy-ran"
        legacy.write_text('#!/bin/sh\ntouch "$(dirname "$0")/legacy-ran"\n', encoding="utf-8")
        legacy.chmod(0o755)
        real_run = subprocess.run

        def run_remote(command, **kwargs):
            self.assertEqual("ssh", command[0])
            kwargs.setdefault("text", True)
            return real_run(["sh", "-c", command[-1]], **kwargs, stderr=subprocess.PIPE)

        for options in (["status"], ["stop"], ["start", "smoke.yaml", "--no-update"]):
            with self.subTest(options=options), mock.patch.object(LAB.subprocess, "run", side_effect=run_remote):
                args = LAB.parser().parse_args(["--config", str(config), "experiment", *options])
                with self.assertRaises(subprocess.CalledProcessError) as error:
                    args.handler(args)
                self.assertIn("lab up", error.exception.stderr)
                self.assertFalse(marker.exists())

    @mock.patch.object(LAB, "managed_unit_properties")
    def test_status_shows_live_target_eta_and_drain_lag(self, properties: mock.Mock) -> None:
        config = LAB.load_config(self.write_config())
        properties.return_value = (
            {"ActiveState": "active", "SubState": "running", "Result": "success"},
            {"experiment": "smoke.yaml"},
            {
                "label": "draining consumer lag",
                "step": "draining",
                "started_at": "2026-09-25T10:00:00Z",
                "target": {"index": 1, "total": 1, "name": "ckc", "started_at": "2026-09-25T10:01:00Z"},
                "details": {"lag": 42},
            },
        )
        output = io.StringIO()

        with redirect_stdout(output):
            LAB.print_managed_status(config)

        rendered = output.getvalue()
        self.assertIn("step:         draining consumer lag", rendered)
        self.assertIn("target:       1/1 — ckc", rendered)
        self.assertIn("consumer lag: 42", rendered)

    @mock.patch.object(LAB, "managed_unit_properties")
    def test_status_exposes_queue_and_target_progress_in_both_formats(self, properties: mock.Mock) -> None:
        config = LAB.load_config(self.write_config())
        properties.return_value = (
            {"ActiveState": "active", "SubState": "running", "Result": "success"},
            {
                "experiment": "baseline.yaml",
                "queue": {
                    "status": "running", "current_index": 2, "exit_code": None,
                    "experiments": [
                        {"experiment": "baseline.yaml", "status": "succeeded", "exit_code": 0, "run_id": "baseline"},
                        {"experiment": "ckc.yaml", "status": "running", "exit_code": None, "run_id": "ckc"},
                        {"experiment": "repeat.yaml", "status": "not_started", "exit_code": None, "run_id": None},
                    ],
                },
            },
            {"target": {"index": 4, "total": 7, "name": "ckc"}},
        )

        with redirect_stdout(io.StringIO()) as output:
            LAB.print_managed_status(config)
        self.assertIn("1/3 succeeded", output.getvalue())
        self.assertIn("2/3 — ckc.yaml", output.getvalue())
        self.assertIn("4/7 — ckc", output.getvalue())

        with redirect_stdout(io.StringIO()) as output:
            LAB.print_managed_status(config, json_output=True)
        document = json.loads(output.getvalue())
        queue = document["queue"]
        self.assertEqual((1, 3, 2), (queue["succeeded"], queue["total"], queue["current_index"]))
        self.assertIsNone(queue["experiments"][2]["exit_code"])
        self.assertIsNone(queue["experiments"][2]["run_id"])
        self.assertEqual(4, document["progress"]["target"]["index"])

    @mock.patch.object(LAB, "managed_unit_properties")
    def test_status_shows_checkout_rejection_in_both_formats(self, properties: mock.Mock) -> None:
        config = LAB.load_config(self.write_config())
        error = f"Checkout changed after submission (expected {'a' * 40}, found {'b' * 40}). Submit the experiment again."
        properties.return_value = (
            {"ActiveState": "failed", "SubState": "failed", "Result": "exit-code"},
            {"queue": {
                "status": "failed", "current_index": None, "exit_code": 1, "error": error,
                "experiments": [{"experiment": "smoke.yaml", "status": "failed", "exit_code": 1}],
            }},
            {"status": "failed", "details": {"error": error}},
        )
        with redirect_stdout(io.StringIO()) as output:
            LAB.print_managed_status(config)
        self.assertIn(error, output.getvalue())
        with redirect_stdout(io.StringIO()) as output:
            LAB.print_managed_status(config, json_output=True)
        self.assertEqual(error, json.loads(output.getvalue())["queue"]["error"])

    @mock.patch.object(LAB, "managed_unit_properties")
    def test_service_cleanup_failure_overrides_queue_success(self, properties: mock.Mock) -> None:
        config = LAB.load_config(self.write_config())
        completed = {"experiment": "smoke.yaml", "status": "succeeded", "exit_code": 0, "run_id": "run"}
        properties.return_value = (
            {"ActiveState": "failed", "SubState": "failed", "Result": "exit-code", "ExecMainStatus": "0"},
            {"queue": {"status": "succeeded", "current_index": None, "exit_code": 0, "experiments": [completed]}},
            {},
        )
        with redirect_stdout(io.StringIO()) as output:
            LAB.print_managed_status(config, json_output=True)
        document = json.loads(output.getvalue())
        self.assertEqual("exit-code", document["result"])
        self.assertEqual("failed", document["active_state"])
        self.assertEqual([completed], document["queue"]["experiments"])

        with redirect_stdout(io.StringIO()) as output:
            LAB.print_managed_status(config)
        self.assertIn("result:       exit-code", output.getvalue())
        self.assertIn("smoke.yaml: succeeded (exit 0)", output.getvalue())

    @mock.patch.object(LAB, "managed_unit_properties")
    def test_status_reports_cancelled_instead_of_systemd_success(self, properties: mock.Mock) -> None:
        config = LAB.load_config(self.write_config())
        properties.return_value = (
            {"ActiveState": "inactive", "SubState": "dead", "Result": "success", "ExecMainStatus": "130"},
            {"experiment": "comparison.yaml"},
            {"status": "cancelled", "step": "cancelled", "label": "experiment cancelled"},
        )
        output = io.StringIO()

        with redirect_stdout(output):
            LAB.print_managed_status(config)

        rendered = output.getvalue()
        self.assertIn("result:       cancelled", rendered)
        self.assertIn("step:         experiment cancelled", rendered)

    @mock.patch.object(LAB, "managed_unit_properties")
    def test_status_reports_cpu_restoration_retry_outcome(self, properties: mock.Mock) -> None:
        config = LAB.load_config(self.write_config())
        for status in ("failed", "restored"):
            with self.subTest(status=status):
                restoration = {"status": status, "initial_error": "first write failed"}
                if status == "failed":
                    restoration["error"] = "retry write failed"
                queue_status = "failed" if status == "failed" else "cancelled"
                properties.return_value = (
                    {"ActiveState": "inactive", "Result": "success", "ExecMainStatus": "130"},
                    {"experiment": "comparison.yaml", "queue": {
                        "status": queue_status, "current_index": None, "exit_code": 1 if status == "failed" else 130,
                        "experiments": [{"experiment": "comparison.yaml", "status": queue_status, "exit_code": 130}],
                        "cpu_restoration": restoration,
                    }},
                    {"details": {"cpu_restoration": {"status": "failed", "error": "first write failed"}}},
                )
                with redirect_stdout(io.StringIO()) as output:
                    LAB.print_managed_status(config)
                self.assertIn(f"CPU restore:  {status}", output.getvalue())
                self.assertIn("first attempt: first write failed", output.getvalue())
                if status == "failed":
                    self.assertIn("error: retry write failed", output.getvalue())
                    self.assertIn("exit code:    1", output.getvalue())
                with redirect_stdout(io.StringIO()) as output:
                    LAB.print_managed_status(config, json_output=True)
                self.assertEqual(restoration, json.loads(output.getvalue())["cpu_restoration"])


if __name__ == "__main__":
    unittest.main()
