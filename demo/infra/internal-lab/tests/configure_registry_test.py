import importlib.util
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml


SCRIPT = Path(__file__).resolve().parents[1] / "scripts/configure-registry.py"
SPEC = importlib.util.spec_from_file_location("configure_registry_for_test", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
CONFIGURE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CONFIGURE)


class ConfigureRegistryTest(unittest.TestCase):
    def test_existing_k3s_restarts_on_retry_after_config_was_written(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            docker_config = root / "docker/daemon.json"
            k3s_config = root / "k3s/registries.yaml"
            address = "192.0.2.10:5000"
            commands = []

            def system_command(command, **_kwargs):
                commands.append(command)
                if command == ["systemctl", "restart", "k3s"] and commands.count(command) == 1:
                    raise subprocess.CalledProcessError(1, command)
                return subprocess.CompletedProcess(command, 0)

            with patch.object(CONFIGURE.subprocess, "run", side_effect=system_command):
                with self.assertRaises(subprocess.CalledProcessError):
                    CONFIGURE.configure_and_apply(address, docker_config, k3s_config)
                self.assertEqual(
                    [f"http://{address}"],
                    yaml.safe_load(k3s_config.read_text())["mirrors"][address]["endpoint"],
                )
                written = k3s_config.stat().st_mtime_ns
                self.assertTrue(CONFIGURE.pending_restart(k3s_config).exists())
                self.assertFalse(CONFIGURE.pending_restart(docker_config).exists())

                CONFIGURE.configure_and_apply(address, docker_config, k3s_config)
                self.assertEqual(written, k3s_config.stat().st_mtime_ns)
                self.assertFalse(CONFIGURE.pending_restart(k3s_config).exists())
                self.assertEqual(2, commands.count(["systemctl", "restart", "k3s"]))
                self.assertEqual(1, commands.count(["systemctl", "restart", "docker"]))

                commands.clear()
                CONFIGURE.configure_and_apply(address, docker_config, k3s_config)
                self.assertEqual([], commands)
