from __future__ import annotations

import importlib.util
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

import hardware_snapshot


SCRIPT = Path(__file__).resolve().parents[1] / "assets/helpers/capture-environment-evidence.py"
COMPOSE = SCRIPT.parents[1] / "compose/docker-compose.host-services.yml"
SPEC = importlib.util.spec_from_file_location("capture_environment_evidence", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class EnvironmentEvidenceTest(unittest.TestCase):
    def test_warmup_kafka_evidence_records_image_topics_nodes_and_metadata(self) -> None:
        deployment = {
            "spec": {"template": {"spec": {"containers": [{
                "name": "kafka",
                "image": "ckc-perf/warmup-kafka:latest",
                "resources": {"limits": {"memory": "1Gi"}},
                "env": [
                    {"name": "KAFKA_HEAP_OPTS", "value": "-Xms512m -Xmx512m"},
                    {"name": "KAFKA_BOOTSTRAP_TOPICS", "value": "control,orders"},
                ],
            }]}}},
            "status": {"readyReplicas": 1, "availableReplicas": 1},
        }
        with patch.object(MODULE, "command_text", return_value="Topic: control PartitionCount: 1"):
            evidence = MODULE.warmup_kafka_evidence(deployment, {"warmup_kafka": ["worker-1"]})

        self.assertTrue(evidence["enabled"])
        self.assertEqual("ckc-perf/warmup-kafka:latest", evidence["image"])
        self.assertEqual(["control", "orders"], evidence["topics"])
        self.assertEqual(["worker-1"], evidence["nodes"])
        self.assertEqual(["Topic: control PartitionCount: 1"], evidence["topic_metadata"])
        self.assertEqual(1, evidence["ready_replicas"])

    def test_redis_capacity_keeps_runtime_headroom(self) -> None:
        redis = yaml.safe_load(COMPOSE.read_text(encoding="utf-8"))["services"]["redis"]
        command = redis["command"]
        maxmemory = command[command.index("--maxmemory") + 1]
        container_memory = redis["deploy"]["resources"]["limits"]["memory"]

        self.assertEqual("3gb", maxmemory)
        self.assertEqual("noeviction", command[command.index("--maxmemory-policy") + 1])
        self.assertEqual("4G", container_memory)
        self.assertLess(int(maxmemory.removesuffix("gb")), int(container_memory.removesuffix("G")))

    def test_docker_resource_limits_use_running_container_configuration(self) -> None:
        with patch.object(MODULE, "command_json", return_value={
            "NanoCpus": 1_500_000_000,
            "Memory": 3 * 1024 ** 3,
        }) as inspect:
            resources = MODULE.docker_resource_limits(
                "ckc-perf-redis",
                fallback_cpu=1,
                fallback_memory_gib=2,
            )

        self.assertEqual({"cpu_limit": 1.5, "memory_limit_gib": 3.0}, resources)
        inspect.assert_called_once_with([
            "docker",
            "inspect",
            "--format={{json .HostConfig}}",
            "ckc-perf-redis",
        ])

    def test_docker_resource_limits_fall_back_when_runtime_limits_are_unavailable(self) -> None:
        for host_config in ({}, {"NanoCpus": 0, "Memory": 0}, {"NanoCpus": True, "Memory": False}):
            with self.subTest(host_config=host_config), patch.object(
                MODULE,
                "command_json",
                return_value=host_config,
            ):
                self.assertEqual(
                    {"cpu_limit": 1, "memory_limit_gib": 2},
                    MODULE.docker_resource_limits(
                        "ckc-perf-redis",
                        fallback_cpu=1,
                        fallback_memory_gib=2,
                    ),
                )

    def test_external_command_timeout_returns_no_evidence(self) -> None:
        with patch.object(MODULE.subprocess, "run", side_effect=subprocess.TimeoutExpired(["probe"], 5)):
            self.assertEqual({}, MODULE.command_json(["probe"]))
            self.assertEqual("", MODULE.command_text(["probe"]))
            self.assertIsNone(MODULE.java_version(["probe"]))

    def test_snapshot_validates_direct_link_and_worker_cpu_at_capture(self) -> None:
        controller = {
            "interface": "eno1", "speed_mbps": 1000, "duplex": "full", "on_link": True, "link_detected": True,
        }
        worker = {
            "interface": "enp1s0", "speed_mbps": 1000, "duplex": "full", "on_link": True, "link_detected": True,
        }
        hardware = {"logical_cpus": "6", "memory_bytes": 6 * 1024**3}
        network = {"interfaces": [{"ifname": "eth0"}], "routes": [{"dst": "default"}]}
        args = (("optilab", "10.10.20.2"), ("optilab2", "10.10.20.3"))
        options = {"worker_target": "operator@worker", "link_type": "direct", "worker_cpu_khz": 2_000_000}
        with (
            patch.object(hardware_snapshot, "hardware_evidence", return_value=hardware),
            patch.object(hardware_snapshot, "network_inventory", return_value=network),
            patch.object(hardware_snapshot, "command_text", return_value="policy0 2000000 2000000\npolicy1 2000000 2000000\n") as cpu,
            patch.object(hardware_snapshot, "link_endpoint", side_effect=[controller, worker, controller, dict(worker, on_link=False)]),
        ):
            snapshot = hardware_snapshot.collect_hardware_snapshot(*args, **options)
            self.assertTrue(snapshot["captured_at"].endswith("Z"))
            self.assertEqual(["optilab", "optilab2"], [host["name"] for host in snapshot["hosts"]])
            self.assertEqual(network, snapshot["hosts"][1]["network"])
            self.assertEqual(1000, snapshot["inter_host_link"]["speed_mbps"])
            self.assertEqual("full", snapshot["inter_host_link"]["duplex"])
            self.assertEqual([controller, worker], snapshot["inter_host_link"]["endpoints"])
            self.assertIn("scaling_min_freq", cpu.call_args.args[0][-1])
            self.assertIn("scaling_max_freq", cpu.call_args.args[0][-1])
            with self.assertRaisesRegex(ValueError, "direct lab link must be on-link"):
                hardware_snapshot.collect_hardware_snapshot(*args, **options)
            cpu.return_value = "policy0 2000000 2000000\npolicy1 800000 2000000\n"
            with self.assertRaisesRegex(ValueError, "policy1 CPU limits 800000–2000000 kHz"):
                hardware_snapshot.collect_hardware_snapshot(*args, **options)

    def test_run_metadata_uses_snapshot_and_live_placement_without_worker_ssh(self) -> None:
        snapshot = {
            "version": 1,
            "captured_at": "2026-12-01T10:00:00Z",
            "hosts": [
                {"name": "controller", "role": "controller", "hardware": {"cpu_model": "Controller CPU"}},
                {"name": "worker", "role": "application-worker", "hardware": {"cpu_model": "Worker CPU"}},
            ],
            "inter_host_link": {"type": "direct", "speed_mbps": 1000, "duplex": "full"},
        }
        nodes = [
            {"name": "controller", "lab_role": "controller"},
            {"name": "worker", "lab_role": "application"},
        ]
        runtime = {"worker": {"configured_max_mhz": 2000, "synchronized": False, "offset_seconds": 0.001}}
        workloads = {"application": ["controller"], "stubs": ["worker"]}
        with tempfile.TemporaryDirectory() as directory:
            metadata_file = Path(directory) / "run-metadata.json"
            metadata_file.write_text('{"run_id":"run-a"}', encoding="utf-8")
            snapshot_file = Path(directory) / "hardware-snapshot.json"
            snapshot_file.write_text(json.dumps(snapshot), encoding="utf-8")
            with (
                patch("sys.argv", [str(SCRIPT), "--metadata", str(metadata_file), "--hardware-snapshot", str(snapshot_file)]),
                patch.dict("os.environ", {"LAB_APPLICATION_TARGET": "unreachable-worker"}),
                patch.object(MODULE, "kubernetes_evidence", return_value=({}, nodes, workloads)) as kubernetes,
                patch.object(MODULE, "node_runtime_metrics", return_value=runtime),
                patch.object(MODULE, "frequency_values", return_value=[2_000_000]) as frequency,
                patch.object(MODULE, "command_json", return_value={}),
                patch.object(MODULE, "java_version", return_value=None),
                patch.object(MODULE.subprocess, "run", side_effect=AssertionError("unexpected command or SSH")),
            ):
                self.assertEqual(0, MODULE.main())
                kubernetes.assert_called_once_with("run-a")
                frequency.assert_called_once_with("scaling_max_freq")

            with (
                patch("sys.argv", [str(SCRIPT), "--metadata", str(metadata_file), "--load-job", "ckc-load-test-run-a"]),
                patch.object(MODULE, "pod_nodes", return_value=["worker"]) as pods,
            ):
                self.assertEqual(0, MODULE.main())
                pods.assert_called_once_with("job-name=ckc-load-test-run-a", minimum_pods=1)
            environment = json.loads(metadata_file.read_text())["environment_evidence"]

        self.assertEqual("2026-12-01T10:00:00Z", environment["hardware_snapshot_at"])
        self.assertEqual(["controller"], environment["workloads"]["application"])
        self.assertEqual(["worker"], environment["workloads"]["producer"])
        self.assertEqual("Worker CPU", environment["hosts"][1]["hardware"]["cpu_model"])
        self.assertEqual(2000, environment["hosts"][1]["hardware"]["frequency"]["configured_max_mhz"])
        self.assertEqual({"synchronized": False, "offset_seconds": 0.001}, environment["hosts"][1]["clock"])

    def test_load_job_retries_timed_out_and_incomplete_placement(self) -> None:
        pod = {"metadata": {"name": "generator-0"}, "spec": {"nodeName": "worker"}}
        second_pod = {"metadata": {"name": "generator-1"}, "spec": {"nodeName": "worker"}}
        attempts = [
            subprocess.TimeoutExpired(["kubectl"], 5),
            subprocess.CompletedProcess("kubectl", 0, stdout=json.dumps({"items": [pod, {"spec": {}}]})),
            subprocess.CompletedProcess("kubectl", 0, stdout=json.dumps({"items": [pod, second_pod]})),
        ]
        with tempfile.TemporaryDirectory() as directory:
            metadata = Path(directory) / "run-metadata.json"
            original = '{"environment_evidence":{"workloads":{"application":["controller"]}}}'
            metadata.write_text(original, encoding="utf-8")
            args = [str(SCRIPT), "--metadata", str(metadata), "--load-job", "generator", "--load-job-pods", "2"]
            with (
                patch("sys.argv", args),
                patch.object(MODULE.time, "sleep"),
                patch.object(MODULE.subprocess, "run", side_effect=attempts) as get_pods,
            ):
                self.assertEqual(0, MODULE.main())
            self.assertEqual(3, get_pods.call_count)
            self.assertEqual(["worker"], json.loads(metadata.read_text())["environment_evidence"]["workloads"]["producer"])

            metadata.write_text(original, encoding="utf-8")
            with (
                patch("sys.argv", args),
                patch.object(MODULE.time, "sleep"),
                patch.object(MODULE.subprocess, "run", side_effect=subprocess.TimeoutExpired(["kubectl"], 5)) as get_pods,
                patch.object(MODULE.sys, "stderr") as stderr,
            ):
                self.assertEqual(1, MODULE.main())
            self.assertEqual(3, get_pods.call_count)
            self.assertIn("expected 2 scheduled pod(s)", stderr.write.call_args_list[0].args[0])
            self.assertEqual(original, metadata.read_text())

    def test_installed_lab_preserves_hardware_and_link_without_a_snapshot(self) -> None:
        nodes = [{"name": "controller", "lab_role": "controller"}, {"name": "worker", "lab_role": "application"}]
        environment = {
            "LAB_NODE_IP": "10.10.20.2", "LAB_APPLICATION_HOST": "10.10.20.3",
            "LAB_APPLICATION_LINK": "direct", "LAB_APPLICATION_TARGET": "ckc-lab@10.10.20.3",
        }
        link = {"type": "direct", "speed_mbps": 1000, "duplex": "full"}

        def host_text(command: list[str]) -> str:
            worker = command[0] == "ssh"
            if command[-1].endswith("/proc/meminfo"):
                return f"MemTotal: {(8 if worker else 6) * 1024**2} kB\n"
            if command[-1].endswith("cpuinfo_max_freq"):
                return "3000000\n"
            if command[-1].endswith("scaling_governor"):
                if worker:
                    self.assertIn("ckc-lab@10.10.20.3", command)
                    return "performance\nperformance\n"
                return "powersave\nperformance\npowersave\n"
            self.fail(f"Unexpected hardware probe {command}")

        with tempfile.TemporaryDirectory() as directory:
            metadata_file = Path(directory) / "run-metadata.json"
            metadata_file.write_text('{"run_id":"run-a"}', encoding="utf-8")
            with (
                patch("sys.argv", [str(SCRIPT), "--metadata", str(metadata_file), "--legacy-hardware"]),
                patch.dict("os.environ", environment),
                patch.object(MODULE, "kubernetes_evidence", return_value=({}, nodes, {"application": ["worker"]})),
                patch.object(hardware_snapshot, "command_json", side_effect=lambda command: {
                    "lscpu": [{"field": "Model name:", "data": "Worker CPU" if command[0] == "ssh" else "Controller CPU"}],
                }),
                patch.object(hardware_snapshot, "command_text", side_effect=host_text),
                patch.object(MODULE, "inter_host_link", return_value=link) as inter_host_link,
                patch.object(MODULE, "frequency_values", return_value=[2_000_000]),
                patch.object(MODULE, "node_runtime_metrics", return_value={}),
                patch.object(MODULE, "command_json", return_value={}),
                patch.object(MODULE, "java_version", return_value=None),
            ):
                self.assertEqual(0, MODULE.main())
            inter_host_link.assert_called_once_with(
                "10.10.20.2", "10.10.20.3", "ckc-lab@10.10.20.3", "direct", require_carrier=False,
            )
            evidence = json.loads(metadata_file.read_text())["environment_evidence"]
        self.assertEqual("Controller CPU", evidence["hardware"]["cpu_model"])
        self.assertEqual(["performance", "powersave"], evidence["hardware"]["frequency"]["governors"])
        self.assertEqual(["performance", "powersave"], evidence["hosts"][0]["hardware"]["frequency"]["governors"])
        self.assertEqual(8 * 1024**3, evidence["hosts"][1]["hardware"]["memory_bytes"])
        self.assertEqual(2000, evidence["hosts"][1]["hardware"]["frequency"]["configured_max_mhz"])
        self.assertEqual(["performance"], evidence["hosts"][1]["hardware"]["frequency"]["governors"])
        self.assertEqual(link, evidence["inter_host_link"])

    def test_runtime_clock_telemetry_filters_clock_state_by_node(self) -> None:
        def series(node, metric, value):
            return {"metric": {"node": node, "__name__": metric}, "value": [1_000_000, value]}

        with patch.object(MODULE.PrometheusClient, "query_vector", return_value=[
            series("controller", "node_timex_sync_status", "1"),
            series("worker", "node_timex_sync_status", "0"),
            series("worker", "node_timex_offset_seconds", "-0.001"),
            series("worker", "node_cpu_scaling_frequency_max_hertz", "2000000000"),
            series("worker", "node_timex_offset_seconds", "NaN"),
        ]) as query:
            runtime = MODULE.node_runtime_metrics()
        self.assertIn("last_over_time(", query.call_args.args[0])
        self.assertEqual({"synchronized": True}, runtime["controller"])
        self.assertEqual({"synchronized": False, "offset_seconds": -0.001, "configured_max_mhz": 2000}, runtime["worker"])


if __name__ == "__main__":
    unittest.main()
