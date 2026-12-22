from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import yaml

from .planner import plan_target, work_channel_capacity
from .contract import validate_canonical_experiment


REPO_ROOT = Path(__file__).resolve().parents[4]


def canonical_inputs(directory: Path) -> tuple[Path, Path]:
    experiment = yaml.safe_load(
        (REPO_ROOT / "demo/infra/experiments/consumer-capacity-comparison.yaml").read_text(encoding="utf-8")
    )
    snapshot = validate_canonical_experiment(experiment, REPO_ROOT / "demo/infra/experiments/consumer-capacity-comparison.yaml", environment="internal-lab")
    definition = {"stubs": snapshot["workload"]["stubs"], "load_test": snapshot["workload"]["load"]}
    definition_path = directory / "resolved-test.yaml"
    profiles_path = directory / "planner-capabilities.yaml"
    definition_path.write_text(yaml.safe_dump(definition, sort_keys=False), encoding="utf-8")
    profiles_path.write_text(yaml.safe_dump(snapshot["implementations"], sort_keys=False), encoding="utf-8")
    return definition_path, profiles_path


class PlannerTest(unittest.TestCase):
    def test_sizes_freshness_channel_from_peak_telemetry_fleet(self) -> None:
        self.assertEqual(
            202,
            work_channel_capacity(
                "telemetry",
                "FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY",
                {
                    "telemetry_source_mode": "FLEET",
                    "base_tps": 101,
                    "workers": 2,
                    "shards": 2,
                    "cauldron_telemetry_percent": 40,
                    "telemetry_publish_interval_seconds": 5,
                    "load_profile": "0 -> (1m, warmup) -> 100 -> (1m, steady) -> 100",
                },
            ),
        )

    def test_plans_a_shared_target_without_environment_specific_profile(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            definition_path, profiles_path = canonical_inputs(Path(directory))
            plan, values = plan_target(
                definition_path=definition_path,
                consumer_profiles_path=profiles_path,
                profile_name="ckc",
                output_dir=Path(directory),
                repo_dir=REPO_ROOT,
                defaults={"replicas": 2},
                target={
                    "planning_latency": {"order_ms": 50, "batch_ms": 50, "telemetry_ms": 150},
                    "env": {"PROCESSING_DISPATCHER_TYPE": "FIXED", "WORKER_DISPATCHER_THREADS": 1},
                    "application": {
                        "replicas": 2,
                        "resources": {"requests": {"cpu": "500m", "memory": "768Mi"}},
                        "hpa": {
                            "enabled": True,
                            "min_replicas": 2,
                            "max_replicas": 6,
                            "target_cpu_utilization_percentage": 70,
                            "scale_down_stabilization_window_seconds": 600,
                        },
                    },
                },
            )

        self.assertEqual("ckc", plan["profile"])
        self.assertEqual(2, plan["replica_count"])
        self.assertEqual(1, plan["worker_dispatcher_threads"])
        self.assertEqual("ckc", values["env"]["springProfilesActive"])
        self.assertEqual(1, values["env"]["workerDispatcherThreads"])
        self.assertEqual("500m", values["resources"]["requests"]["cpu"])
        self.assertEqual({
            "enabled": True,
            "minReplicas": 2,
            "maxReplicas": 6,
            "targetCPUUtilizationPercentage": 70,
            "scaleDownStabilizationWindowSeconds": 600,
        }, values["hpa"])
        self.assertEqual(
            ["order.events.v1", "batch.events.v1", "cauldron.events.v1"],
            [topic["name"] for topic in values["lab"]["kafkaTopics"]],
        )

    def test_maps_model_http_client_target_environment_to_helm_values(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            definition_path, profiles_path = canonical_inputs(Path(directory))
            plan, values = plan_target(
                definition_path=definition_path,
                consumer_profiles_path=profiles_path,
                profile_name="spring-kafka",
                output_dir=Path(directory),
                repo_dir=REPO_ROOT,
                target={
                    "env": {
                        "MODEL_SYNC_HTTP_CLIENT": "JDK",
                        "JDK_HTTP_CLIENT_EXECUTOR": "DEFAULT",
                    },
                    "planning_latency": {"order_ms": 25, "batch_ms": 25, "telemetry_ms": 70},
                },
            )

        self.assertEqual("JDK", plan["model_sync_http_client"])
        self.assertFalse(plan["dedicated_processing_workers"])
        self.assertEqual("BLOCKING", plan["business_logic"])
        self.assertEqual("JDK", values["env"]["modelSyncHttpClient"])
        self.assertEqual("DEFAULT", values["env"]["jdkHttpClientExecutor"])

    def test_shared_hpa_checks_peak_capacity_without_changing_startup_replicas(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            definition_path, profiles_path = canonical_inputs(Path(directory))

            def plan(maximum, partitions):
                return plan_target(
                    definition_path=definition_path, consumer_profiles_path=profiles_path,
                    profile_name="spring-kafka", output_dir=Path(directory), repo_dir=REPO_ROOT,
                    target={
                        "application": {"replicas": 1, "hpa": {"enabled": True, "max_replicas": maximum}},
                        "planning_latency": {"order_ms": 1, "batch_ms": 1, "telemetry_ms": 1},
                        "planning_headroom_percent": 30,
                        "order_partitions": partitions, "order_pollers": 4,
                    },
                )

            result, values = plan(6, 20)
            self.assertEqual(1, values["replicaCount"])
            order = next(t for t in result["topics"] if t["name"] == "order")
            self.assertEqual(6, order["capacity_replicas"])
            self.assertEqual(4, order["poll_loop_concurrency"])
            with self.assertRaisesRegex(ValueError, "planned capacity is insufficient"):
                plan(4, 20)
            with self.assertRaisesRegex(ValueError, "planned capacity is insufficient"):
                plan(6, 16)

    def test_rejects_spring_pollers_below_headroom_capacity(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            definition_path, profiles_path = canonical_inputs(Path(directory))
            with self.assertRaisesRegex(
                ValueError,
                r"order planned capacity is insufficient.*1 pollers \* 2 replicas",
            ):
                plan_target(
                    definition_path=definition_path,
                    consumer_profiles_path=profiles_path,
                    profile_name="spring-kafka",
                    output_dir=Path(directory),
                    repo_dir=REPO_ROOT,
                    target={
                        "application": {"replicas": 2},
                        "planning_latency": {"order_ms": 50, "batch_ms": 50, "telemetry_ms": 150},
                        "planning_headroom_percent": 30,
                        "order_partitions": 100,
                        "order_pollers": 1,
                    },
                )


if __name__ == "__main__":
    unittest.main()
