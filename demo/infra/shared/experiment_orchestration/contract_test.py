from __future__ import annotations

import copy
import tempfile
import unittest
from pathlib import Path

import yaml

from .contract import validate_canonical_experiment, write_resolved_experiment
from .definition import resolve_experiment_definition


def canonical_experiment() -> dict:
    return {
        "schema_version": 2,
        "name": "portable-smoke",
        "description": "Run the same smoke workload in either environment.",
        "workload": {
            "stubs": {
                "error_rate_percent": 0,
                "eta": {"percentiles": {"p50": 10, "p999": 80, "p100": 120}},
                "flavour": {"percentiles": {"p50": 10, "p999": 80, "p100": 120}},
                "registry": {"percentiles": {"p50": 1, "p999": 4, "p100": 5}},
            },
            "load": {
                "base_tps": 100,
                "load_profile": "0 -> (10s, smoke) -> 100 -> (10s, cool-down) -> 0",
            },
            "topics": {
                "order": {
                    "kafka_topic": "order.events.v1",
                    "traffic_percent": 35,
                    "max_e2e_latency_ms": 2000,
                    "contract": {"delivery": "at_least_once", "ordering": "per_key"},
                },
                "batch": {
                    "kafka_topic": "batch.events.v1",
                    "traffic_percent": 25,
                    "max_e2e_latency_ms": 2000,
                    "contract": {"delivery": "at_least_once", "ordering": "per_key"},
                },
                "telemetry": {
                    "kafka_topic": "cauldron.events.v1",
                    "traffic_percent": 40,
                    "max_e2e_latency_ms": 1000,
                    "contract": {
                        "semantics": "freshness_first",
                        "delivery": "not_guaranteed",
                        "ordering": "not_guaranteed",
                    },
                },
            },
        },
        "targets": [{
            "name": "ckc",
            "implementation": "ckc",
            "application": {"replicas": 2},
            "runtime": {
                "env": {"AUDIT_LOG_ENABLED": True, "PROCESSING_DISPATCHER_TYPE": "FIXED"},
                "planning_latency": {"order_ms": 50, "batch_ms": 50, "telemetry_ms": 150},
                "planning_headroom_percent": 30,
                "topics": {
                    "telemetry": {
                        "workers": 20,
                        "queue_capacity": 4096,
                        "processing_mode": "FRESHNESS_FIRST_DROP_OLDEST",
                    },
                },
            },
        }],
        "environments": {
            "internal-lab": {"lab": {"profile": "installed"}},
            "aws": {"region": "eu-central-1", "lab": {"profile": "smoke"}},
        },
    }


class CanonicalExperimentContractTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.source = self.root / "experiment.yaml"

    def tearDown(self) -> None:
        self.temp.cleanup()

    def write(self, value: dict) -> Path:
        self.source.write_text(yaml.safe_dump(value, sort_keys=False), encoding="utf-8")
        return self.source

    def test_resolves_self_contained_experiment_for_selected_environment(self) -> None:
        experiment = canonical_experiment()
        experiment["full-name"] = " Portable smoke comparison "
        resolved = resolve_experiment_definition(
            self.write(experiment),
            environment="aws",
        )

        self.assertEqual(2, resolved.schema_version)
        self.assertEqual("aws", resolved.environment)
        self.assertEqual("portable-smoke", resolved.name)
        self.assertEqual("Portable smoke comparison", resolved.snapshot["full-name"])
        self.assertEqual("smoke", resolved.lab_profile)
        self.assertIsNone(resolved.acceptance)
        self.assertEqual(100, resolved.test.definition["load_test"]["base_tps"])
        self.assertEqual("500m", resolved.test.definition["load_test"]["cpu_request"])
        self.assertEqual("512Mi", resolved.test.definition["load_test"]["memory_request"])
        self.assertNotIn("cpu_limit", resolved.test.definition["load_test"])
        self.assertEqual("1Gi", resolved.test.definition["load_test"]["memory_limit"])
        self.assertEqual(
            {
                "replicas": 1,
                "workers": 4,
                "resources": {
                    "requests": {"cpu": "250m", "memory": "256Mi"},
                    "limits": {"memory": "512Mi"},
                },
            },
            resolved.test.definition["stubs"]["deployment"],
        )
        self.assertEqual("ckc", resolved.targets[0].profile)
        self.assertEqual(2, resolved.targets[0].definition["application"]["replicas"])
        self.assertEqual(20, resolved.targets[0].definition["telemetry_workers"])
        self.assertEqual(4096, resolved.targets[0].definition["telemetry_queue_capacity"])
        self.assertEqual(30, resolved.targets[0].definition["planning_headroom_percent"])
        self.assertEqual("per_key", resolved.snapshot["workload"]["topics"]["order"]["contract"]["ordering"])
        self.assertEqual(
            "freshness_first",
            resolved.snapshot["workload"]["topics"]["telemetry"]["contract"]["semantics"],
        )

    def test_materialized_snapshot_keeps_explicit_target_workload(self) -> None:
        experiment = canonical_experiment()
        experiment["environments"] = {"internal-lab": {"lab": {"profile": "installed"}}}
        experiment["targets"][0]["workload"] = {"load": {"base_tps": 250}}
        resolved = resolve_experiment_definition(self.write(experiment))
        output = self.root / "resolved-experiment.yaml"
        write_resolved_experiment(output, resolved.snapshot or {})
        snapshot = yaml.safe_load(output.read_text(encoding="utf-8"))

        self.assertEqual(250, snapshot["targets"][0]["workload"]["load"]["base_tps"])
        self.assertEqual(100, snapshot["workload"]["load"]["base_tps"])
        self.assertEqual(2, snapshot["targets"][0]["application"]["replicas"])
        self.assertNotIn("extends", output.read_text(encoding="utf-8"))

    def test_support_workload_resource_defaults_can_be_overridden(self) -> None:
        experiment = canonical_experiment()
        experiment["workload"]["load"].update({
            "cpu_request": "2",
            "memory_limit": "2Gi",
        })
        experiment["workload"]["stubs"]["deployment"] = {
            "replicas": 2,
            "resources": {
                "requests": {"cpu": "1"},
                "limits": {"memory": "1536Mi"},
            },
        }

        resolved = resolve_experiment_definition(self.write(experiment), environment="aws")

        load = resolved.test.definition["load_test"]
        self.assertEqual("2", load["cpu_request"])
        self.assertEqual("512Mi", load["memory_request"])
        self.assertEqual("2Gi", load["memory_limit"])
        deployment = resolved.test.definition["stubs"]["deployment"]
        self.assertEqual(2, deployment["replicas"])
        self.assertEqual(4, deployment["workers"])
        self.assertEqual({"cpu": "1", "memory": "256Mi"}, deployment["resources"]["requests"])
        self.assertEqual({"memory": "1536Mi"}, deployment["resources"]["limits"])

    def test_requires_explicit_selection_for_multiple_environments(self) -> None:
        with self.assertRaisesRegex(ValueError, "select one explicitly"):
            validate_canonical_experiment(canonical_experiment(), self.source)

    def test_rejects_more_generator_shards_than_aggregate_tps(self) -> None:
        experiment = canonical_experiment()
        experiment["workload"]["load"]["shards"] = 101

        with self.assertRaisesRegex(ValueError, "shards must not exceed aggregate"):
            validate_canonical_experiment(experiment, self.source, environment="aws")

    def test_validates_stub_deployment_capacity(self) -> None:
        experiment = canonical_experiment()
        experiment["workload"]["stubs"]["deployment"] = {
            "replicas": 4,
            "workers": 4,
            "resources": {
                "requests": {"cpu": "1", "memory": "1Gi"},
                "limits": {"memory": "1536Mi"},
            },
        }

        snapshot = validate_canonical_experiment(experiment, self.source, environment="aws")
        self.assertEqual(4, snapshot["workload"]["stubs"]["deployment"]["replicas"])

        experiment["workload"]["stubs"]["deployment"]["replicas"] = 0
        with self.assertRaisesRegex(ValueError, "deployment.replicas must be a positive integer"):
            validate_canonical_experiment(experiment, self.source, environment="aws")

    def test_rejects_planning_headroom_above_one_hundred_percent(self) -> None:
        experiment = canonical_experiment()
        experiment["targets"][0]["runtime"]["planning_headroom_percent"] = 101

        with self.assertRaisesRegex(ValueError, "planning_headroom_percent must be between 0 and 100"):
            validate_canonical_experiment(experiment, self.source, environment="aws")

    def test_rejects_obsolete_processing_enabled_environment_alias(self) -> None:
        experiment = canonical_experiment()
        experiment["targets"][0]["runtime"]["env"]["PROCESSING_ENABLED"] = True

        with self.assertRaisesRegex(ValueError, "use DEMO_CONSUMER_PROCESSING_ENABLED"):
            validate_canonical_experiment(experiment, self.source, environment="aws")

    def test_internal_lab_accepts_target_application_placement(self) -> None:
        experiment = canonical_experiment()
        experiment["targets"][0]["placement"] = {
            "application": "controller",
            "stubs": "controller",
            "generator": "worker",
        }

        snapshot = validate_canonical_experiment(experiment, self.source, environment="internal-lab")

        self.assertEqual("worker", snapshot["targets"][0]["placement"]["generator"])

    def test_aws_accepts_target_msk_and_scheduling_overrides(self) -> None:
        experiment = canonical_experiment()
        experiment["targets"][0]["lab"] = {"kafka": {"msk_instance_type": "kafka.t3.small"}}
        experiment["targets"][0]["scheduling"] = {"alignment": "utc_hour", "minimum_lead_time": "5m"}

        snapshot = validate_canonical_experiment(experiment, self.source, environment="aws")
        resolved = resolve_experiment_definition(self.write(experiment), environment="aws")

        self.assertEqual("kafka.t3.small", snapshot["targets"][0]["lab"]["kafka"]["msk_instance_type"])
        self.assertEqual("utc_hour", resolved.targets[0].definition["scheduling"]["alignment"])

    def test_kafka_transport_is_an_environment_property(self) -> None:
        experiment = canonical_experiment()
        experiment["environments"]["aws"]["lab"]["kafka"] = {"mode": "msk", "transport": "tls"}

        snapshot = validate_canonical_experiment(experiment, self.source, environment="aws")

        self.assertEqual("tls", snapshot["environment"]["configuration"]["lab"]["kafka"]["transport"])

    def test_accepts_exact_per_topic_application_workloads(self) -> None:
        experiment = canonical_experiment()
        experiment["targets"][0]["application"] = {
            "deployment_mode": "per_topic",
            "resources": {"requests": {"cpu": "1"}},
            "workloads": {
                name: {
                    "replicas": 1,
                    "group_id": f"spring-{name}",
                    "hpa": {"enabled": True, "min_replicas": 1, "max_replicas": 6},
                }
                for name in ("order", "batch", "telemetry")
            },
        }

        snapshot = validate_canonical_experiment(experiment, self.source, environment="internal-lab")

        self.assertEqual("per_topic", snapshot["targets"][0]["application"]["deployment_mode"])
        self.assertEqual("spring-order", snapshot["targets"][0]["application"]["workloads"]["order"]["group_id"])

    def test_rejects_incomplete_per_topic_application_workloads(self) -> None:
        experiment = canonical_experiment()
        experiment["targets"][0]["application"] = {
            "deployment_mode": "per_topic",
            "workloads": {"order": {"replicas": 1}},
        }

        with self.assertRaisesRegex(ValueError, "must define exactly"):
            validate_canonical_experiment(experiment, self.source, environment="internal-lab")

    def test_rejects_application_placement_for_aws_and_unknown_values(self) -> None:
        experiment = canonical_experiment()
        experiment["targets"][0]["placement"] = {"application": "worker"}
        with self.assertRaisesRegex(ValueError, "only supported by internal-lab"):
            validate_canonical_experiment(experiment, self.source, environment="aws")

        experiment["targets"][0]["placement"] = {"generator": "somewhere"}
        with self.assertRaisesRegex(ValueError, "must be controller or worker"):
            validate_canonical_experiment(experiment, self.source, environment="internal-lab")

    def test_rejects_unsupported_environment_capability(self) -> None:
        experiment = canonical_experiment()
        experiment["workload"]["diagnostics"] = [{
            "at": "1s",
            "type": "tcpdump",
            "name": "capture",
            "targets": ["application"],
            "duration": "1s",
        }]
        with self.assertRaisesRegex(ValueError, "diagnostics.tcpdump"):
            validate_canonical_experiment(
                experiment,
                self.source,
                environment="aws",
                capabilities={"aws": set()},
            )

    def test_checks_capabilities_added_by_target_workload_override(self) -> None:
        experiment = canonical_experiment()
        experiment["targets"][0]["workload"] = {"chaos": [{
            "at": "1s",
            "type": "pod_delete",
        }]}
        with self.assertRaisesRegex(ValueError, "chaos.pod_delete"):
            validate_canonical_experiment(experiment, self.source, environment="aws")

    def test_internal_lab_accepts_sequence_and_checks_nested_capabilities(self) -> None:
        experiment = canonical_experiment()
        experiment["workload"]["chaos"] = [{
            "at": "1s",
            "duration": "10s",
            "type": "sequence",
            "name": "replica-churn",
            "steps": [
                {"type": "deployment_scale", "params": {"replicas": 3}},
                {"type": "delay", "duration": "1s"},
            ],
        }]

        snapshot = validate_canonical_experiment(experiment, self.source, environment="internal-lab")
        self.assertEqual("sequence", snapshot["workload"]["chaos"][0]["type"])

        with self.assertRaisesRegex(ValueError, "chaos.deployment_scale"):
            validate_canonical_experiment(
                experiment,
                self.source,
                environment="internal-lab",
                capabilities={"internal-lab": {"chaos.sequence"}},
            )

    def test_rejects_load_profile_duration_unsupported_by_load_generator(self) -> None:
        experiment = canonical_experiment()
        experiment["workload"]["load"]["load_profile"] = (
            "0 -> (3m, warmup) -> 100 -> (3h55m, steady) -> 100"
        )

        with self.assertRaisesRegex(ValueError, "expected '\\(200s, optional label\\)'"):
            validate_canonical_experiment(
                experiment,
                self.source,
                environment="internal-lab",
            )

    def test_rejects_legacy_indirection_in_canonical_document(self) -> None:
        experiment = canonical_experiment()
        experiment["test_definition"] = "smoke"
        with self.assertRaisesRegex(ValueError, "test_definition"):
            validate_canonical_experiment(experiment, self.source, environment="aws")

    def test_merges_target_stub_percentiles_and_preserves_arbitrary_keys(self) -> None:
        experiment = canonical_experiment()
        experiment["targets"][0]["workload"] = {
            "stubs": {"eta": {"percentiles": {"p999": 1000, "p100": 60_000}}}
        }

        snapshot = validate_canonical_experiment(experiment, self.source, environment="internal-lab")

        self.assertEqual(
            {"p50": 10, "p999": 1000, "p100": 60_000},
            snapshot["targets"][0]["workload"]["stubs"]["eta"]["percentiles"],
        )

    def test_normalizes_multiple_named_measurement_windows(self) -> None:
        experiment = canonical_experiment()
        experiment["workload"]["measurement_windows"] = [
            {"name": "baseline", "start": "2m", "duration": "2m"},
            {"name": "degraded", "start": "5m", "duration": "5m", "description": "Measure recovery"},
        ]

        resolved = resolve_experiment_definition(
            self.write(experiment),
            environment="internal-lab",
        )

        self.assertNotIn("measurement_window", resolved.test.definition["load_test"])
        self.assertEqual(
            [
                {"name": "baseline", "start_seconds": 120, "duration_seconds": 120},
                {"name": "degraded", "start_seconds": 300, "duration_seconds": 300, "description": "Measure recovery"},
            ],
            resolved.test.definition["load_test"]["measurement_windows"],
        )

    def test_rejects_legacy_singular_or_unnamed_measurement_windows(self) -> None:
        experiment = canonical_experiment()
        experiment["workload"]["measurement_window"] = {
            "name": "baseline", "start": "2m", "duration": "2m",
        }
        with self.assertRaisesRegex(ValueError, "unknown fields: measurement_window"):
            validate_canonical_experiment(experiment, self.source, environment="internal-lab")

        del experiment["workload"]["measurement_window"]
        experiment["workload"]["measurement_windows"] = [
            {"name": "", "start": "5m", "duration": "5m"},
        ]
        with self.assertRaisesRegex(ValueError, "name must not be empty"):
            validate_canonical_experiment(experiment, self.source, environment="internal-lab")

    def test_rejects_stub_distribution_without_terminal_percentile(self) -> None:
        experiment = canonical_experiment()
        experiment["workload"]["stubs"]["eta"] = {"percentiles": {"p999": 80}}

        with self.assertRaisesRegex(ValueError, "must end with p100"):
            validate_canonical_experiment(experiment, self.source, environment="internal-lab")

    def test_rejects_unknown_target_implementation(self) -> None:
        experiment = canonical_experiment()
        experiment["targets"][0]["implementation"] = "missing"
        with self.assertRaisesRegex(ValueError, "Unknown target implementations: missing"):
            validate_canonical_experiment(experiment, self.source, environment="internal-lab")

    def test_internal_lab_kafka_topology_is_normalized_and_validated(self) -> None:
        experiment = canonical_experiment()
        experiment["environments"]["internal-lab"]["lab"]["kafka_topology"] = "cluster"
        snapshot = validate_canonical_experiment(experiment, self.source, environment="internal-lab")
        self.assertEqual("cluster", snapshot["environment"]["configuration"]["lab"]["kafka_topology"])

        experiment["environments"]["internal-lab"]["lab"]["kafka_topology"] = "five-node"
        with self.assertRaisesRegex(ValueError, "kafka_topology"):
            validate_canonical_experiment(experiment, self.source, environment="internal-lab")

    def test_internal_lab_kafka_cluster_configuration_is_normalized_and_validated(self) -> None:
        experiment = canonical_experiment()
        experiment["environments"]["internal-lab"]["lab"]["kafka"] = {
            "topology": "cluster",
            "brokers": 3,
            "replication_factor": 3,
            "min_insync_replicas": 2,
            "resources": {"cpu_per_broker": 0.75, "memory_per_broker": "1536Mi", "heap_per_broker": "1Gi"},
        }
        snapshot = validate_canonical_experiment(experiment, self.source, environment="internal-lab")
        kafka = snapshot["environment"]["configuration"]["lab"]["kafka"]
        self.assertEqual("apache-kafka", kafka["implementation"])
        self.assertEqual(3, kafka["brokers"])
        self.assertEqual(0.75, kafka["resources"]["cpu_per_broker"])

        tls = copy.deepcopy(experiment)
        tls["environments"]["internal-lab"]["lab"]["kafka"]["transport"] = "tls"
        tls_snapshot = validate_canonical_experiment(tls, self.source, environment="internal-lab")
        self.assertEqual("tls", tls_snapshot["environment"]["configuration"]["lab"]["kafka"]["transport"])

        invalid = copy.deepcopy(experiment)
        invalid["environments"]["internal-lab"]["lab"]["kafka"]["brokers"] = 2
        with self.assertRaisesRegex(ValueError, "brokers must be 3"):
            validate_canonical_experiment(invalid, self.source, environment="internal-lab")

        invalid = copy.deepcopy(experiment)
        invalid["environments"]["internal-lab"]["lab"]["kafka"]["min_insync_replicas"] = 4
        with self.assertRaisesRegex(ValueError, "must not exceed replication_factor"):
            validate_canonical_experiment(invalid, self.source, environment="internal-lab")

        invalid = copy.deepcopy(experiment)
        invalid["environments"]["internal-lab"]["lab"]["kafka"]["resources"]["heap_per_broker"] = "2Gi"
        with self.assertRaisesRegex(ValueError, "must not exceed memory_per_broker"):
            validate_canonical_experiment(invalid, self.source, environment="internal-lab")

    def test_internal_lab_warmup_kafka_is_normalized_for_protocol_v6(self) -> None:
        experiment = canonical_experiment()
        experiment["environments"] = {"internal-lab": {
            "lab": {"profile": "installed"},
            "warmup_kafka": {
                "topics": [
                    " ckc.traffic-warmup.v6.control ",
                    "ckc.traffic-warmup.v6.order.events",
                    "ckc.traffic-warmup.v6.control",
                ],
            },
        }}

        snapshot = validate_canonical_experiment(experiment, self.source)
        warmup = snapshot["environment"]["configuration"]["warmup_kafka"]

        self.assertTrue(warmup["enabled"])
        self.assertEqual(
            ["ckc.traffic-warmup.v6.control", "ckc.traffic-warmup.v6.order.events"],
            warmup["topics"],
        )
        self.assertEqual({"cpu": "1", "memory": "1Gi"}, warmup["resources"]["limits"])
        self.assertEqual(600_000, warmup["retention_ms"])

    def test_coordinated_shutdown_reserves_time_for_kafka_after_drain(self) -> None:
        experiment = canonical_experiment()
        warmup = {
            "topics": ["ckc.traffic-warmup.v6.control"],
            "coordinated_shutdown": {"termination_grace_period_seconds": 84},
        }
        experiment["environments"] = {"internal-lab": {"lab": {"profile": "installed"}, "warmup_kafka": warmup}}
        with self.assertRaisesRegex(ValueError, "must be at least 85"):
            validate_canonical_experiment(experiment, self.source)

        warmup["coordinated_shutdown"]["termination_grace_period_seconds"] = 85
        snapshot = validate_canonical_experiment(experiment, self.source)
        normalized = snapshot["environment"]["configuration"]["warmup_kafka"]
        self.assertEqual({
            "drain_timeout_seconds": 50,
            "kafka_shutdown_timeout_seconds": 30,
            "termination_grace_period_seconds": 85,
        }, normalized["coordinated_shutdown"])

    def test_temporary_broker_chaos_requires_coordinated_shutdown(self) -> None:
        experiment = canonical_experiment()
        experiment["workload"]["chaos"] = [
            {"at": "1m", "type": "warmup_broker_stop", "params": {"mode": "abrupt"}}
        ]
        with self.assertRaisesRegex(ValueError, "requires warmup_kafka.coordinated_shutdown"):
            validate_canonical_experiment(experiment, self.source, environment="internal-lab")

    def test_warmup_kafka_rejects_wrong_namespace_and_implicit_aws_placement(self) -> None:
        experiment = canonical_experiment()
        experiment["environments"] = {"internal-lab": {
            "lab": {"profile": "installed"},
            "warmup_kafka": {"topics": ["ckc.traffic-warmup.v5.control"]},
        }}
        with self.assertRaisesRegex(ValueError, "v6 namespace"):
            validate_canonical_experiment(experiment, self.source)

        experiment = canonical_experiment()
        experiment["environments"]["aws"]["warmup_kafka"] = {
            "topics": ["ckc.traffic-warmup.v6.control"],
        }
        with self.assertRaisesRegex(ValueError, "placement must be"):
            validate_canonical_experiment(experiment, self.source, environment="aws")

if __name__ == "__main__":
    unittest.main()
