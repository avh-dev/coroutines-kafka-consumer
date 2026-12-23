from __future__ import annotations

import json
import tempfile
import unittest
from itertools import product
from pathlib import Path

import yaml

from .definition import resolve_experiment_definition
from .deployment_plan import DeploymentBindings, render_project_manifests
from .materialize import materialize_experiment


REPO_ROOT = Path(__file__).resolve().parents[4]
EXAMPLE = REPO_ROOT / "demo/infra/shared/experiment_orchestration/examples/portable-smoke.yaml"


class DeploymentPlanTest(unittest.TestCase):
    def test_spring_boot_scale_up_materializes_dedicated_kafka_only_when_enabled(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/ckc-spring-boot-warmup-scale-up-local.yaml"
        spec = yaml.safe_load(source.read_text(encoding="utf-8"))
        for enabled in (True, False):
            with self.subTest(enabled=enabled):
                spec["targets"][0]["runtime"]["env"]["TRAFFIC_WARMUP_ENABLED"] = enabled
                case = Path(self.temp.name) / str(enabled)
                case.mkdir()
                path = case / source.name
                path.write_text(yaml.safe_dump(spec), encoding="utf-8")
                resolved = resolve_experiment_definition(path, environment="internal-lab")
                target, = materialize_experiment(resolved, output_dir=case / "materialized", repo_dir=REPO_ROOT)
                plan, definition, env = self._materialized_application(target)

                self.assertEqual("ckc-spring-boot", env["SPRING_PROFILES_ACTIVE"])
                self.assertEqual("true", env["AUDIT_LOG_ENABLED"])
                self.assertEqual("DEBUG", env["LOGGING_LEVEL_AVH_CKC_WARMUP_LIFECYCLE"])
                self.assertEqual("DEBUG", env["LOGGING_LEVEL_AVH_CKC_WARMUP_FORWARDING"])
                self.assertEqual("PLAINTEXT", env["DEMO_KAFKA_SECURITY_PROTOCOL"])
                self.assertEqual("main-kafka:9092", env["KAFKA_BOOTSTRAP_SERVERS"])
                self.assertEqual(1, plan["application"]["configuration"]["replicas"])
                self.assertFalse(plan["application"]["configuration"]["hpa"]["enabled"])
                self.assertEqual("plaintext", plan["environment"]["lab"]["kafka"]["transport"])
                self.assertEqual([{
                    "at": "30s", "type": "deployment_scale", "target": "ckc-demo",
                    "params": {"replicas": 2, "verify_warmup": True},
                }], definition["chaos_steps"])
                self.assertEqual("FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY", env["TELEMETRY_PROCESSING_MODE"])
                self.assertEqual(enabled, "warmup-kafka" in plan["project_resources"])
                self.assertEqual(str(enabled).lower(), env["TRAFFIC_WARMUP_ENABLED"])
                for role in ("CONTROL", "DESTINATION"):
                    setting = f"TRAFFIC_WARMUP_{role}_KAFKA_BOOTSTRAP_SERVERS"
                    self.assertEqual("ckc-warmup-kafka:9092" if enabled else None, env.get(setting))

    def materialize(self, environment: str) -> tuple[Path, dict, object]:
        root = Path(self.temp.name)
        resolved = resolve_experiment_definition(EXAMPLE, environment=environment)
        targets = materialize_experiment(
            resolved,
            output_dir=root,
            repo_dir=REPO_ROOT,
        )
        plan = yaml.safe_load(targets[0].deployment_plan_path.read_text(encoding="utf-8"))
        return root, plan, targets[0]

    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_demo_probes_and_adaptive_readiness_from_experiment_yaml(self) -> None:
        settings = {
            "THREAD_STATS_READINESS_ENABLED": True,
            "THREAD_STATS_READINESS_START_AFTER": "45s",
            "THREAD_STATS_READINESS_WINDOW": "20s",
            "THREAD_STATS_READINESS_TIMEOUT": "120s",
        }
        for environment, mode, profile in product(
            ("internal-lab", "aws"), ("combined", "per_topic"), ("ckc", "ckc-spring-boot"),
        ):
            with self.subTest(environment=environment, mode=mode, profile=profile):
                root = Path(self.temp.name) / f"{environment}-{mode}-{profile}"
                root.mkdir()
                source = root / EXAMPLE.name
                experiment = yaml.safe_load(EXAMPLE.read_text(encoding="utf-8"))
                target = experiment["targets"][0]
                target["implementation"] = profile
                target["runtime"]["env"].update(settings)
                if mode == "per_topic":
                    del target["application"]["hpa"]
                    target["application"]["deployment_mode"] = mode
                    target["application"]["workloads"] = {
                        name: {"replicas": 1} for name in ("order", "batch", "telemetry")
                    }
                source.write_text(yaml.safe_dump(experiment), encoding="utf-8")
                resolved = resolve_experiment_definition(source, environment=environment)
                materialized, = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)
                plan = yaml.safe_load(materialized.deployment_plan_path.read_text(encoding="utf-8"))
                if mode == "per_topic":
                    plan["application"]["generated_values"]["probes"] = {
                        "readiness": {"periodSeconds": 10},
                        "liveness": {"periodSeconds": 15},
                        "startup": {"enabled": True, "periodSeconds": 5},
                    }
                manifests = render_project_manifests(plan, DeploymentBindings(
                    "readiness-test", "demo", "stubs", "load", "kafka:9092", "redis", "audit",
                ))
                deployments = [
                    item["spec"]["template"]["spec"]["containers"][0]
                    for item in manifests
                    if item["kind"] == "Deployment"
                    and item["metadata"].get("labels", {}).get("ckc.dev/component") == "application"
                ]
                self.assertEqual(1 if mode == "combined" else 3, len(deployments))
                for container in deployments:
                    for probe, path in (
                        ("readinessProbe", "/actuator/health/readiness"),
                        ("livenessProbe", "/actuator/health/liveness"),
                    ):
                        self.assertEqual({"path": path, "port": 8080}, container[probe]["httpGet"])
                    if mode == "per_topic":
                        self.assertEqual(
                            {"httpGet": {"path": "/actuator/health", "port": 8080}, "periodSeconds": 5},
                            container["startupProbe"],
                        )
                    else:
                        self.assertNotIn("startupProbe", container)
                    env = {item["name"]: item["value"] for item in container["env"] if "value" in item}
                    self.assertEqual(
                        {**settings, "THREAD_STATS_READINESS_ENABLED": "true"},
                        {key: env[key] for key in settings},
                    )
                    readiness_include = "MANAGEMENT_ENDPOINT_HEALTH_GROUP_READINESS_INCLUDE"
                    if profile == "ckc-spring-boot":
                        self.assertEqual("readinessState,ckc", env[readiness_include])
                    else:
                        self.assertNotIn(readiness_include, env)

    def test_stub_services_expose_ready_pods_to_each_logical_client(self) -> None:
        for environment in ("internal-lab", "aws"):
            with self.subTest(environment=environment):
                _, plan, _ = self.materialize(environment)
                manifests = render_project_manifests(plan, DeploymentBindings(
                    run_id="stub-balancing",
                    application_image="registry/demo@sha256:application",
                    stubs_image="registry/stubs@sha256:stubs",
                    load_test_image="registry/load@sha256:load",
                    kafka_bootstrap="kafka:9092",
                    redis_host="redis",
                    audit_host="audit",
                ))
                services = {item["metadata"]["name"]: item for item in manifests if item["kind"] == "Service"}
                for name in ("ckc-eta-stub", "ckc-flavour-stub", "ckc-registry-stub"):
                    self.assertEqual("None", services[name]["spec"]["clusterIP"])
                    self.assertEqual({"app.kubernetes.io/name": "ckc-demo-stubs"}, services[name]["spec"]["selector"])
                self.assertNotIn("clusterIP", services["ckc-demo-stubs"]["spec"])
                application = next(item for item in manifests if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo")
                environment_values = {
                    item["name"]: item["value"]
                    for item in application["spec"]["template"]["spec"]["containers"][0]["env"]
                    if "value" in item
                }
                self.assertEqual("http://ckc-eta-stub:8085", environment_values["ETA_MODEL_BASE_URL"])
                self.assertEqual("http://ckc-flavour-stub:8085", environment_values["FLAVOUR_MODEL_BASE_URL"])
                self.assertEqual("http://ckc-registry-stub:8085", environment_values["REGISTRY_BASE_URL"])
                self.assertEqual("true", environment_values["MODEL_DISTRIBUTE_STUB_REQUESTS"])

    def test_jdk_profiles_keep_clusterip_stub_urls(self) -> None:
        _, plan, _ = self.materialize("internal-lab")
        for profile, setting in (("spring-kafka", "MODEL_SYNC_HTTP_CLIENT"), ("ckc", "MODEL_HTTP_CLIENT")):
            with self.subTest(profile=profile):
                plan["target"]["implementation"] = profile
                plan["application"].setdefault("runtime", {})["env"] = {setting: "JDK"}
                manifests = render_project_manifests(plan, DeploymentBindings(
                    run_id="jdk-stub-routing",
                    application_image="registry/demo@sha256:application",
                    stubs_image="registry/stubs@sha256:stubs",
                    load_test_image="registry/load@sha256:load",
                    kafka_bootstrap="kafka:9092",
                    redis_host="redis",
                    audit_host="audit",
                ))
                application = next(item for item in manifests if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo")
                env = {item["name"]: item["value"] for item in application["spec"]["template"]["spec"]["containers"][0]["env"] if "value" in item}
                for name in ("ETA_MODEL_BASE_URL", "FLAVOUR_MODEL_BASE_URL", "REGISTRY_BASE_URL"):
                    self.assertEqual("http://ckc-demo-stubs:8085", env[name])
                self.assertEqual("false", env["MODEL_DISTRIBUTE_STUB_REQUESTS"])

    def test_materializes_aws_terraform_inputs_without_profile_indirection(self) -> None:
        root, plan, target = self.materialize("aws")
        variables = json.loads((root / "environment/terraform-lab-inputs.json").read_text(encoding="utf-8"))

        self.assertEqual("aws", plan["experiment"]["environment"])
        self.assertEqual("ckc", plan["target"]["implementation"])
        self.assertEqual(target.plan["topics"], plan["application"]["planner"]["topics"])
        self.assertNotIn("values_path", plan["application"]["planner"])
        self.assertNotIn("runPlanPath", plan["application"]["generated_values"]["lab"])
        self.assertNotIn(str(root), target.deployment_plan_path.read_text(encoding="utf-8"))
        self.assertEqual("eu-central-1", variables["aws_region"])
        self.assertEqual(["eu-central-1a", "eu-central-1b", "eu-central-1c"], variables["availability_zones"])
        self.assertEqual(["m7i.large"], variables["node_instance_types"])
        self.assertEqual(3, variables["kubernetes_kafka_brokers"])
        self.assertNotIn("profile", variables)
        self.assertEqual("32.4.3", plan["third_party"][0]["version"])

    def test_tls_bindings_pass_ca_to_application_and_generator(self) -> None:
        _, plan, _ = self.materialize("internal-lab")
        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id="tls-1",
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="kafka:9092",
            kafka_security_protocol="SSL",
            kafka_ssl_truststore_certificates="-----BEGIN CERTIFICATE-----\nca\n-----END CERTIFICATE-----\n",
            kafka_ssl_endpoint_identification_algorithm="",
            redis_host="redis",
            audit_host="audit",
        ))
        application = next(item for item in manifests if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo")
        load_job = next(item for item in manifests if item["kind"] == "Job")
        application_env = {item["name"]: item["value"] for item in application["spec"]["template"]["spec"]["containers"][0]["env"] if "value" in item}
        load_env = {item["name"]: item["value"] for item in load_job["spec"]["template"]["spec"]["containers"][0]["env"] if "value" in item}
        self.assertEqual("SSL", application_env["DEMO_KAFKA_SECURITY_PROTOCOL"])
        self.assertIn("BEGIN CERTIFICATE", application_env["DEMO_KAFKA_SSL_TRUSTSTORE_CERTIFICATES"])
        self.assertEqual("", application_env["DEMO_KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM"])
        self.assertEqual("SSL", load_env["KAFKA_SECURITY_PROTOCOL"])
        self.assertIn("BEGIN CERTIFICATE", load_env["KAFKA_SSL_TRUSTSTORE_CERTIFICATES"])
        self.assertEqual("", load_env["KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM"])

    def test_renders_one_autonomous_warmup_kafka_container_and_independent_connections(self) -> None:
        _, plan, _ = self.materialize("internal-lab")
        topics = [
            "ckc.traffic-warmup.v6.control",
            "ckc.traffic-warmup.v6.order.events",
        ]
        plan["environment"]["warmup_kafka"] = {
            "enabled": True,
            "placement": "application",
            "heap": "512Mi",
            "resources": {
                "requests": {"cpu": "500m", "memory": "768Mi"},
                "limits": {"cpu": "1", "memory": "1Gi"},
            },
            "topics": topics,
            "retention_ms": 600_000,
            "bootstrap_timeout_seconds": 120,
            "bootstrap_backoff_seconds": 2,
            "operation_timeout_seconds": 10,
        }
        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id="warmup-1",
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            warmup_kafka_image="ckc-perf/warmup-kafka:test",
            kafka_bootstrap="main-kafka:9092",
            redis_host="redis",
            audit_host="audit",
        ))

        deployment = next(
            item for item in manifests
            if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-warmup-kafka"
        )
        service = next(
            item for item in manifests
            if item["kind"] == "Service" and item["metadata"]["name"] == "ckc-warmup-kafka"
        )
        containers = deployment["spec"]["template"]["spec"]["containers"]
        self.assertEqual(1, len(containers))
        self.assertEqual("ckc-perf/warmup-kafka:test", containers[0]["image"])
        environment = {item["name"]: item["value"] for item in containers[0]["env"]}
        self.assertNotIn("KAFKA_JVM_PERFORMANCE_OPTS", environment)
        self.assertNotIn("KAFKA_OPTS", environment)
        self.assertNotIn("command", containers[0])
        self.assertIn({"name": "metrics", "containerPort": 9404}, containers[0]["ports"])
        self.assertEqual("warmup-kafka", deployment["spec"]["template"]["metadata"]["labels"]["ckc.dev/component"])
        self.assertEqual(",".join(topics), environment["KAFKA_BOOTSTRAP_TOPICS"])
        self.assertEqual("false", environment["KAFKA_AUTO_CREATE_TOPICS_ENABLE"])
        self.assertEqual(
            "INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:9093",
            environment["KAFKA_LISTENERS"],
        )
        self.assertEqual(
            "INTERNAL://localhost:19092,EXTERNAL://ckc-warmup-kafka:9092",
            environment["KAFKA_ADVERTISED_LISTENERS"],
        )
        self.assertEqual("INTERNAL", environment["KAFKA_INTER_BROKER_LISTENER_NAME"])
        self.assertEqual("120", environment["KAFKA_BOOTSTRAP_TIMEOUT_SECONDS"])
        self.assertEqual("2", environment["KAFKA_BOOTSTRAP_BACKOFF_SECONDS"])
        self.assertEqual("180", environment["KAFKA_PREWARM_TIMEOUT_SECONDS"])
        self.assertNotIn("KAFKA_RECONCILE_INTERVAL_SECONDS", environment)
        self.assertNotIn("KAFKA_READY_MAX_AGE_SECONDS", environment)
        self.assertEqual(
            ["/opt/ckc-warmup-kafka/bin/readiness.sh"],
            containers[0]["readinessProbe"]["exec"]["command"],
        )
        self.assertNotIn("publishNotReadyAddresses", service["spec"])

        application = next(
            item for item in manifests
            if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo"
        )
        application_env = {
            item["name"]: item["value"]
            for item in application["spec"]["template"]["spec"]["containers"][0]["env"]
        }
        self.assertEqual("main-kafka:9092", application_env["DEMO_KAFKA_BOOTSTRAP_SERVERS"])
        self.assertEqual(
            "ckc-warmup-kafka:9092",
            application_env["TRAFFIC_WARMUP_CONTROL_KAFKA_BOOTSTRAP_SERVERS"],
        )
        self.assertEqual(
            "ckc-warmup-kafka:9092",
            application_env["TRAFFIC_WARMUP_DESTINATION_KAFKA_BOOTSTRAP_SERVERS"],
        )

    def test_coordinated_broker_exposes_a_pod_address_and_opts_in_its_applications(self) -> None:
        plans = {}
        for mode in ("planned", "abrupt"):
            source = REPO_ROOT / f"demo/infra/experiments/ckc-warmup-broker-drain-{mode}-20k-local.yaml"
            document = yaml.safe_load(source.read_text(encoding="utf-8"))
            self.assertIn("chaos", document["workload"])
            resolved = resolve_experiment_definition(source, environment="internal-lab")
            target, = materialize_experiment(resolved, output_dir=Path(self.temp.name) / mode, repo_dir=REPO_ROOT)
            self.assertEqual(f"ckc.broker-drain-{mode}", target.target.name)
            self.assertNotIn("workload", document["targets"][0])
            definition = yaml.safe_load(target.definition_path.read_text(encoding="utf-8"))
            plans[mode] = yaml.safe_load(target.deployment_plan_path.read_text(encoding="utf-8"))
            steps = definition["chaos_steps"]
            self.assertEqual(["7m", "7m30s", "8m15s", "12m30s"], [step["at"] for step in steps])
            self.assertEqual([2, 3, 4], [
                step["params"]["replicas"] for step in steps if step["type"] == "deployment_scale"
            ])
            self.assertEqual("warmup_broker_stop", steps[2]["type"])
            self.assertEqual({"mode": mode, "recovery_timeout_seconds": 360}, steps[2]["params"])
        self.assertEqual(plans["planned"]["workload"]["load"], plans["abrupt"]["workload"]["load"])
        self.assertEqual(plans["planned"]["application"]["configuration"], plans["abrupt"]["application"]["configuration"])
        plan = plans["planned"]
        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id="warmup-drain",
            application_image="demo", stubs_image="stubs", load_test_image="load",
            kafka_bootstrap="application-kafka:9092", redis_host="redis", audit_host="audit",
        ))
        broker = next(item for item in manifests if
                      item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-warmup-kafka")
        spec = broker["spec"]["template"]["spec"]
        self.assertEqual(90, spec["terminationGracePeriodSeconds"])
        env = {item["name"]: item for item in spec["containers"][0]["env"]}
        self.assertEqual("status.podIP", env["CKC_WARMUP_POD_IP"]["valueFrom"]["fieldRef"]["fieldPath"])
        self.assertEqual("50", env["KAFKA_DRAIN_TIMEOUT_SECONDS"]["value"])
        self.assertEqual("30", env["KAFKA_SHUTDOWN_TIMEOUT_SECONDS"]["value"])
        topic = env["KAFKA_BROKER_LIFECYCLE_TOPIC"]["value"]
        self.assertNotIn(topic, env["KAFKA_BOOTSTRAP_TOPICS"]["value"].split(","))
        service = next(item for item in manifests if
                       item["kind"] == "Service" and item["metadata"]["name"] == "ckc-warmup-kafka")
        self.assertTrue(service["spec"]["publishNotReadyAddresses"])
        application = next(item for item in manifests if
                           item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo")
        env = {entry["name"]: entry["value"] for entry in
               application["spec"]["template"]["spec"]["containers"][0]["env"]}
        self.assertEqual(topic, env["TRAFFIC_WARMUP_BROKER_LIFECYCLE_TOPIC"])
        self.assertEqual("application-kafka:9092", env["DEMO_KAFKA_BOOTSTRAP_SERVERS"])
        self.assertEqual("DEBUG", env["LOGGING_LEVEL_AVH_CKC_WARMUP_LIFECYCLE"])
        self.assertNotIn("LOGGING_LEVEL_AVH_CKC_WARMUP_FORWARDING", env)

    def test_materializes_internal_lab_warmup_transport_qualification(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/ckc-shared-partition-warmup-transport-qualification.yaml"
        resolved = resolve_experiment_definition(source, environment="internal-lab")
        root = Path(self.temp.name) / "warmup-qualification"
        target = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)[0]
        plan = yaml.safe_load(target.deployment_plan_path.read_text(encoding="utf-8"))
        definition = yaml.safe_load(target.definition_path.read_text(encoding="utf-8"))

        self.assertIn("warmup-kafka", plan["project_resources"])
        self.assertEqual(
            [
                "ckc.traffic-warmup.v6.control",
                "ckc.traffic-warmup.v6.order.events",
                "ckc.traffic-warmup.v6.batch.events",
                "ckc.traffic-warmup.v6.cauldron.events",
            ],
            plan["environment"]["warmup_kafka"]["topics"],
        )
        self.assertEqual(
            plan["environment"]["warmup_kafka"],
            definition["deployment"]["warmup_kafka"],
        )
        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id="qualification",
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="main-kafka:9092",
            redis_host="redis",
            audit_host="audit",
        ))
        self.assertEqual(
            ["Deployment", "Service"],
            [
                item["kind"] for item in manifests
                if item["metadata"]["name"] == "ckc-warmup-kafka"
            ],
        )

    def test_materializes_shared_partition_fourth_pod_warmup_target(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/ckc-shared-partition-warmup-scale-up-14k-local.yaml"
        resolved = resolve_experiment_definition(source, environment="internal-lab")
        root = Path(self.temp.name) / "warmup-ab"
        targets = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)

        self.assertEqual(["ckc.shared-partition-warmup-1-to-100-180s"], [target.target.name for target in targets])
        plan, definition, environment = self._materialized_application(targets[0])
        self._assert_fourth_pod_scale_up(plan)
        self.assertEqual("true", environment["TRAFFIC_WARMUP_ENABLED"])
        for topic in ("ORDER", "BATCH", "CAULDRON"):
            self.assertEqual(
                "1 -> (180s, ramp) -> 100",
                environment[f"TRAFFIC_WARMUP_{topic}_QUOTA_PROFILE"],
            )
        self.assertEqual("180", environment["TRAFFIC_WARMUP_DURATION_SECONDS"])
        self.assertEqual("14m", definition["diagnostic_steps"][0]["at"])
        self.assertEqual("5m", definition["diagnostic_steps"][0]["duration"])

    def test_materializes_staged_and_linear_warmup_profile_comparison(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/ckc-staged-vs-linear-warmup-300-scale-up-14k-local.yaml"
        resolved = resolve_experiment_definition(source, environment="internal-lab")
        root = Path(self.temp.name) / "staged-vs-linear-warmup"
        targets = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)

        self.assertEqual(
            [
                "ckc.staged-step-warmup-1-to-300-120s",
                "ckc.linear-warmup-1-to-300-120s",
                "ckc.linear-control-warmup-1-to-100-180s",
            ],
            [target.target.name for target in targets],
        )
        materialized = [self._materialized_application(target) for target in targets]
        for plan, definition, _ in materialized:
            self._assert_fourth_pod_scale_up(plan)
            self.assertNotIn("diagnostic_steps", definition)
            self.assertEqual(
                [
                    {"name": "fourth-pod-transition", "start_seconds": 840, "duration_seconds": 360},
                    {"name": "settled-four-pod-plateau", "start_seconds": 1_260, "duration_seconds": 60},
                ],
                definition["load_test"]["measurement_windows"],
            )

        staged = materialized[0][2]
        linear = materialized[1][2]
        linear_control = materialized[2][2]
        self.assertEqual("true", staged["TRAFFIC_WARMUP_ENABLED"])
        self.assertEqual("true", linear["TRAFFIC_WARMUP_ENABLED"])
        self.assertEqual("true", linear_control["TRAFFIC_WARMUP_ENABLED"])
        for topic in ("ORDER", "BATCH", "CAULDRON"):
            self.assertEqual(
                "1 -> (30s, gentle start) -> 5 -> (0s, step) -> 50 -> (30s, hold) -> 50 -> "
                "(0s, step) -> 300 -> (60s, hold) -> 300",
                staged[f"TRAFFIC_WARMUP_{topic}_QUOTA_PROFILE"],
            )
            self.assertEqual(
                "1 -> (120s, direct linear) -> 300",
                linear[f"TRAFFIC_WARMUP_{topic}_QUOTA_PROFILE"],
            )
            self.assertEqual(
                "1 -> (180s, direct linear control) -> 100",
                linear_control[f"TRAFFIC_WARMUP_{topic}_QUOTA_PROFILE"],
            )
        for environment in (staged, linear):
            self.assertEqual("120", environment["TRAFFIC_WARMUP_DURATION_SECONDS"])
        self.assertEqual("180", linear_control["TRAFFIC_WARMUP_DURATION_SECONDS"])
        for environment in (staged, linear, linear_control):
            self.assertEqual("15", environment["TRAFFIC_WARMUP_PRODUCER_LINGER_MS"])
            self.assertEqual("32768", environment["TRAFFIC_WARMUP_PRODUCER_BATCH_SIZE"])

    def test_materializes_linear_warmup_reference_after_parallel_result_delivery(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/ckc-linear-warmup-reference-scale-up-14k-local.yaml"
        resolved = resolve_experiment_definition(source, environment="internal-lab")
        root = Path(self.temp.name) / "linear-warmup-reference"
        targets = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)

        self.assertEqual(
            ["ckc.linear-warmup-reference-1-to-100-180s"],
            [target.target.name for target in targets],
        )
        plan, definition, environment = self._materialized_application(targets[0])
        self._assert_fourth_pod_scale_up(plan)
        self.assertNotIn("diagnostic_steps", definition)
        self.assertEqual(
            [
                {"name": "fourth-pod-transition", "start_seconds": 840, "duration_seconds": 360},
                {"name": "settled-four-pod-plateau", "start_seconds": 1_260, "duration_seconds": 60},
            ],
            definition["load_test"]["measurement_windows"],
        )
        self.assertEqual("true", environment["TRAFFIC_WARMUP_ENABLED"])
        for topic in ("ORDER", "BATCH", "CAULDRON"):
            self.assertEqual(
                "1 -> (180s, linear reference) -> 100",
                environment[f"TRAFFIC_WARMUP_{topic}_QUOTA_PROFILE"],
            )
        self.assertEqual("180", environment["TRAFFIC_WARMUP_DURATION_SECONDS"])
        self.assertEqual("15", environment["TRAFFIC_WARMUP_PRODUCER_LINGER_MS"])
        self.assertEqual("32768", environment["TRAFFIC_WARMUP_PRODUCER_BATCH_SIZE"])

    def test_materializes_sequential_warmup_comparison_at_20k(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/ckc-sequential-warmup-scale-up-20k-local.yaml"
        resolved = resolve_experiment_definition(source, environment="internal-lab")
        root = Path(self.temp.name) / "sequential-warmup-20k"
        targets = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)

        self.assertEqual(
            [
                "ckc.cold-start-controller-stubs",
                "ckc.two-stage-linear-controller-stubs-1-to-100-to-300-150s",
            ],
            [target.target.name for target in targets],
        )
        cold_plan, cold_definition, cold_environment = self._materialized_application(targets[0])
        self._assert_controller_stubs_target(cold_plan, cold_definition)
        self.assertEqual("false", cold_environment["TRAFFIC_WARMUP_ENABLED"])
        self.assertFalse(cold_definition["deployment"]["warmup_kafka"]["enabled"])
        self.assertNotIn("warmup-kafka", cold_plan["project_resources"])
        self.assertNotIn("TRAFFIC_WARMUP_CONTROL_KAFKA_BOOTSTRAP_SERVERS", cold_environment)
        self.assertEqual("5m", cold_environment["DEMO_REDIS_STATE_RETENTION"])
        for topic in ("ORDER", "BATCH", "CAULDRON"):
            self.assertNotIn(f"TRAFFIC_WARMUP_{topic}_QUOTA_PROFILE", cold_environment)

        plan, definition, environment = self._materialized_application(targets[1])
        self._assert_controller_stubs_target(plan, definition)
        self.assertEqual("true", environment["TRAFFIC_WARMUP_ENABLED"])
        self.assertTrue(definition["deployment"]["warmup_kafka"]["enabled"])
        self.assertIn("warmup-kafka", plan["project_resources"])
        self.assertEqual("ckc-warmup-kafka:9092", environment["TRAFFIC_WARMUP_CONTROL_KAFKA_BOOTSTRAP_SERVERS"])
        bindings = DeploymentBindings(
            run_id="20k-ab", application_image="demo:test", stubs_image="stubs:test",
            load_test_image="load:test", kafka_bootstrap="kafka:9092", redis_host="redis",
            audit_host="audit", autoscaling_metrics_url="http://prometheus:9090",
        )
        for current_plan, expected_kinds in ((cold_plan, []), (plan, ["Deployment", "Service"])):
            manifests = render_project_manifests(current_plan, bindings)
            broker = [item for item in manifests if item["metadata"]["name"] == "ckc-warmup-kafka"]
            self.assertEqual(expected_kinds, [item["kind"] for item in broker])
            if broker:
                self.assertEqual(
                    {"requests": {"cpu": "300m", "memory": "768Mi"}, "limits": {"cpu": "1", "memory": "1Gi"}},
                    broker[0]["spec"]["template"]["spec"]["containers"][0]["resources"],
                )
        # CLI overrides are applied to the runtime environment before rendering.
        cold_plan["application"]["runtime"]["env"]["TRAFFIC_WARMUP_ENABLED"] = "true"
        plan["application"]["runtime"]["env"]["TRAFFIC_WARMUP_ENABLED"] = "false"
        for current_plan, expected in ((cold_plan, True), (plan, False)):
            manifests = render_project_manifests(current_plan, bindings)
            self.assertEqual(expected, any(item["metadata"]["name"] == "ckc-warmup-kafka" for item in manifests))
        self.assertEqual("5m", environment["DEMO_REDIS_STATE_RETENTION"])
        for topic in ("ORDER", "BATCH", "CAULDRON"):
            self.assertEqual(
                "1 -> (60s, first linear) -> 100 -> (90s, second linear) -> 300",
                environment[f"TRAFFIC_WARMUP_{topic}_QUOTA_PROFILE"],
            )
        self.assertEqual("150", environment["TRAFFIC_WARMUP_DURATION_SECONDS"])
        self.assertEqual("15", environment["TRAFFIC_WARMUP_PRODUCER_LINGER_MS"])
        self.assertEqual("32768", environment["TRAFFIC_WARMUP_PRODUCER_BATCH_SIZE"])

    def test_materializes_sequential_spring_boot_cold_and_warm_comparison(self) -> None:
        catalog = REPO_ROOT / "demo/infra/experiments"
        reference = yaml.safe_load((catalog / "ckc-sequential-warmup-scale-up-20k-local.yaml").read_text())
        source = catalog / "ckc-spring-boot-sequential-warmup-scale-up-20k-local.yaml"
        experiment = yaml.safe_load(source.read_text())
        self.assertEqual(reference["workload"], experiment["workload"])
        resolved = resolve_experiment_definition(source, environment="internal-lab")
        cold, warm = materialize_experiment(resolved, output_dir=Path(self.temp.name), repo_dir=REPO_ROOT)

        for target, expected in ((cold, False), (warm, True)):
            with self.subTest(warmup=expected):
                plan, definition, env = self._materialized_application(target)
                self._assert_controller_stubs_target(plan, definition)
                self.assertEqual("plaintext", plan["environment"]["lab"]["kafka"]["transport"])
                self.assertNotIn("chaos_steps", definition)
                self.assertEqual("ckc-spring-boot", env["SPRING_PROFILES_ACTIVE"])
                self.assertEqual("PLAINTEXT", env["DEMO_KAFKA_SECURITY_PROTOCOL"])
                self.assertEqual("true", env["DEMO_CONSUMER_PROCESSING_ENABLED"])
                self.assertEqual("true", env["AUDIT_LOG_ENABLED"])
                self.assertEqual("true", env["CKC_METRICS_ENABLED"])
                self.assertEqual("", env["CKC_TELEMETRY_FRESHNESS_MAX_RECORD_AGE"])
                self.assertEqual(str(expected).lower(), env["TRAFFIC_WARMUP_ENABLED"])
                self.assertEqual(expected, "warmup-kafka" in plan["project_resources"])
                for topic in ("ORDER", "BATCH", "CAULDRON"):
                    consumer = "TELEMETRY" if topic == "CAULDRON" else topic
                    self.assertEqual("500", env[f"{consumer}_WORKER_CONCURRENCY"])
                    mode = (
                        "FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY" if consumer == "TELEMETRY"
                        else "AT_LEAST_ONCE_KEY_ORDERING"
                    )
                    self.assertEqual(mode, env[f"{consumer}_PROCESSING_MODE"])
                    self.assertEqual(
                        "1 -> (60s, first linear) -> 100 -> (90s, second linear) -> 300" if expected else None,
                        env.get(f"TRAFFIC_WARMUP_{topic}_QUOTA_PROFILE"),
                    )
                if expected:
                    self.assertEqual("150", env["TRAFFIC_WARMUP_DURATION_SECONDS"])
                    self.assertEqual("300", env["TRAFFIC_WARMUP_MAX_INFLIGHT_DELEGATIONS"])
                    self.assertEqual("ckc-warmup-kafka:9092", env["TRAFFIC_WARMUP_DESTINATION_KAFKA_BOOTSTRAP_SERVERS"])

    def _assert_controller_stubs_target(self, plan, definition) -> None:
        self.assertEqual(20_000, plan["workload"]["load"]["base_tps"])
        self.assertEqual(
            "0 -> (25m, ramp-to-20k) -> 100 -> (10m, hold-20k) -> 100 -> (10m, cool-down) -> 0",
            plan["workload"]["load"]["load_profile"],
        )
        application = plan["application"]["configuration"]
        self.assertEqual(1, application["replicas"])
        self.assertEqual("950m", application["resources"]["requests"]["cpu"])
        self.assertEqual(1, application["hpa"]["min_replicas"])
        self.assertEqual(4, application["hpa"]["max_replicas"])
        self.assertEqual(
            {"max_pods": 1, "period_seconds": 180, "tolerance": 0.1},
            application["hpa"]["hot_pod_cpu"]["scale_up"],
        )
        self.assertIn("jit+compilation=debug", application["java_options"])
        self.assertEqual(
            {"application": "worker", "stubs": "controller", "generator": "controller"},
            plan["placement"],
        )
        self.assertNotIn("diagnostic_steps", definition)
        self.assertEqual(
            [
                {"name": "sequential-scale-up", "start_seconds": 0, "duration_seconds": 1_500},
                {"name": "peak-plateau", "start_seconds": 1_500, "duration_seconds": 600},
                {"name": "cool-down", "start_seconds": 2_100, "duration_seconds": 600},
            ],
            definition["load_test"]["measurement_windows"],
        )

    def _assert_linear_20k_target(
        self,
        plan,
        definition,
        expected_cpu_request: str = "950m",
        expected_base_tps: int = 14_000,
        expected_load_profile: str | None = None,
    ) -> None:
        self._assert_fourth_pod_scale_up(
            plan,
            expected_cpu_request=expected_cpu_request,
            expected_base_tps=expected_base_tps,
            expected_load_profile=expected_load_profile,
        )
        self.assertEqual(
            {"application": "worker", "stubs": "controller", "generator": "controller"},
            plan["placement"],
        )
        self.assertNotIn("diagnostic_steps", definition)
        self.assertEqual(
            [
                {"name": "fourth-pod-transition", "start_seconds": 840, "duration_seconds": 360},
                {"name": "settled-four-pod-plateau", "start_seconds": 1_260, "duration_seconds": 60},
            ],
            definition["load_test"]["measurement_windows"],
        )

    def test_materializes_linear_warmup_comparison_at_20k(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/ckc-linear-warmup-scale-up-20k-local.yaml"
        resolved = resolve_experiment_definition(source, environment="internal-lab")
        root = Path(self.temp.name) / "linear-warmup-20k"
        targets = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)

        self.assertEqual(
            [
                "ckc.cold-start-controller-stubs-20k",
                "ckc.two-stage-linear-controller-stubs-1-to-100-to-300-120s-20k",
                "ckc.linear-warmup-controller-stubs-1-to-300-120s-20k",
                "ckc.linear-control-controller-stubs-1-to-100-180s-20k",
            ],
            [target.target.name for target in targets],
        )
        load_profile = (
            "0 -> (3m, ramp-to-12k) -> 60 -> (5m, stabilize-at-12k) -> 60 -> "
            "(10m, ramp-to-20k) -> 100 -> (4m, hold-20k) -> 100 -> (1m, cool-down) -> 0"
        )
        cold_plan, cold_definition, cold_environment = self._materialized_application(targets[0])
        self._assert_linear_20k_target(
            cold_plan,
            cold_definition,
            expected_cpu_request="1200m",
            expected_base_tps=20_000,
            expected_load_profile=load_profile,
        )
        self.assertEqual(
            {"order": 20_000, "batch": 20_000, "telemetry": 20_000},
            cold_plan["workload"]["load"]["producer_capacity_tps"],
        )
        self.assertEqual("false", cold_environment["TRAFFIC_WARMUP_ENABLED"])
        for topic in ("ORDER", "BATCH", "CAULDRON"):
            self.assertNotIn(f"TRAFFIC_WARMUP_{topic}_QUOTA_PROFILE", cold_environment)

        expected_profiles = [
            ("1 -> (60s, first linear) -> 100 -> (60s, second linear) -> 300", "120"),
            ("1 -> (120s, direct linear) -> 300", "120"),
            ("1 -> (180s, direct linear control) -> 100", "180"),
        ]
        for target, (profile, duration) in zip(targets[1:], expected_profiles, strict=True):
            plan, definition, environment = self._materialized_application(target)
            self._assert_linear_20k_target(
                plan,
                definition,
                expected_cpu_request="1200m",
                expected_base_tps=20_000,
                expected_load_profile=load_profile,
            )
            self.assertEqual("true", environment["TRAFFIC_WARMUP_ENABLED"])
            for topic in ("ORDER", "BATCH", "CAULDRON"):
                self.assertEqual(profile, environment[f"TRAFFIC_WARMUP_{topic}_QUOTA_PROFILE"])
            self.assertEqual(duration, environment["TRAFFIC_WARMUP_DURATION_SECONDS"])
            self.assertEqual("15", environment["TRAFFIC_WARMUP_PRODUCER_LINGER_MS"])
            self.assertEqual("32768", environment["TRAFFIC_WARMUP_PRODUCER_BATCH_SIZE"])

    def _materialized_application(self, target):
        plan = yaml.safe_load(target.deployment_plan_path.read_text(encoding="utf-8"))
        definition = yaml.safe_load(target.definition_path.read_text(encoding="utf-8"))
        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id=target.target.id,
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="main-kafka:9092",
            redis_host="redis",
            audit_host="audit",
            autoscaling_metrics_url="http://ckc-prometheus.ckc-perf.svc.cluster.local:9090",
        ))
        application = next(
            item for item in manifests
            if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo"
        )
        environment = {
            item["name"]: item["value"]
            for item in application["spec"]["template"]["spec"]["containers"][0]["env"]
        }
        return plan, definition, environment

    def _assert_fourth_pod_scale_up(
        self,
        plan,
        expected_cpu_request: str = "775m",
        expected_base_tps: int = 14_000,
        expected_load_profile: str | None = None,
    ) -> None:
        self.assertEqual(expected_base_tps, plan["workload"]["load"]["base_tps"])
        self.assertEqual(
            expected_load_profile or (
                "0 -> (3m, ramp-to-12k) -> 86 -> (5m, stabilize-at-12k) -> 86 -> "
                "(10m, ramp-to-14k) -> 100 -> (4m, hold-14k) -> 100 -> (1m, cool-down) -> 0"
            ),
            plan["workload"]["load"]["load_profile"],
        )
        application = plan["application"]["configuration"]
        self.assertEqual(3, application["replicas"])
        self.assertEqual(expected_cpu_request, application["resources"]["requests"]["cpu"])
        self.assertEqual(3, application["hpa"]["min_replicas"])
        self.assertEqual(4, application["hpa"]["max_replicas"])
        self.assertEqual(
            {"max_pods": 1, "period_seconds": 180, "tolerance": 0.1},
            application["hpa"]["hot_pod_cpu"]["scale_up"],
        )
        self.assertIn("jit+compilation=debug", application["java_options"])

    def test_materializes_fixed_aws_ckc_baseline_experiment(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/aws-ckc-msk-sizing-50k.yaml"
        resolved = resolve_experiment_definition(source, environment="aws")
        root = Path(self.temp.name) / "sizing"
        targets = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)
        self.assertEqual(["ckc.fixed-12"], [target.target.name for target in targets])
        plans = [yaml.safe_load(target.deployment_plan_path.read_text(encoding="utf-8")) for target in targets]
        definitions = [yaml.safe_load(target.definition_path.read_text(encoding="utf-8")) for target in targets]
        plan = plans[0]
        definition = definitions[0]
        variables = json.loads((root / "environment/terraform-lab-inputs.json").read_text(encoding="utf-8"))

        self.assertEqual(50000, plan["workload"]["load"]["base_tps"])
        self.assertEqual(
            "0 -> (3m, warmup) -> 100 -> (20m, steady) -> 100",
            plan["workload"]["load"]["load_profile"],
        )
        self.assertEqual(
            [
                {"name": "steady-state", "start_seconds": 180, "duration_seconds": 1200},
                {"name": "steady-early", "start_seconds": 180, "duration_seconds": 300},
                {"name": "steady-middle", "start_seconds": 630, "duration_seconds": 300},
                {"name": "steady-late", "start_seconds": 1080, "duration_seconds": 300},
            ],
            definition["load_test"]["measurement_windows"],
        )
        self.assertEqual(12, plan["application"]["configuration"]["replicas"])
        self.assertEqual(
            [12, 12, 12],
            [topic["partitions"] for topic in plan["application"]["planner"]["topics"]],
        )
        self.assertEqual(
            [100, 100, 100],
            [topic["worker_concurrency"] for topic in plan["application"]["planner"]["topics"]],
        )
        self.assertEqual(
            [1, 1, 1],
            [topic["poll_loop_concurrency"] for topic in plan["application"]["planner"]["topics"]],
        )
        self.assertFalse(plan["application"]["configuration"]["hpa"]["enabled"])
        self.assertEqual("kafka.m7g.large", variables["msk_broker_instance_type"])
        self.assertEqual(3, variables["msk_number_of_broker_nodes"])
        self.assertTrue(definition["load_test"]["audit_log_enabled"])
        self.assertEqual("FLEET", definition["load_test"]["telemetry_source_mode"])
        self.assertEqual(1, definition["load_test"]["telemetry_publish_interval_seconds"])
        self.assertEqual(10000, definition["load_test"]["cauldron_count"])
        self.assertEqual(
            {"order": 10000, "batch": 10000, "telemetry": 10000},
            definition["load_test"]["producer_capacity_tps"],
        )
        self.assertEqual(300, definition["load_test"]["kafka_producer_linger_ms"])
        self.assertEqual("lz4", definition["load_test"]["kafka_producer_compression_type"])
        self.assertEqual(
            {"order": 40, "batch": 40, "telemetry": 20},
            {
                "order": definition["load_test"]["order_event_percent"],
                "batch": definition["load_test"]["batch_event_percent"],
                "telemetry": definition["load_test"]["cauldron_telemetry_percent"],
            },
        )
        self.assertEqual(["m7i.xlarge"], variables["node_instance_types"])
        self.assertEqual(
            (8, 8, 8),
            (
                variables["node_desired_size"],
                variables["node_min_size"],
                variables["node_max_size"],
            ),
        )
        plan["application"]["runtime"]["env"]["KAFKA_BOOTSTRAP_SERVERS"] = "runtime-override:9092"

        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id="sizing-1",
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="msk:9092",
            redis_host="elasticache",
            audit_host="audit",
        ))
        application = next(
            item for item in manifests
            if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo"
        )
        application_resources = application["spec"]["template"]["spec"]["containers"][0]["resources"]
        application_environment = {
            item["name"]: item["value"]
            for item in application["spec"]["template"]["spec"]["containers"][0]["env"]
            if "value" in item
        }
        self.assertEqual(12, application["spec"]["replicas"])
        self.assertEqual("500m", application_resources["requests"]["cpu"])
        self.assertNotIn("cpu", application_resources["limits"])
        self.assertEqual("65536", application_environment["KAFKA_CONSUMER_FETCH_MIN_BYTES"])
        self.assertEqual("350", application_environment["KAFKA_CONSUMER_FETCH_MAX_WAIT_MS"])
        self.assertEqual("2000", application_environment["KAFKA_CONSUMER_MAX_POLL_RECORDS"])
        self.assertEqual("runtime-override:9092", application_environment["KAFKA_BOOTSTRAP_SERVERS"])
        self.assertFalse(any(item["kind"] == "HorizontalPodAutoscaler" for item in manifests))

        load_job = next(item for item in manifests if item["kind"] == "Job")
        load_container = load_job["spec"]["template"]["spec"]["containers"][0]
        load_resources = load_container["resources"]
        load_environment = {item["name"]: item["value"] for item in load_container["env"] if "value" in item}
        self.assertEqual("1", load_resources["requests"]["cpu"])
        self.assertNotIn("cpu", load_resources["limits"])
        self.assertEqual(2, load_job["spec"]["completions"])
        self.assertEqual(2, load_job["spec"]["parallelism"])
        self.assertEqual("Indexed", load_job["spec"]["completionMode"])
        self.assertEqual("2", load_environment["TOTAL_SHARDS"])
        self.assertEqual("50000", load_environment["BASE_TPS"])
        self.assertEqual("10000", load_environment["ORDER_TPS_PER_PRODUCER"])
        self.assertEqual("10000", load_environment["BATCH_TPS_PER_PRODUCER"])
        self.assertEqual("10000", load_environment["CAULDRON_TELEMETRY_TPS_PER_PRODUCER"])
        self.assertEqual("300", load_environment["KAFKA_PRODUCER_LINGER_MS"])
        self.assertEqual("32768", load_environment["ORDER_KAFKA_PRODUCER_BATCH_SIZE"])
        self.assertEqual("32768", load_environment["TELEMETRY_KAFKA_PRODUCER_BATCH_SIZE"])

    def test_materializes_dedicated_autoscaling_aws_ckc_experiment(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/aws-ckc-hpa-50k-ramp.yaml"
        resolved = resolve_experiment_definition(source, environment="aws")
        root = Path(self.temp.name) / "autoscaling"
        target = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)[0]
        plan = yaml.safe_load(target.deployment_plan_path.read_text(encoding="utf-8"))
        definition = yaml.safe_load(target.definition_path.read_text(encoding="utf-8"))
        variables = json.loads((root / "environment/terraform-lab-inputs.json").read_text(encoding="utf-8"))

        self.assertTrue(variables["dedicated_node_groups"])
        self.assertEqual(["m7i.xlarge"], variables["support_node_instance_types"])
        self.assertEqual((2, 2, 2), (
            variables["support_node_desired_size"],
            variables["support_node_min_size"],
            variables["support_node_max_size"],
        ))
        self.assertEqual(["m7i.large"], variables["application_node_instance_types"])
        self.assertEqual(100, variables["msk_ebs_volume_size"])
        self.assertEqual((1, 1, 8), (
            variables["application_node_desired_size"],
            variables["application_node_min_size"],
            variables["application_node_max_size"],
        ))
        self.assertEqual("kafka.t3.small", variables["msk_broker_instance_type"])
        self.assertEqual(
            "0 -> (20m, ramp) -> 100 -> (20m, steady) -> 100 -> (10m, cool-down) -> 0",
            definition["load_test"]["load_profile"],
        )
        self.assertEqual([12, 12, 12], [topic["partitions"] for topic in plan["application"]["planner"]["topics"]])
        self.assertEqual("850m", plan["application"]["configuration"]["resources"]["requests"]["cpu"])
        self.assertEqual({
            "enabled": True,
            "min_replicas": 1,
            "max_replicas": 12,
            "target_cpu_utilization_percentage": 75,
            "scale_down_stabilization_window_seconds": 300,
        }, plan["application"]["configuration"]["hpa"])

        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id="autoscaling-1",
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="msk:9092",
            redis_host="elasticache",
            audit_host="audit",
            application_node_selector={"ckc.dev/role": "application"},
            application_tolerations=({
                "key": "dedicated",
                "operator": "Equal",
                "value": "application",
                "effect": "NoSchedule",
            },),
            support_node_selector={"ckc.dev/role": "support"},
            load_test_node_selector={"ckc.dev/role": "support"},
        ))
        application = next(
            item for item in manifests
            if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo"
        )
        stubs = next(
            item for item in manifests
            if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo-stubs"
        )
        load_job = next(item for item in manifests if item["kind"] == "Job")
        hpa = next(item for item in manifests if item["kind"] == "HorizontalPodAutoscaler")

        self.assertEqual({"ckc.dev/role": "application"}, application["spec"]["template"]["spec"]["nodeSelector"])
        self.assertEqual("application", application["spec"]["template"]["spec"]["tolerations"][0]["value"])
        self.assertEqual("850m", application["spec"]["template"]["spec"]["containers"][0]["resources"]["requests"]["cpu"])
        self.assertNotIn("cpu", application["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"])
        self.assertEqual({"ckc.dev/role": "support"}, stubs["spec"]["template"]["spec"]["nodeSelector"])
        self.assertEqual({"ckc.dev/role": "support"}, load_job["spec"]["template"]["spec"]["nodeSelector"])
        self.assertEqual(1, hpa["spec"]["minReplicas"])
        self.assertEqual(12, hpa["spec"]["maxReplicas"])
        self.assertEqual(75, hpa["spec"]["metrics"][0]["resource"]["target"]["averageUtilization"])

    def test_hourly_qualification_scales_ckc_using_thread_stats_without_jit(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/aws-hourly-50k-tls-qualification.yaml"
        resolved = resolve_experiment_definition(source, environment="aws")
        root = Path(self.temp.name) / "hourly-qualification"
        targets = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)
        ckc_target = next(target for target in targets if target.target.name == "ckc.hpa-1-6")
        plan = yaml.safe_load(ckc_target.deployment_plan_path.read_text(encoding="utf-8"))

        self.assertEqual(
            [500, 500, 500],
            [topic["worker_concurrency"] for topic in plan["application"]["planner"]["topics"]],
        )

        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id="hourly-ckc",
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="msk:9094",
            kafka_security_protocol="SSL",
            redis_host="elasticache",
            audit_host="audit",
            autoscaling_metrics_url="http://10.0.0.10:8428",
        ))
        self.assertFalse(any(item["metadata"]["name"] == "ckc-warmup-kafka" for item in manifests))
        application = next(item for item in manifests if item["metadata"]["name"] == "ckc-demo" and item["kind"] == "Deployment")
        application_env = {entry["name"]: entry["value"] for entry in
                           application["spec"]["template"]["spec"]["containers"][0]["env"] if "value" in entry}
        self.assertEqual("true", application_env["TRAFFIC_WARMUP_ENABLED"])
        self.assertEqual("hourly-ckc", application_env["TRAFFIC_WARMUP_NAMESPACE"])
        self.assertEqual("ckc.traffic-warmup.v6.control", application_env["TRAFFIC_WARMUP_CONTROL_TOPIC"])
        for connection in ("CONTROL", "DESTINATION"):
            self.assertEqual("msk:9094", application_env[f"TRAFFIC_WARMUP_{connection}_KAFKA_BOOTSTRAP_SERVERS"])
            self.assertEqual("SSL", application_env[f"TRAFFIC_WARMUP_{connection}_KAFKA_SECURITY_PROTOCOL"])
            self.assertEqual("https", application_env[f"TRAFFIC_WARMUP_{connection}_KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM"])
        job = next(item for item in manifests if item["kind"] == "Job")
        load_env = {entry["name"]: entry["value"] for entry in
                    job["spec"]["template"]["spec"]["containers"][0]["env"] if "value" in entry}
        self.assertEqual("50000", load_env["BASE_TPS"])
        self.assertEqual("10000", load_env["CAULDRON_TELEMETRY_TPS_PER_PRODUCER"])
        scaler = next(item for item in manifests if item["kind"] == "ScaledObject")
        self.assertEqual(1, scaler["spec"]["minReplicaCount"])
        self.assertEqual(6, scaler["spec"]["maxReplicaCount"])
        behavior = scaler["spec"]["advanced"]["horizontalPodAutoscalerConfig"]["behavior"]
        self.assertEqual(300, behavior["scaleDown"]["stabilizationWindowSeconds"])
        (thread_stats,) = scaler["spec"]["triggers"]
        self.assertEqual(("prometheus", "AverageValue"), (thread_stats["type"], thread_stats["metricType"]))
        self.assertEqual("0.7225", thread_stats["metadata"]["threshold"])
        self.assertEqual("http://10.0.0.10:8428", thread_stats["metadata"]["serverAddress"])
        query = thread_stats["metadata"]["query"]
        self.assertIn('namespace="ckc-app"', query)
        self.assertIn('category!~"([0-9]+[.] )?jit"', query)
        self.assertIn('or on (namespace, pod)', query)
        self.assertIn('[30s]', query)
        self.assertIn('[1m:15s]', query)

    def test_aws_autoscaling_shakedown_renders_separate_triggers_and_warmup_broker(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/aws-spring-ckc-autoscaling-50k-shakedown.yaml"
        resolved = resolve_experiment_definition(source, environment="aws")
        root = Path(self.temp.name) / source.stem
        spring, ckc = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)
        bindings = DeploymentBindings(
            run_id="shakedown", application_image="demo:latest", stubs_image="stubs:latest",
            load_test_image="load:latest", kafka_bootstrap="msk:9094", kafka_security_protocol="SSL",
            redis_host="redis", audit_host="audit", autoscaling_metrics_url="http://metrics:8428",
            warmup_node_selector={"ckc.dev/role": "warmup", "kubernetes.io/arch": "arm64"},
            warmup_tolerations=({"key": "dedicated", "effect": "NoSchedule", "value": "warmup"},),
        )
        manifests = []
        for target in (spring, ckc):
            definition = yaml.safe_load(target.definition_path.read_text())
            load = definition["load_test"]
            self.assertEqual(
                [{"name": "steady-state", "start_seconds": 3000, "duration_seconds": 600}],
                load["measurement_windows"],
            )
            self.assertEqual(6, load["load_profile"].count("(10m,"))
            self.assertTrue(load["load_profile"].endswith("(10m, steady) -> 100"))
            self.assertEqual(3, len(definition["deployment"]["kafka_topics"]))
            plan = yaml.safe_load(target.deployment_plan_path.read_text())
            manifests.append(render_project_manifests(plan, bindings))

        spring_manifests, ckc_manifests = manifests
        self.assertFalse(any(item["metadata"]["name"] == "ckc-warmup-kafka" for item in spring_manifests))
        self.assertTrue(any(item["metadata"]["name"] == "ckc-warmup-kafka" for item in ckc_manifests))
        self.assertEqual(
            {"ckc-demo-order": "5000", "ckc-demo-batch": "5000", "ckc-demo-telemetry": "2500"},
            {item["metadata"]["name"]: trigger["metadata"]["lagThreshold"]
             for item in spring_manifests if item["kind"] == "ScaledObject"
             for trigger in item["spec"]["triggers"] if trigger["type"] == "kafka"},
        )
        scaler, = (item for item in ckc_manifests if item["kind"] == "ScaledObject")
        trigger, = scaler["spec"]["triggers"]
        self.assertEqual((1, 6), (scaler["spec"]["minReplicaCount"], scaler["spec"]["maxReplicaCount"]))
        self.assertEqual(("prometheus", "AverageValue"), (trigger["type"], trigger["metricType"]))
        self.assertEqual("0.5525", trigger["metadata"]["threshold"])
        self.assertIn('category!~"([0-9]+[.] )?jit"', trigger["metadata"]["query"])

    def test_short_aws_ckc_qualification_uses_native_cpu_hpa_and_main_kafka_warmup(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/aws-ckc-hpa-50k-30m.yaml"
        resolved = resolve_experiment_definition(source, environment="aws")
        root = Path(self.temp.name) / source.stem
        (target,) = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)
        plan = yaml.safe_load(target.deployment_plan_path.read_text(encoding="utf-8"))
        definition = yaml.safe_load(target.definition_path.read_text(encoding="utf-8"))
        terraform = json.loads((root / "environment/terraform-lab-inputs.json").read_text(encoding="utf-8"))

        self.assertEqual("ckc", target.target.profile)
        self.assertEqual("kafka.t3.small", terraform["msk_broker_instance_type"])
        self.assertEqual(
            [{"name": "steady-state", "start_seconds": 1500, "duration_seconds": 300}],
            definition["load_test"]["measurement_windows"],
        )
        self.assertTrue(definition["deployment"]["traffic_warmup_enabled"])
        self.assertEqual(4, sum(
            topic["name"].startswith("ckc.traffic-warmup.v6.")
            for topic in definition["deployment"]["kafka_topics"]
        ))

        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id="short-aws-ckc",
            application_image="registry/demo:latest",
            stubs_image="registry/stubs:latest",
            load_test_image="registry/load:latest",
            kafka_bootstrap="msk:9094",
            kafka_security_protocol="SSL",
            redis_host="elasticache",
            audit_host="audit",
        ))
        self.assertFalse(any(item["kind"] == "ScaledObject" for item in manifests))
        (hpa,) = [item["spec"] for item in manifests if item["kind"] == "HorizontalPodAutoscaler"]
        self.assertEqual((1, 6), (hpa["minReplicas"], hpa["maxReplicas"]))
        self.assertEqual(
            [{"type": "Resource", "resource": {"name": "cpu", "target": {
                "type": "Utilization", "averageUtilization": 65,
            }}}],
            hpa["metrics"],
        )
        self.assertEqual(300, hpa["behavior"]["scaleDown"]["stabilizationWindowSeconds"])
        application = next(
            item for item in manifests
            if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo"
        )
        container = application["spec"]["template"]["spec"]["containers"][0]
        env = {entry["name"]: entry["value"] for entry in container["env"] if "value" in entry}
        self.assertEqual("300", env["TRAFFIC_WARMUP_MAX_INFLIGHT_DELEGATIONS"])
        for topic in ("ORDER", "BATCH", "TELEMETRY"):
            self.assertEqual("500", env[f"{topic}_WORKER_CONCURRENCY"])

    def test_combined_keda_cpu_from_experiment_yaml(self) -> None:
        source = yaml.safe_load(EXAMPLE.read_text(encoding="utf-8"))
        source["targets"][0]["application"]["hpa"] = {
            "enabled": True, "min_replicas": 1, "max_replicas": 12,
            "cpu_trigger_enabled": False,
            "prometheus_cpu": {
                "replica_demand": {"target_utilization_percentage": 80, "averaging_window": "75s"},
                "hot_pod_percentage": {"threshold_percentage": 110, "averaging_window": "45s"},
            },
            "fallback": {"failureThreshold": 3, "replicas": 6, "behavior": "currentReplicasIfHigher"},
        }
        root = Path(self.temp.name)
        path = root / EXAMPLE.name
        path.write_text(yaml.safe_dump(source), encoding="utf-8")
        for environment, namespace in (("internal-lab", "ckc-perf"), ("aws", "ckc-app")):
            with self.subTest(environment=environment):
                resolved = resolve_experiment_definition(path, environment=environment)
                target, = materialize_experiment(resolved, output_dir=root / environment, repo_dir=REPO_ROOT)
                plan = yaml.safe_load(target.deployment_plan_path.read_text(encoding="utf-8"))
                manifests = render_project_manifests(plan, DeploymentBindings(
                    run_id="combined-keda-cpu",
                    application_image="registry/demo:latest",
                    stubs_image="registry/stubs:latest",
                    load_test_image="registry/load:latest",
                    kafka_bootstrap="kafka:9092", redis_host="redis", audit_host="audit",
                    application_namespace=namespace, autoscaling_metrics_url="http://prometheus:9090",
                ))
                scaler, = (item for item in manifests if item["kind"] == "ScaledObject")
                spec = scaler["spec"]
                self.assertEqual(source["targets"][0]["application"]["hpa"]["fallback"], spec["fallback"])
                total, hot = spec["triggers"]
                self.assertEqual("0.2", total["metadata"]["threshold"])
                self.assertEqual("110", hot["metadata"]["threshold"])
                self.assertIn("[75s]", total["metadata"]["query"])
                self.assertIn("[45s]", hot["metadata"]["query"])
                for trigger in (total, hot):
                    self.assertIn(f'namespace="{namespace}"', trigger["metadata"]["query"])

    def test_thread_stats_replica_demand_excludes_jit_and_uses_requested_cpu(self) -> None:
        plan = {
            "target": {"name": "thread-stats-hot-pod", "implementation": "ckc"},
            "application": {
                "configuration": {
                    "replicas": 1,
                    "resources": {"requests": {"cpu": "400m", "memory": "512Mi"}},
                    "hpa": {
                        "enabled": True,
                        "min_replicas": 1,
                        "max_replicas": 12,
                        "hot_pod_cpu": {
                            "source": "thread_stats_excluding_jit",
                            "strategy": "replica_demand",
                            "replace_cpu_trigger": True,
                            "target_utilization_percentage": 75,
                            "averaging_window": "30s",
                            "observation_window": "1m",
                            "query_step": "15s",
                            "aggregation": "average",
                        },
                    },
                },
                "runtime": {"env": {}},
                "planner": {"topics": []},
                "generated_values": {},
            },
            "workload": {"load": {}},
        }
        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id="thread-stats-hot-pod",
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="kafka:9092",
            redis_host="redis",
            audit_host="audit",
            application_namespace="ckc-perf",
            autoscaling_metrics_url="http://ckc-prometheus.ckc-perf.svc.cluster.local:9090",
        ))
        scaler = next(item for item in manifests if item["kind"] == "ScaledObject")
        self.assertEqual(1, len(scaler["spec"]["triggers"]))
        trigger = scaler["spec"]["triggers"][0]
        self.assertEqual(("prometheus", "AverageValue", "0.3"), (
            trigger["type"], trigger["metricType"], trigger["metadata"]["threshold"],
        ))
        query = trigger["metadata"]["query"]
        self.assertIn('category!~"([0-9]+[.] )?jit"', query)
        self.assertNotIn("container_cpu_usage_seconds_total", query)
        self.assertIn("container_start_time_seconds", query)
        self.assertIn("kube_pod_status_phase", query)
        self.assertIn("avg_over_time((sum(", query)
        self.assertEqual("false", trigger["metadata"]["ignoreNullValues"])
        behavior = scaler["spec"]["advanced"]["horizontalPodAutoscalerConfig"]["behavior"]
        self.assertEqual({"type": "Pods", "value": 2, "periodSeconds": 60}, behavior["scaleUp"]["policies"][0])
        self.assertEqual("0", behavior["scaleUp"]["tolerance"])
        self.assertEqual(300, behavior["scaleDown"]["stabilizationWindowSeconds"])

    def test_linear_thread_stats_targets_use_kubernetes_scaling_policies(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/ckc-thread-stats-autoscaling-8k-keda-rate-60s-linear-local.yaml"
        resolved = resolve_experiment_definition(source, environment="internal-lab")
        targets = materialize_experiment(resolved, output_dir=Path(self.temp.name), repo_dir=REPO_ROOT)
        self.assertEqual(["HPA", "KEDA.full-cpu", "KEDA.no-jit"], [item.target.name for item in targets])
        metrics_url = "http://ckc-prometheus.ckc-perf.svc.cluster.local:9090"
        expected_behavior = {"scaleDown": {"stabilizationWindowSeconds": 120}}
        expected_queries = {
            "KEDA.full-cpu": (
                'avg_over_time((sum(sum by (pod) (rate(container_cpu_usage_seconds_total'
                '{namespace="ckc-perf", container="demo", pod=~"ckc-demo-.+"}[60s]))))[1m:15s])'
            ),
        }
        for item, snapshot in zip(targets, resolved.snapshot["targets"]):
            name = item.target.name
            with self.subTest(target=name):
                plan = yaml.safe_load(item.deployment_plan_path.read_text())
                app = plan["application"]
                self.assertEqual(snapshot["application"]["hpa"], app["configuration"]["hpa"])
                for effective_hpa in (app["generated_values"]["hpa"], app["planner"]["application"]["hpa"]):
                    self.assertEqual("kubernetes_default", effective_hpa["scalingPolicy"])
                    self.assertEqual(75, effective_hpa["targetCPUUtilizationPercentage"])
                    self.assertEqual(120, effective_hpa["scaleDownStabilizationWindowSeconds"])

                bindings = DeploymentBindings(
                    run_id="linear-thread-stats", application_image="demo:latest", stubs_image="stubs:latest",
                    load_test_image="load:latest", kafka_bootstrap="kafka:9092", redis_host="redis", audit_host="audit",
                    application_namespace="ckc-perf", autoscaling_metrics_url=metrics_url if name != "HPA" else None,
                )
                manifests = render_project_manifests(plan, bindings)
                deployment = next(doc for doc in manifests if doc["kind"] == "Deployment"
                                  and doc["metadata"]["name"] == "ckc-demo")
                self.assertEqual(1, deployment["spec"]["replicas"])
                demo = next(container for container in deployment["spec"]["template"]["spec"]["containers"]
                            if container["name"] == "demo")
                self.assertEqual("400m", demo["resources"]["requests"]["cpu"])
                (scaler,) = [doc for doc in manifests if doc["kind"] in {"HorizontalPodAutoscaler", "ScaledObject"}]
                spec = scaler["spec"]
                if name == "HPA":
                    self.assertEqual("HorizontalPodAutoscaler", scaler["kind"])
                    self.assertEqual((1, 12), (spec["minReplicas"], spec["maxReplicas"]))
                    self.assertEqual(expected_behavior, spec["behavior"])
                    metric = {"type": "ContainerResource", "container": "demo"}
                    self.assertEqual(metric, app["generated_values"]["hpa"]["cpuMetric"])
                    self.assertEqual(metric, app["planner"]["application"]["hpa"]["cpuMetric"])
                    self.assertEqual([{"type": "ContainerResource", "containerResource": {
                        "name": "cpu", "container": "demo",
                        "target": {"type": "Utilization", "averageUtilization": 75},
                    }}], spec["metrics"])

                    app["configuration"]["hpa"]["cpu_metric"] = {"type": "ContainerResource"}
                    with self.assertRaisesRegex(ValueError, "requires a container name"):
                        render_project_manifests(plan, bindings)
                else:
                    self.assertEqual("ScaledObject", scaler["kind"])
                    self.assertEqual((1, 12), (spec["minReplicaCount"], spec["maxReplicaCount"]))
                    self.assertEqual(15, spec["pollingInterval"])
                    self.assertEqual(expected_behavior, spec["advanced"]["horizontalPodAutoscalerConfig"]["behavior"])
                    (trigger,) = spec["triggers"]
                    self.assertEqual(("prometheus", "AverageValue", "0.3"), (
                        trigger["type"], trigger["metricType"], trigger["metadata"]["threshold"],
                    ))
                    if name in expected_queries:
                        self.assertEqual(expected_queries[name], trigger["metadata"]["query"])
                    else:
                        self.assertIn('[60s]', trigger["metadata"]["query"])
                        self.assertIn('[1m:15s]', trigger["metadata"]["query"])
                        self.assertIn('category!~"([0-9]+[.] )?jit"', trigger["metadata"]["query"])

                    hot_pod = app["configuration"]["hpa"]["hot_pod_cpu"]
                    hot_pod["scale_up"] = {"max_pods": 2}
                    with self.assertRaisesRegex(ValueError, "kubernetes_default conflicts"):
                        render_project_manifests(plan, bindings)

    def test_materializes_readiness_and_autoscaling_profiles(self) -> None:
        experiments = REPO_ROOT / "demo/infra/experiments"
        bindings = DeploymentBindings(
            run_id="readiness-autoscaling", application_image="demo", stubs_image="stubs",
            load_test_image="load", kafka_bootstrap="kafka:9094", kafka_security_protocol="SSL",
            redis_host="redis", audit_host="audit", application_namespace="ckc-perf",
            autoscaling_metrics_url="http://prometheus:9090",
        )
        shapes = {
            "bell": ([1, 6, 28, 73, 100, 100, 73, 28, 6, 1, 0], ["5m"] * 5 + ["10m"] + ["5m"] * 5),
            "linear": ([100, 100, 0], ["25m", "10m", "25m"]),
        }
        snapshots = {}
        for shape, (levels, durations) in shapes.items():
            with self.subTest(shape=shape):
                source = experiments / f"ckc-autoscaling-readiness-8k-{shape}-local.yaml"
                resolved = resolve_experiment_definition(source, environment="internal-lab")
                workload = resolved.snapshot["workload"]
                profile = workload["load"]["load_profile"]
                parts = profile.split(" -> ")
                self.assertEqual("0", parts[0])
                self.assertEqual(levels, [int(value) for value in parts[2::2]])
                self.assertEqual(durations, [phase[1:].split(",")[0] for phase in parts[1::2]])
                self.assertEqual(8000, workload["load"]["base_tps"])
                self.assertEqual({1000}, {v["max_e2e_latency_ms"] for v in workload["topics"].values()})
                snapshots[shape] = resolved.snapshot
                targets = materialize_experiment(resolved, output_dir=Path(self.temp.name) / shape, repo_dir=REPO_ROOT)
                self.assertEqual(["HPA.standard", "HPA.adaptive", "HPA.fixed-5m", "KEDA.no-jit"],
                                 [target.target.name for target in targets])
                for target in targets:
                    name = target.target.name
                    plan = yaml.safe_load(target.deployment_plan_path.read_text(encoding="utf-8"))
                    docs = render_project_manifests(plan, bindings)
                    deployment = next(doc for doc in docs if doc["kind"] == "Deployment"
                                      and doc["metadata"]["name"] == "ckc-demo")
                    self.assertEqual(1, deployment["spec"]["replicas"])
                    demo = deployment["spec"]["template"]["spec"]["containers"][0]
                    self.assertEqual("400m", demo["resources"]["requests"]["cpu"])
                    self.assertNotIn("cpu", demo["resources"]["limits"])
                    env = {entry["name"]: entry["value"] for entry in demo["env"]}
                    self.assertEqual("true" if name == "HPA.adaptive" else "false",
                                     env["THREAD_STATS_READINESS_ENABLED"])
                    if name == "HPA.adaptive":
                        self.assertEqual(("60s", "30s", "240s"), tuple(env[f"THREAD_STATS_READINESS_{key}"]
                                         for key in ("START_AFTER", "WINDOW", "TIMEOUT")))
                    self.assertEqual(300 if name == "HPA.fixed-5m" else 15,
                                     demo["readinessProbe"]["initialDelaySeconds"])
                    scaler = next(doc for doc in docs if doc["kind"] in {"HorizontalPodAutoscaler", "ScaledObject"})
                    if name == "KEDA.no-jit":
                        spec = scaler["spec"]
                        self.assertEqual((1, 12), (spec["minReplicaCount"], spec["maxReplicaCount"]))
                        self.assertNotIn("ckc.dev/thread-stats-autoscaling", scaler["metadata"]["labels"])
                        self.assertNotIn("fallback", spec)
                        cpu, prometheus = spec["triggers"]
                        self.assertEqual({"type": "cpu", "metricType": "Utilization",
                                          "metadata": {"value": "200", "containerName": "demo"}}, cpu)
                        self.assertEqual("AverageValue", prometheus["metricType"])
                        self.assertEqual("0.3", prometheus["metadata"]["threshold"])
                        self.assertEqual(
                            'sum(rate(thread_stats_cpu_seconds_total{namespace="ckc-perf", '
                            'pod=~"ckc-demo-[a-z0-9]+-[a-z0-9]+", category!~"([0-9]+[.] )?jit"}[60s]))',
                            prometheus["metadata"]["query"],
                        )
                    else:
                        self.assertEqual("HorizontalPodAutoscaler", scaler["kind"])
                        spec = scaler["spec"]
                        self.assertEqual((1, 12), (spec["minReplicas"], spec["maxReplicas"]))
                        metric, = spec["metrics"]
                        self.assertEqual(75, metric["containerResource"]["target"]["averageUtilization"])
        for snapshot in snapshots.values():
            del snapshot["workload"]["load"]["load_profile"]
            for target in snapshot["targets"]:
                del target["workload"]["load"]["load_profile"]
        for key in ("environment", "targets", "workload"):
            self.assertEqual(snapshots["bell"][key], snapshots["linear"][key])

    def test_materializes_local_thread_stats_autoscaling_comparison(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/ckc-thread-stats-autoscaling-8k-local.yaml"
        resolved = resolve_experiment_definition(source, environment="internal-lab")
        root = Path(self.temp.name) / "thread-stats-autoscaling"
        targets = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)

        self.assertEqual(
            ["HPA", "KEDA.full-cpu", "KEDA.no-jit"],
            [target.target.name for target in targets],
        )
        topics = resolved.snapshot["workload"]["topics"]
        self.assertEqual({1000}, {topic["max_e2e_latency_ms"] for topic in topics.values()})
        plans = {
            target.target.name: yaml.safe_load(target.deployment_plan_path.read_text(encoding="utf-8"))
            for target in targets
        }
        load_profile = (
            "0 -> (5m, normal-ramp-1) -> 1 -> (5m, normal-ramp-2) -> 6 -> "
            "(5m, normal-ramp-3) -> 28 -> (5m, normal-ramp-4) -> 73 -> "
            "(5m, normal-ramp-5) -> 100 -> (10m, steady) -> 100 -> "
            "(5m, normal-cool-down-1) -> 73 -> (5m, normal-cool-down-2) -> 28 -> "
            "(5m, normal-cool-down-3) -> 6 -> (5m, normal-cool-down-4) -> 1 -> "
            "(5m, normal-cool-down-5) -> 0"
        )

        bindings = DeploymentBindings(
            run_id="thread-stats-comparison",
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="kafka:9094",
            kafka_security_protocol="SSL",
            redis_host="redis",
            audit_host="audit",
            application_namespace="ckc-perf",
            autoscaling_metrics_url="http://ckc-prometheus.ckc-perf.svc.cluster.local:9090",
        )
        autoscalers = {}
        for target in targets:
            name = target.target.name
            plan = plans[name]
            with self.subTest(target=name):
                definition = yaml.safe_load(target.definition_path.read_text(encoding="utf-8"))
                self.assertEqual(
                    [{
                        "name": "peak-plateau-final-5m", "start_seconds": 1800, "duration_seconds": 300,
                        "description": "Final five minutes of the peak load plateau. Replica counts may still change.",
                    }],
                    definition["load_test"]["measurement_windows"],
                )
                self.assertEqual(load_profile, plan["workload"]["load"]["load_profile"])
                self.assertEqual(8000, plan["workload"]["load"]["base_tps"])
                self.assertEqual(
                    {"cpu": "400m", "memory": "512Mi"},
                    plan["application"]["configuration"]["resources"]["requests"],
                )
                manifests = render_project_manifests(plan, bindings)
                autoscaler, = (
                    item for item in manifests if item["kind"] in {"HorizontalPodAutoscaler", "ScaledObject"}
                )
                autoscalers[name] = autoscaler
                application = next(
                    item for item in manifests
                    if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo"
                )
                app_env = application["spec"]["template"]["spec"]["containers"][0]["env"]
                self.assertIn({"name": "KAFKA_CONSUMER_FETCH_MAX_WAIT_MS", "value": "170"}, app_env)
                self.assertIn({"name": "TELEMETRY_KAFKA_CONSUMER_FETCH_MAX_WAIT_MS", "value": "170"}, app_env)
                load_job = next(item for item in manifests if item["kind"] == "Job")
                load_env = load_job["spec"]["template"]["spec"]["containers"][0]["env"]
                self.assertIn({"name": "BASE_TPS", "value": "8000"}, load_env)
                self.assertIn({"name": "KAFKA_PRODUCER_LINGER_MS", "value": "150"}, load_env)

        hpa = autoscalers["HPA"]
        self.assertEqual("HorizontalPodAutoscaler", hpa["kind"])
        self.assertEqual((1, 12), (hpa["spec"]["minReplicas"], hpa["spec"]["maxReplicas"]))
        self.assertEqual(75, hpa["spec"]["metrics"][0]["resource"]["target"]["averageUtilization"])
        self.assertEqual(120, hpa["spec"]["behavior"]["scaleDown"]["stabilizationWindowSeconds"])

        queries = {
            "KEDA.full-cpu": (
                "avg_over_time((sum(sum by (pod) (rate(container_cpu_usage_seconds_total"
                f'{{namespace="ckc-perf", container="demo", pod=~"ckc-demo-.+"}}[30s]))))[1m:15s])'
            ),
        }
        for name in ("KEDA.full-cpu", "KEDA.no-jit"):
            with self.subTest(target=name):
                scaler = autoscalers[name]
                self.assertEqual("ScaledObject", scaler["kind"])
                spec = scaler["spec"]
                self.assertEqual((1, 12), (spec["minReplicaCount"], spec["maxReplicaCount"]))
                self.assertEqual(15, spec["pollingInterval"])
                trigger, = spec["triggers"]
                self.assertEqual("prometheus", trigger["type"])
                self.assertEqual("AverageValue", trigger["metricType"])
                self.assertEqual("0.3", trigger["metadata"]["threshold"])
                if name in queries:
                    self.assertEqual(queries[name], trigger["metadata"]["query"])
                else:
                    self.assertIn('[30s]', trigger["metadata"]["query"])
                    self.assertIn('[1m:15s]', trigger["metadata"]["query"])
                    self.assertIn('category!~"([0-9]+[.] )?jit"', trigger["metadata"]["query"])
                behavior = spec["advanced"]["horizontalPodAutoscalerConfig"]["behavior"]
                self.assertEqual("0.1", behavior["scaleUp"]["tolerance"])
                self.assertEqual([{"type": "Pods", "value": 2, "periodSeconds": 60}], behavior["scaleUp"]["policies"])
                self.assertEqual(120, behavior["scaleDown"]["stabilizationWindowSeconds"])
                self.assertEqual([{"type": "Pods", "value": 1, "periodSeconds": 60}], behavior["scaleDown"]["policies"])

    def test_materializes_per_topic_autoscaling_aws_spring_experiment(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/aws-spring-keda-50k-ramp.yaml"
        resolved = resolve_experiment_definition(source, environment="aws")
        root = Path(self.temp.name) / "spring-autoscaling"
        target = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)[0]
        plan = yaml.safe_load(target.deployment_plan_path.read_text(encoding="utf-8"))
        variables = json.loads((root / "environment/terraform-lab-inputs.json").read_text(encoding="utf-8"))

        self.assertEqual("per_topic", plan["application"]["configuration"]["deployment_mode"])
        self.assertEqual("kafka.m7g.xlarge", variables["msk_broker_instance_type"])
        self.assertEqual((1, 1, 8), (
            variables["application_node_desired_size"],
            variables["application_node_min_size"],
            variables["application_node_max_size"],
        ))
        self.assertEqual(
            [(210, 42, 5), (195, 39, 5), (285, 57, 5)],
            [
                (topic["partitions"], topic["poll_loop_concurrency"], topic["capacity_replicas"])
                for topic in plan["application"]["planner"]["topics"]
            ],
        )
        workloads = plan["application"]["configuration"]["workloads"]
        self.assertEqual(
            {"order": 1500, "batch": 1500, "telemetry": 1250},
            {name: workload["hpa"]["kafka_lag"]["lag_threshold"] for name, workload in workloads.items()},
        )

        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id="spring-autoscaling-1",
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="msk:9092",
            redis_host="elasticache",
            audit_host="audit",
            application_node_selector={"ckc.dev/role": "application"},
            application_tolerations=({
                "key": "dedicated", "operator": "Equal", "value": "application", "effect": "NoSchedule",
            },),
            support_node_selector={"ckc.dev/role": "support"},
            load_test_node_selector={"ckc.dev/role": "support"},
        ))
        deployments = [
            item for item in manifests
            if item["kind"] == "Deployment" and item["metadata"]["name"].startswith("ckc-demo-")
            and item["metadata"]["name"] != "ckc-demo-stubs"
        ]
        scaled_objects = [item for item in manifests if item["kind"] == "ScaledObject"]
        self.assertEqual(3, len(deployments))
        self.assertEqual(3, len(scaled_objects))
        self.assertTrue(all(item["spec"]["maxReplicaCount"] == 5 for item in scaled_objects))
        self.assertTrue(all(
            item["spec"]["template"]["spec"]["nodeSelector"] == {"ckc.dev/role": "application"}
            for item in deployments
        ))

    def test_materializes_high_partition_internal_generator_heap(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/internal-generator-noop-50k.yaml"
        resolved = resolve_experiment_definition(source, environment="internal-lab")
        root = Path(self.temp.name) / "internal-generator"
        target = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)[0]
        plan = yaml.safe_load(target.deployment_plan_path.read_text(encoding="utf-8"))

        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id="internal-generator-1",
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="kafka.internal:9092",
            redis_host="redis.internal",
            audit_host="audit.internal",
        ))
        load_container = next(item for item in manifests if item["kind"] == "Job")["spec"]["template"]["spec"]["containers"][0]
        load_environment = {item["name"]: item["value"] for item in load_container["env"] if "value" in item}
        application_container = next(
            item for item in manifests
            if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo"
        )["spec"]["template"]["spec"]["containers"][0]
        application_environment = {item["name"]: item["value"] for item in application_container["env"] if "value" in item}

        self.assertEqual("-Xms256m -Xmx768m -XX:+UseSerialGC", load_environment["JAVA_TOOL_OPTIONS"])
        self.assertEqual("1280Mi", load_container["resources"]["limits"]["memory"])
        self.assertEqual("32768", load_environment["ORDER_KAFKA_PRODUCER_BATCH_SIZE"])
        self.assertEqual("32768", load_environment["BATCH_KAFKA_PRODUCER_BATCH_SIZE"])
        self.assertEqual("32768", load_environment["TELEMETRY_KAFKA_PRODUCER_BATCH_SIZE"])
        self.assertEqual("false", application_environment["DEMO_CONSUMER_PROCESSING_ENABLED"])
        self.assertNotIn("PROCESSING_ENABLED", application_environment)
        self.assertNotIn("PROCESSING_ENABLED", plan["application"]["runtime"]["env"])

    def test_materializes_independent_aws_spring_sizing_experiment(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/aws-spring-msk-sizing-50k.yaml"
        resolved = resolve_experiment_definition(source, environment="aws")
        ckc_resolved = resolve_experiment_definition(
            REPO_ROOT / "demo/infra/experiments/aws-ckc-msk-sizing-50k.yaml",
            environment="aws",
        )
        root = Path(self.temp.name) / "spring-sizing"
        ckc_root = Path(self.temp.name) / "ckc-sizing-comparison"
        targets = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)
        materialize_experiment(ckc_resolved, output_dir=ckc_root, repo_dir=REPO_ROOT)

        self.assertEqual(["spring-kafka.fixed-12"], [target.target.name for target in targets])
        plan = yaml.safe_load(targets[0].deployment_plan_path.read_text(encoding="utf-8"))
        definition = yaml.safe_load(targets[0].definition_path.read_text(encoding="utf-8"))
        variables = json.loads((root / "environment/terraform-lab-inputs.json").read_text(encoding="utf-8"))
        ckc_variables = json.loads(
            (ckc_root / "environment/terraform-lab-inputs.json").read_text(encoding="utf-8")
        )

        self.assertEqual("aws-spring-msk-sizing-50k", plan["experiment"]["name"])
        self.assertEqual("kafka.m7g.xlarge", variables["msk_broker_instance_type"])
        self.assertEqual("kafka.m7g.large", ckc_variables["msk_broker_instance_type"])
        expected_differences = {"experiment_id", "msk_broker_instance_type"}
        self.assertEqual(
            {key: value for key, value in ckc_variables.items() if key not in expected_differences},
            {key: value for key, value in variables.items() if key not in expected_differences},
        )
        self.assertEqual(3, variables["msk_number_of_broker_nodes"])
        self.assertEqual(50000, plan["workload"]["load"]["base_tps"])
        self.assertEqual(2, definition["load_test"]["shards"])
        self.assertEqual(2, definition["load_test"]["dispatcher_threads"])
        self.assertEqual(10_000, definition["load_test"]["cauldron_count"])
        self.assertEqual(
            {"order": 40, "batch": 40, "telemetry": 20},
            {
                "order": definition["load_test"]["order_event_percent"],
                "batch": definition["load_test"]["batch_event_percent"],
                "telemetry": definition["load_test"]["cauldron_telemetry_percent"],
            },
        )
        self.assertEqual(12, plan["application"]["configuration"]["replicas"])
        self.assertEqual(
            ["steady-state", "steady-early", "steady-middle", "steady-late"],
            [window["name"] for window in definition["load_test"]["measurement_windows"]],
        )
        topics = plan["application"]["planner"]["topics"]
        self.assertEqual(
            [216, 192, 276],
            [topic["partitions"] for topic in topics],
        )
        self.assertEqual([18, 16, 23], [topic["poll_loop_concurrency"] for topic in topics])
        self.assertEqual([160, 140, 210], [topic["required_parallelism_without_headroom"] for topic in topics])
        self.assertEqual([208, 182, 273], [topic["required_parallelism"] for topic in topics])
        self.assertEqual([30.0, 30.0, 30.0], [topic["planning_headroom_percent"] for topic in topics])
        self.assertTrue(all(not topic["manual_overrides"] for topic in topics))
        self.assertFalse(plan["application"]["configuration"]["hpa"]["enabled"])

        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id="spring-sizing-1",
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="msk:9092",
            redis_host="elasticache",
            audit_host="audit",
        ))
        load_job = next(item for item in manifests if item["kind"] == "Job")
        load_container = load_job["spec"]["template"]["spec"]["containers"][0]
        load_environment = {
            item["name"]: item["value"]
            for item in load_container["env"]
            if "value" in item
        }
        application = next(
            item for item in manifests
            if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo"
        )
        application_environment = {
            item["name"]: item["value"]
            for item in application["spec"]["template"]["spec"]["containers"][0]["env"]
            if "value" in item
        }
        stubs = next(
            item for item in manifests
            if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo-stubs"
        )
        stubs_container = stubs["spec"]["template"]["spec"]["containers"][0]
        stubs_environment = {item["name"]: item["value"] for item in stubs_container["env"]}
        stubs_service = next(
            item for item in manifests
            if item["kind"] == "Service" and item["metadata"]["name"] == "ckc-demo-stubs"
        )
        self.assertEqual(2, load_job["spec"]["parallelism"])
        self.assertEqual("2", load_environment["TOTAL_SHARDS"])
        self.assertEqual("50000", load_environment["BASE_TPS"])
        self.assertEqual("2", load_environment["LOAD_TEST_DISPATCHER_THREADS"])
        self.assertEqual("32768", load_environment["ORDER_KAFKA_PRODUCER_BATCH_SIZE"])
        self.assertEqual("32768", load_environment["BATCH_KAFKA_PRODUCER_BATCH_SIZE"])
        self.assertEqual("32768", load_environment["TELEMETRY_KAFKA_PRODUCER_BATCH_SIZE"])
        self.assertEqual("-Xms256m -Xmx768m -XX:+UseSerialGC", load_environment["JAVA_TOOL_OPTIONS"])
        self.assertEqual({"cpu": "1", "memory": "1Gi"}, load_container["resources"]["requests"])
        self.assertEqual({"memory": "1280Mi"}, load_container["resources"]["limits"])
        self.assertEqual("true", application_environment["DEMO_CONSUMER_PROCESSING_ENABLED"])
        self.assertEqual("true", application_environment["AUDIT_LOG_ENABLED"])
        self.assertEqual("18", application_environment["ORDER_POLL_LOOP_CONCURRENCY"])
        self.assertEqual("16", application_environment["BATCH_POLL_LOOP_CONCURRENCY"])
        self.assertEqual("23", application_environment["TELEMETRY_POLL_LOOP_CONCURRENCY"])
        self.assertEqual(4, stubs["spec"]["replicas"])
        self.assertEqual("4", stubs_environment["STUB_WORKERS"])
        self.assertEqual([{"name": "http", "containerPort": 8085}], stubs_container["ports"])
        self.assertEqual(
            {"path": "/health", "port": 8085},
            stubs_container["startupProbe"]["httpGet"],
        )
        self.assertEqual(
            {"path": "/health", "port": 8085},
            stubs_container["readinessProbe"]["httpGet"],
        )
        self.assertEqual({"cpu": "1", "memory": "1Gi"}, stubs_container["resources"]["requests"])
        self.assertEqual({"memory": "1536Mi"}, stubs_container["resources"]["limits"])
        self.assertEqual(
            {"app.kubernetes.io/name": "ckc-demo-stubs"},
            stubs_service["spec"]["selector"],
        )

    def test_renders_project_owned_resources_from_plan_and_runtime_bindings(self) -> None:
        _, plan, _ = self.materialize("internal-lab")
        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id="run-1",
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="kafka.internal:9092",
            redis_host="redis.internal",
            audit_host="audit.internal",
            packet_capture_enabled=True,
            application_service_type="NodePort",
            application_node_port=30080,
            test_definition="smoke",
            application_node_selector={"ckc.dev/role": "application"},
            support_node_selector={"ckc.dev/role": "controller"},
            load_test_node_selector={"ckc.dev/role": "controller"},
            load_test_environment={"LOAD_TEST_DISPATCHER_THREADS": "2"},
        ))

        identities = {(item["kind"], item["metadata"]["name"]) for item in manifests}
        self.assertIn(("Deployment", "ckc-demo"), identities)
        self.assertIn(("Deployment", "ckc-demo-stubs"), identities)
        self.assertIn(("Job", "ckc-load-test-run-1"), identities)
        application = next(item for item in manifests if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo")
        service = next(item for item in manifests if item["kind"] == "Service" and item["metadata"]["name"] == "ckc-demo")
        labels = application["spec"]["template"]["metadata"]["labels"]
        self.assertEqual("run-1", labels["ckc_run_id"])
        self.assertEqual("smoke", labels["ckc_test_definition"])
        self.assertEqual("NodePort", service["spec"]["type"])
        self.assertEqual(30080, service["spec"]["ports"][0]["nodePort"])
        self.assertIn(("ConfigMap", "ckc-experiment-workload"), identities)
        application = next(item for item in manifests if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo")
        container = application["spec"]["template"]["spec"]["containers"][0]
        environment = {item["name"]: item["value"] for item in container["env"]}
        self.assertEqual("kafka.internal:9092", environment["KAFKA_BOOTSTRAP_SERVERS"])
        self.assertEqual("1800000", environment["KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS"])
        self.assertEqual("redis.internal", environment["SPRING_DATA_REDIS_HOST"])
        self.assertEqual("20", environment["TELEMETRY_WORKER_CONCURRENCY"])
        self.assertEqual("registry/demo@sha256:application", container["image"])
        self.assertEqual(["NET_RAW"], container["securityContext"]["capabilities"]["add"])
        self.assertEqual({"ckc.dev/role": "application"}, application["spec"]["template"]["spec"]["nodeSelector"])
        stubs = next(item for item in manifests if item["kind"] == "Deployment" and item["metadata"]["name"] == "ckc-demo-stubs")
        load_test = next(item for item in manifests if item["kind"] == "Job")
        stubs_labels = stubs["spec"]["template"]["metadata"]["labels"]
        self.assertEqual("shared", stubs_labels["ckc_run_id"])
        self.assertEqual("shared", stubs_labels["ckc_test_definition"])
        self.assertEqual("stubs", stubs_labels["ckc.dev/component"])
        self.assertEqual(
            {"app.kubernetes.io/name": "ckc-demo-stubs"},
            stubs["spec"]["selector"]["matchLabels"],
        )
        self.assertEqual({"ckc.dev/role": "controller"}, stubs["spec"]["template"]["spec"]["nodeSelector"])
        self.assertEqual({"ckc.dev/role": "controller"}, load_test["spec"]["template"]["spec"]["nodeSelector"])
        load_environment = {
            item["name"]: item["value"]
            for item in load_test["spec"]["template"]["spec"]["containers"][0]["env"]
            if "value" in item
        }
        self.assertEqual("2", load_environment["LOAD_TEST_DISPATCHER_THREADS"])
        self.assertEqual(plan["target"]["implementation"], load_test["spec"]["template"]["metadata"]["labels"]["ckc.dev/profile"])
        load_pod_spec = load_test["spec"]["template"]["spec"]
        load_container = load_pod_spec["containers"][0]
        self.assertEqual(["NET_RAW"], load_container["securityContext"]["capabilities"]["add"])
        self.assertEqual(
            [{"name": "packet-captures", "mountPath": "/captures"}],
            load_container["volumeMounts"],
        )
        self.assertEqual(
            [{"name": "packet-captures", "emptyDir": {"sizeLimit": "256Mi"}}],
            load_pod_spec["volumes"],
        )

    def test_bounds_indexed_load_job_name_without_losing_run_identity(self) -> None:
        _, plan, _ = self.materialize("internal-lab")
        run_id = "s-20261009-125002-9266d3-spring-kafka-per-topic-ke"
        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id=run_id,
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="kafka.internal:9092",
            redis_host="redis.internal",
            audit_host="audit.internal",
        ))

        load_test = next(item for item in manifests if item["kind"] == "Job")
        name = load_test["metadata"]["name"]
        environment = {
            item["name"]: item["value"]
            for item in load_test["spec"]["template"]["spec"]["containers"][0]["env"]
            if "value" in item
        }
        self.assertLessEqual(len(name), 61)
        self.assertRegex(name, r"^ckc-load-test-[a-z0-9-]+-[0-9a-f]{8}$")
        self.assertEqual(run_id, environment["TEST_RUN_ID"])
        attempt = next(item for item in load_test["spec"]["template"]["spec"]["containers"][0]["env"] if item["name"] == "POD_UID")
        self.assertEqual("metadata.uid", attempt["valueFrom"]["fieldRef"]["fieldPath"])

        other_bindings = DeploymentBindings(
            run_id=run_id + "-other",
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="kafka.internal:9092",
            redis_host="redis.internal",
            audit_host="audit.internal",
        )
        other_name = next(
            item for item in render_project_manifests(plan, other_bindings)
            if item["kind"] == "Job"
        )["metadata"]["name"]
        self.assertNotEqual(name, other_name)

    def test_per_topic_thread_stats_and_lag_use_the_workload_cpu_request_and_selector(self) -> None:
        from experiment_report.autoscaling import describe_autoscaler, read_autoscaling_evidence

        _, plan, _ = self.materialize("internal-lab")
        hpa = {
            "enabled": True, "min_replicas": 1, "max_replicas": 5,
            "cpu_trigger_enabled": False, "scaling_policy": "kubernetes_default",
            "prometheus_cpu": {
                "replica_demand": {"target_utilization_percentage": 80},
                "hot_pod_percentage": {"threshold_percentage": 100},
            },
            "kafka_lag": {"lag_threshold": 350},
            "fallback": {"failureThreshold": 3, "replicas": 3, "behavior": "currentReplicasIfHigher"},
        }
        plan["application"]["generated_values"]["resources"]["requests"]["cpu"] = "400m"
        workloads = {name: {"hpa": hpa} for name in ("order", "batch", "telemetry")}
        workloads["batch"]["resources"] = {"requests": {"cpu": "500m"}}
        workloads["telemetry"]["hpa"] = {**hpa, "cpu_trigger_enabled": True}
        plan["application"]["configuration"] = {
            "deployment_mode": "per_topic", "workloads": workloads, "resources": {"requests": {"cpu": "400m"}},
        }
        manifests = render_project_manifests(plan, DeploymentBindings(
            "test", "demo", "stubs", "load", "kafka:9094", "redis", "audit",
            kafka_security_protocol="SSL", autoscaling_metrics_url="http://prometheus:9090",
        ))
        path = Path(self.temp.name) / "manifest.yaml"
        path.write_text(yaml.safe_dump_all(manifests), encoding="utf-8")
        evidence = read_autoscaling_evidence(path)
        scalers = [m for m in manifests if m["kind"] == "ScaledObject"]
        self.assertEqual(3, len(scalers))
        for scaler in scalers:
            deployment = scaler["metadata"]["name"]
            topic = deployment.removeprefix("ckc-demo-")
            spec = scaler["spec"]
            self.assertEqual(hpa["fallback"], spec["fallback"])
            triggers = spec["triggers"]
            if topic == "telemetry":
                self.assertEqual("cpu", triggers[0]["type"])
                triggers = triggers[1:]
            total, hot, lag = triggers
            self.assertEqual("0.4" if topic == "batch" else "0.32", total["metadata"]["threshold"])
            self.assertEqual("100", hot["metadata"]["threshold"])
            for trigger in (total, hot):
                self.assertIn(f'pod=~"{deployment}-[a-z0-9]+-[a-z0-9]+"', trigger["metadata"]["query"])
            self.assertEqual("kafka", lag["type"])
            self.assertEqual("enable", lag["metadata"]["tls"])
            self.assertEqual(deployment, lag["metadata"]["consumerGroup"])
            for source in ({}, evidence[deployment]):
                report = describe_autoscaler(topic, workloads[topic]["hpa"], None, source)
                self.assertIn("Total CPU excluding JIT", report.signal)
                self.assertIn("Hottest-pod CPU excluding JIT", report.signal)
                self.assertIn("Kafka lag", report.signal)
                self.assertEqual("350 messages", report.targets["Target lag"])
                self.assertEqual(topic == "telemetry", "Target CPU" in report.targets)

    def test_renders_independent_topic_deployments_and_native_kafka_lag_scalers(self) -> None:
        _, plan, _ = self.materialize("internal-lab")
        plan["application"]["configuration"] = {
            "deployment_mode": "per_topic",
            "resources": {"requests": {"cpu": "1", "memory": "1Gi"}},
            "workloads": {
                name: {
                    "replicas": 1,
                    "group_id": f"spring-{name}",
                    "hpa": {
                        "enabled": True,
                        "min_replicas": 1,
                        "max_replicas": 6,
                        "target_cpu_utilization_percentage": 80,
                        "kafka_lag": {
                            "enabled": True,
                            "lag_threshold": 300,
                        },
                    },
                }
                for name in ("order", "batch", "telemetry")
            },
        }

        manifests = render_project_manifests(plan, DeploymentBindings(
            run_id="spring-scaling-1",
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="kafka.internal:9092",
            redis_host="redis.internal",
            audit_host="audit.internal",
            application_service_type="NodePort",
            application_node_port=30080,
        ))

        deployments = {
            item["metadata"]["name"]: item
            for item in manifests
            if item["kind"] == "Deployment" and item["metadata"]["name"].startswith("ckc-demo-")
            and item["metadata"]["name"] != "ckc-demo-stubs"
        }
        self.assertEqual(
            {"ckc-demo-order", "ckc-demo-batch", "ckc-demo-telemetry"},
            set(deployments),
        )
        for workload, deployment in ((name, deployments[f"ckc-demo-{name}"]) for name in ("order", "batch", "telemetry")):
            environment = {
                item["name"]: item["value"]
                for item in deployment["spec"]["template"]["spec"]["containers"][0]["env"]
                if "value" in item
            }
            self.assertEqual("true", environment[f"{workload.upper()}_CONSUMER_ENABLED"])
            self.assertEqual(f"spring-{workload}", environment[f"{workload.upper()}_CONSUMER_GROUP_ID"])
            self.assertEqual(workload, deployment["metadata"]["labels"]["ckc.dev/workload"])
        scalers = [item for item in manifests if item["kind"] == "ScaledObject"]
        self.assertEqual(3, len(scalers))
        order_scaler = next(item for item in scalers if item["metadata"]["name"] == "ckc-demo-order")
        self.assertEqual(6, order_scaler["spec"]["maxReplicaCount"])
        lag_trigger = order_scaler["spec"]["triggers"][1]
        self.assertEqual("kafka", lag_trigger["type"])
        self.assertEqual("AverageValue", lag_trigger["metricType"])
        self.assertEqual({
            "bootstrapServers": "kafka.internal:9092",
            "consumerGroup": "spring-order",
            "topic": "order.events.v1",
            "lagThreshold": "300",
            "activationLagThreshold": "0",
            "offsetResetPolicy": "latest",
            "allowIdleConsumers": "false",
            "fullMetadata": "false",
        }, lag_trigger["metadata"])
        alias = next(
            item for item in manifests if item["kind"] == "Service" and item["metadata"]["name"] == "ckc-demo"
        )
        self.assertEqual("ckc-demo-order", alias["spec"]["selector"]["app.kubernetes.io/name"])
        self.assertEqual(30080, alias["spec"]["ports"][0]["nodePort"])

        tls_manifests = render_project_manifests(plan, DeploymentBindings(
            run_id="spring-scaling-tls-1",
            application_image="registry/demo@sha256:application",
            stubs_image="registry/stubs@sha256:stubs",
            load_test_image="registry/load@sha256:load",
            kafka_bootstrap="kafka.internal:9094",
            kafka_security_protocol="SSL",
            redis_host="redis.internal",
            audit_host="audit.internal",
        ))
        tls_scaler = next(item for item in tls_manifests if item.get("kind") == "ScaledObject")
        self.assertEqual("enable", tls_scaler["spec"]["triggers"][1]["metadata"]["tls"])

    def test_materializes_local_spring_topic_autoscaling_qualification(self) -> None:
        source = REPO_ROOT / "demo/infra/experiments/spring-topic-autoscaling-5k-local.yaml"
        resolved = resolve_experiment_definition(source, environment="internal-lab")
        root = Path(self.temp.name) / "spring-topic-autoscaling"

        target = materialize_experiment(resolved, output_dir=root, repo_dir=REPO_ROOT)[0]
        plan = yaml.safe_load(target.deployment_plan_path.read_text(encoding="utf-8"))
        definition = yaml.safe_load(target.definition_path.read_text(encoding="utf-8"))

        self.assertEqual("per_topic", plan["application"]["configuration"]["deployment_mode"])
        self.assertEqual(
            "0 -> (20m, ramp-to-3k) -> 60 -> (10m, steady-3k) -> 60 -> "
            "(5m, order-saturation) -> 60 -> (20m, order-recovery) -> 60 -> "
            "(20m, ramp-to-5k) -> 100 -> (10m, steady-5k) -> 100",
            plan["workload"]["load"]["load_profile"],
        )
        self.assertEqual(
            [{
                "at": "30m",
                "duration": "5m",
                "type": "stubs_degradation",
                "name": "order-downstream-saturation",
                "params": {"flavour": {"percentiles": {
                    "p90": 40, "p95": 70, "p99": 120, "p100": 250,
                }}},
            }],
            definition["chaos_steps"],
        )
        workloads = plan["application"]["configuration"]["workloads"]
        self.assertEqual(
            {"order": 1500, "batch": 1500, "telemetry": 1250},
            {name: workload["hpa"]["kafka_lag"]["lag_threshold"] for name, workload in workloads.items()},
        )
        self.assertEqual(
            {"order": 5, "batch": 5, "telemetry": 3},
            {name: workload["hpa"]["max_replicas"] for name, workload in workloads.items()},
        )
        self.assertEqual(
            [(27, 5, 5), (21, 4, 5), (30, 10, 3)],
            [
                (topic["partitions"], topic["poll_loop_concurrency"], topic["capacity_replicas"])
                for topic in plan["application"]["planner"]["topics"]
            ],
        )

    def test_provisioned_msk_experiments_use_4_1_except_t3_qualification(self) -> None:
        definitions = []
        for source in sorted((REPO_ROOT / "demo/infra/experiments").glob("*.yaml")):
            experiment = yaml.safe_load(source.read_text(encoding="utf-8"))
            kafka = ((experiment.get("environments") or {}).get("aws") or {}).get("lab", {}).get("kafka") or {}
            if kafka.get("mode") == "msk":
                definitions.append((source.name, kafka.get("msk_version")))

        self.assertTrue(definitions)
        expected = {
            name: ("3.9.x" if name in {
                "aws-eks-1-35-autoscaling-smoke.yaml",
                "aws-ckc-cpu-55-75-50k-40m.yaml",
                "aws-ckc-cpu-60-50k-40m.yaml",
                "aws-ckc-hpa-50k-30m.yaml",
                "aws-ckc-hpa-50k-arm-warmup-60m.yaml",
                "aws-hourly-50k-tls-qualification.yaml",
                "aws-spring-ckc-autoscaling-50k-shakedown.yaml",
                "aws-long-50k-tls-two-peaks.yaml",
            } else "4.1.x.kraft")
            for name, _ in definitions
        }
        self.assertEqual(expected, dict(definitions))
        variables = (REPO_ROOT / "demo/infra/aws/assets/terraform/load-lab/variables.tf").read_text(
            encoding="utf-8"
        )
        self.assertIn('variable "msk_kafka_version"', variables)
        self.assertIn('default     = "4.1.x.kraft"', variables)

    def test_maintained_aws_experiments_use_eks_1_35_standard_support(self) -> None:
        versions = {}
        for source in sorted((REPO_ROOT / "demo/infra/experiments").glob("*.yaml")):
            experiment = yaml.safe_load(source.read_text(encoding="utf-8"))
            aws = (experiment.get("environments") or {}).get("aws")
            if aws is not None:
                versions[source.name] = aws["lab"]["kubernetes_version"]

        self.assertTrue(versions)
        self.assertEqual({"1.35"}, set(versions.values()), versions)


if __name__ == "__main__":
    unittest.main()
