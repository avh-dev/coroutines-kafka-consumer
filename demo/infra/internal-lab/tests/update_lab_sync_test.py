from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

from registry_images import SERVICES


SCRIPT = Path(__file__).resolve().parents[1] / "scripts/update-lab.sh"
TARGET_RUNNER = Path(__file__).resolve().parents[1] / "assets/libexec/run-target.sh"
PREPARE_TEST = Path(__file__).resolve().parents[1] / "assets/libexec/prepare-test.sh"
QUIESCE_APPLICATION = Path(__file__).resolve().parents[1] / "assets/libexec/quiesce-application.sh"


class UpdateLabSyncTest(unittest.TestCase):
    def test_checkout_helpers_run_via_state_links_without_pythonpath(self) -> None:
        assets = SCRIPT.parents[1] / "assets"
        shared = SCRIPT.parents[2] / "shared"
        environment = os.environ.copy()
        environment.pop("PYTHONPATH", None)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            helpers = root / "helpers"
            helpers.mkdir()
            for name in ("experiment_notifications", "experiment_orchestration", "experiment_report", "result_bundle"):
                (helpers / name).symlink_to(shared / name, target_is_directory=True)
            for name in ("publish-run-start", "export-result", "wait-consumer-drain", "generate-experiment-report",
                         "capture-environment-evidence"):
                path = helpers / f"{name}.py"
                path.symlink_to(assets / "helpers" / path.name)
                with self.subTest(helper=name):
                    result = subprocess.run(
                        [sys.executable, str(path), "--help"], cwd=root, env=environment, capture_output=True, text=True,
                    )
                    self.assertEqual(0, result.returncode, result.stderr)

            metadata = root / "run-metadata.json"
            metadata.write_text('{"run_id":"checkout-run"}', encoding="utf-8")
            events = root / "events.jsonl"
            result = subprocess.run(
                [sys.executable, str(helpers / "publish-run-start.py"), "--metadata", str(metadata)],
                cwd=root,
                env={
                    **environment,
                    "EXPERIMENT_EVENTS_FILE": str(events),
                    "EXPERIMENT_GRAFANA_RUN_ANNOTATIONS_ENABLED": "false",
                    "CKC_NOTIFY_HOOK": "",
                },
                capture_output=True,
                text=True,
            )
            self.assertEqual(0, result.returncode, result.stderr)
            event = json.loads(events.read_text(encoding="utf-8"))
            self.assertEqual("run_started", event["type"])
            self.assertEqual("checkout-run", event["runId"])

    def test_grafana_mounts_dashboard_provider_directory_directly(self) -> None:
        compose = SCRIPT.parents[1] / "assets/compose/docker-compose.host-services.yml"
        mounts = yaml.safe_load(compose.read_text(encoding="utf-8"))["services"]["grafana"]["volumes"]
        self.assertIn("${LAB_ROOT}/grafana/provisioning/dashboards:/etc/grafana/provisioning/dashboards:ro", mounts)

    def test_all_apache_kafka_brokers_use_the_shared_broker_launcher_and_agent(self) -> None:
        assets = SCRIPT.parents[1] / "assets"
        compose = yaml.safe_load((assets / "compose/docker-compose.host-services.yml").read_text())
        services = compose["services"]
        for name in ("apache-kafka", "apache-kafka-1", "apache-kafka-2", "apache-kafka-3"):
            with self.subTest(broker=name):
                broker = services[name]
                self.assertEqual(compose["x-apache-kafka-command"], broker["command"])
                self.assertNotIn("KAFKA_OPTS", broker["environment"])
                self.assertNotIn("KAFKA_JVM_PERFORMANCE_OPTS", broker["environment"])
                for file in ("start-broker.sh", "thread-stats-agent.jar", "kafka-agent.properties", "kafka-groups.yaml"):
                    self.assertIn(f"${{LAB_ROOT}}/thread-stats/{file}:/opt/thread-stats/{file}:ro", broker["volumes"])
        self.assertIn("/opt/thread-stats/start-broker.sh /opt/kafka/bin/kafka-server-start.sh",
                      compose["x-apache-kafka-command"][-1])
        self.assertIn("exec /etc/kafka/docker/run", compose["x-apache-kafka-command"][-1])
        sync = SCRIPT.read_text()
        self.assertIn("demo/infra/shared/warmup-kafka/scripts/start-broker.sh", sync)
        self.assertIn("'${LAB_ROOT}/thread-stats/start-broker.sh'", sync)

    def test_kafka_thread_stats_scrapes_keep_broker_and_pod_identity(self) -> None:
        manifest = SCRIPT.parents[1] / "assets/k8s/prometheus.yaml"
        config_map = next(doc for doc in yaml.safe_load_all(manifest.read_text())
                          if doc and doc.get("kind") == "ConfigMap")
        configs = yaml.safe_load(config_map["data"]["prometheus.yml"])["scrape_configs"]
        jobs = {job["job_name"]: job for job in configs}
        main = jobs["ckc-kafka-thread-stats"]
        self.assertEqual("/prometheus", main["metrics_path"])
        self.assertEqual(
            [("9414", "1"), ("9415", "2"), ("9416", "3")],
            [(entry["targets"][0].rsplit(":", 1)[1], entry["labels"]["broker_id"])
             for entry in main["static_configs"]],
        )
        warmup = jobs["ckc-warmup-kafka-thread-stats"]
        self.assertEqual("/prometheus", warmup["metrics_path"])
        self.assertTrue(any(rule.get("regex") == "9404" and rule.get("action") == "keep"
                            for rule in warmup["relabel_configs"]))
        self.assertTrue(any(rule.get("target_label") == "pod" for rule in warmup["relabel_configs"]))

    def test_per_topic_groups_are_comma_separated_and_cleanup_accepts_qualified_resources(self) -> None:
        prepare = PREPARE_TEST.read_text(encoding="utf-8")
        quiesce = QUIESCE_APPLICATION.read_text(encoding="utf-8")

        self.assertIn('print(",".join(', prepare)
        self.assertIn('name="${application#*/}"', quiesce)

    def test_prepare_uses_checkout_registry_without_legacy_import_fingerprint(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "config").mkdir()
            (root / "config/lab.env").write_text("LAB_NODE_IP=192.0.2.10\n", encoding="utf-8")
            (root / "libexec").symlink_to(PREPARE_TEST.parent, target_is_directory=True)
            helpers = root / "helpers"
            helpers.mkdir()
            (helpers / "registry_images.py").symlink_to(PREPARE_TEST.parents[1] / "helpers/registry_images.py")
            (helpers / "definition-env.py").touch()
            (helpers / "run-chaos-steps.py").touch()
            definition = root / "test.yaml"
            definition.write_text("lab: {}\n", encoding="utf-8")
            ledger = root / "state/images/builds.json"
            ledger.parent.mkdir(parents=True)
            reference = {"registry": "192.0.2.10:5000", "digest": "sha256:" + "a" * 64}
            ledger.write_text(json.dumps({"current": {service: reference for service in SERVICES}}), encoding="utf-8")

            def prepare() -> subprocess.CompletedProcess[str]:
                return subprocess.run(
                    ["bash", str(PREPARE_TEST), str(definition), str(definition)],
                    env={**os.environ, "LAB_ROOT": str(root)},
                    text=True,
                    capture_output=True,
                )

            legacy = prepare()
            self.assertEqual(1, legacy.returncode)
            self.assertIn("Required lab image has not been built and loaded", legacy.stderr)

            (root / "config/kubeconfig").touch()
            checkout = prepare()
            self.assertEqual(1, checkout.returncode)
            self.assertIn("A generated deployment plan is required", checkout.stderr)

            ledger.unlink()
            unpublished = prepare()
            self.assertEqual(1, unpublished.returncode)
            self.assertIn("No published digest for demo. Run lab up first.", unpublished.stderr)

    def test_target_runner_exports_topology_to_environment_evidence_collector(self) -> None:
        script = TARGET_RUNNER.read_text(encoding="utf-8")

        self.assertIn("export LAB_APPLICATION_LINK LAB_APPLICATION_HOST LAB_APPLICATION_TARGET", script)
        self.assertIn("export LAB_APPLICATION_NODE_SELECTOR LAB_CONTROLLER_NODE_SELECTOR", script)

    def test_target_runner_accepts_equals_form_java_options(self) -> None:
        script = TARGET_RUNNER.read_text(encoding="utf-8")

        self.assertIn("--demo-java-tool-options=*)", script)
        self.assertIn('PLAN_HELM_ARGS+=("$1")', script)

    def test_target_runner_recovers_stale_terminal_load_test_job(self) -> None:
        script = TARGET_RUNNER.read_text(encoding="utf-8")

        self.assertIn("existing_job_complete=", script)
        self.assertIn("existing_job_failed=", script)
        self.assertIn("Removing stale terminal load-test Job:", script)
        self.assertIn("already exists and is not terminal:", script)

    def test_target_runner_maps_per_target_workload_placement_to_lab_roles(self) -> None:
        script = TARGET_RUNNER.read_text(encoding="utf-8")
        prepare = PREPARE_TEST.read_text(encoding="utf-8")

        self.assertIn("node_selector_for_placement", script)
        self.assertIn('EXPERIMENT_STUBS_PLACEMENT:-controller', script)
        self.assertIn('EXPERIMENT_GENERATOR_PLACEMENT:-controller', script)
        self.assertIn("placement 'worker' requires a split internal lab", script)
        self.assertIn(
            'REQUESTED_APPLICATION_NODE_SELECTOR="${LAB_APPLICATION_NODE_SELECTOR:-}"', prepare
        )
        self.assertIn(
            'LAB_APPLICATION_NODE_SELECTOR="${REQUESTED_APPLICATION_NODE_SELECTOR:-${LAB_APPLICATION_NODE_SELECTOR:-}}"',
            prepare,
        )

    def test_target_runner_is_internal_and_public_run_test_is_removed(self) -> None:
        script = TARGET_RUNNER.read_text(encoding="utf-8")

        self.assertFalse((TARGET_RUNNER.parents[1] / "bin/run-test.sh").exists())
        self.assertIn('CKC_EXPERIMENT_INTERNAL:-', script)
        self.assertIn("lab experiment start", script)

    def test_thread_stats_agent_resolves_as_a_dependency_without_building_neighbor(self) -> None:
        script = SCRIPT.read_text(encoding="utf-8")
        root_build = (SCRIPT.parents[4] / "build.gradle.kts").read_text(encoding="utf-8")
        demo_build = (SCRIPT.parents[4] / "demo/ckc-demo/build.gradle.kts").read_text(encoding="utf-8")

        self.assertIn("resolve_thread_stats_agent", script)
        self.assertNotIn(".m2/repository", script)
        self.assertNotIn("mavenLocal()", root_build)
        self.assertIn("mavenCentral()", root_build)
        self.assertIn("./gradlew --quiet stageThreadStatsAgent", script)
        self.assertNotIn("mvnw", script)
        self.assertNotIn("../thread-stats", script)
        self.assertIn('tasks.register<Sync>("stageThreadStatsAgent")', root_build)
        self.assertIn('gradleProperty("threadStatsVersion")', root_build)
        self.assertIn('gradleProperty("threadStatsVersion")', demo_build)

    def test_unchanged_update_exits_before_remote_mutation_or_sync(self) -> None:
        script = SCRIPT.read_text(encoding="utf-8")

        fast_exit = script.index("Internal lab is already current")
        legacy_cleanup = script.index("rm -rf '${LEGACY_LAB_ROOT}'")
        first_sync = script.index("  sync_internal_lab_assets\n", fast_exit)
        self.assertLess(fast_exit, legacy_cleanup)
        self.assertLess(fast_exit, first_sync)
        self.assertIn('record_remote_fingerprint "update" "${UPDATE_FINGERPRINT}"', script)
        self.assertIn("no files transferred", script)

    def test_fingerprints_are_locale_independent_and_migrate_the_legacy_value(self) -> None:
        script = SCRIPT.read_text(encoding="utf-8")

        self.assertIn('LC_ALL="${sort_locale}" sort -z', script)
        self.assertIn('fingerprint_paths_with_locale C "$@"', script)
        self.assertIn('REMOTE_PROBE}" == "inactive|${LEGACY_UPDATE_FINGERPRINT}|complete', script)
        self.assertIn("Migrated locale-dependent lab fingerprints", script)
        self.assertIn('record_remote_image_fingerprint demo "${DEMO_FINGERPRINT}"', script)

    def test_demo_image_fingerprint_includes_spring_boot_starter(self) -> None:
        script = SCRIPT.read_text(encoding="utf-8")
        fingerprint = script.split("image_fingerprint() {", 1)[1]
        demo_case = fingerprint.split("    demo)", 1)[1].split(";;", 1)[0]
        self.assertIn("ckc-spring-boot-starter", demo_case)

    def test_update_uses_runtime_user_and_no_privileged_package_install(self) -> None:
        script = SCRIPT.read_text(encoding="utf-8")

        self.assertIn('LAB_TARGET="${LAB_USER}@${LAB_SSH_HOST}"', script)
        self.assertNotIn('ssh "root@', script)
        self.assertNotIn("apt-get", script)
        self.assertNotIn("chown", script)

    def test_update_refuses_to_mutate_an_active_managed_experiment(self) -> None:
        script = SCRIPT.read_text(encoding="utf-8")

        self.assertIn('systemctl --user is-active --quiet ckc-experiment.service', script)
        self.assertIn("stop it before updating the lab", script)
        self.assertIn("install-user-service.sh", script)

    def test_user_service_installer_enables_durable_telegram_retry_timer(self) -> None:
        installer = (SCRIPT.parents[1] / "assets/libexec/install-user-service.sh").read_text(encoding="utf-8")
        systemd = SCRIPT.parents[1] / "assets/systemd"

        self.assertIn("systemctl --user enable --now ckc-telegram-dispatch.timer", installer)
        self.assertIn("systemctl --user start --no-block ckc-telegram-dispatch.service", installer)
        self.assertTrue((systemd / "ckc-telegram-dispatch.service.in").is_file())
        self.assertTrue((systemd / "ckc-telegram-dispatch.timer.in").is_file())

    def test_update_checks_worker_and_distributes_images(self) -> None:
        script = SCRIPT.read_text(encoding="utf-8")
        rebuild = (SCRIPT.parents[1] / "assets/libexec/rebuild-images.sh").read_text(encoding="utf-8")

        self.assertIn("worker_image_is_current", script)
        self.assertIn("k3s_image_cache_is_current", script)
        self.assertIn("K3S_IMAGE_CACHE_CURRENT", script)
        self.assertIn("import-k3s-images --check", script)
        self.assertIn("systemctl is-active --quiet k3s-agent", script)
        self.assertIn("LAB_APPLICATION_TARGET", rebuild)
        self.assertIn("import-k3s-images", rebuild)
        self.assertIn('load-test)', script)
        self.assertIn('demo|demo-stubs|load-test|kafka-network-exporter|warmup-kafka)', rebuild)
        self.assertIn(
            'all_image_names="ckc-perf/demo:latest ckc-perf/demo-stubs:latest '
            'ckc-perf/load-test:latest ckc-perf/kafka-network-exporter:latest '
            'ckc-perf/warmup-kafka:latest"',
            rebuild,
        )
        self.assertIn("docker save ${all_image_names}", rebuild)
        self.assertIn('REBUILD_ARGS+=("load-test=${LOAD_TEST_FINGERPRINT}")', script)
        self.assertIn('REBUILD_ARGS+=("demo=${DEMO_FINGERPRINT}")', script)
        self.assertIn('REBUILD_ARGS+=("warmup-kafka=${WARMUP_KAFKA_FINGERPRINT}")', script)
        self.assertIn('K3s image cache is incomplete after import.', script)
        self.assertIn('Usage: $0 [--check]', (SCRIPT.parents[1] / "scripts/bootstrap-host.sh").read_text(encoding="utf-8"))

    def test_syncs_only_the_canonical_experiment_catalog(self) -> None:
        script = SCRIPT.read_text(encoding="utf-8")

        self.assertIn(
            'demo/infra/experiments" "${LAB_ROOT}/experiments"',
            script,
        )
        self.assertNotIn("shared/workloads", script)
        self.assertNotIn("internal-lab/workloads", script)
        self.assertIn("demo/infra/shared/result_bundle", script)
        self.assertIn("-type f -name '*.pyc' -delete", script)
        self.assertIn("demo/infra/shared/experiment_notifications", script)
        self.assertIn("demo/infra/shared/kafka_warmup", script)

    def test_report_repository_path_uses_the_primary_checkout_not_a_linked_worktree(self) -> None:
        script = SCRIPT.read_text(encoding="utf-8")

        self.assertIn('rev-parse --path-format=absolute --git-common-dir', script)
        self.assertIn('REPORT_REPOSITORY_ROOT="$(dirname -- "${GIT_COMMON_DIR}")"', script)
        self.assertIn(
            "printf 'CKC_REPOSITORY_ROOT=%q\\n' \"${REPORT_REPOSITORY_ROOT}\"",
            script,
        )
        self.assertIn('printf \'%s\\n\' "${REPORT_REPOSITORY_ROOT}"', script)

    def test_materializes_the_shared_dashboard_for_internal_lab(self) -> None:
        script = SCRIPT.read_text(encoding="utf-8")

        self.assertIn('result_bundle/dashboard.py"', script)
        self.assertIn("--environment internal-lab", script)
        self.assertIn("--kafka-mode kubernetes", script)
        self.assertNotIn(
            'sync_path "${REPO_ROOT}/demo/infra/shared/grafana/dashboards"',
            script,
        )

    def test_keeps_canonical_experiments_and_shared_helpers_after_sync(self) -> None:
        script = SCRIPT.read_text(encoding="utf-8")

        self.assertNotIn(
            'sync_path "${REPO_ROOT}/demo/infra/internal-lab/assets/helpers" "${LAB_ROOT}/helpers"',
            script,
        )
        cleanup = next(line for line in script.splitlines() if "${LAB_ROOT}/test-definitions" in line)
        self.assertNotIn("${LAB_ROOT}/experiments", cleanup)

    def test_canonical_plan_does_not_reuse_persisted_stub_replica_override(self) -> None:
        script = TARGET_RUNNER.read_text(encoding="utf-8")

        self.assertIn('if [ -n "${DEPLOYMENT_PLAN_PATH}" ]; then', script)
        self.assertIn('STUB_REPLICA_COUNT=""', script)

    def test_load_generator_packet_capture_is_scoped_and_enabled(self) -> None:
        script = TARGET_RUNNER.read_text(encoding="utf-8")

        self.assertIn('LOAD_RENDER_ARGS+=(--packet-capture)', script)
        self.assertIn(
            '--load-test-selector "app.kubernetes.io/name=ckc-load-test,ckc.dev/test-run-id=${RUN_ID}"',
            script,
        )

    def test_target_runner_passes_prometheus_to_load_only_rendering(self) -> None:
        script = TARGET_RUNNER.read_text(encoding="utf-8")

        load_render_start = script.index("LOAD_RENDER_ARGS=(")
        load_render_end = script.index('python3 "${LAB_ROOT}/helpers/experiment_orchestration/render-project-manifests.py"', load_render_start)
        load_render = script[load_render_start:load_render_end]
        self.assertIn(
            "--autoscaling-metrics-url http://ckc-prometheus.ckc-perf.svc.cluster.local:9090",
            load_render,
        )


if __name__ == "__main__":
    unittest.main()
