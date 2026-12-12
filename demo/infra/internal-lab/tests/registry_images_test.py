import hashlib
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import call, patch

from checkout_git import clean_head
from registry_images import (
    SERVICES, bindings, context_fingerprint, context_inputs, package_arguments, publish, read_ledger, resolve_bases,
)


class RegistryImagesTest(unittest.TestCase):
    def setUp(self) -> None:
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.repo = Path(work.name) / "repo"
        self.repo.mkdir()
        self.lab = Path(work.name) / "lab"
        self.address = "192.0.2.10:5000"
        self.manifests = {}
        self.builds = []
        self.fail_push = None
        self.git("init", "--quiet")
        for service, (module, paths, _) in SERVICES.items():
            path = self.repo / module
            path.mkdir(parents=True)
            (path / "Dockerfile").write_text("FROM scratch\n")
            for name in paths:
                context_input = path / name
                context_input.parent.mkdir(parents=True, exist_ok=True)
                context_input.write_text(f"{service}\n")
        cli = self.repo / "ckc-warmup/build/warmup-broker-cli"
        cli.parent.mkdir(parents=True)
        cli.write_text("warmup\n")
        (self.repo / "gradle.properties").write_text("threadStatsVersion=0.5.0\n")
        agent = self.repo / "build/internal-lab/thread-stats-agent/0.5.0/thread-stats-agent.jar"
        agent.parent.mkdir(parents=True)
        agent.write_bytes(b"thread stats agent")
        (self.repo / "smoke.yaml").write_text("name: smoke\n")
        (self.repo / ".gitignore").write_text("build/\n")
        self.commit("First build")
        for name, options in (
            ("ensure_registry", {}),
            ("docker", {"side_effect": self.docker}),
            ("docker_output", {"side_effect": lambda command, *_: "linux/amd64" if command == "version" else "sha256:" + "a" * 64}),
            ("manifest_digest", {"side_effect": lambda _, service, value: self.manifests.get((service, value))}),
        ):
            context = patch(f"registry_images.{name}", **options)
            context.start()
            self.addCleanup(context.stop)

    def git(self, *args: str) -> None:
        subprocess.run(["git", "-C", str(self.repo), *args], check=True, stdout=subprocess.DEVNULL)

    def commit(self, message: str) -> None:
        self.git("add", ".")
        self.git("-c", "user.name=Unit Test", "-c", "user.email=unit@example.com", "commit", "-qm", message)

    def docker(self, *args: str) -> None:
        if args[0] == "build":
            self.builds.append(args[-2].split("/")[-1].split(":")[0])
        elif args[0] == "push":
            service, tag = args[1].split("/")[-1].split(":")
            if service == self.fail_push:
                raise subprocess.CalledProcessError(1, args)
            digest = "sha256:" + hashlib.sha256(args[1].encode()).hexdigest()
            self.manifests[(service, tag)] = digest
            self.manifests[(service, digest)] = digest

    def publish(self, *changed: str) -> None:
        sources = {service: ("changed" if service in changed else service) for service in SERVICES}
        publish(self.lab, self.address, self.repo, clean_head(self.repo), sources, force=False)

    def test_warmup_context_uses_shared_launcher_rules_and_versioned_agent(self) -> None:
        dockerfile, inputs = context_inputs(self.repo, "warmup-kafka")
        module = dockerfile.parent
        self.assertEqual(module / "scripts", inputs["scripts"])
        self.assertEqual(module / "thread-stats", inputs["thread-stats"])
        self.assertEqual(
            self.repo / "build/internal-lab/thread-stats-agent/0.5.0/thread-stats-agent.jar",
            inputs["thread-stats-agent.jar"],
        )

    def test_warmup_dockerfile_pins_bases_and_preserves_platform_and_stage_aliases(self) -> None:
        repo = Path(__file__).resolve().parents[4]
        module, _, _ = SERVICES["warmup-kafka"]
        dockerfile = (repo / module / "Dockerfile").read_text()
        kafka = "docker.io/apache/kafka:4.3.1"
        jdk = "docker.io/eclipse-temurin:25-jdk"
        kafka_digest = "apache/kafka@sha256:" + "a" * 64
        jdk_digest = "eclipse-temurin@sha256:" + "b" * 64
        with (
            patch("registry_images.docker") as docker,
            patch("registry_images.docker_output", side_effect=[
                json.dumps([kafka_digest]), json.dumps([jdk_digest]),
            ]),
        ):
            pinned = resolve_bases(dockerfile, {})

        self.assertEqual([call("pull", kafka), call("pull", jdk)], docker.call_args_list)
        self.assertEqual(dockerfile.replace(kafka, kafka_digest).replace(jdk, jdk_digest), pinned)

    def test_yaml_reuses_images_and_dependency_change_only_builds_affected_image(self) -> None:
        self.publish()
        first = read_ledger(self.lab)["current"]
        self.assertEqual(list(SERVICES), self.builds)
        self.builds.clear()
        (self.repo / "smoke.yaml").write_text("name: updated\n")
        self.commit("Change YAML")
        self.publish()
        self.assertFalse(self.builds)
        self.assertEqual(first, read_ledger(self.lab)["current"])

        sha = clean_head(self.repo)
        module, (runtime,), _ = SERVICES["load-test"]
        (self.repo / module / runtime).write_text("updated dependency\n")
        self.publish()
        self.assertEqual(["load-test"], self.builds)
        ledger = read_ledger(self.lab)
        current = ledger["current"]["load-test"]
        self.assertEqual(sha, current["sha"])
        self.assertTrue(current["tag"].startswith(sha[:12]))
        self.assertNotEqual(first["load-test"]["fingerprint"], current["fingerprint"])
        self.assertEqual(6, len(ledger["builds"]))
        self.assertEqual(
            f"{self.address}/ckc-perf/load-test@{current['digest']}",
            bindings(self.lab, self.address)["LAB_IMAGE_LOAD_TEST"],
        )

    def test_second_failed_push_keeps_active_images_and_reuses_published_history(self) -> None:
        self.publish()
        first = read_ledger(self.lab)
        first_bindings = bindings(self.lab, self.address)
        self.fail_push = "load-test"
        with self.assertRaises(subprocess.CalledProcessError):
            self.publish("demo", "load-test")
        interrupted = read_ledger(self.lab)
        self.assertEqual(first["current"], interrupted["current"])
        self.assertEqual(first_bindings, bindings(self.lab, self.address))
        published_tag, = interrupted["builds"].keys() - first["builds"].keys()
        self.assertIn("/ckc-perf/demo:", published_tag)

        self.fail_push = None
        self.builds.clear()
        self.publish("demo", "load-test")
        retried = read_ledger(self.lab)
        self.assertEqual(["load-test"], self.builds)
        self.assertEqual(interrupted["builds"][published_tag], retried["current"]["demo"])
        self.assertNotEqual(first["current"]["load-test"], retried["current"]["load-test"])

    def test_publish_restores_deleted_manifest_without_rebuilding_other_images(self) -> None:
        self.publish()
        original = read_ledger(self.lab)["current"]
        stubs = original["demo-stubs"]
        del self.manifests[("demo-stubs", stubs["tag"])]
        del self.manifests[("demo-stubs", stubs["digest"])]
        self.builds.clear()

        self.publish()

        self.assertEqual(["demo-stubs"], self.builds)
        self.assertEqual(stubs["digest"], self.manifests[("demo-stubs", stubs["digest"])])
        self.assertEqual(original, read_ledger(self.lab)["current"])

    def test_context_hash_matches_the_original_format_across_read_blocks(self) -> None:
        artifact = self.lab / "runtime.jar"
        artifact.parent.mkdir()
        contents = b"abc" * 450_000
        artifact.write_bytes(contents)
        expected = hashlib.sha256(json.dumps(["checkout-build-v1", "source", "linux/amd64", "FROM scratch", []]).encode())
        expected.update(json.dumps([
            "runtime.jar", ".", artifact.stat().st_mode & 0o777, hashlib.sha256(contents).hexdigest(),
        ]).encode())
        self.assertEqual(
            expected.hexdigest(),
            context_fingerprint("source", "FROM scratch", {"runtime.jar": artifact}, "linux/amd64", []),
        )

    def test_git_guard_reports_staged_and_untracked_paths_from_any_subdirectory(self) -> None:
        (self.repo / "smoke.yaml").write_text("name: changed\n")
        self.git("add", "smoke.yaml")
        (self.repo / "new.yaml").touch()
        with self.assertRaisesRegex(ValueError, r"(?s)M  smoke.yaml.*\?\? new.yaml"):
            clean_head(self.repo / SERVICES["demo"][0])

    def test_package_versions_are_pinned_in_build_arguments(self) -> None:
        apt = "FROM ubuntu@sha256:example\nARG CKC_SYSTEM_PACKAGES=tcpdump\nRUN apt-get install"
        apk = "FROM alpine@sha256:example\nARG CKC_SYSTEM_PACKAGES=nftables\nRUN apk add"
        results = (
            "Inst libpcap (1.0 Ubuntu [amd64])\nInst tcpdump (2.1 Ubuntu [amd64])",
            "Inst libpcap (1.0 Ubuntu [amd64])\nInst tcpdump (2.2 Ubuntu [amd64])",
            "(1/2) Installing gmp (6.3.0-r4)\n(2/2) Installing nftables (1.1.6-r1)",
        )
        with patch("registry_images.docker_output", side_effect=results):
            cached = {}
            self.assertEqual(["--build-arg", "CKC_SYSTEM_PACKAGES=libpcap=1.0 tcpdump=2.1"],
                             package_arguments(apt, "linux/amd64", cached))
            self.assertEqual(["--build-arg", "CKC_SYSTEM_PACKAGES=libpcap=1.0 tcpdump=2.1"],
                             package_arguments(apt, "linux/amd64", cached))
            self.assertEqual(["--build-arg", "CKC_SYSTEM_PACKAGES=libpcap=1.0 tcpdump=2.2"],
                             package_arguments(apt, "linux/amd64", {}))
            self.assertEqual(["--build-arg", "CKC_SYSTEM_PACKAGES=gmp=6.3.0-r4 nftables=1.1.6-r1"],
                             package_arguments(apk, "linux/amd64", cached))
