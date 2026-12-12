#!/usr/bin/env python3
"""Publish the checkout lab's images and resolve their immutable references."""

import argparse
import hashlib
import ipaddress
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

from checkout_git import clean_head


SERVICES = {
    "demo": ("demo/ckc-demo", ("build/install/ckc-demo",), "APPLICATION"),
    "demo-stubs": ("demo/ckc-demo-stubs", ("build/install/ckc-demo-stubs",), "STUBS"),
    "load-test": ("demo/ckc-demo-load-test", ("build/install/ckc-demo-load-test",), "LOAD_TEST"),
    "kafka-network-exporter": ("demo/kafka-network-exporter", ("exporter.py",), "KAFKA_NETWORK_EXPORTER"),
    "warmup-kafka": ("demo/infra/shared/warmup-kafka", ("src", "scripts", "thread-stats"), "WARMUP_KAFKA"),
}
REGISTRY_CONTAINER = "ckc-internal-registry"
REGISTRY_IMAGE = "registry:2.8.3"
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
FROM = re.compile(
    r"(?im)^[ \t]*FROM[ \t]+(?:--platform=\S+[ \t]+)?"
    r"(?P<image>[^-\s]\S*)(?:[ \t]+AS[ \t]+(?P<alias>\S+))?"
)
SYSTEM_PACKAGES = re.compile(r"(?m)^ARG CKC_SYSTEM_PACKAGES=(.+)$")
PACKAGE_MANAGERS = {
    "apt-get install": (
        'apt-get -qq update >&2 && LC_ALL=C apt-get -s install --no-install-recommends "$@"',
        re.compile(r"(?m)^Inst (\S+) (?:\[[^]]+\] )?\((\S+) "),
    ),
    "apk add": (
        'apk update >&2 && LC_ALL=C apk add --simulate "$@"',
        re.compile(r"(?m)^\(\d+/\d+\) (?:Installing|Upgrading) (\S+) \((?:\S+ -> )?([^ )]+)\)"),
    ),
}
ACCEPT = ", ".join((
    "application/vnd.docker.distribution.manifest.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.index.v1+json",
))


def docker(*args: str) -> None:
    subprocess.run(["docker", *args], check=True)


def docker_output(*args: str) -> str:
    return subprocess.check_output(["docker", *args], text=True).strip()


def registry_request(address: str, path: str = "", *, method: str = "GET"):
    request = urllib.request.Request(f"http://{address}/v2/{path}", headers={"Accept": ACCEPT}, method=method)
    return urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=5)


def registry_address(node_ip: str) -> str:
    return f"{ipaddress.IPv4Address(node_ip)}:5000"


def ensure_registry(root: Path, address: str) -> None:
    data = root / "registry"
    data.mkdir(parents=True, exist_ok=True)
    containers = docker_output("ps", "-a", "--filter", f"name=^/{REGISTRY_CONTAINER}$", "--format", "{{.Names}}")
    if not containers:
        docker("run", "-d", "--name", REGISTRY_CONTAINER, "--restart", "unless-stopped",
               "--user", f"{os.getuid()}:{os.getgid()}",
               "-p", f"{address}:5000", "--mount", f"type=bind,src={data},dst=/var/lib/registry", REGISTRY_IMAGE)
    else:
        config, = json.loads(docker_output("inspect", REGISTRY_CONTAINER))
        ip, port = address.split(":")
        bindings = config["HostConfig"]["PortBindings"].get("5000/tcp")
        matches = any(
            mount["Source"] == str(data) and mount["Destination"] == "/var/lib/registry"
            for mount in config["Mounts"]
        )
        if not matches or bindings != [{"HostIp": ip, "HostPort": port}]:
            raise ValueError(f"{REGISTRY_CONTAINER} belongs to another lab address or checkout")
        if not config["State"]["Running"]:
            docker("start", REGISTRY_CONTAINER)
    deadline = time.monotonic() + 30
    while True:
        try:
            with registry_request(address):
                return
        except OSError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.5)


def manifest_digest(address: str, service: str, reference: str) -> str | None:
    try:
        with registry_request(address, f"ckc-perf/{service}/manifests/{reference}", method="HEAD") as result:
            digest = result.headers.get("Docker-Content-Digest", "")
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        raise
    if not DIGEST.fullmatch(digest):
        raise ValueError(f"Registry did not return a valid digest for {service}:{reference}")
    return digest


def ledger_path(root: Path) -> Path:
    return root / "state/images/builds.json"


def read_ledger(root: Path) -> dict:
    path = ledger_path(root)
    return json.loads(path.read_text()) if path.is_file() else {"current": {}, "builds": {}}


def save_ledger(root: Path, ledger: dict) -> None:
    path = ledger_path(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(ledger, stream, indent=2, sort_keys=True)
            stream.write("\n")
            stream.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def repository_name(reference: str) -> str:
    name = reference.split("@", 1)[0]
    parent, separator, leaf = name.rpartition("/")
    name = f"{parent}{separator}{leaf.split(':', 1)[0]}"
    name = name.removeprefix("docker.io/")
    return name if "/" in name else f"library/{name}"


def resolve_bases(dockerfile: str, bases: dict[str, str]) -> str:
    stages: set[str] = set()

    def replace(match: re.Match[str]) -> str:
        image, alias = match.group("image", "alias")
        if image.lower() in stages or image == "scratch":
            pinned = image
        else:
            if image not in bases:
                docker("pull", image)
                digests = json.loads(docker_output("image", "inspect", "--format", "{{json .RepoDigests}}", image))
                pinned = next(
                    (value for value in (digests or []) if repository_name(value) == repository_name(image)
                     and DIGEST.fullmatch(value.rpartition("@")[2])),
                    None,
                )
                if pinned is None:
                    raise ValueError(f"Docker did not resolve the base image {image} to a digest")
                bases[image] = pinned
            pinned = bases[image]
        if alias:
            stages.add(alias.lower())
        image_start = match.start("image") - match.start()
        image_end = match.end("image") - match.start()
        instruction = match.group()
        return instruction[:image_start] + pinned + instruction[image_end:]

    return FROM.sub(replace, dockerfile)


def context_inputs(repo: Path, service: str) -> tuple[Path, dict[str, Path]]:
    module, files, _ = SERVICES[service]
    root = repo / module
    inputs = {name: root / name for name in files}
    if service == "warmup-kafka":
        inputs["cli"] = repo / "ckc-warmup/build/warmup-broker-cli"
        version = next(
            line.split("=", 1)[1] for line in (repo / "gradle.properties").read_text().splitlines()
            if line.startswith("threadStatsVersion=")
        )
        inputs["thread-stats-agent.jar"] = (
            repo / "build/internal-lab/thread-stats-agent" / version / "thread-stats-agent.jar"
        )
    return root / "Dockerfile", inputs


def package_arguments(dockerfile: str, platform: str, resolved: dict) -> list[str]:
    request = SYSTEM_PACKAGES.search(dockerfile)
    if not request:
        return []
    base = FROM.search(dockerfile)
    if not base:
        raise ValueError("A base image is required to resolve Docker system packages")
    image = base.group("image")
    packages = request.group(1).split()
    for instruction, (probe, pattern) in PACKAGE_MANAGERS.items():
        if instruction in dockerfile:
            break
    else:
        raise ValueError("Unsupported package manager for CKC_SYSTEM_PACKAGES")
    key = image, instruction, tuple(packages)
    if key not in resolved:
        result = docker_output("run", "--rm", "--platform", platform, "--entrypoint", "/bin/sh",
                               image, "-ec", probe, "ckc-package-probe", *packages)
        versions = dict(pattern.findall(result))
        pinned = [f"{package}={version}" for package, version in sorted(versions.items())]
        pinned.extend(package for package in packages if package.split("=", 1)[0] not in versions)
        resolved[key] = " ".join(pinned)
    return ["--build-arg", f"CKC_SYSTEM_PACKAGES={resolved[key]}"]


def context_fingerprint(source: str, dockerfile: str, inputs: dict[str, Path], platform: str, arguments: list[str]) -> str:
    digest = hashlib.sha256(json.dumps(["checkout-build-v1", source, platform, dockerfile, arguments]).encode())
    for destination, path in sorted(inputs.items()):
        if not path.exists():
            raise FileNotFoundError(f"Missing Docker build input {path}")
        files = sorted(path.rglob("*")) if path.is_dir() else [path]
        for file in files:
            if file.is_file():
                relative = file.relative_to(path)
                file_digest = hashlib.sha256()
                with file.open("rb") as stream:
                    for block in iter(lambda: stream.read(1024 * 1024), b""):
                        file_digest.update(block)
                record = [destination, str(relative), file.stat().st_mode & 0o777, file_digest.hexdigest()]
                digest.update(json.dumps(record).encode())
    return digest.hexdigest()


def require_head(repo: Path, expected: str) -> None:
    if clean_head(repo) != expected:
        raise ValueError("The checkout changed during the lab update; retry from the desired commit")


def publish(root: Path, address: str, repo: Path, sha: str, sources: dict[str, str], force: bool) -> None:
    require_head(repo, sha)
    ensure_registry(root, address)
    ledger_path(root).parent.mkdir(parents=True, exist_ok=True)
    ledger = read_ledger(root)
    next_current = ledger["current"].copy()
    bases: dict[str, str] = {}
    resolved_packages: dict = {}
    platform = docker_output("version", "--format", "{{.Server.Os}}/{{.Server.Arch}}")
    for service, source in sources.items():
        dockerfile_path, inputs = context_inputs(repo, service)
        dockerfile = resolve_bases(dockerfile_path.read_text(), bases)
        arguments = package_arguments(dockerfile, platform, resolved_packages)
        fingerprint = context_fingerprint(source, dockerfile, inputs, platform, arguments)
        previous = ledger["current"].get(service, {})
        if (not force and previous.get("fingerprint") == fingerprint and previous.get("registry") == address
                and manifest_digest(address, service, previous["digest"]) == previous["digest"]):
            continue
        prefix = f"{address}/ckc-perf/{service}:{sha[:12]}-"
        if not force:
            published = next(
                (record for tag, record in ledger["builds"].items() if tag.startswith(prefix)
                 and record["sha"] == sha and record["fingerprint"] == fingerprint
                 and manifest_digest(address, service, record["digest"]) == record["digest"]),
                None,
            )
            if published is not None:
                next_current[service] = published
                continue
        require_head(repo, sha)
        staging_tag = f"ckc-lab-build/{service}:{fingerprint}"
        with tempfile.TemporaryDirectory(prefix="image-", dir=ledger_path(root).parent) as directory:
            context = Path(directory)
            (context / "Dockerfile").write_text(dockerfile)
            for destination, path in inputs.items():
                target = context / destination
                target.parent.mkdir(parents=True, exist_ok=True)
                if path.is_dir():
                    shutil.copytree(path, target)
                else:
                    shutil.copy2(path, target)
            staged = {destination: context / destination for destination in inputs}
            if context_fingerprint(source, dockerfile, staged, platform, arguments) != fingerprint:
                raise ValueError(f"Build inputs for {service} changed while staging the Docker context")
            options = ["--no-cache"] if force else []
            docker("build", "--platform", platform, *arguments, *options, "-t", staging_tag, directory)
        require_head(repo, sha)
        image_id = docker_output("image", "inspect", "--format", "{{.Id}}", staging_tag)
        if not DIGEST.fullmatch(image_id):
            raise ValueError(f"Docker did not return a valid image ID for {service}")
        tag = f"{sha[:12]}-{fingerprint[:12]}-{image_id[7:19]}"
        tagged = f"{address}/ckc-perf/{service}:{tag}"
        docker("tag", image_id, tagged)
        docker("push", tagged)
        digest = manifest_digest(address, service, tag)
        if digest is None:
            raise ValueError(f"Published manifest is missing for {tagged}")
        record = {
            "registry": address,
            "tag": tag,
            "sha": sha,
            "fingerprint": fingerprint,
            "source_fingerprint": source,
            "platform": platform,
            "base_images": [stage.group("image") for stage in FROM.finditer(dockerfile) if "@" in stage.group("image")],
            "build_arguments": arguments,
            "digest": digest,
            "image_id": image_id,
        }
        next_current[service] = record
        ledger["builds"][tagged] = record
        save_ledger(root, ledger)
        print(f"Published {tagged}@{digest}", flush=True)
        require_head(repo, sha)
    require_head(repo, sha)
    if next_current != ledger["current"]:
        ledger["current"] = next_current
        save_ledger(root, ledger)


def bindings(root: Path, address: str) -> dict[str, str]:
    records = read_ledger(root)["current"]
    result = {}
    for service, (_, _, variable) in SERVICES.items():
        record = records.get(service, {})
        digest = record.get("digest", "")
        if record.get("registry") != address or not DIGEST.fullmatch(digest):
            raise ValueError(f"No published digest for {service}. Run lab up first.")
        result[f"LAB_IMAGE_{variable}"] = f"{address}/ckc-perf/{service}@{digest}"
    return result


def check_checkout_launch(root: Path) -> None:
    if not (root / "config/kubeconfig").is_file():
        return
    if (root / "worker-setup.yaml").is_file():
        raise ValueError("Worker setup is pending. Run 'lab setup' to finish before starting an experiment.")
    clean_head(root / "experiments")
    from experiment_notifications import load_environment_file

    config = load_environment_file(root / "config/lab.env")
    if "LAB_NODE_IP" not in config:
        raise ValueError("Checkout lab configuration is missing. Run lab up first.")
    bindings(root, registry_address(config["LAB_NODE_IP"]))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--node-ip", required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("bindings")
    publish_args = commands.add_parser("publish")
    publish_args.add_argument("--repo", type=Path, required=True)
    publish_args.add_argument("--sha", required=True)
    publish_args.add_argument("--force", action="store_true")
    publish_args.add_argument("sources", nargs="+")
    args = parser.parse_args()
    address = registry_address(args.node_ip)
    if args.command == "bindings":
        for key, value in bindings(args.root, address).items():
            print(f"{key}={value}")
    else:
        sources = dict(source.split("=", 1) for source in args.sources)
        if sources.keys() != SERVICES.keys():
            raise ValueError("A source fingerprint is required for every lab image")
        publish(args.root, address, args.repo, args.sha, sources, args.force)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"Lab images: {error}", file=sys.stderr)
        raise SystemExit(1)
