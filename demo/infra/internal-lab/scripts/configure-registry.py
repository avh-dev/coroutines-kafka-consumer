#!/usr/bin/env python3
"""Configure checkout lab nodes to use their registry over HTTP."""

import argparse
import json
import subprocess
import tempfile
from pathlib import Path

import yaml


def pending_restart(path: Path) -> Path:
    return path.with_name(f".{path.name}.ckc-restart-pending")


def write_config(path: Path, contents: str, validate: tuple[str, ...] = ()) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(contents)
            stream.close()
            if validate:
                subprocess.run([*validate, str(temporary)], check=True)
            pending_restart(path).touch()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def configure_docker(address: str, docker_path: Path) -> None:
    docker = json.loads(docker_path.read_text()) if docker_path.is_file() else {}
    insecure = docker.setdefault("insecure-registries", [])
    if address not in insecure:
        insecure.append(address)
        write_config(docker_path, json.dumps(docker, indent=2) + "\n", ("dockerd", "--validate", "--config-file"))


def configure_k3s(address: str, k3s_path: Path) -> None:
    k3s = (yaml.safe_load(k3s_path.read_text()) or {}) if k3s_path.is_file() else {}
    mirror = k3s.setdefault("mirrors", {}).setdefault(address, {})
    endpoints = mirror.setdefault("endpoint", [])
    endpoint = f"http://{address}"
    if endpoint not in endpoints:
        endpoints.insert(0, endpoint)
        write_config(k3s_path, yaml.safe_dump(k3s, sort_keys=False))


def restart_if_pending(path: Path, service: str, *, optional: bool = False) -> None:
    marker = pending_restart(path)
    if not marker.exists():
        return
    if optional and subprocess.run(
        ["systemctl", "cat", f"{service}.service"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    ).returncode != 0:
        return
    subprocess.run(["systemctl", "restart", service], check=True)
    marker.unlink()


def configure_and_apply(address: str, docker_path: Path, k3s_path: Path) -> None:
    configure_docker(address, docker_path)
    configure_k3s(address, k3s_path)
    restart_if_pending(docker_path, "docker")
    restart_if_pending(k3s_path, "k3s", optional=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("address")
    parser.add_argument("--agent", action="store_true", help="Write the mirror before the worker agent is started.")
    args = parser.parse_args()
    registry = Path("/etc/rancher/k3s/registries.yaml")
    if args.agent:
        configure_k3s(args.address, registry)
    else:
        configure_and_apply(args.address, Path("/etc/docker/daemon.json"), registry)
