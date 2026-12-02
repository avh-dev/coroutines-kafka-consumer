#!/usr/bin/env python3
"""Configure the checkout controller to use its lab registry over HTTP."""

import argparse
import json
import subprocess
import tempfile
from pathlib import Path

import yaml


def write_config(path: Path, contents: str, validate: tuple[str, ...] = ()) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(contents)
            stream.close()
            if validate:
                subprocess.run([*validate, str(temporary)], check=True)
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def configure(address: str, docker_path: Path, k3s_path: Path) -> tuple[bool, bool]:
    docker = json.loads(docker_path.read_text()) if docker_path.is_file() else {}
    insecure = docker.setdefault("insecure-registries", [])
    docker_changed = address not in insecure
    if docker_changed:
        insecure.append(address)
        write_config(docker_path, json.dumps(docker, indent=2) + "\n", ("dockerd", "--validate", "--config-file"))

    k3s = (yaml.safe_load(k3s_path.read_text()) or {}) if k3s_path.is_file() else {}
    mirror = k3s.setdefault("mirrors", {}).setdefault(address, {})
    endpoints = mirror.setdefault("endpoint", [])
    endpoint = f"http://{address}"
    k3s_changed = endpoint not in endpoints
    if k3s_changed:
        endpoints.insert(0, endpoint)
        write_config(k3s_path, yaml.safe_dump(k3s, sort_keys=False))
    return docker_changed, k3s_changed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("address")
    args = parser.parse_args()
    docker_changed, k3s_changed = configure(
        args.address, Path("/etc/docker/daemon.json"), Path("/etc/rancher/k3s/registries.yaml"),
    )
    if docker_changed:
        subprocess.run(["systemctl", "restart", "docker"], check=True)
    if k3s_changed and subprocess.run(["systemctl", "cat", "k3s.service"], stdout=subprocess.DEVNULL,
                                      stderr=subprocess.DEVNULL).returncode == 0:
        subprocess.run(["systemctl", "restart", "k3s"], check=True)
