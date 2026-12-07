from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

import yaml


def build_loki_snapshot(implementation: Path, records: list[Path], destination: Path) -> None:
    if not any(path.stat().st_size for path in records):
        return
    docker = shutil.which("docker")
    if docker is None:
        raise RuntimeError("Docker is required to build the Loki evidence snapshot")
    with (implementation / "docker-compose.yml").open(encoding="utf-8") as stream:
        image = yaml.safe_load(stream)["services"]["loki"]["image"]
    print("Building the Loki evidence snapshot from sanitized logs.", file=sys.stderr, flush=True)
    container = f"ckc-loki-snapshot-{uuid.uuid4().hex}"
    with tempfile.TemporaryDirectory(prefix="loki-snapshot-", dir=destination.parent) as temporary:
        data = Path(temporary)
        try:
            subprocess.run([
                docker, "run", "--detach", "--name", container, "--log-driver", "local",
                "--user", f"{os.getuid()}:{os.getgid()}",
                "--publish", "127.0.0.1::3100",
                "--volume", f"{implementation / 'loki.yaml'}:/etc/loki/loki.yaml:ro",
                "--volume", f"{data}:/loki",
                image, "-config.file=/etc/loki/loki.yaml", "-target=write",
                "-log.level=error", "-ingester.flush-on-shutdown=true",
            ], check=True, stdout=subprocess.DEVNULL)
            address = subprocess.check_output(
                [docker, "port", container, "3100/tcp"], text=True,
            ).strip()
            subprocess.run([
                sys.executable, "-u", str(implementation / "import-loki.py"),
                "--loki-url", f"http://{address}", *map(str, records),
            ], check=True, stdout=sys.stderr)
            # Graceful shutdown flushes the ingester and ships the TSDB index to the filesystem store.
            subprocess.run(
                [docker, "stop", "--time", "300", container], check=True, stdout=subprocess.DEVNULL,
            )
            status = subprocess.check_output(
                [docker, "inspect", "--format", "{{.State.ExitCode}}", container], text=True,
            ).strip()
            logs = subprocess.check_output([docker, "logs", container], text=True, stderr=subprocess.STDOUT)
            # The distributor can poll the rate store before the ingester joins the ring.
            errors = "\n".join(
                line for line in logs.splitlines()
                if 'msg="error getting ingester clients" err="empty ring"' not in line
            )
            chunks = data / "chunks"
            if (
                status != "0"
                or errors.strip()
                or not any(path.is_file() for path in (chunks / "index").rglob("*"))
                or not any(path.is_file() for path in (chunks / "fake").rglob("*"))
            ):
                raise RuntimeError(f"Loki did not persist the snapshot (exit {status}):\n{errors[-8000:]}")
            # The filesystem store is sufficient to query the archive without replaying the WAL.
            shutil.move(chunks, destination)
        finally:
            subprocess.run(
                [docker, "rm", "--force", container], check=False,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
