#!/usr/bin/env python3
"""Record image identities from Kubernetes pod status updates."""

import argparse
import json
import signal
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlencode


def image_observations(pod: dict):
    metadata = pod["metadata"]
    spec = pod.get("spec", {})
    status = pod.get("status", {})
    for kind in ("initContainer", "container", "ephemeralContainer"):
        images = {container["name"]: container["image"] for container in spec.get(f"{kind}s", [])}
        for container in status.get(f"{kind}Statuses", []):
            name = container["name"]
            if container.get("imageID") and name in images:
                yield {
                    "image": images[name],
                    "image_id": container["imageID"],
                    "pod": metadata["name"],
                    "pod_uid": metadata["uid"],
                    "node": spec.get("nodeName"),
                    "container": name,
                }


def observe(run_id: str, output: Path, *, ready: Path | None = None) -> None:
    endpoint = "/api/v1/namespaces/ckc-perf/pods?"
    selector = f"ckc.dev/test-run-id in ({run_id},shared)"
    def list_pods():
        return json.loads(subprocess.check_output(
            ["kubectl", "--request-timeout=10s", "get", "--raw", endpoint + urlencode({"labelSelector": selector})],
        ))

    catalog = list_pods()
    seen = set()
    with output.open("a", encoding="utf-8", buffering=1) as stream:
        def append(pod: dict) -> None:
            labels = pod["metadata"].get("labels", {})
            if labels.get("ckc.dev/test-run-id") != run_id and labels.get("ckc.dev/component") != "stubs":
                return
            for entry in image_observations(pod):
                record = json.dumps(entry, sort_keys=True)
                if record not in seen:
                    stream.write(record + "\n")
                    seen.add(record)

        for pod in catalog["items"]:
            append(pod)
        if ready is None:
            return
        version = catalog["metadata"]["resourceVersion"]
        child = None
        stopped = False

        def terminate(_signal, _frame):
            nonlocal stopped
            stopped = True
            if child is not None:
                child.terminate()

        signal.signal(signal.SIGTERM, terminate)
        signal.signal(signal.SIGINT, terminate)
        ready.touch()
        while not stopped:
            expired = False
            watch = urlencode({
                "labelSelector": selector, "watch": "true", "resourceVersion": version,
                "allowWatchBookmarks": "true", "timeoutSeconds": 120,
            })
            with subprocess.Popen(
                ["kubectl", "--request-timeout=125s", "get", "--raw", endpoint + watch],
                stdout=subprocess.PIPE, text=True,
            ) as child:
                try:
                    if stopped:
                        child.terminate()
                    for line in child.stdout:
                        event = json.loads(line)
                        pod = event["object"]
                        if event["type"] == "ERROR":
                            if pod.get("code") == 410:
                                expired = True
                                break
                            raise RuntimeError(pod.get("message", "Kubernetes pod watch failed"))
                        version = pod["metadata"]["resourceVersion"]
                        if event["type"] in {"ADDED", "MODIFIED", "DELETED"}:
                            append(pod)
                finally:
                    child.terminate()
            child = None
            if expired and not stopped:
                print("Pod watch history expired; resuming from the current pod list.", file=sys.stderr)
                catalog = list_pods()
                for pod in catalog["items"]:
                    append(pod)
                version = catalog["metadata"]["resourceVersion"]
            if not stopped:
                time.sleep(0.5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_id")
    parser.add_argument("output", type=Path)
    parser.add_argument("--ready", type=Path)
    args = parser.parse_args()
    observe(args.run_id, args.output, ready=args.ready)
