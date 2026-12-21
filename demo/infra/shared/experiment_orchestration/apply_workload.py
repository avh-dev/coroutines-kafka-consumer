from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path

import yaml


THREAD_STATS_LABEL = "ckc.dev/thread-stats-autoscaling"


def apply_workload(manifest: Path, selector: str = "", *, metrics_url: str | None = None) -> None:
    command = ["kubectl", "apply", "-f", str(manifest)]
    scalers = [
        item for item in yaml.safe_load_all(manifest.read_text())
        if item and item.get("kind") == "ScaledObject"
        and item["metadata"].get("labels", {}).get(THREAD_STATS_LABEL) == "true"
    ]
    if not scalers:
        subprocess.run(command + (["-l", selector] if selector else []), check=True)
        return

    # Start the workload first so a ScaledObject cannot enter fallback while
    # waiting for the first deployment inventory scrape. Bound the wait so a
    # real monitoring outage still reaches the configured KEDA fallback.
    subprocess.run([*command, "-l", ",".join(filter(None, (selector, f"{THREAD_STATS_LABEL}!=true")))], check=True)
    endpoints = set()
    for scaler in scalers:
        namespace = scaler["metadata"]["namespace"]
        deployment = scaler["spec"]["scaleTargetRef"]["name"]
        created_at = subprocess.check_output([
            "kubectl", "-n", namespace, "get", "deployment", deployment,
            "-o", "jsonpath={.metadata.creationTimestamp}",
        ], text=True).strip()
        created_epoch = int(datetime.fromisoformat(created_at.replace("Z", "+00:00")).timestamp())
        labels = f'namespace="{namespace}",deployment="{deployment}"'
        state = f"kube_deployment_spec_replicas{{{labels}}}"
        created = f"kube_deployment_created{{{labels}}}"
        server = metrics_url or next(
            trigger["metadata"]["serverAddress"] for trigger in scaler["spec"]["triggers"]
            if trigger["type"] == "prometheus"
        )
        query = urllib.parse.urlencode({
            "query": f"{state} > 0 and (time() - timestamp({state}) < 45) and on () ({created} == {created_epoch})",
        })
        endpoints.add(f"{server.rstrip('/')}/api/v1/query?{query}")
    deadline = time.monotonic() + 50
    while endpoints and time.monotonic() < deadline:
        for endpoint in sorted(endpoints):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                with urllib.request.urlopen(endpoint, timeout=min(2, remaining)) as response:
                    data = json.load(response)
                if data.get("status") == "success" and data.get("data", {}).get("result"):
                    endpoints.remove(endpoint)
            except (OSError, ValueError):
                continue
        if endpoints:
            time.sleep(max(0, min(2, deadline - time.monotonic())))
    if endpoints:
        print("Deployment metrics are unavailable. Applying ScaledObjects with KEDA fallback enabled.", file=sys.stderr)
    subprocess.run([*command, "-l", ",".join(filter(None, (selector, f"{THREAD_STATS_LABEL}=true")))], check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--selector", default="")
    parser.add_argument("--metrics-url")
    args = parser.parse_args()
    apply_workload(args.manifest, args.selector, metrics_url=args.metrics_url)
