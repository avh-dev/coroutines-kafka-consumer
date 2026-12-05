"""Determine the first warm-up broker container start from Kubernetes status."""

from __future__ import annotations

from typing import Any


def warmup_broker_start(pods: dict[str, Any]) -> str | None:
    starts: list[str] = []
    for pod in pods.get("items", []):
        for container in pod.get("status", {}).get("containerStatuses", []):
            if container.get("name") != "kafka":
                continue
            restarts = container.get("restartCount")
            if restarts == 0:
                state = container.get("state", {})
                first_attempt = state.get("running") or state.get("terminated") or {}
            elif restarts == 1:
                first_attempt = container.get("lastState", {}).get("terminated", {})
            else:
                # Kubernetes retains only the current and previous attempts.
                return None
            if not (started_at := first_attempt.get("startedAt")):
                return None
            starts.append(started_at)
    return min(starts, default=None)
