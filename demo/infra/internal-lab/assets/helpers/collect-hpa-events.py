#!/usr/bin/env python3
"""Preserve HPA rescale events for a single internal-lab target."""

import argparse
import json
import signal
import subprocess
import sys
import threading
from datetime import datetime
from pathlib import Path
from typing import TextIO


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def write_events(
    events: list[dict], started_at: datetime, seen: dict[str, str], output: TextIO,
) -> None:
    for event in events:
        metadata = event["metadata"]
        timestamp = (
            (event.get("series") or {}).get("lastObservedTime") or event.get("lastTimestamp")
            or event.get("eventTime") or metadata["creationTimestamp"]
        )
        uid, version = metadata["uid"], metadata["resourceVersion"]
        if parse_time(timestamp) >= started_at and seen.get(uid) != version:
            output.write(json.dumps(event) + "\n")
            seen[uid] = version


def collect(output: Path, started_at: datetime) -> None:
    stop = threading.Event()

    def request_stop(_signum, _frame):
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    command = [
        "kubectl", "--request-timeout=5s", "-n", "ckc-perf", "get", "events",
        "--field-selector=involvedObject.kind=HorizontalPodAutoscaler,reason=SuccessfulRescale", "-o", "json",
    ]
    seen = {}
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("a", encoding="utf-8", buffering=1) as stream:
        while True:
            stopping = stop.is_set()
            try:
                result = subprocess.check_output(command, timeout=7, text=True)
                write_events(json.loads(result)["items"], started_at, seen, stream)
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                print(f"Could not collect HPA events: {error}", file=sys.stderr)
            if stopping:
                return
            stop.wait(30)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("started_at", type=parse_time)
    args = parser.parse_args()
    collect(args.output, args.started_at)
