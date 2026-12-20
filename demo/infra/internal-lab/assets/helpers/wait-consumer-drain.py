#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import time
import urllib.parse
import urllib.request
from pathlib import Path

from checkout_imports import add_shared_import_path

add_shared_import_path()

from experiment_orchestration.drain import DRAINED, IDLE, ConsumerDrainTracker, exact_group_regex
from experiment_progress import ProgressWriter


PROCESSING_TOTAL_QUERY = (
    "(sum(demo_ckc_record_process_duration_seconds_count) or vector(0)) + "
    "(sum(demo_ckc_record_failed_duration_seconds_count) or vector(0)) + "
    "(sum(demo_ckc_record_dropped_total) or vector(0))"
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Wait until internal-lab Kafka consumer lag drains to zero.")
    parser.add_argument("--prometheus-url")
    parser.add_argument("--group-regex")
    parser.add_argument(
        "--groups",
        default="ckc-demo",
    )
    parser.add_argument("--ssh-target")
    parser.add_argument("--broker", default="localhost:9092")
    parser.add_argument("--kafka-implementation", default="apache-kafka")
    parser.add_argument("--redpanda-container", default="ckc-perf-redpanda")
    parser.add_argument("--apache-kafka-container", default="ckc-perf-kafka")
    parser.add_argument("--timeout-seconds", type=int, default=900)
    parser.add_argument("--poll-seconds", type=int, default=5)
    parser.add_argument("--stable-seconds", type=int, default=15)
    parser.add_argument("--idle-seconds", type=int, default=60)
    return parser.parse_args()


def query_prometheus_scalar(prometheus_url: str, expression: str) -> float | None:
    query = urllib.parse.urlencode({"query": expression})
    url = f"{prometheus_url.rstrip('/')}/api/v1/query?{query}"
    with urllib.request.urlopen(url, timeout=10) as response:
        payload = json.loads(response.read().decode("utf-8"))

    if payload.get("status") != "success":
        raise RuntimeError(f"Prometheus query failed: {payload}")

    result = payload.get("data", {}).get("result", [])
    if not result:
        return None
    return float(result[0]["value"][1])


def query_lag(prometheus_url: str, group_regex: str) -> float | None:
    expression = f'sum(kafka_consumergroup_lag{{consumergroup=~"{group_regex}"}})'
    return query_prometheus_scalar(prometheus_url, expression)


def query_processing_total(prometheus_url: str) -> float | None:
    return query_prometheus_scalar(prometheus_url, PROCESSING_TOTAL_QUERY)


def query_rpk_lag(args: argparse.Namespace) -> float | None:
    total_lag = 0
    group_seen = False
    for group in [value.strip() for value in args.groups.split(",") if value.strip()]:
        command = (
            f"docker exec {shell_quote(args.redpanda_container)} "
            f"rpk -X brokers={shell_quote(args.broker)} group describe {shell_quote(group)}"
        )
        run_command = ["ssh", args.ssh_target, command] if args.ssh_target else ["sh", "-c", command]
        result = subprocess.run(
            run_command,
            text=True,
            capture_output=True,
            check=False,
        )
        output = f"{result.stdout}\n{result.stderr}"
        if result.returncode != 0:
            if "not found" in output.lower() or "does not exist" in output.lower():
                continue
            raise RuntimeError(f"rpk group describe failed for {group}: {output.strip()}")
        group_seen = True
        total_lag += parse_rpk_lag(output)

    return float(total_lag) if group_seen else None


def query_apache_kafka_lag(args: argparse.Namespace) -> float | None:
    total_lag = 0
    group_seen = False
    for group in [value.strip() for value in args.groups.split(",") if value.strip()]:
        command = (
            f"docker exec {shell_quote(args.apache_kafka_container)} "
            "env KAFKA_OPTS= "
            f"/opt/kafka/bin/kafka-consumer-groups.sh "
            f"--bootstrap-server {shell_quote(args.broker)} --describe --group {shell_quote(group)}"
        )
        run_command = ["ssh", args.ssh_target, command] if args.ssh_target else ["sh", "-c", command]
        result = subprocess.run(
            run_command,
            text=True,
            capture_output=True,
            check=False,
        )
        output = f"{result.stdout}\n{result.stderr}"
        if result.returncode != 0:
            lowered = output.lower()
            if "not found" in lowered or "does not exist" in lowered:
                continue
            raise RuntimeError(f"kafka-consumer-groups describe failed for {group}: {output.strip()}")
        parsed_lag = parse_apache_kafka_lag(output)
        if parsed_lag is not None:
            group_seen = True
            total_lag += parsed_lag

    return float(total_lag) if group_seen else None


def parse_rpk_lag(output: str) -> int:
    total_lag: int | None = None
    lag_column: int | None = None
    partition_lag = 0

    # Prefer rpk's group-level TOTAL-LAG. Other metadata lines such as
    # MEMBERS also contain integers and must not be counted as lag.
    for line in output.splitlines():
        fields = line.split()
        if len(fields) >= 2 and fields[0].upper() == "TOTAL-LAG":
            total_lag = max(0, int(fields[1]))

    if total_lag is not None:
        return total_lag

    total = 0
    for line in output.splitlines():
        fields = line.split()
        if not fields:
            continue
        if fields[0].upper() == "TOPIC":
            try:
                lag_column = fields.index("LAG")
            except ValueError:
                lag_column = None
            continue
        if fields[0].upper() in {"GROUP", "COORDINATOR", "STATE", "BALANCER", "MEMBERS"}:
            continue
        if lag_column is not None and len(fields) > lag_column and re.fullmatch(r"-?\d+", fields[lag_column]):
            partition_lag += max(0, int(fields[lag_column]))

    return partition_lag


def parse_apache_kafka_lag(output: str) -> int | None:
    lag_column: int | None = None
    rows = 0
    total = 0

    for line in output.splitlines():
        fields = line.split()
        if not fields:
            continue
        if fields[0].upper() == "GROUP":
            try:
                lag_column = fields.index("LAG")
            except ValueError:
                lag_column = None
            continue
        if lag_column is not None and len(fields) > lag_column and re.fullmatch(r"-?\d+", fields[lag_column]):
            total += max(0, int(fields[lag_column]))
            rows += 1

    return total if rows else None


def shell_quote(value: str) -> str:
    return "'" + value.replace("'", "'\"'\"'") + "'"


def normalize_kafka_implementation(value: str) -> str:
    normalized = value.strip().lower()
    if normalized in {"redpanda", "rp"}:
        return "redpanda"
    if normalized in {"apache-kafka", "apache", "kafka"}:
        return "apache-kafka"
    raise ValueError(f"Unsupported kafka implementation: {value}")


def query_lag_with_fallback(args: argparse.Namespace) -> tuple[float | None, str]:
    if args.prometheus_url:
        try:
            groups = [value.strip() for value in args.groups.split(",") if value.strip()]
            lag = query_lag(args.prometheus_url, args.group_regex or exact_group_regex(groups))
        except Exception:
            # Drain completion must not depend on the observability stack. A
            # Prometheus restart near the end of a long run must not turn an
            # otherwise completed workload into a failed target.
            lag = None
        if lag is not None:
            return lag, "prometheus"

    implementation = normalize_kafka_implementation(args.kafka_implementation)
    if implementation == "redpanda":
        lag = query_rpk_lag(args)
        if lag is not None:
            return lag, "rpk"
    else:
        lag = query_apache_kafka_lag(args)
        if lag is not None:
            return lag, "kafka-consumer-groups"

    return None, "missing"


def query_processing_total_optional(prometheus_url: str | None) -> float | None:
    if not prometheus_url:
        return None
    try:
        return query_processing_total(prometheus_url)
    except Exception:
        return None


def main() -> int:
    args = parse_args()
    started = time.monotonic()
    deadline = started + args.timeout_seconds
    lag = None
    def save(status):
        path = os.environ.get("CONSUMER_DRAIN_REPORT")
        if path:
            Path(path).write_text(json.dumps({"status": status, "timeout_seconds": args.timeout_seconds, "elapsed_seconds": time.monotonic() - started, "last_lag": lag}))
    tracker = ConsumerDrainTracker(args.stable_seconds, args.idle_seconds)
    progress_path = os.environ.get("EXPERIMENT_PROGRESS_FILE", "")
    progress = ProgressWriter(Path(progress_path), os.environ.get("EXPERIMENT_NAME", "")) if progress_path else None

    while time.monotonic() < deadline:
        lag, source = query_lag_with_fallback(args)
        processed = query_processing_total_optional(args.prometheus_url)
        now = time.monotonic()
        outcome = tracker.observe(lag, processed, now)
        lag_text = "missing" if lag is None else f"{lag:.0f}"
        processed_text = "missing" if processed is None else f"{processed:.0f}"
        print(
            f"consumer lag={lag_text}, processed={processed_text}, source={source}, "
            f"stable_for={tracker.stable_for(now):.0f}s, idle_for={tracker.idle_for(now):.0f}s"
        )
        if progress is not None:
            progress.update("draining", "draining consumer lag", details={
                "lag": lag,
                "processed": processed,
                "source": source,
                "stable_for_seconds": round(tracker.stable_for(now)),
                "idle_for_seconds": round(tracker.idle_for(now)),
            })
        if outcome == DRAINED:
            save("DRAINED")
            return 0
        if outcome == IDLE:
            save("IDLE")
            print(
                f"Consumer lag remains at {lag_text}, but processing made no progress for "
                f"{args.idle_seconds}s after publishing finished; continuing to audit analysis."
            )
            return 0

        time.sleep(args.poll_seconds)

    save("TIMEOUT")
    raise TimeoutError(f"Consumer lag did not drain within {args.timeout_seconds}s.")


if __name__ == "__main__":
    raise SystemExit(main())
