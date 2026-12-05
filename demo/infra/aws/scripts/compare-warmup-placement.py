#!/usr/bin/env python3
"""Compare archived CKC 50k runs without replaying the audit or workload."""

from __future__ import annotations

import argparse
import contextlib
import json
import math
import re
import subprocess
import sys
import tarfile
import tempfile
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "shared"))
from experiment_orchestration.warmup_scale_up import LIFECYCLE

TOPICS = ("order.events.v1", "batch.events.v1", "cauldron.events.v1")
MAIN_PARTICIPANTS = {"order-events", "batch-events", "cauldron-events"}
CLOUDWATCH_METRICS = {"cpu_user": ("CpuUser", "Average"), "cpu_system": ("CpuSystem", "Average"),
                      "credits": ("CPUCreditBalance", "Minimum")}


def instant(value: str) -> datetime:
    return datetime.fromisoformat(value).astimezone(timezone.utc)


def timestamp(value: datetime) -> str:
    return value.isoformat(timespec="seconds").replace("+00:00", "Z")


def utc_epoch(value: float) -> datetime:
    return datetime.fromtimestamp(value, timezone.utc)


def read_json(path: Path):
    return json.loads(path.read_text())


def write_json(path: Path, value) -> None:
    path.write_text(json.dumps(value, indent=2) + "\n")


def aws_json(*args: str):
    return json.loads(subprocess.check_output(["aws", *args, "--output", "json", "--no-cli-pager"], text=True))


@contextlib.contextmanager
def metrics_endpoint(result: Path):
    with tempfile.TemporaryDirectory(prefix="ckc-warmup-compare-") as directory:
        with tarfile.open(result / "metrics/victoriametrics-data.tar.gz") as archive:
            archive.extractall(directory, filter="data")
        container = subprocess.check_output([
            "docker", "run", "--rm", "-d", "-p", "127.0.0.1::9090",
            "--user", f"{Path(directory).stat().st_uid}:{Path(directory).stat().st_gid}",
            "-v", f"{directory}/prometheus:/victoria-metrics-data", "victoriametrics/victoria-metrics:v1.102.1",
            "-storageDataPath=/victoria-metrics-data", "-httpListenAddr=:9090", "-retentionPeriod=100y",
        ], text=True).strip()
        try:
            address = subprocess.check_output(["docker", "port", container, "9090/tcp"], text=True).strip()
            url = f"http://{address}"
            for _ in range(30):
                try:
                    with urlopen(f"{url}/health", timeout=2):
                        break
                except OSError:
                    time.sleep(1)
            else:
                raise RuntimeError("Archived VictoriaMetrics did not become ready")
            yield url
        finally:
            subprocess.run(["docker", "stop", "-t", "5", container], check=True, stdout=subprocess.DEVNULL)


def metric_rows(url: str, selector: str, start: datetime, end: datetime) -> list[dict]:
    params = urlencode({"match[]": selector, "start": timestamp(start), "end": timestamp(end)})
    with urlopen(f"{url}/api/v1/export?{params}", timeout=30) as response:
        return [json.loads(line) for line in response if line.strip()]


def points(row: dict) -> list[tuple[datetime, float]]:
    return sorted((utc_epoch(ms / 1000), value) for ms, value in zip(row["timestamps"], row["values"], strict=True)
                  if math.isfinite(value))


def cloudwatch(cache: Path, fetch: bool, region: str, cluster: str, count: int, phases: dict) -> dict:
    queries = [
        {"Id": f"b{broker}_{key}", "MetricStat": {
            "Metric": {"Namespace": "AWS/Kafka", "MetricName": name, "Dimensions": [
                {"Name": "Cluster Name", "Value": cluster}, {"Name": "Broker ID", "Value": str(broker)},
            ]}, "Period": 60, "Stat": stat,
        }}
        for broker in range(1, count + 1) for key, (name, stat) in CLOUDWATCH_METRICS.items()
    ]
    if fetch and not cache.is_file():
        reply = aws_json(
            "cloudwatch", "get-metric-data", "--region", region,
            "--start-time", timestamp(phases["ramp start"] - timedelta(minutes=10)),
            "--end-time", timestamp(phases["plateau end"]),
            "--metric-data-queries", json.dumps(queries),
        )
        write_json(cache, reply)
    reply = read_json(cache) if cache.is_file() else {}
    samples = {
        row["Id"]: sorted((instant(at), value) for at, value in zip(row["Timestamps"], row["Values"], strict=True))
        for row in reply.get("MetricDataResults", []) if row["StatusCode"] == "Complete"
    }
    brokers = {}
    for broker in range(1, count + 1):
        brokers[str(broker)] = rows = {}
        for phase, boundary in phases.items():
            observations = {}
            for key in CLOUDWATCH_METRICS:
                series = samples.get(f"b{broker}_{key}", [])
                # CloudWatch labels a one-minute bucket by its start.
                latest = next(((at, value) for at, value in reversed(series)
                               if 60 <= (boundary - at).total_seconds() <= 360), None)
                observations[key] = ({"time": timestamp(latest[0]), "value": latest[1],
                                      "offset_s": round((latest[0] - boundary).total_seconds())} if latest else None)
            user, system = observations["cpu_user"], observations["cpu_system"]
            observations["cpu_percent"] = user["value"] + system["value"] if user and system and user["time"] == system["time"] else None
            initial = rows.get("ramp start", {}).get("credits")
            current = observations["credits"]
            observations["credit_net_change"] = current["value"] - initial["value"] if initial and current else None
            previous = rows.get("plateau start" if phase == "plateau end" else "ramp start", {}).get("credits")
            observations["phase_credit_change_per_hour"] = None
            if previous and current:
                seconds = (instant(current["time"]) - instant(previous["time"])).total_seconds()
                if seconds > 0:
                    observations["phase_credit_change_per_hour"] = (current["value"] - previous["value"]) * 3600 / seconds
            rows[phase] = observations
    return brokers


def pod_lifecycle(run: Path) -> tuple[dict, list[tuple[datetime, datetime]]]:
    pods: dict[str, dict] = {}
    sessions: dict[tuple[str, str], list[datetime | None]] = {}
    archived_log = run / "logs/loki/kubernetes.jsonl"
    if archived_log.is_file():
        with archived_log.open() as stream:
            for line in stream:
                if "Warm-up lifecycle:" not in line and "Starting DemoApplication" not in line:
                    continue
                record = json.loads(line)
                name = record["labels"].get("pod", "")
                if not name.startswith("ckc-demo-") or name.startswith("ckc-demo-stubs-"):
                    continue
                message = record["line"]
                date = message.split()[0] if message else ""
                at = instant(date) if re.match(r"^\d{4}-\d{2}-\d{2}T", date) else utc_epoch(int(record["ts"]) / 1e9)
                pod = pods.setdefault(name, {"topics_ready": {}})
                if "Starting DemoApplication" in message:
                    pod.setdefault("jvm_start_log", timestamp(at))
                if not (event := LIFECYCLE.search(message)):
                    continue
                phase, participant, session, reason = event.groups()
                if phase == "WARMING":
                    sessions.setdefault((name, session), [None, None])[0] = at
                elif phase == "RECIPIENT_FINISHED":
                    sessions.setdefault((name, session), [None, None])[1] = at
                    pod.setdefault("warmup_finished", timestamp(at))
                    pod.setdefault("warmup_outcome", reason if reason != "null" else "completed")
                elif phase == "MAIN_READY" and participant in MAIN_PARTICIPANTS:
                    pod["topics_ready"].setdefault(participant, timestamp(at))
    for path in (run / "cluster-diagnostics/pod-descriptions").glob("ckc-app-ckc-demo-*.txt"):
        name = path.stem.removeprefix("ckc-app-")
        if name.startswith("ckc-demo-stubs-"):
            continue
        if start := re.search(r"^Start Time:\s+(.+)$", path.read_text(), re.MULTILINE):
            pods.setdefault(name, {"topics_ready": {}})["kubelet_start"] = timestamp(parsedate_to_datetime(start[1]))
    health = run / "cluster-diagnostics/pod-health.json"
    if health.is_file():
        for entry in read_json(health)["pods"]:
            name = entry["name"]
            if name in pods:
                pods[name].update(pod_created=entry.get("created_at"), kubernetes_ready=entry.get("ready_since"),
                                  node=entry.get("node"))
    events = run / "cluster-diagnostics/events.txt"
    if events.is_file():
        collected = instant(read_json(run / "run-status.json")["ended_at"])
        for line in events.read_text().splitlines():
            match = re.match(r"^ckc-app\s+(\S+)\s+Normal\s+SuccessfulCreate\s+\S+\s+Created pod: (\S+)", line)
            if not match:
                continue
            age, name = match.groups()
            pod = pods.get(name)
            if pod is None or pod.get("pod_created") or not re.fullmatch(r"(?:\d+[hms])+", age):
                continue
            units = {"h": 3600, "m": 60, "s": 1}
            seconds = sum(int(value) * units[unit] for value, unit in re.findall(r"(\d+)([hms])", age))
            upper = collected - timedelta(seconds=seconds)
            lower = upper - timedelta(seconds=units[age[-1]])
            if pod.get("kubelet_start"):
                upper = min(upper, instant(pod["kubelet_start"]))
            if lower <= upper:
                pod["pod_created_range"] = [timestamp(lower), timestamp(upper)]
    for pod in pods.values():
        topic_starts = pod["topics_ready"]
        pod["all_main_topics_ready"] = max(topic_starts.values()) if MAIN_PARTICIPANTS <= topic_starts.keys() else None
    return pods, [(start, end) for start, end in sessions.values() if start and end and start < end]


def warmup_peaks(run: Path, intervals: list[tuple[datetime, datetime]]) -> dict:
    root = run / "warmup-kafka"
    startup = []
    if started_at := read_json(run / "run-status.json").get("warmup_broker_started_at"):
        for path in sorted((run / "logs").glob("ckc-app-ckc-warmup-kafka-*.log")):
            with path.open() as stream:
                prewarmed = next((line for line in stream if "broker_prewarm_completed" in line), None)
            if prewarmed:
                startup = [(instant(started_at), instant(prewarmed.split()[0]))]
                break
    maxima = {}
    for kind in ("cpu", "memory"):
        path = root / f"warmup_broker_{kind}.json"
        data = []
        for row in read_json(path) if path.is_file() else []:
            series = points(row)
            if kind == "cpu":
                data.extend((end, (value - previous) / (end - start).total_seconds())
                            for (start, previous), (end, value) in zip(series, series[1:])
                            if 0 < (end - start).total_seconds() <= 60 and value >= previous)
            else:
                data.extend((at, value / 2**20) for at, value in series)
        for label, windows in (("startup", startup), ("sessions", intervals)):
            maxima[f"{label}_{kind}"] = max((value for at, value in data if any(start <= at <= end for start, end in windows)), default=None)
    return maxima


def observed_metrics(url: str, start: datetime, plateau: datetime, end: datetime, window_end: datetime) -> tuple[dict, dict]:
    lag_points: dict[datetime, dict] = {}
    for row in metric_rows(url, 'kafka_consumergroup_lag{consumergroup="ckc-demo"}', start, end):
        labels = row["metric"]
        topic = labels.get("topic")
        if topic in TOPICS:
            for at, value in points(row):
                lag_points.setdefault(at, {})[(topic, labels["partition"])] = value
    totals = sorted((at, sum(partitions.values())) for at, partitions in lag_points.items()
                    if all(sum(topic == name for topic, _ in partitions) == 12 for name in TOPICS))
    lag = {"ramp_peak": max((value for at, value in totals if at < plateau), default=None)}
    for label, boundary in (("plateau_start", plateau), ("plateau_end", end)):
        point = next(((at, val) for at, val in reversed(totals)
                      if 0 <= (boundary - at).total_seconds() <= 30), None)
        lag[label] = {"sample": timestamp(point[0]), "records": point[1]} if point else None
    nodes = {}
    for row in metric_rows(url, 'machine_cpu_cores{node_role="application"}', start - timedelta(hours=4), window_end):
        samples = points(row)
        if samples:
            first, last = samples[0][0], samples[-1][0]
            nodes[row["metric"]["node"]] = {"first_observed": timestamp(first), "last_observed": timestamp(last),
                                           "observed_seconds": (last - first).total_seconds()}
    return lag, nodes


def simultaneous_main_ready(url: str, pods: dict, start: datetime, end: datetime) -> str | None:
    series = metric_rows(url, 'ckc_demo_consumer_profile_info{consumer_impl="ckc"}', start, end)
    observed: dict[str, set[datetime]] = {}
    for row in series:
        observed.setdefault(row["metric"]["pod"], set()).update(at for at, _ in points(row))
    ready = {name: instant(pod["all_main_topics_ready"]) for name, pod in pods.items() if pod["all_main_topics_ready"]}
    for at in sorted(ready.values()):
        # A nearby scrape on each side keeps pods that left during scale-down
        # from contributing to the simultaneous set.
        active = sum(
            ready_at <= at
            and any(at - timedelta(seconds=45) <= sample <= at for sample in observed.get(name, ()))
            and any(at <= sample <= at + timedelta(seconds=45) for sample in observed.get(name, ()))
            for name, ready_at in ready.items()
        )
        if active >= 6:
            return timestamp(at)
    return None


def read_prices(cache: Path, fetch: bool, lab: dict) -> dict:
    if not fetch or cache.is_file():
        return read_json(cache) if cache.is_file() else {}
    region = lab["region"]
    ec2 = {"operatingSystem": "Linux", "tenancy": "Shared", "preInstalledSw": "NA", "capacitystatus": "Used", "operation": "RunInstances"}
    specs = {
        "m7i.large": ("AmazonEC2", "BoxUsage:m7i.large", {**ec2, "instanceType": "m7i.large"}),
        "m7i.xlarge": ("AmazonEC2", "BoxUsage:m7i.xlarge", {**ec2, "instanceType": "m7i.xlarge"}),
        "t4g.small": ("AmazonEC2", "BoxUsage:t4g.small", {**ec2, "instanceType": "t4g.small"}),
        "gp3": ("AmazonEC2", "EBS:VolumeUsage.gp3", {"productFamily": "Storage", "volumeApiName": "gp3"}),
        "msk": ("AmazonMSK", "Kafka.t3.small", {}),
        "msk_storage": ("AmazonMSK", "Kafka.Storage.GP2", {}),
        "redis": ("AmazonElastiCache", "NodeUsage:cache.r7g.large", {"cacheEngine": "Redis", "instanceType": "cache.r7g.large"}),
        "eks": ("AmazonEKS", "AmazonEKS-Hours:perCluster", {}),
    }
    prices = {}
    for key, (service, usage_type, attributes) in specs.items():
        filters = [f"Type=TERM_MATCH,Field={name},Value={value}" for name, value in {"regionCode": region, **attributes}.items()]
        reply = aws_json("pricing", "get-products", "--region", "us-east-1", "--service-code", service,
                         "--filters", *filters, f"Type=CONTAINS,Field=usagetype,Value={usage_type}")
        choices = []
        for raw in reply["PriceList"]:
            product = json.loads(raw)
            usage = product["product"]["attributes"]["usagetype"]
            if not re.fullmatch(rf"(?:[A-Z0-9]+-)?{re.escape(usage_type)}", usage):
                continue
            for term in product["terms"].get("OnDemand", {}).values():
                for rate in term["priceDimensions"].values():
                    if rate["beginRange"] == "0":
                        choices.append({"usd": float(rate["pricePerUnit"]["USD"]), "unit": rate["unit"],
                                        "sku": product["product"]["sku"], "usage_type": usage,
                                        "effective_date": term["effectiveDate"]})
        if len(choices) != 1:
            raise RuntimeError(f"Expected a single {region} list price for {key}, found {len(choices)}")
        prices[key] = choices[0]
    write_json(cache, prices)
    return prices


def cloudtrail_nodes(cache: Path, fetch: bool, session: Path, lab: dict) -> dict:
    if not fetch or cache.is_file():
        return read_json(cache) if cache.is_file() else {}
    start = read_json(session / "session.json")["created_at"]
    end = read_json(session / "cleanup-report.json")["checked_at"]
    events = {}
    for event_name in ("RunInstances", "TerminateInstances"):
        reply = aws_json(
            "cloudtrail", "lookup-events", "--region", lab["region"],
            "--start-time", start, "--end-time", end,
            "--lookup-attributes", f"AttributeKey=EventName,AttributeValue={event_name}",
        )
        events[event_name] = [json.loads(row["CloudTrailEvent"]) for row in reply["Events"]]

    nodes = {}
    for event in events["RunInstances"]:
        specifications = (event.get("requestParameters") or {}).get("tagSpecificationSet", {}).get("items", [])
        tags = {tag["key"]: tag["value"] for spec in specifications if spec["resourceType"] == "instance"
                for tag in spec["tags"]}
        if tags.get("eks:cluster-name") != lab["cluster_name"] or not tags.get("eks:nodegroup-name", "").startswith("application-"):
            continue
        for instance in (event.get("responseElements") or {}).get("instancesSet", {}).get("items", []):
            name, instance_id = instance.get("privateDnsName"), instance["instanceId"]
            launch = utc_epoch(instance["launchTime"] / 1000)
            nodes[instance_id] = {"node": name, "instance_type": instance["instanceType"], "launch": timestamp(launch)}
    for event in sorted(events["TerminateInstances"], key=lambda item: item["eventTime"]):
        for instance in (event.get("responseElements") or {}).get("instancesSet", {}).get("items", []):
            node = nodes.get(instance["instanceId"])
            if node and "shutdown" not in node and instance["currentState"]["name"] == "shutting-down":
                node["shutdown"] = event["eventTime"]
                node["lifetime_seconds"] = (instant(node["shutdown"]) - instant(node["launch"])).total_seconds()
    if nodes:
        write_json(cache, nodes)
    return nodes


def analyze(session: Path, output: Path, fetch: bool) -> dict:
    result = session / "result"
    run, = (path for path in (result / "runs").iterdir() if (path / "run-status.json").is_file())
    model_path, = (result / "reports").glob("*/report-model.yaml")
    model = yaml.load(model_path.read_text(), Loader=getattr(yaml, "CSafeLoader", yaml.SafeLoader))
    target, = model["targets"]
    window, = (item for item in target["measurement_windows"] if item["name"] == "steady-state")
    status = read_json(run / "run-status.json")
    start = instant(status["started_at"])
    plateau = start + timedelta(seconds=window["start_seconds"])
    end = plateau + timedelta(seconds=window["duration_seconds"])
    phases = {"ramp start": start, "plateau start": plateau, "plateau end": end}
    metadata = read_json(run / "run-metadata.json")
    lab = metadata["environment_evidence"]
    kafka = lab["kafka"]
    brokers = cloudwatch(output / f"{session.name}-cloudwatch.json", fetch, lab["region"],
                         kafka["cluster_arn"].split(":cluster/")[1].split("/")[0], kafka["brokers"], phases)
    finished = instant(status["ended_at"])
    pods, sessions = pod_lifecycle(run)
    with metrics_endpoint(result) as url:
        lag, nodes = observed_metrics(url, start, plateau, end, finished)
        six_ready = simultaneous_main_ready(url, pods, instant(status["orchestration_started_at"]), finished)
    node_lifetimes = cloudtrail_nodes(output / f"{session.name}-nodes.json", fetch, session, lab)
    cost = read_json(result / "cost/cost-evidence.json")
    warmup = cost.get("warmup_node_estimate", {})
    node_average = window["measurements"].get("application_nodes_average")
    catalog = read_prices(output / f"{lab['region']}-prices.json", fetch, lab)
    dedicated = bool((metadata.get("deployment") or {}).get("warmup_kafka", {}).get(
        "enabled", target["warmup"]["broker_enabled"],
    ))
    warmup_disk_gib = lab.get("node_groups", {}).get("warmup", {}).get("disk_size_gib", 20)
    plateau_rate = None
    if catalog and node_average is not None:
        rate = {key: item["usd"] for key, item in catalog.items()}
        redis = lab["redis"]
        plateau_rate = (
            node_average * rate["m7i.large"] + lab["node_groups"]["support"]["desired_size"] * rate["m7i.xlarge"]
            + kafka["brokers"] * (rate["msk"] + kafka["disk_gib"] * rate["msk_storage"] / (30 * 24))
            + len(redis["member_clusters"]) * rate["redis"] + rate["eks"]
            + (rate["t4g.small"] + warmup_disk_gib * rate["gp3"] / (30 * 24) if dedicated else 0)
        )
    duration = window["duration_seconds"]
    session_cost = float(cost["summary"]["total_unblended_cost"]) if cost["status"] == "available" else None
    delivery = target["delivery"]
    session_state = read_json(session / "session.json")
    return {
        "session": session.name, "hpa_cpu_percent": target["configuration"]["hpa"]["targetCPUUtilizationPercentage"],
        "phases": {name: timestamp(at) for name, at in phases.items()}, "brokers": brokers,
        "lag": lag, "pods": pods, "six_main_ready": six_ready,
        "working_nodes": nodes, "working_node_lifetimes": node_lifetimes, "plateau_working_nodes_average": node_average,
        "plateau_publications_per_second": window["delivery"]["published"] / duration,
        "plateau_topic_p99_ms": {name: window["topic_evidence"][name]["e2e_latency"].get("p99") for name in TOPICS},
        "full_run_topic_p99_ms": {name: target["topic_evidence"][name]["e2e_latency"].get("p99") for name in TOPICS},
        "plateau_topic_limit_ms": {name: window["topic_evidence"][name]["e2e_latency"].get("limit_ms") for name in TOPICS},
        "telemetry_drops": target["topic_evidence"][TOPICS[2]]["dropped"],
        "plateau_telemetry_drops": window["topic_evidence"][TOPICS[2]]["dropped"],
        "audit_status": target["delivery_evaluation_status"], "latency_status": target["latency_evaluation_status"],
        "audit": {key: delivery[key] for key in ("published", "processed", "failed", "dropped", "missing_terminal", "duplicates", "without_publish", "ordering")},
        "cost_status": cost["status"], "session_cost_usd": session_cost,
        "source": session_state.get("source"), "images": session_state.get("images", {}),
        "session_cost_per_plateau_hour_usd": session_cost * 3600 / duration if session_cost is not None else None,
        "plateau_capacity_usd_per_hour": plateau_rate,
        "dedicated_node_and_disk_total_usd": warmup.get("total_estimated_usd") if dedicated else 0,
        "dedicated_broker_peaks": warmup_peaks(run, sessions) if dedicated else {},
    }


def render(results: list[dict]) -> str:
    def cell(value) -> str:
        if value is None:
            return "—"
        return f"{value:,.3f}".rstrip("0").rstrip(".") if isinstance(value, float) else str(value)

    def table(headers, rows):
        lines.extend(["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"])
        lines.extend("| " + " | ".join(cell(value) for value in row) + " |" for row in rows)
        lines.append("")

    lines = [
        "# AWS CKC 50k warm-up placement", "",
        "The candidate doubles the ramp and plateau and uses 60% CPU HPA. "
        "Differences in credit balance cannot be attributed solely to broker placement. "
        "The experiment covers the first plateau.", "",
        "CloudWatch times are source bucket starts. Each phase uses the latest closed one-minute bucket within six minutes "
        "of the boundary. Credit changes are net of accrual and relative to each broker's own start. "
        "The phase rate uses the elapsed time between the two credit buckets.", "",
    ]
    measures = {
        "CPU HPA target (%)": "hpa_cpu_percent", "Plateau publications/s (audit count / duration)": "plateau_publications_per_second",
        "Telemetry drops (full run)": "telemetry_drops", "Telemetry drops (plateau)": "plateau_telemetry_drops",
        "Delivery evaluation": "audit_status", "Latency evaluation": "latency_status",
        "Six pods simultaneously main-ready (UTC)": "six_main_ready",
        "Observed application nodes (full run)": "working_nodes", "Average application nodes (plateau)": "plateau_working_nodes_average",
        "Cost Explorer status": "cost_status", "Session cost (USD)": "session_cost_usd",
        "Session cost amortized per plateau hour (USD)": "session_cost_per_plateau_hour_usd",
        "Plateau capacity list rate (USD/h)": "plateau_capacity_usd_per_hour",
        "Dedicated node and disk for its full lifetime (USD)": "dedicated_node_and_disk_total_usd",
    }
    def value(result, key):
        return len(result[key]) if key == "working_nodes" else result[key]

    comparison = [[label, *(value(result, key) for result in results)] for label, key in measures.items()]
    for topic in TOPICS:
        comparison.append([f"{topic} plateau p99 / limit (ms)", *(
            f"{cell(result['plateau_topic_p99_ms'][topic])} / {cell(result['plateau_topic_limit_ms'][topic])}" for result in results
        )])
        comparison.append([f"{topic} full-run p99 (ms)", *(result["full_run_topic_p99_ms"][topic] for result in results)])
    for key in ("ramp_peak", "plateau_start", "plateau_end"):
        comparison.append([f"Total working-topic lag · {key}", *(
            result["lag"][key]["records"] if isinstance(result["lag"][key], dict) else result["lag"][key] for result in results
        )])
    table(["Metric", *(result["session"] for result in results)], comparison)
    lines.extend(["The list rate covers MSK brokers and storage, Redis, EKS, worker EC2 and dedicated warm-up EC2/gp3. "
                  "Other worker root volumes, the runner, network charges and ancillary services are reflected only in the attributed session cost.", ""])
    for result in results:
        lines.extend([f"## {result['session']}", ""])
        table(["Broker", "Phase", "Boundary", "CPU (user + system, %)", "CPU bucket", "Credits", "Credit bucket", "Credit offset (s)", "Net credits", "Phase net credits/h"],
              [[broker, phase, result["phases"][phase], row["cpu_percent"], (row["cpu_user"] or {}).get("time"),
                (row["credits"] or {}).get("value"), (row["credits"] or {}).get("time"),
                (row["credits"] or {}).get("offset_s"), row["credit_net_change"], row["phase_credit_change_per_hour"]]
               for broker, phases in result["brokers"].items() for phase, row in phases.items()])
        table(["Pod", "Created", "Kubelet start", "JVM startup log", "Warm-up finished", "Outcome", "Main topics ready"],
              [[name, pod.get("pod_created") or " – ".join(pod.get("pod_created_range", [])) or None,
                *(pod.get(key) for key in ("kubelet_start", "jvm_start_log", "warmup_finished", "warmup_outcome", "all_main_topics_ready"))]
               for name, pod in sorted(result["pods"].items(), key=lambda item: item[1].get("kubelet_start", ""))])
        lines.extend(["Creation ranges come from the relative Kubernetes event ages in the archived diagnostics.", ""])
        if lifetimes := result["working_node_lifetimes"]:
            table(["Application EC2 instance", "Node", "Instance type", "Launch (UTC)", "EC2 shutting down (UTC)", "Lifetime (s)"],
                  [[instance, node.get("node"), node["instance_type"], node["launch"], node.get("shutdown"), node.get("lifetime_seconds")]
                   for instance, node in lifetimes.items()])
        table(["Application node", "First observation", "Last observation", "Observed lifetime lower bound (s)"],
              [[name, *node.values()] for name, node in result["working_nodes"].items()])
        if peaks := result["dedicated_broker_peaks"]:
            table(["Warm-up broker interval", "Peak CPU (cores per scrape interval)", "Peak working set (MiB)"],
                  [[phase, peaks[f"{phase}_cpu"], peaks[f"{phase}_memory"]] for phase in ("startup", "sessions")])
        lines.append(f"Audit totals: {result['audit']['missing_terminal']:,} missing terminal, "
                     f"{sum(result['audit']['duplicates'].values()):,} duplicates, "
                     f"{sum(result['audit']['without_publish'].values()):,} terminal records without publish.")
        lines.append("")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("control", type=Path)
    parser.add_argument("candidate", type=Path, nargs="?")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--fetch-aws", action="store_true", help="Fetch uncached CloudWatch, CloudTrail and regional list rates using the current AWS profile.")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    results = [analyze(path, args.output, args.fetch_aws) for path in (args.control, args.candidate) if path]
    write_json(args.output / "comparison.json", results)
    report = args.output / "comparison.md"
    report.write_text(render(results), encoding="utf-8")
    print(report)


if __name__ == "__main__":
    main()
