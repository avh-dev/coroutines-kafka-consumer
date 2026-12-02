"""Dated internal-lab hardware and network inventory."""

from __future__ import annotations

import json
import re
import shlex
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


SNAPSHOT_PATH = Path("config/hardware-snapshot.json")
COMMAND_TIMEOUT_SECONDS = 5


def command_json(arguments: list[str]) -> dict[str, Any]:
    try:
        result = subprocess.run(
            arguments,
            text=True,
            capture_output=True,
            check=False,
            timeout=COMMAND_TIMEOUT_SECONDS,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return {}
    if result.returncode:
        return {}
    try:
        value = json.loads(result.stdout)
    except json.JSONDecodeError:
        return {}
    return value if isinstance(value, dict) else {}


def command_text(arguments: list[str]) -> str:
    try:
        result = subprocess.run(
            arguments,
            text=True,
            capture_output=True,
            check=False,
            timeout=COMMAND_TIMEOUT_SECONDS,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return ""
    return result.stdout if result.returncode == 0 else ""


def on_host(target: str | None, *command: str) -> list[str]:
    arguments = ["env", "LC_ALL=C", *command]
    if target is None:
        return arguments
    return ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "-o",
            "StrictHostKeyChecking=accept-new", target, shlex.join(arguments)]


def _frequency_policy_readings(name: str, target: str | None) -> list[str]:
    readings = command_text(on_host(
        target, "sh", "-c", 'cat /sys/devices/system/cpu/cpufreq/policy*/"$1" 2>/dev/null', "cpufreq", name,
    ))
    return readings.split()


def frequency_values(name: str, target: str | None = None) -> list[int]:
    return [int(value) for value in _frequency_policy_readings(name, target) if value.isascii() and value.isdigit()]


def hardware_evidence(target: str | None = None, *, include_governors: bool = False) -> dict[str, Any]:
    lscpu = command_json(on_host(target, "lscpu", "--json"))
    fields = {
        str(item.get("field") or "").rstrip(":"): str(item.get("data") or "").strip()
        for item in lscpu.get("lscpu", [])
        if isinstance(item, dict)
    }
    meminfo = command_text(on_host(target, "cat", "/proc/meminfo"))
    memory = re.search(r"^MemTotal:\s+(\d+) kB", meminfo, re.MULTILINE)
    hardware_max = frequency_values("cpuinfo_max_freq", target)
    frequency: dict[str, Any] = {}
    if hardware_max:
        frequency["hardware_max_mhz"] = round(max(hardware_max) / 1000)
    if include_governors:
        governors = sorted(set(_frequency_policy_readings("scaling_governor", target)))
        if governors:
            frequency["governors"] = governors
    return {
        "cpu_model": fields.get("Model name"),
        "logical_cpus": fields.get("CPU(s)"),
        "sockets": fields.get("Socket(s)"),
        "cores_per_socket": fields.get("Core(s) per socket"),
        "max_mhz": fields.get("CPU max MHz"),
        "frequency": frequency,
        "memory_bytes": int(memory.group(1)) * 1024 if memory else None,
    }


def network_inventory(target: str | None) -> dict[str, Any]:
    def ip_list(*args: str) -> list[dict[str, Any]]:
        try:
            result = json.loads(command_text(on_host(target, "ip", "-json", *args)))
        except json.JSONDecodeError:
            return []
        return [entry for entry in result if isinstance(entry, dict)] if isinstance(result, list) else []

    interfaces = ip_list("address", "show")
    links = command_text(on_host(target, "sh", "-c", """
        for nic in /sys/class/net/*; do
            speed=$(cat "$nic/speed" 2>/dev/null) || speed=
            duplex=$(cat "$nic/duplex" 2>/dev/null) || duplex=
            printf '%s|%s|%s\n' "${nic##*/}" "$speed" "$duplex"
        done
    """))
    properties = {}
    for line in links.splitlines():
        name, _, values = line.partition("|")
        speed, _, duplex = values.partition("|")
        properties[name] = (
            int(speed) if speed.isascii() and speed.isdigit() else None,
            duplex if duplex in {"full", "half"} else None,
        )
    for interface in interfaces:
        interface["speed_mbps"], interface["duplex"] = properties.get(interface.get("ifname"), (None, None))
    return {"interfaces": interfaces, "routes": ip_list("route", "show", "table", "all")}


def link_endpoint(destination: str, target: str | None = None) -> dict[str, Any]:
    if not re.fullmatch(r"[A-Za-z0-9._:-]+", destination):
        return {}
    route_output = command_text(on_host(target, "ip", "-json", "route", "get", destination))
    try:
        route_document = json.loads(route_output)
    except json.JSONDecodeError:
        route_document = []
    routes = route_document if isinstance(route_document, list) else []
    route = routes[0] if routes and isinstance(routes[0], dict) else {}
    interface = str(route.get("dev") or "")
    if not interface or not re.fullmatch(r"[A-Za-z0-9_.:-]+", interface):
        return {}
    ethtool = command_text(on_host(target, "ethtool", interface))
    speed_match = re.search(r"^\s*Speed:\s*(\d+)Mb/s\s*$", ethtool, re.MULTILINE)
    duplex_match = re.search(r"^\s*Duplex:\s*(\S+)\s*$", ethtool, re.MULTILINE)
    link_match = re.search(r"^\s*Link detected:\s*(yes|no)\s*$", ethtool, re.MULTILINE | re.IGNORECASE)
    return {
        "interface": interface,
        "source_address": route.get("prefsrc"),
        "destination_address": destination,
        "gateway": route.get("gateway"),
        "on_link": not bool(route.get("gateway")),
        "speed_mbps": int(speed_match.group(1)) if speed_match else None,
        "duplex": duplex_match.group(1).lower() if duplex_match else None,
        "link_detected": link_match.group(1).lower() == "yes" if link_match else None,
    }


def inter_host_link(
    controller: str, worker: str, target: str, link_type: str, *, require_carrier: bool = True,
) -> dict[str, Any]:
    endpoints = [link_endpoint(worker), link_endpoint(controller, target)]
    if any(not endpoint.get("interface") for endpoint in endpoints):
        raise ValueError("Both routes between the controller and worker must resolve to an interface. Check lab addresses and SSH access.")
    speeds = [endpoint["speed_mbps"] for endpoint in endpoints if endpoint.get("speed_mbps")]
    duplex = endpoints[0].get("duplex")
    if duplex not in {"full", "half"} or duplex != endpoints[1].get("duplex"):
        duplex = None
    on_link = all(endpoint.get("on_link") for endpoint in endpoints)
    if link_type == "direct":
        if not on_link or len(speeds) != 2 or not duplex:
            raise ValueError("The direct lab link must be on-link with speed and matching duplex at both ends.")
        if require_carrier and any(endpoint.get("link_detected") is not True for endpoint in endpoints):
            raise ValueError("The direct lab link needs confirmed carrier at both ends.")
    return {
        "type": link_type,
        "medium": "ethernet",
        "speed_mbps": min(speeds) if len(speeds) == 2 else None,
        "duplex": duplex,
        "on_link": on_link,
        "endpoints": endpoints,
    }


def validate_worker_cpu(name: str, target: str, limit_khz: int) -> None:
    policies = command_text(on_host(target, "sh", "-c", """
        for policy in /sys/devices/system/cpu/cpufreq/policy*; do
            minimum=$(cat "$policy/scaling_min_freq") || exit 1
            maximum=$(cat "$policy/scaling_max_freq") || exit 1
            printf '%s %s %s\n' "${policy##*/}" "$minimum" "$maximum"
        done
    """)).splitlines()
    if not policies:
        raise ValueError(f"Could not read both CPU limits for {name}. Expected {limit_khz} kHz for every policy.")
    expected = str(limit_khz)
    for policy in policies:
        label, _, readings = policy.partition(" ")
        limits = readings.split()
        if limits != [expected, expected]:
            raise ValueError(f"{name} {label} CPU limits {'–'.join(limits)} kHz do not match {limit_khz} kHz.")


def collect_hardware_snapshot(
    controller: tuple[str, str],
    worker: tuple[str, str] | None = None,
    *,
    worker_target: str | None = None,
    link_type: str = "local",
    worker_cpu_khz: int = 0,
) -> dict[str, Any]:
    controller_name, controller_address = controller
    hosts = [{
        "name": controller_name,
        "role": "controller",
        "lab_address": controller_address,
        "hardware": hardware_evidence(),
        "network": network_inventory(None),
    }]
    link = {}
    if worker is not None:
        if not worker_target:
            raise ValueError("Worker SSH access is required to capture the hardware snapshot.")
        name, address = worker
        hosts.append({
            "name": name,
            "role": "application-worker",
            "lab_address": address,
            "hardware": hardware_evidence(worker_target),
            "network": network_inventory(worker_target),
        })
        if worker_cpu_khz:
            validate_worker_cpu(name, worker_target, worker_cpu_khz)
        link = inter_host_link(controller_address, address, worker_target, link_type)
    for host in hosts:
        hardware = host["hardware"]
        network = host["network"]
        if not all((hardware["logical_cpus"], hardware["memory_bytes"], network["interfaces"], network["routes"])):
            raise ValueError(f"Could not collect hardware, interfaces and routes for {host['name']}. Check host access and bootstrap prerequisites.")
    return {
        "version": 1,
        "captured_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "hosts": hosts,
        "inter_host_link": link,
    }


def read_hardware_snapshot(path: Path) -> dict[str, Any]:
    try:
        snapshot = json.loads(path.read_text(encoding="utf-8"))
    except ValueError as error:
        raise ValueError(f"Invalid hardware snapshot at {path}. Run 'lab hardware refresh'.") from error
    if not isinstance(snapshot, dict) or snapshot.get("version") != 1 or not snapshot.get("captured_at") or not snapshot.get("hosts"):
        raise ValueError(f"Invalid hardware snapshot at {path}. Run 'lab hardware refresh'.")
    return snapshot
