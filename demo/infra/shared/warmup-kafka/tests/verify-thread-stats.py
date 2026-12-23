"""Check the JSON snapshot and Prometheus labels on a running Kafka broker."""

import json
import re
import sys
from pathlib import Path


CATEGORIES = ("network", "requests", "fetch", "background", "controller", "coordinator", "jit", "gc", "other")
THRESHOLDS = {"0.5", "0.9", "0.99"}


def verify(report: dict, exposition: str, procfs_available: bool) -> None:
    assert report["durationNanos"] > 0, "Kafka Thread Stats has no measured interval"
    assert report["capabilities"]["nativeThreadDiscoveryEnabled"], "Native thread discovery is disabled"

    samples = set()
    for line in exposition.splitlines():
        match = re.fullmatch(r'([a-z_]+)\{([^}]+)} \S+', line)
        if match:
            name, raw_labels = match.groups()
            labels = frozenset(re.findall(r'(\w+)="([^"]*)"', raw_labels))
            samples.add((name, labels))

    def require_sample(metric: str, category: str, **labels: str) -> None:
        ordered = f"{CATEGORIES.index(category) + 1}. {category}"
        tags = frozenset({"category": ordered, **labels}.items())
        assert (metric, tags) in samples, (metric, sorted(tags))

    groups = {group["name"]: group for group in report["groups"]}
    for group, category in (
        ("kafka-network", "network"),
        ("kafka-request", "requests"),
        ("c1", "jit"),
        ("c2", "jit"),
        ("native-gc", "gc"),
        ("jvm-system", "other"),
        ("native-vm", "other"),
    ):
        assert groups[group]["category"] == category, (group, groups[group]["category"])
    assert {name for name, group in groups.items() if group["category"] == "jit"} <= {
        "c1", "c2", "other-compiler",
    }
    if report["capabilities"]["allocatedBytesEnabled"]:
        assert groups["jvm-system"]["allocatedBytes"] is not None, "Java allocation measurement was lost"
        assert groups["native-vm"]["allocatedBytes"] is None, "Native VM threads should have no allocation measurement"

    concentrations = report["categoryCpuConcentration"]
    assert concentrations.keys() == {group["category"] for group in groups.values()}
    for category, readings in concentrations.items():
        assert readings.keys() == THRESHOLDS, (category, readings)
        for threshold in THRESHOLDS:
            require_sample("thread_stats_category_cpu_concentration_threads", category, threshold=threshold)

    for name, group in groups.items():
        category = group["category"]
        require_sample("thread_stats_threads", category, group=name)
        if category == "jit":
            require_sample("thread_stats_cpu_seconds_total", category, group=name)
        assert group["cpuConcentration"].keys() == THRESHOLDS, (name, group["cpuConcentration"])
        for threshold in THRESHOLDS:
            require_sample("thread_stats_group_cpu_concentration_threads", category, group=name, threshold=threshold)

    for switch_type in ("voluntary", "involuntary"):
        if procfs_available:
            assert report["contextSwitches"][switch_type] is not None, (switch_type, report["contextSwitches"])
        field = f"{switch_type}ContextSwitches"
        if report["contextSwitches"][switch_type] is not None:
            measured = [group for group in groups.values() if group[field] is not None]
            assert measured, f"No measured {switch_type} context switches"
            for group in measured:
                require_sample("thread_stats_context_switches_total", group["category"], group=group["name"], type=switch_type)


if __name__ == "__main__":
    report_file, metrics_file, procfs = sys.argv[1:]
    verify(json.loads(Path(report_file).read_text()), Path(metrics_file).read_text(), procfs == "true")
    print("Kafka Thread Stats JSON and Prometheus labels passed.")
