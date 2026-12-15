from __future__ import annotations

import logging
import math
from bisect import bisect_left
from collections import Counter
from dataclasses import dataclass

from .model import TargetReport


def format_delay_beyond_target(delay_ms: float) -> str:
    if delay_ms < 1:
        return "< +0.001 s"
    decimals = 3 if delay_ms < 1_000 else 2
    seconds = f"{delay_ms / 1_000:+.{decimals}f}".rstrip("0").rstrip(".")
    return f"{seconds} s"


@dataclass
class LatencyDistribution:
    assessed: int
    excess_by_topic: dict[str, Counter[float]]

    @property
    def above_sla(self) -> int:
        return sum(sum(histogram.values()) for histogram in self.excess_by_topic.values())

    @property
    def max_excess_ms(self) -> float:
        return max((max(histogram) for histogram in self.excess_by_topic.values()), default=0)

    def bins(self, boundaries: list[int], include_tail: bool) -> dict[str, list[int]]:
        result = {}
        for topic, histogram in self.excess_by_topic.items():
            counts = [0] * (len(boundaries) + include_tail)
            for excess, count in histogram.items():
                counts[bisect_left(boundaries, excess)] += count
            result[topic] = counts
        return result

    def upper_range_ms(self) -> float | None:
        combined: Counter[float] = Counter()
        for histogram in self.excess_by_topic.values():
            combined.update(histogram)
        size = sum(combined.values())
        if size <= 1:
            return None
        # Reserve the single largest observation for the tail in sparse runs.
        rank = min(size - 1, (999 * size + 999) // 1000)
        for excess, count in sorted(combined.items()):
            rank -= count
            if rank <= 0:
                return excess
        raise ValueError("Invalid latency histogram")


def target_latency_distribution(target: TargetReport, topics: list[str]) -> LatencyDistribution | None:
    assessed = 0
    excess_by_topic = {}
    has_histogram = False
    processed = 0
    for topic in topics:
        evidence = target.topic_evidence.get(topic) or {}
        latency = evidence.get("e2e_latency") or {}
        processed += evidence.get("processed") or 0
        histogram = latency.get("histogram_ms")
        if not isinstance(histogram, dict):
            if latency.get("count") or evidence.get("processed"):
                return None
            continue
        has_histogram = True
        limit = latency.get("limit_ms")
        if limit is None:
            continue
        excesses = Counter({
            int(observed) - limit: count
            for observed, count in histogram.items() if int(observed) > limit
        })
        measured, exceeded = sum(histogram.values()), sum(excesses.values())
        if measured != latency.get("assessed", measured) or exceeded != latency.get("exceeded", exceeded):
            logging.getLogger(__name__).warning("%s: E2E target counts and latency histogram disagree for %s", target.name, topic)
            return None
        assessed += measured
        if excesses:
            excess_by_topic[topic] = excesses
    if not has_histogram:
        return None
    if processed - assessed > max(10, processed * 0.01):
        logging.getLogger(__name__).warning(
            "%s: The E2E target could be assessed for %s of %s successful completions",
            target.name, assessed, processed,
        )
    return LatencyDistribution(assessed, excess_by_topic)


def shared_latency_boundaries(distributions: list[LatencyDistribution | None]) -> list[int]:
    available = [distribution for distribution in distributions if distribution and distribution.above_sla]
    upper = max(
        (value for distribution in available if (value := distribution.upper_range_ms()) is not None),
        default=None,
    )
    if upper is None:
        upper = min(
            (excess for distribution in available for histogram in distribution.excess_by_topic.values()
             for excess in histogram),
            default=0,
        )
    if not available:
        return []
    maximum = max(distribution.max_excess_ms for distribution in available)
    for seconds in (1, 2, 5, 10, 30, 60):
        width = seconds * 1_000
        regular = max(1, math.ceil(upper / width))
        if regular + (maximum > regular * width) <= 10:
            break
    else:
        regular = 9
    return [width * index for index in range(1, regular + 1)]
