#!/usr/bin/env python3

from __future__ import annotations

import argparse
from array import array
import gzip
import json
import math
import sqlite3
import struct
import sys
import tempfile
from collections import Counter, deque
from collections.abc import Container, Iterable, Iterator
from contextlib import ExitStack, closing, nullcontext
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import BinaryIO, Callable, NamedTuple, TextIO

TOPIC_NAMES = {
    1: "order.events.v1",
    2: "batch.events.v1",
    3: "cauldron.events.v1",
}

TIMELINE_STEP_SECONDS = 1
TIMELINE_WINDOW_SECONDS = 5
TIMELINE_EXTENDED_WINDOWS_SECONDS = (15, 30)
TIMELINE_P99_MIN_SAMPLES = 100
TIMELINE_P999_MIN_SAMPLES = 1_000

class RecordKey(NamedTuple):
    topic_id: int
    partition: int
    offset: int


PUBLISHED_FLAG = 1
PROCESSED_FLAG = 2
FAILED_FLAG = 4
DROPPED_FLAG = 8
LIFECYCLE_DROPPED_FLAG = 16
HANDED_OFF_FLAG = 32
TERMINAL_FLAGS = PROCESSED_FLAG | FAILED_FLAG | DROPPED_FLAG
OFFSET_PAGE_SIZE = 1 << 16
KEY_ORDER_HEADER = struct.Struct("<HHiqcI")


class ClosedOffsetStore:
    """Compact exact outcome flags indexed by topic-partition offset."""

    def __init__(self) -> None:
        self.pages: dict[tuple[int, int], bytearray] = {}

    def get(self, key: RecordKey) -> int:
        page = self.pages.get((key.partition, key.offset // OFFSET_PAGE_SIZE))
        return page[key.offset % OFFSET_PAGE_SIZE] if page is not None else 0

    def set(self, key: RecordKey, flags: int) -> None:
        page_key = (key.partition, key.offset // OFFSET_PAGE_SIZE)
        page = self.pages.get(page_key)
        if page is None:
            page = bytearray(OFFSET_PAGE_SIZE)
            self.pages[page_key] = page
        page[key.offset % OFFSET_PAGE_SIZE] = flags

    def clear(self) -> None:
        self.pages.clear()


class ExactKeyOrderSpool:
    """Keep exact key-order events on disk and reduce one bounded shard at a time."""

    def __init__(self, shard_count: int = 64) -> None:
        if shard_count <= 0 or shard_count & (shard_count - 1):
            raise ValueError("key-order shard count must be a positive power of two")
        self.shard_count = shard_count
        self.directory = tempfile.TemporaryDirectory(prefix="ckc-audit-key-order-")
        self.paths = [Path(self.directory.name) / f"{index:02d}.bin" for index in range(shard_count)]
        self.files: dict[int, BinaryIO] = {}
        self.targets: dict[tuple[int, int], ProcessingOrderStats] = {}
        self.next_scope_id = 0
        self.finished = False

    def new_scope(self) -> int:
        scope_id = self.next_scope_id
        self.next_scope_id += 1
        return scope_id

    def bind(self, scope_id: int, topic_id: int, target: ProcessingOrderStats) -> None:
        self.targets[(scope_id, topic_id)] = target

    def add(self, scope_id: int, record: AuditRecord) -> None:
        shard = hash((record.key.topic_id, record.key.partition, record.message_key)) & (self.shard_count - 1)
        file = self.files.get(shard)
        if file is None:
            file = self.paths[shard].open("ab", buffering=64 * 1024)
            self.files[shard] = file
        key = record.message_key.encode("utf-8")
        file.write(
            KEY_ORDER_HEADER.pack(
                scope_id,
                record.key.topic_id,
                record.key.partition,
                record.key.offset,
                b"C" if record.record_type == "C" else b"F",
                len(key),
            )
            + key
        )

    def finish(self) -> None:
        if self.finished:
            return
        self.finished = True
        for file in self.files.values():
            file.close()
        self.files.clear()
        try:
            for path in self.paths:
                if path.is_file():
                    self._reduce(path)
        finally:
            self.directory.cleanup()

    def _reduce(self, path: Path) -> None:
        last_offsets: dict[tuple[int, int, int, bytes], int] = {}
        with path.open("rb", buffering=1024 * 1024) as file:
            while True:
                header = file.read(KEY_ORDER_HEADER.size)
                if not header:
                    break
                if len(header) != KEY_ORDER_HEADER.size:
                    raise ValueError(f"truncated key-order spool header: {path}")
                scope_id, topic_id, partition, offset, record_type, key_size = KEY_ORDER_HEADER.unpack(header)
                key_bytes = file.read(key_size)
                if len(key_bytes) != key_size:
                    raise ValueError(f"truncated key-order spool record: {path}")
                group = (scope_id, topic_id, partition, key_bytes)
                last = last_offsets.get(group)
                if last is not None and offset < last:
                    target = self.targets[(scope_id, topic_id)]
                    target.out_of_order += 1
                    if record_type == b"C":
                        target.out_of_order_processed += 1
                    else:
                        target.out_of_order_failed += 1
                elif last is None or offset > last:
                    last_offsets[group] = offset


@dataclass(frozen=True, slots=True)
class AuditRecord:
    record_type: str
    key: RecordKey
    audit_timestamp_ms: int
    message_key: str
    kafka_timestamp_ms: int | None = None
    drop_reason: str | None = None
    handoff_reason: str | None = None


@dataclass(slots=True)
class LastOffsetState:
    offset: int
    updated_ms: int


@dataclass(slots=True)
class ProcessingOrderStats:
    out_of_order: int = 0
    out_of_order_processed: int = 0
    out_of_order_failed: int = 0
    last_offset_by_partition: dict[tuple[int, int], LastOffsetState] = field(default_factory=dict)
    last_offset_by_key: dict[tuple[int, int, str], LastOffsetState] = field(default_factory=dict)
    key_expiry_queue: deque[tuple[int, tuple[int, int, str]]] = field(default_factory=deque)

    def add_partition_order(self, record: AuditRecord) -> None:
        self._add(record, self.last_offset_by_partition, (record.key.topic_id, record.key.partition), False)

    def add_key_order(self, record: AuditRecord) -> None:
        self._add(record, self.last_offset_by_key, (record.key.topic_id, record.key.partition, record.message_key), True)

    def evict_before(self, cutoff_ms: int) -> None:
        self._evict_key_order(cutoff_ms)
        # Partition state is tiny and keeping it preserves full-run partition-order checks.

    def _add(
        self,
        record: AuditRecord,
        last_offsets: dict[object, LastOffsetState],
        group: object,
        track_expiry: bool,
    ) -> None:
        last = last_offsets.get(group)
        out_of_order = last is not None and record.key.offset < last.offset

        if out_of_order:
            self.out_of_order += 1
            if record.record_type == "C":
                self.out_of_order_processed += 1
            elif record.record_type == "F":
                self.out_of_order_failed += 1
            return

        if last is None or record.key.offset > last.offset:
            last_offsets[group] = LastOffsetState(record.key.offset, record.audit_timestamp_ms)
            if track_expiry:
                self.key_expiry_queue.append((record.audit_timestamp_ms, group))
        elif last is not None:
            last.updated_ms = record.audit_timestamp_ms
            if track_expiry:
                self.key_expiry_queue.append((record.audit_timestamp_ms, group))

    def _evict_key_order(self, cutoff_ms: int) -> None:
        while self.key_expiry_queue and self.key_expiry_queue[0][0] < cutoff_ms:
            updated_ms, group = self.key_expiry_queue.popleft()
            state = self.last_offset_by_key.get(group)
            if state is not None and state.updated_ms == updated_ms:
                del self.last_offset_by_key[group]


@dataclass(slots=True)
class OnlineAgeStats:
    count: int = 0
    total_ms: int = 0
    min_ms: int | None = None
    max_ms: int | None = None

    def add(self, age_ms: int) -> None:
        self.count += 1
        self.total_ms += age_ms
        self.min_ms = age_ms if self.min_ms is None else min(self.min_ms, age_ms)
        self.max_ms = age_ms if self.max_ms is None else max(self.max_ms, age_ms)

    def summary(self) -> dict[str, int | float | None]:
        return {
            "count": self.count,
            "avg_ms": round(self.total_ms / self.count, 3) if self.count else None,
            "min_ms": self.min_ms,
            "max_ms": self.max_ms,
        }


@dataclass(slots=True)
class TimelineStats:
    """Exact one-second audit series used by the report timeline."""

    scenario_start_ms: int | None
    published_by_second: Counter[int] = field(default_factory=Counter)
    processed_by_second: Counter[int] = field(default_factory=Counter)
    latency_samples_by_second: dict[int, array] = field(default_factory=dict)

    def _second(self, timestamp_ms: int | None) -> int | None:
        if timestamp_ms is None or self.scenario_start_ms is None:
            return None
        return math.floor((timestamp_ms - self.scenario_start_ms) / 1000)

    def add_published(self, timestamp_ms: int | None) -> None:
        second = self._second(timestamp_ms)
        if second is not None:
            self.published_by_second[second] += 1

    def add_processed(self, timestamp_ms: int | None) -> None:
        second = self._second(timestamp_ms)
        if second is not None:
            self.processed_by_second[second] += 1

    def add_latency(self, timestamp_ms: int | None, latency_ms: int) -> None:
        second = self._second(timestamp_ms)
        if second is not None:
            samples = self.latency_samples_by_second.setdefault(second, array("I"))
            samples.append(latency_ms)

    def merge(self, other: "TimelineStats") -> None:
        self.published_by_second.update(other.published_by_second)
        self.processed_by_second.update(other.processed_by_second)
        for second, samples in other.latency_samples_by_second.items():
            self.latency_samples_by_second.setdefault(second, array("I")).extend(samples)

    def histogram(self) -> Counter[int]:
        histogram: Counter[int] = Counter()
        for samples in self.latency_samples_by_second.values():
            histogram.update(samples)
        return histogram

    @staticmethod
    def _percentile(
        histogram: Counter[int], quantile: float, minimum_samples: int
    ) -> tuple[int | float | None, int]:
        count = sum(histogram.values())
        if count < minimum_samples:
            return None, count
        items = sorted(histogram.items())
        return rounded_number(histogram_percentile(items, count, quantile)), count

    def _extended_p99(
        self,
        second: int,
        window_seconds: int,
        histogram: Counter[int],
        samples: int,
        minimum_samples: int,
    ) -> dict[str, int | float | None] | None:
        for width in TIMELINE_EXTENDED_WINDOWS_SECONDS:
            if width <= window_seconds:
                continue
            extra_seconds = range(second - width + 1, second - window_seconds + 1)
            if samples + sum(len(self.latency_samples_by_second.get(t, ())) for t in extra_seconds) < minimum_samples:
                continue
            for t in extra_seconds:
                histogram.update(self.latency_samples_by_second.get(t, ()))
            p99, count = self._percentile(histogram, 0.99, minimum_samples)
            return {"p99_ms": p99, "window_seconds": width, "samples": count}
        return None

    def summary(
        self,
        threshold_ms: int | float | None,
        *,
        window_seconds: int = TIMELINE_WINDOW_SECONDS,
        p99_min_samples: int = TIMELINE_P99_MIN_SAMPLES,
        p999_min_samples: int = TIMELINE_P999_MIN_SAMPLES,
        matching_mode: str = "exact",
        observed_until_second: int | None = None,
    ) -> dict[str, object]:
        event_seconds = set(self.published_by_second) | set(self.processed_by_second)
        event_seconds |= set(self.latency_samples_by_second)
        if not event_seconds:
            return {
                "status": "UNAVAILABLE",
                "episode_status": "UNAVAILABLE",
                "threshold_ms": threshold_ms,
                "computed_p99_seconds": 0,
                "unavailable_p99_seconds": 0,
                "scenario_start_ms": self.scenario_start_ms,
                "step_seconds": TIMELINE_STEP_SECONDS,
                "window_seconds": window_seconds,
                "p99_min_samples": p99_min_samples,
                "p999_min_samples": p999_min_samples,
                "matching_mode": matching_mode,
                "points": [],
                "episodes": [],
                "observed_from_second": None,
                "observed_until_second": None,
            }

        first_second = min(0, min(event_seconds))
        last_second = max(max(event_seconds), observed_until_second if observed_until_second is not None else 0)
        points: list[dict[str, object]] = []
        episodes: list[dict[str, object]] = []
        active: dict[str, object] | None = None
        for second in range(first_second, last_second + 1):
            histogram: Counter[int] = Counter()
            for candidate in range(second - window_seconds + 1, second + 1):
                histogram.update(self.latency_samples_by_second.get(candidate, ()))
            p99, p99_samples = self._percentile(histogram, 0.99, p99_min_samples)
            p999, p999_samples = self._percentile(histogram, 0.999, p999_min_samples)
            point = {
                "second": second,
                "published": self.published_by_second.get(second, 0),
                "processed": self.processed_by_second.get(second, 0),
                "p99_ms": p99,
                "p99_samples": p99_samples,
                "p999_ms": p999,
                "p999_samples": p999_samples,
            }
            if p99 is None and p99_samples:
                extended = self._extended_p99(second, window_seconds, histogram, p99_samples, p99_min_samples)
                if extended is not None:
                    point["p99_extended"] = extended
            points.append(point)
            exceeded = threshold_ms is not None and p99 is not None and p99 > threshold_ms
            if exceeded:
                if active is None:
                    active = {
                        "start_second": second,
                        "end_second": second + 1,
                        "peak_p99_ms": p99,
                        "peak_p99_samples": p99_samples,
                        "peak_p999_ms": p999,
                        "peak_p999_samples": p999_samples,
                        "threshold_ms": threshold_ms,
                    }
                else:
                    active["end_second"] = second + 1
                    if p99 is not None and p99 > active["peak_p99_ms"]:
                        active["peak_p99_ms"] = p99
                        active["peak_p99_samples"] = p99_samples
                    if p999 is not None and (
                        active["peak_p999_ms"] is None or p999 > active["peak_p999_ms"]
                    ):
                        active["peak_p999_ms"] = p999
                        active["peak_p999_samples"] = p999_samples
            elif active is not None:
                active["duration_seconds"] = active["end_second"] - active["start_second"]
                episodes.append(active)
                active = None
        if active is not None:
            active["duration_seconds"] = active["end_second"] - active["start_second"]
            episodes.append(active)

        computed_p99_seconds = sum(1 for point in points if point["p99_ms"] is not None)
        if threshold_ms is None:
            status = "UNAVAILABLE"
        elif matching_mode != "exact":
            status = "INCOMPLETE"
        elif computed_p99_seconds == 0:
            status = "UNAVAILABLE"
        else:
            status = "AVAILABLE"
        return {
            "status": status,
            "episode_status": (
                "HAS_EPISODES" if episodes else "NO_EPISODES"
            ) if status in {"AVAILABLE", "INCOMPLETE"} else "UNAVAILABLE",
            "threshold_ms": threshold_ms,
            "computed_p99_seconds": computed_p99_seconds,
            "unavailable_p99_seconds": len(points) - computed_p99_seconds,
            "scenario_start_ms": self.scenario_start_ms,
            "step_seconds": TIMELINE_STEP_SECONDS,
            "window_seconds": window_seconds,
            "p99_min_samples": p99_min_samples,
            "p999_min_samples": p999_min_samples,
            "matching_mode": matching_mode,
            "points": points,
            "episodes": episodes,
            "observed_from_second": first_second,
            "observed_until_second": last_second + 1,
        }


@dataclass(frozen=True, slots=True)
class LatencySlaRule:
    id: str
    title: str
    topic_ids: frozenset[int]
    topics: tuple[str, ...]
    max_ms: int
    allowed_exceed_percent: float

    def applies_to(self, topic_id: int) -> bool:
        return topic_id in self.topic_ids


@dataclass(slots=True)
class LatencySlaStats:
    rule: LatencySlaRule
    processed: int = 0
    measured: int = 0
    exceeded: int = 0
    invalid_negative_latency: int = 0
    max_observed_ms: int | None = None

    def add_processed(self) -> None:
        self.processed += 1

    def add_latency(self, latency_ms: int) -> None:
        if latency_ms < 0:
            self.invalid_negative_latency += 1
            return
        self.measured += 1
        self.max_observed_ms = (
            latency_ms
            if self.max_observed_ms is None
            else max(self.max_observed_ms, latency_ms)
        )
        if latency_ms > self.rule.max_ms:
            self.exceeded += 1

    def summary(self) -> dict[str, object]:
        unmeasured = self.processed - self.measured
        exceeded_percent = (
            round(100 * self.exceeded / self.measured, 6)
            if self.measured
            else None
        )
        if self.processed == 0:
            status = "NOT_EVALUATED"
        elif unmeasured > 0:
            status = "INCOMPLETE"
        elif Decimal(100 * self.exceeded) <= (
            Decimal(self.measured) * Decimal(str(self.rule.allowed_exceed_percent))
        ):
            status = "PASS"
        else:
            status = "FAIL"
        return {
            "id": self.rule.id,
            "title": self.rule.title,
            "topics": list(self.rule.topics),
            "max_ms": self.rule.max_ms,
            "allowed_exceed_percent": self.rule.allowed_exceed_percent,
            "processed": self.processed,
            "measured": self.measured,
            "unmeasured": unmeasured,
            "within_sla": self.measured - self.exceeded,
            "exceeded": self.exceeded,
            "exceeded_percent": exceeded_percent,
            "max_observed_ms": self.max_observed_ms,
            "invalid_negative_latency": self.invalid_negative_latency,
            "status": status,
        }


@dataclass(slots=True)
class FreshnessGapStats:
    processed_records: int = 0
    pending_drops_by_key: dict[str, int] = field(default_factory=dict)
    first_pending_drop_ms_by_key: dict[str, int] = field(default_factory=dict)
    last_pending_drop_ms_by_key: dict[str, int] = field(default_factory=dict)
    dropped_before_processed_histogram: dict[int, int] = field(default_factory=dict)
    first_drop_to_processed_ms: OnlineAgeStats = field(default_factory=OnlineAgeStats)
    last_drop_to_processed_ms: OnlineAgeStats = field(default_factory=OnlineAgeStats)

    def add_processed(self, record: AuditRecord) -> None:
        self.processed_records += 1
        dropped = self.pending_drops_by_key.pop(record.message_key, 0)
        self.dropped_before_processed_histogram[dropped] = (
            self.dropped_before_processed_histogram.get(dropped, 0) + 1
        )

        first_drop_ms = self.first_pending_drop_ms_by_key.pop(record.message_key, None)
        last_drop_ms = self.last_pending_drop_ms_by_key.pop(record.message_key, None)
        if first_drop_ms is not None:
            self.first_drop_to_processed_ms.add(max(0, record.audit_timestamp_ms - first_drop_ms))
        if last_drop_ms is not None:
            self.last_drop_to_processed_ms.add(max(0, record.audit_timestamp_ms - last_drop_ms))

    def add_dropped(self, record: AuditRecord) -> None:
        pending = self.pending_drops_by_key.get(record.message_key, 0)
        self.pending_drops_by_key[record.message_key] = pending + 1
        if pending == 0:
            self.first_pending_drop_ms_by_key[record.message_key] = record.audit_timestamp_ms
        self.last_pending_drop_ms_by_key[record.message_key] = record.audit_timestamp_ms

    def summary(self) -> dict[str, object]:
        histogram = dict(self.dropped_before_processed_histogram)
        trailing_histogram: dict[int, int] = {}
        for dropped in self.pending_drops_by_key.values():
            trailing_histogram[dropped] = trailing_histogram.get(dropped, 0) + 1
            histogram[dropped] = histogram.get(dropped, 0) + 1
        return {
            "processed_records": self.processed_records,
            "dropped_before_processed": histogram_distribution_summary(histogram),
            "dropped_before_processed_histogram": dict(sorted(histogram.items())),
            "trailing_dropped_before_processed_histogram": dict(sorted(trailing_histogram.items())),
            "first_drop_to_processed_ms": self.first_drop_to_processed_ms.summary(),
            "last_drop_to_processed_ms": self.last_drop_to_processed_ms.summary(),
            "keys_with_pending_drops": len(self.pending_drops_by_key),
            "pending_dropped_records": sum(self.pending_drops_by_key.values()),
        }


@dataclass(slots=True)
class KeyOutcomeStats:
    published: int = 0
    processed: int = 0
    failed: int = 0
    dropped: int = 0
    last_processed_ms: int | None = None
    max_processed_gap_ms: int | None = None

    @property
    def terminal(self) -> int:
        return self.processed + self.failed + self.dropped


@dataclass(slots=True)
class KeyFairnessStats:
    by_message_key: dict[str, KeyOutcomeStats] = field(default_factory=dict)
    freshness_gap: FreshnessGapStats = field(default_factory=FreshnessGapStats)
    processed_age: OnlineAgeStats = field(default_factory=OnlineAgeStats)
    dropped_age: OnlineAgeStats = field(default_factory=OnlineAgeStats)
    failed_age: OnlineAgeStats = field(default_factory=OnlineAgeStats)
    finalized: bool = False

    def add_published(self, record: AuditRecord) -> None:
        self._stats(record.message_key).published += 1

    def add_terminal(self, record: AuditRecord) -> None:
        stats = self._stats(record.message_key)
        if record.record_type == "C":
            stats.processed += 1
            self.freshness_gap.add_processed(record)
            if stats.last_processed_ms is not None:
                gap_ms = record.audit_timestamp_ms - stats.last_processed_ms
                stats.max_processed_gap_ms = (
                    gap_ms
                    if stats.max_processed_gap_ms is None
                    else max(stats.max_processed_gap_ms, gap_ms)
                )
            stats.last_processed_ms = record.audit_timestamp_ms
        elif record.record_type == "F":
            stats.failed += 1
        elif record.record_type == "D":
            stats.dropped += 1
            self.freshness_gap.add_dropped(record)

    def add_terminal_age(self, published: AuditRecord, terminal: AuditRecord) -> None:
        if published.kafka_timestamp_ms is None:
            return
        age_ms = max(0, terminal.audit_timestamp_ms - published.kafka_timestamp_ms)
        if terminal.record_type == "C":
            self.processed_age.add(age_ms)
        elif terminal.record_type == "D":
            self.dropped_age.add(age_ms)
        elif terminal.record_type == "F":
            self.failed_age.add(age_ms)

    def finish(self, watermark_ms: int) -> None:
        if self.finalized:
            return
        self.finalized = True

    def summary(self) -> dict[str, object]:
        key_stats = list(self.by_message_key.values())
        return {
            "keys": len(key_stats),
            "keys_without_processed": sum(1 for stats in key_stats if stats.processed == 0),
            "published_per_key": distribution_summary([stats.published for stats in key_stats]),
            "processed_per_key": distribution_summary([stats.processed for stats in key_stats]),
            "dropped_per_key": distribution_summary([stats.dropped for stats in key_stats]),
            "processed_ratio": distribution_summary([ratio(stats.processed, stats.published) for stats in key_stats]),
            "dropped_ratio": distribution_summary([ratio(stats.dropped, stats.published) for stats in key_stats]),
            "processed_max_gap_ms": gap_summary(
                [stats.max_processed_gap_ms for stats in key_stats if stats.max_processed_gap_ms is not None]
            ),
            "freshness_gap": self.freshness_gap.summary(),
            "record_age": {
                "processed": self.processed_age.summary(),
                "dropped": self.dropped_age.summary(),
                "failed": self.failed_age.summary(),
            },
        }

    def _stats(self, message_key: str) -> KeyOutcomeStats:
        stats = self.by_message_key.get(message_key)
        if stats is None:
            stats = KeyOutcomeStats()
            self.by_message_key[message_key] = stats
        return stats


def ratio(numerator: int, denominator: int) -> float:
    if denominator == 0:
        return 0.0
    return numerator / denominator


def distribution_summary(values: list[int | float]) -> dict[str, int | float | None]:
    if not values:
        return empty_distribution_summary()
    sorted_values = sorted(values)
    avg = sum(sorted_values) / len(sorted_values)
    return {
        "count": len(sorted_values),
        "avg": round(avg, 6),
        "min": rounded_number(sorted_values[0]),
        "p50": rounded_number(percentile(sorted_values, 0.50)),
        "p95": rounded_number(percentile(sorted_values, 0.95)),
        "p99": rounded_number(percentile(sorted_values, 0.99)),
        "max": rounded_number(sorted_values[-1]),
        "coefficient_of_variation": coefficient_of_variation(sorted_values, avg),
        "gini": gini(sorted_values),
        "max_to_min": max_to_min(sorted_values),
    }


def histogram_distribution_summary(histogram: dict[int, int]) -> dict[str, int | float | None]:
    items = [(value, count) for value, count in sorted(histogram.items()) if count > 0]
    if not items:
        return empty_distribution_summary()

    count = sum(bucket_count for _, bucket_count in items)
    total = sum(value * bucket_count for value, bucket_count in items)
    avg = total / count
    minimum = items[0][0]
    maximum = items[-1][0]
    return {
        "count": count,
        "avg": round(avg, 6),
        "min": minimum,
        "p50": rounded_number(histogram_percentile(items, count, 0.50)),
        "p95": rounded_number(histogram_percentile(items, count, 0.95)),
        "p99": rounded_number(histogram_percentile(items, count, 0.99)),
        "max": maximum,
        "coefficient_of_variation": histogram_coefficient_of_variation(items, count, avg),
        "gini": histogram_gini(items, count, total),
        "max_to_min": None if minimum == 0 else round(maximum / minimum, 6),
    }


def gap_summary(values: list[int]) -> dict[str, object]:
    summary = distribution_summary(values)
    histogram: dict[int, int] = {}
    for value in values:
        histogram[value] = histogram.get(value, 0) + 1
    summary["histogram_ms"] = dict(sorted(histogram.items()))
    summary["keys_over_1s"] = sum(1 for value in values if value > 1_000)
    summary["keys_over_5s"] = sum(1 for value in values if value > 5_000)
    summary["keys_over_10s"] = sum(1 for value in values if value > 10_000)
    summary["keys_over_30s"] = sum(1 for value in values if value > 30_000)
    return summary


def empty_distribution_summary() -> dict[str, None]:
    return {
        "count": None,
        "avg": None,
        "min": None,
        "p50": None,
        "p95": None,
        "p99": None,
        "max": None,
        "coefficient_of_variation": None,
        "gini": None,
        "max_to_min": None,
    }


def percentile(sorted_values: list[int | float], quantile: float) -> int | float:
    if len(sorted_values) == 1:
        return sorted_values[0]
    position = (len(sorted_values) - 1) * quantile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return sorted_values[lower]
    lower_value = sorted_values[lower]
    upper_value = sorted_values[upper]
    return lower_value + (upper_value - lower_value) * (position - lower)


def histogram_percentile(items: list[tuple[int, int]], count: int, quantile: float) -> int | float:
    if count == 1:
        return items[0][0]
    position = (count - 1) * quantile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return histogram_value_at(items, lower)
    lower_value = histogram_value_at(items, lower)
    upper_value = histogram_value_at(items, upper)
    return lower_value + (upper_value - lower_value) * (position - lower)


def histogram_value_at(items: list[tuple[int, int]], index: int) -> int:
    seen = 0
    for value, count in items:
        seen += count
        if index < seen:
            return value
    return items[-1][0]


def coefficient_of_variation(values: list[int | float], avg: float) -> float | None:
    if not values or avg == 0:
        return None
    variance = sum((value - avg) ** 2 for value in values) / len(values)
    return round(math.sqrt(variance) / avg, 6)


def histogram_coefficient_of_variation(
    items: list[tuple[int, int]],
    count: int,
    avg: float,
) -> float | None:
    if count == 0 or avg == 0:
        return None
    variance = sum(bucket_count * ((value - avg) ** 2) for value, bucket_count in items) / count
    return round(math.sqrt(variance) / avg, 6)


def gini(values: list[int | float]) -> float | None:
    if not values:
        return None
    total = sum(values)
    if total == 0:
        return None
    weighted_sum = sum((index + 1) * value for index, value in enumerate(sorted(values)))
    coefficient = (2 * weighted_sum) / (len(values) * total) - (len(values) + 1) / len(values)
    return round(coefficient, 6)


def histogram_gini(items: list[tuple[int, int]], count: int, total: int) -> float | None:
    if count == 0 or total == 0:
        return None
    weighted_sum = 0.0
    seen = 0
    for value, bucket_count in items:
        index_sum = bucket_count * (2 * seen + bucket_count + 1) / 2
        weighted_sum += value * index_sum
        seen += bucket_count
    coefficient = (2 * weighted_sum) / (count * total) - (count + 1) / count
    return round(coefficient, 6)


def max_to_min(values: list[int | float]) -> float | None:
    if not values:
        return None
    minimum = min(values)
    if minimum == 0:
        return None
    return round(max(values) / minimum, 6)


def rounded_number(value: int | float) -> int | float:
    if isinstance(value, int):
        return value
    return round(value, 6)

@dataclass(slots=True)
class RecordState:
    first_seen_ms: int
    last_seen_ms: int
    published: AuditRecord | None = None
    processed: AuditRecord | None = None
    failed: AuditRecord | None = None
    dropped: AuditRecord | None = None
    handed_off: AuditRecord | None = None
    processed_count: int = 0
    failed_count: int = 0
    dropped_count: int = 0
    conflict_counted: bool = False

    def has_terminal(self) -> bool:
        return self.processed is not None or self.failed is not None or self.dropped is not None

    def is_complete(self) -> bool:
        return self.published is not None and self.has_terminal()


@dataclass(slots=True)
class ClosedRecordState:
    closed_ms: int
    processed_seen: bool
    failed_seen: bool
    dropped_seen: bool
    lifecycle_dropped_seen: bool
    handed_off_seen: bool


@dataclass(slots=True)
class AuditStats:
    open_record_ttl_ms: int | None
    scenario_start_ms: int | None = None
    latency_limit_ms: int | float | None = None
    latency_sla_rules: tuple[LatencySlaRule, ...] = ()
    key_fairness: KeyFairnessStats | None = None
    published_records: int = 0
    processed_records: int = 0
    failed_records: int = 0
    dropped_records: int = 0
    retry_attempt_records: int = 0
    published_unique: int = 0
    processed_unique: int = 0
    failed_unique: int = 0
    dropped_unique: int = 0
    terminal_unique: int = 0
    missing_terminal: int = 0
    duplicate_published: int = 0
    duplicate_processed: int = 0
    duplicate_failed: int = 0
    duplicate_dropped: int = 0
    dropped_by_reason: dict[str, int] = field(default_factory=dict)
    processed_without_publish: int = 0
    failed_without_publish: int = 0
    dropped_without_publish: int = 0
    conflicting_terminal_outcomes: int = 0
    replay_dropped_after_processed: int = 0
    replay_dropped_after_processed_by_reason: dict[str, int] = field(default_factory=dict)
    lifecycle_handoff_reprocessed: int = 0
    handoff_records: int = 0
    handoff_unique: int = 0
    handoff_by_reason: dict[str, int] = field(default_factory=dict)
    unexpected_terminal_outcomes: int = 0
    open_by_key: dict[RecordKey, RecordState] = field(default_factory=dict)
    recent_closed_by_key: dict[RecordKey, ClosedRecordState] = field(default_factory=dict)
    closed_offsets: ClosedOffsetStore = field(default_factory=ClosedOffsetStore)
    open_expiry_queue: deque[tuple[int, RecordKey]] = field(default_factory=deque)
    recent_closed_expiry_queue: deque[tuple[int, RecordKey]] = field(default_factory=deque)
    partition_order: ProcessingOrderStats = field(default_factory=ProcessingOrderStats)
    key_order: ProcessingOrderStats = field(default_factory=ProcessingOrderStats)
    watermark_ms: int = 0
    last_eviction_ms: int = 0
    eviction_interval_ms: int = 1_000
    latency_sla: dict[str, LatencySlaStats] = field(init=False)
    e2e_latency: OnlineAgeStats = field(default_factory=OnlineAgeStats)
    e2e_latency_histogram: dict[int, int] = field(default_factory=dict)
    e2e_exceeded: int = 0
    e2e_invalid_negative: int = 0
    timeline: TimelineStats = field(init=False)
    key_order_collector: Callable[[AuditRecord], None] | None = None

    def __post_init__(self) -> None:
        self.timeline = TimelineStats(self.scenario_start_ms)
        self.latency_sla = {
            rule.id: LatencySlaStats(rule)
            for rule in self.latency_sla_rules
        }

    @property
    def open_records(self) -> int:
        return len(self.open_by_key)

    @property
    def recent_closed_records(self) -> int:
        return len(self.recent_closed_by_key)

    def add(self, record: AuditRecord) -> None:
        self.watermark_ms = max(self.watermark_ms, record.audit_timestamp_ms)
        if (
            self.open_record_ttl_ms is not None
            and self.watermark_ms - self.last_eviction_ms >= self.eviction_interval_ms
        ):
            self._evict_expired(self.watermark_ms - self.open_record_ttl_ms)
            self.last_eviction_ms = self.watermark_ms

        if record.record_type == "P":
            self._add_published(record)
        elif record.record_type == "D" and record.drop_reason == "lifecycle":
            # Older producers encoded assignment handoff as a drop. Preserve wire
            # compatibility while applying the new nonterminal semantics.
            self._add_handoff(record)
        elif record.record_type in {"C", "F", "D"}:
            self._add_terminal(record)
        elif record.record_type == "H":
            self._add_handoff(record)
        elif record.record_type == "R":
            self.retry_attempt_records += 1

    def finish(self) -> None:
        for key in list(self.open_by_key):
            self._evict_open_record(key)
        self.recent_closed_by_key.clear()
        self.closed_offsets.clear()
        if self.key_fairness is not None:
            self.key_fairness.finish(self.watermark_ms)

    def _add_published(self, record: AuditRecord) -> None:
        self.published_records += 1
        if not self._valid_key(record):
            return

        closed_flags = self.closed_offsets.get(record.key)
        if closed_flags:
            self.duplicate_published += 1
            return
        closed = self.recent_closed_by_key.get(record.key)
        if closed is not None:
            self.duplicate_published += 1
            return

        state = self._state(record)
        if state.published is not None:
            self.duplicate_published += 1
            return

        state.published = record
        self.timeline.add_published(record.kafka_timestamp_ms)
        state.last_seen_ms = record.audit_timestamp_ms
        if self.open_record_ttl_ms is not None:
            self.open_expiry_queue.append((state.last_seen_ms, record.key))
        self.published_unique += 1
        if self.key_fairness is not None:
            self.key_fairness.add_published(record)
        self._close_if_complete(record.key)

    def _add_terminal(self, record: AuditRecord) -> None:
        if record.record_type == "C":
            self.processed_records += 1
        elif record.record_type == "F":
            self.failed_records += 1
        else:
            self.dropped_records += 1
        if not self._valid_key(record):
            return

        closed_flags = self.closed_offsets.get(record.key)
        if closed_flags:
            self._add_terminal_to_compact_closed(record, closed_flags)
            return
        closed = self.recent_closed_by_key.get(record.key)
        if closed is not None:
            self._add_terminal_to_closed(record, closed)
            return

        state = self._state(record)
        state.last_seen_ms = record.audit_timestamp_ms
        if self.open_record_ttl_ms is not None:
            self.open_expiry_queue.append((state.last_seen_ms, record.key))

        if record.record_type == "C":
            if state.processed is None:
                lifecycle_handoff = (
                    state.failed is None and (
                        state.handed_off is not None
                        or (state.dropped is not None and state.dropped.drop_reason == "lifecycle")
                    )
                )
                if lifecycle_handoff:
                    self.lifecycle_handoff_reprocessed += 1
                elif state.failed is not None or state.dropped is not None:
                    self.unexpected_terminal_outcomes += 1
                state.processed = record
                self.timeline.add_processed(record.audit_timestamp_ms)
                state.processed_count = 1
                self.processed_unique += 1
                for latency in self.latency_sla.values():
                    if latency.rule.applies_to(record.key.topic_id):
                        latency.add_processed()
                if self.key_fairness is not None:
                    self.key_fairness.add_terminal(record)
                self._add_terminal_unique(record, state)
            else:
                state.processed_count += 1
                self.duplicate_processed += 1
        elif record.record_type == "F":
            if state.failed is None:
                if state.processed is not None or state.dropped is not None:
                    self.unexpected_terminal_outcomes += 1
                state.failed = record
                state.failed_count = 1
                self.failed_unique += 1
                if self.key_fairness is not None:
                    self.key_fairness.add_terminal(record)
                self._add_terminal_unique(record, state)
            else:
                state.failed_count += 1
                self.duplicate_failed += 1
        else:
            if state.dropped is None:
                if state.processed is not None:
                    self._add_replay_drop(record)
                elif state.failed is not None:
                    self.unexpected_terminal_outcomes += 1
                state.dropped = record
                state.dropped_count = 1
                self.dropped_unique += 1
                self._add_drop_reason(record)
                if self.key_fairness is not None:
                    self.key_fairness.add_terminal(record)
                self._add_terminal_unique(record, state)
            else:
                state.dropped_count += 1
                self.duplicate_dropped += 1

        terminal_outcomes = sum(
            1 for outcome in (state.processed, state.failed, state.dropped)
            if outcome is not None
        )
        lifecycle_handoff = (
            state.processed is not None
            and state.failed is None
            and state.dropped is not None
            and state.dropped.drop_reason == "lifecycle"
        )
        if terminal_outcomes > 1 and not lifecycle_handoff and not state.conflict_counted:
            state.conflict_counted = True
            self.conflicting_terminal_outcomes += 1
        self._close_if_complete(record.key)

    def _add_handoff(self, record: AuditRecord) -> None:
        self.handoff_records += 1
        reason = record.handoff_reason or (
            "assignment_ended" if record.drop_reason == "lifecycle" else "unknown"
        )
        self.handoff_by_reason[reason] = self.handoff_by_reason.get(reason, 0) + 1
        if not self._valid_key(record):
            return
        flags = self.closed_offsets.get(record.key)
        if flags:
            if not flags & HANDED_OFF_FLAG:
                self.handoff_unique += 1
                if flags & PROCESSED_FLAG:
                    self.lifecycle_handoff_reprocessed += 1
                self.closed_offsets.set(record.key, flags | HANDED_OFF_FLAG)
            return
        closed = self.recent_closed_by_key.get(record.key)
        if closed is not None:
            if not closed.handed_off_seen:
                closed.handed_off_seen = True
                self.handoff_unique += 1
                if closed.processed_seen:
                    self.lifecycle_handoff_reprocessed += 1
            return
        state = self._state(record)
        state.last_seen_ms = record.audit_timestamp_ms
        if self.open_record_ttl_ms is not None:
            self.open_expiry_queue.append((state.last_seen_ms, record.key))
        if state.handed_off is None:
            state.handed_off = record
            self.handoff_unique += 1
            if state.processed is not None:
                self.lifecycle_handoff_reprocessed += 1

    def _add_terminal_to_closed(self, record: AuditRecord, closed: ClosedRecordState) -> None:
        closed.closed_ms = record.audit_timestamp_ms
        if record.record_type == "C":
            if closed.processed_seen:
                self.duplicate_processed += 1
            else:
                had_other_outcome = closed.failed_seen or closed.dropped_seen
                lifecycle_handoff = (
                    closed.dropped_seen
                    and closed.lifecycle_dropped_seen
                    and not closed.failed_seen
                )
                closed.processed_seen = True
                self.processed_unique += 1
                self.timeline.add_processed(record.audit_timestamp_ms)
                if lifecycle_handoff:
                    self.lifecycle_handoff_reprocessed += 1
                elif had_other_outcome:
                    self.conflicting_terminal_outcomes += 1
                    self.unexpected_terminal_outcomes += 1
        elif record.record_type == "F":
            if closed.failed_seen:
                self.duplicate_failed += 1
            else:
                had_other_outcome = closed.processed_seen or closed.dropped_seen
                closed.failed_seen = True
                self.failed_unique += 1
                if had_other_outcome:
                    self.conflicting_terminal_outcomes += 1
                    self.unexpected_terminal_outcomes += 1
        else:
            if closed.dropped_seen:
                self.duplicate_dropped += 1
            else:
                had_other_outcome = closed.processed_seen or closed.failed_seen
                closed.dropped_seen = True
                closed.lifecycle_dropped_seen = record.drop_reason == "lifecycle"
                self.dropped_unique += 1
                self._add_drop_reason(record)
                if had_other_outcome:
                    self.conflicting_terminal_outcomes += 1
                    if closed.processed_seen:
                        self._add_replay_drop(record)
                    else:
                        self.unexpected_terminal_outcomes += 1

    def _add_terminal_to_compact_closed(self, record: AuditRecord, flags: int) -> None:
        outcome_flag = {
            "C": PROCESSED_FLAG,
            "F": FAILED_FLAG,
            "D": DROPPED_FLAG,
        }[record.record_type]
        if record.record_type == "D" and record.drop_reason == "lifecycle":
            outcome_flag |= LIFECYCLE_DROPPED_FLAG
        if flags & outcome_flag:
            if record.record_type == "C":
                self.duplicate_processed += 1
            elif record.record_type == "F":
                self.duplicate_failed += 1
            else:
                self.duplicate_dropped += 1
            return

        if flags & TERMINAL_FLAGS:
            lifecycle_handoff = (
                record.record_type == "C"
                and bool(flags & DROPPED_FLAG)
                and bool(flags & LIFECYCLE_DROPPED_FLAG)
                and not bool(flags & FAILED_FLAG)
            )
            if lifecycle_handoff:
                self.lifecycle_handoff_reprocessed += 1
            else:
                self.conflicting_terminal_outcomes += 1
            if record.record_type == "D" and flags & PROCESSED_FLAG:
                self._add_replay_drop(record)
            elif not lifecycle_handoff:
                self.unexpected_terminal_outcomes += 1
        if record.record_type == "C":
            self.processed_unique += 1
            self.timeline.add_processed(record.audit_timestamp_ms)
        elif record.record_type == "F":
            self.failed_unique += 1
        else:
            self.dropped_unique += 1
            self._add_drop_reason(record)
        self.closed_offsets.set(record.key, flags | outcome_flag)

    def _state(self, record: AuditRecord) -> RecordState:
        state = self.open_by_key.get(record.key)
        if state is None:
            state = RecordState(first_seen_ms=record.audit_timestamp_ms, last_seen_ms=record.audit_timestamp_ms)
            self.open_by_key[record.key] = state
            if self.open_record_ttl_ms is not None:
                self.open_expiry_queue.append((state.last_seen_ms, record.key))
        return state

    def _add_terminal_unique(self, record: AuditRecord, state: RecordState) -> None:
        if state.processed is record or state.failed is record or state.dropped is record:
            if state.processed_count + state.failed_count + state.dropped_count == 1:
                self.terminal_unique += 1
                if record.record_type in {"C", "F"}:
                    self.partition_order.add_partition_order(record)
                    if self.key_order_collector is not None:
                        self.key_order_collector(record)
                    else:
                        self.key_order.add_key_order(record)

    def _add_drop_reason(self, record: AuditRecord) -> None:
        reason = record.drop_reason or "unknown"
        self.dropped_by_reason[reason] = self.dropped_by_reason.get(reason, 0) + 1

    def _add_replay_drop(self, record: AuditRecord) -> None:
        reason = record.drop_reason or "unknown"
        self.replay_dropped_after_processed += 1
        self.replay_dropped_after_processed_by_reason[reason] = (
            self.replay_dropped_after_processed_by_reason.get(reason, 0) + 1
        )

    def _close_if_complete(self, key: RecordKey) -> None:
        state = self.open_by_key.get(key)
        if state is None or not state.is_complete():
            return
        if self.key_fairness is not None and state.published is not None:
            terminal = state.processed or state.failed or state.dropped
            if terminal is not None:
                self.key_fairness.add_terminal_age(state.published, terminal)
        if state.published is not None and state.processed is not None:
            kafka_timestamp_ms = state.published.kafka_timestamp_ms
            if kafka_timestamp_ms is not None:
                latency_ms = state.processed.audit_timestamp_ms - kafka_timestamp_ms
                if latency_ms < 0:
                    self.e2e_invalid_negative += 1
                else:
                    self.e2e_latency.add(latency_ms)
                    if self.scenario_start_ms is None:
                        self.e2e_latency_histogram[latency_ms] = (
                            self.e2e_latency_histogram.get(latency_ms, 0) + 1
                        )
                    self.timeline.add_latency(state.processed.audit_timestamp_ms, latency_ms)
                    if self.latency_limit_ms is not None and latency_ms > self.latency_limit_ms:
                        self.e2e_exceeded += 1
                for latency in self.latency_sla.values():
                    if latency.rule.applies_to(key.topic_id):
                        latency.add_latency(latency_ms)
        del self.open_by_key[key]
        if self.open_record_ttl_ms is None:
            flags = PUBLISHED_FLAG
            if state.processed is not None:
                flags |= PROCESSED_FLAG
            if state.failed is not None:
                flags |= FAILED_FLAG
            if state.dropped is not None:
                flags |= DROPPED_FLAG
                if state.dropped.drop_reason == "lifecycle":
                    flags |= LIFECYCLE_DROPPED_FLAG
            if state.handed_off is not None:
                flags |= HANDED_OFF_FLAG
            self.closed_offsets.set(key, flags)
        else:
            self.recent_closed_by_key[key] = ClosedRecordState(
                closed_ms=state.last_seen_ms,
                processed_seen=state.processed is not None,
                failed_seen=state.failed is not None,
                dropped_seen=state.dropped is not None,
                lifecycle_dropped_seen=(
                    state.dropped is not None and state.dropped.drop_reason == "lifecycle"
                ),
                handed_off_seen=state.handed_off is not None,
            )
            self.recent_closed_expiry_queue.append((state.last_seen_ms, key))

    def _evict_expired(self, cutoff_ms: int) -> None:
        while self.open_expiry_queue and self.open_expiry_queue[0][0] < cutoff_ms:
            last_seen_ms, key = self.open_expiry_queue.popleft()
            state = self.open_by_key.get(key)
            if state is not None and state.last_seen_ms == last_seen_ms:
                self._evict_open_record(key)
        while self.recent_closed_expiry_queue and self.recent_closed_expiry_queue[0][0] < cutoff_ms:
            closed_ms, key = self.recent_closed_expiry_queue.popleft()
            state = self.recent_closed_by_key.get(key)
            if state is not None and state.closed_ms == closed_ms:
                del self.recent_closed_by_key[key]
        self.key_order.evict_before(cutoff_ms)

    def _evict_open_record(self, key: RecordKey) -> None:
        state = self.open_by_key.pop(key)
        if state.published is not None and not state.has_terminal():
            self.missing_terminal += 1
        if state.published is None:
            if state.processed is not None:
                self.processed_without_publish += 1
            if state.failed is not None:
                self.failed_without_publish += 1
            if state.dropped is not None:
                self.dropped_without_publish += 1

    def _valid_key(self, record: AuditRecord) -> bool:
        return record.key.partition >= 0 and record.key.offset >= 0


class AuditAccumulator:
    def __init__(
        self,
        open_record_ttl_ms: int | None,
        scenario_start_ms: int | None = None,
        latency_sla_rules: tuple[LatencySlaRule, ...] = (),
        latency_limits_ms: dict[int, int | float] | None = None,
        cohort_keys: Container[RecordKey] | None = None,
        key_order_spool: ExactKeyOrderSpool | None = None,
    ) -> None:
        self.open_record_ttl_ms = open_record_ttl_ms
        self.scenario_start_ms = scenario_start_ms
        self.latency_sla_rules = latency_sla_rules
        self.latency_limits_ms = latency_limits_ms or {}
        self.owns_key_order_spool = open_record_ttl_ms is None and key_order_spool is None
        self.key_order_spool = (
            key_order_spool or ExactKeyOrderSpool()
            if open_record_ttl_ms is None
            else None
        )
        self.key_order_scope = (
            self.key_order_spool.new_scope()
            if self.key_order_spool is not None
            else None
        )
        self.by_topic = {
            topic_id: self._new_topic_stats(topic_id)
            for topic_id in TOPIC_NAMES
        }
        self.record_count = 0
        self.observed_until_ms: int | None = None
        self.cohort_keys = cohort_keys

    def add(self, record: AuditRecord) -> None:
        if self.cohort_keys is not None and record.key not in self.cohort_keys:
            return
        event_timestamp_ms = max(
            record.audit_timestamp_ms,
            record.kafka_timestamp_ms if record.kafka_timestamp_ms is not None else record.audit_timestamp_ms,
        )
        self.observed_until_ms = (
            event_timestamp_ms
            if self.observed_until_ms is None
            else max(self.observed_until_ms, event_timestamp_ms)
        )
        self.record_count += 1
        topic_stats = self.by_topic.get(record.key.topic_id)
        if topic_stats is None:
            topic_stats = self._new_topic_stats(record.key.topic_id)
            self.by_topic[record.key.topic_id] = topic_stats
        topic_stats.add(record)

    def finish(self) -> None:
        for stats in self.by_topic.values():
            stats.finish()
        if self.owns_key_order_spool and self.key_order_spool is not None:
            self.key_order_spool.finish()

    def _new_topic_stats(self, topic_id: int) -> AuditStats:
        topic_rules = tuple(
            rule for rule in self.latency_sla_rules if rule.applies_to(topic_id)
        )
        stats = AuditStats(
            open_record_ttl_ms=self.open_record_ttl_ms,
            scenario_start_ms=self.scenario_start_ms,
            latency_limit_ms=self.latency_limits_ms.get(topic_id)
            if topic_id in self.latency_limits_ms
            else (topic_rules[0].max_ms if len(topic_rules) == 1 else None),
            latency_sla_rules=topic_rules,
            key_fairness=KeyFairnessStats() if topic_id == 3 else None,
        )
        if self.key_order_spool is not None and self.key_order_scope is not None:
            self.key_order_spool.bind(self.key_order_scope, topic_id, stats.key_order)
            stats.key_order_collector = lambda record, scope=self.key_order_scope: self.key_order_spool.add(
                scope,
                record,
            )
        return stats


@dataclass(frozen=True, slots=True)
class MeasurementWindow:
    name: str
    published_from_ms: int
    published_until_ms: int

    def contains(self, record: AuditRecord) -> bool:
        return self.published_from_ms <= record.audit_timestamp_ms < self.published_until_ms


class PublicationCohort:
    """Index published offsets with compact pages per topic."""

    def __init__(self) -> None:
        self.topics: dict[int, ClosedOffsetStore] = {}

    def add(self, key: RecordKey) -> None:
        store = self.topics.get(key.topic_id)
        if store is None:
            store = self.topics[key.topic_id] = ClosedOffsetStore()
        store.set(key, PUBLISHED_FLAG)

    def __contains__(self, key: RecordKey) -> bool:
        store = self.topics.get(key.topic_id)
        return store is not None and bool(store.get(key))


def open_publication_database(resources: ExitStack) -> sqlite3.Connection:
    directory = Path(resources.enter_context(tempfile.TemporaryDirectory(prefix="ckc-audit-publications-")))
    database = resources.enter_context(closing(sqlite3.connect(directory / "cohorts.sqlite3")))
    database.execute("PRAGMA cache_size = -4096")
    database.execute("PRAGMA mmap_size = 0")
    database.execute("""
        CREATE TABLE publications (
            window_id INTEGER NOT NULL,
            topic_id INTEGER NOT NULL,
            partition_id INTEGER NOT NULL,
            record_offset INTEGER NOT NULL,
            PRIMARY KEY (window_id, topic_id, partition_id, record_offset)
        ) WITHOUT ROWID
    """)
    return database


class DiskPublicationCohort:
    def __init__(self, database: sqlite3.Connection, window_id: int) -> None:
        self.database = database
        self.window_id = window_id

    def add(self, key: RecordKey) -> None:
        self.database.execute("INSERT OR IGNORE INTO publications VALUES (?, ?, ?, ?)", (self.window_id, *key))

    def __contains__(self, key: RecordKey) -> bool:
        return self.database.execute(
            "SELECT 1 FROM publications WHERE window_id = ? AND topic_id = ? AND partition_id = ? AND record_offset = ?",
            (self.window_id, *key),
        ).fetchone() is not None


class MultiWindowAuditAccumulator:
    def __init__(
        self,
        open_record_ttl_ms: int | None,
        windows: tuple[MeasurementWindow, ...],
        scenario_start_ms: int | None = None,
        latency_sla_rules: tuple[LatencySlaRule, ...] = (),
        latency_limits_ms: dict[int, int | float] | None = None,
        *,
        publications: Iterable[AuditRecord],
        resources: ExitStack,
    ) -> None:
        # Determine membership before processing any terminal event so the
        # order in a window is the same as in the original audit stream.
        database = open_publication_database(resources) if open_record_ttl_ms is not None else None
        self.cohorts = tuple(
            DiskPublicationCohort(database, index) if database is not None else PublicationCohort()
            for index in range(len(windows))
        )
        for record in publications:
            if record.key.partition < 0 or record.key.offset < 0:
                continue
            for window, cohort in zip(windows, self.cohorts, strict=True):
                if window.contains(record):
                    cohort.add(record.key)
        if database is not None:
            database.commit()
        self.key_order_spool = ExactKeyOrderSpool() if open_record_ttl_ms is None else None
        self.complete = AuditAccumulator(
            open_record_ttl_ms=open_record_ttl_ms,
            scenario_start_ms=scenario_start_ms,
            latency_sla_rules=latency_sla_rules,
            latency_limits_ms=latency_limits_ms,
            key_order_spool=self.key_order_spool,
        )
        self.windows = tuple(
            (
                window,
                AuditAccumulator(
                    open_record_ttl_ms=open_record_ttl_ms,
                    scenario_start_ms=scenario_start_ms,
                    latency_sla_rules=latency_sla_rules,
                    latency_limits_ms=latency_limits_ms,
                    key_order_spool=self.key_order_spool,
                ),
            )
            for window in windows
        )

    @property
    def record_count(self) -> int:
        return self.complete.record_count

    def add(self, record: AuditRecord) -> None:
        self.complete.add(record)
        for (window, accumulator), cohort in zip(self.windows, self.cohorts, strict=True):
            in_window = window.contains(record) if record.record_type == "P" else record.key in cohort
            if in_window:
                accumulator.add(record)

    def finish(self) -> None:
        self.complete.finish()
        for _, accumulator in self.windows:
            accumulator.finish()
        if self.key_order_spool is not None:
            self.key_order_spool.finish()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Analyze CKC demo audit records stored in archived audit files.")
    parser.add_argument("--input-file", action="append", default=[])
    parser.add_argument("--input-dir")
    parser.add_argument("--glob", default="*.log.gz")
    parser.add_argument("--metadata-file")
    parser.add_argument("--warmup-scale-up-evidence", help="Require successful two-pod warm-up and reconcile forwarded offsets.")
    parser.add_argument(
        "--sla-profile-file",
        help="Resolved JSON SLA profile containing optional latency.rules definitions.",
    )
    parser.add_argument(
        "--latency-limits-file",
        help="Resolved JSON mapping of Kafka topic names to maximum end-to-end latency in milliseconds.",
    )
    parser.add_argument(
        "--open-record-ttl-seconds",
        type=float,
        help="Enable bounded-memory matching by evicting unmatched records after this many seconds. Omit for exact offline matching.",
    )
    parser.add_argument("--require-records", action="store_true")
    parser.add_argument("--published-from-ms", type=int)
    parser.add_argument("--published-until-ms", type=int)
    parser.add_argument(
        "--measurement-windows-file",
        help="JSON list of named publication-cohort windows to calculate beside the complete audit.",
    )
    return parser.parse_args()


def parse_record(value: str) -> AuditRecord:
    parts = value.rstrip("\n").split("|")
    record_type = parts[0] if parts else ""

    if record_type == "P":
        if len(parts) != 7:
            raise ValueError(f"expected 7 publish audit fields, got {len(parts)}: {value!r}")
        _, topic_id, partition, offset, kafka_ts, audit_ts, message_key = parts
        return AuditRecord(
            record_type=record_type,
            key=RecordKey(int(topic_id), int(partition), int(offset)),
            kafka_timestamp_ms=int(kafka_ts),
            audit_timestamp_ms=int(audit_ts),
            message_key=message_key,
        )

    if record_type in {"C", "F", "R"}:
        if len(parts) != 6:
            raise ValueError(f"expected 6 consumer audit fields, got {len(parts)}: {value!r}")
        _, topic_id, partition, offset, audit_ts, message_key = parts
        return AuditRecord(
            record_type=record_type,
            key=RecordKey(int(topic_id), int(partition), int(offset)),
            kafka_timestamp_ms=None,
            audit_timestamp_ms=int(audit_ts),
            message_key=message_key,
        )

    if record_type in {"D", "H"}:
        if len(parts) not in {6, 7}:
            raise ValueError(f"expected 6 or 7 lifecycle audit fields, got {len(parts)}: {value!r}")
        _, topic_id, partition, offset, audit_ts, message_key, *detail = parts
        return AuditRecord(
            record_type=record_type,
            key=RecordKey(int(topic_id), int(partition), int(offset)),
            kafka_timestamp_ms=None,
            audit_timestamp_ms=int(audit_ts),
            message_key=message_key,
            drop_reason=detail[0] if detail and record_type == "D" else None,
            handoff_reason=detail[0] if detail and record_type == "H" else None,
        )

    raise ValueError(f"unexpected audit record type: {record_type}")


def open_text(path: Path) -> TextIO:
    if path.suffix == ".gz":
        return gzip.open(path, "rt", encoding="utf-8")
    return path.open("r", encoding="utf-8")


def add_line(line: str, accumulator: AuditAccumulator | MultiWindowAuditAccumulator) -> None:
    if line.strip() and not line.startswith("S|"):
        accumulator.add(parse_record(line))


def audit_lines(
    inputs: list[tuple[Path, int]], *, phase: str, start_percent: int, end_percent: int,
) -> Iterator[bytes]:
    total_bytes = sum(size for _, size in inputs)
    completed_bytes = 0
    last_percent = start_percent
    file_index = 0

    def progress(percent: int) -> None:
        print(
            f"Audit analyzer progress: phase={phase} files={file_index}/{len(inputs)} {percent}%",
            file=sys.stderr,
            flush=True,
        )

    if start_percent == 0:
        progress(0)
    for file_index, (path, size) in enumerate(inputs, start=1):
        print(f"Reading audit records from {path} (phase={phase}).", file=sys.stderr, flush=True)
        with path.open("rb") as source:
            stream = gzip.GzipFile(fileobj=source, mode="rb") if path.suffix == ".gz" else nullcontext(source)
            with stream as lines:
                for line_number, line in enumerate(lines, start=1):
                    yield line
                    if total_bytes and line_number % 8192 == 0:
                        percent = start_percent + (
                            (end_percent - start_percent) * (completed_bytes + min(source.tell(), size)) // total_bytes
                        )
                        percent = min(percent, end_percent - 1)
                        if percent >= last_percent + 5:
                            progress(percent)
                            last_percent = percent
        completed_bytes += size
        if total_bytes:
            percent = start_percent + (end_percent - start_percent) * completed_bytes // total_bytes
            if last_percent < percent < end_percent:
                progress(percent)
                last_percent = percent
    progress(end_percent)


def list_chunks(input_dir: Path, glob: str) -> list[Path]:
    if not input_dir.is_dir():
        return []
    return sorted(path for path in input_dir.glob(glob) if path.is_file())


def read_publications(inputs: list[tuple[Path, int]]) -> Iterator[AuditRecord]:
    for line in audit_lines(inputs, phase="index", start_percent=0, end_percent=50):
        if line.startswith(b"P|"):
            yield parse_record(line.decode("utf-8"))


def ordering_summary(stats: ProcessingOrderStats) -> dict[str, int]:
    return {
        "out_of_order": stats.out_of_order,
        "processed": stats.out_of_order_processed,
        "failed": stats.out_of_order_failed,
    }


def e2e_histogram(stats: AuditStats) -> dict[int, int]:
    if stats.timeline.latency_samples_by_second:
        return stats.timeline.histogram()
    return stats.e2e_latency_histogram


def stats_summary(
    stats: AuditStats,
    topic_id: int | None = None,
    *,
    include_timeline: bool = True,
    observed_until_second: int | None = None,
) -> dict[str, object]:
    summary: dict[str, object] = {}
    if topic_id is not None:
        summary["topic_id"] = topic_id
    summary.update(
        {
            "published": stats.published_unique,
            "processed": stats.processed_unique,
            "failed": stats.failed_unique,
            "dropped": stats.dropped_unique,
            "dropped_by_reason": stats.dropped_by_reason,
            "retry_attempts": stats.retry_attempt_records,
            "terminal": stats.terminal_unique,
            "missing_terminal": stats.missing_terminal,
            "not_successfully_processed": stats.dropped_unique + stats.failed_unique + stats.missing_terminal,
            "duplicates": {
                "published": stats.duplicate_published,
                "processed": stats.duplicate_processed,
                "failed": stats.duplicate_failed,
                "dropped": stats.duplicate_dropped,
            },
            "without_publish": {
                "processed": stats.processed_without_publish,
                "failed": stats.failed_without_publish,
                "dropped": stats.dropped_without_publish,
            },
            "conflicting_terminal_outcomes": stats.conflicting_terminal_outcomes,
            "replay_dropped_after_processed": stats.replay_dropped_after_processed,
            "replay_dropped_after_processed_by_reason": stats.replay_dropped_after_processed_by_reason,
            "lifecycle_handoff_reprocessed": stats.lifecycle_handoff_reprocessed,
            "handoff_records": stats.handoff_records,
            "handoff_unique": stats.handoff_unique,
            "handoff_by_reason": stats.handoff_by_reason,
            "unexpected_terminal_outcomes": stats.unexpected_terminal_outcomes,
            "ordering": {
                "by_partition": ordering_summary(stats.partition_order),
                "by_key": ordering_summary(stats.key_order),
            },
        }
    )
    if include_timeline:
        summary["timeline"] = stats.timeline.summary(
            stats.latency_limit_ms,
            matching_mode=("bounded_ttl" if stats.open_record_ttl_ms is not None else "exact"),
            observed_until_second=observed_until_second,
        )
    e2e = histogram_distribution_summary(e2e_histogram(stats))
    e2e.update({
        "limit_ms": stats.latency_limit_ms,
        "exceeded": stats.e2e_exceeded,
        "exceeded_percent": (
            round(100 * stats.e2e_exceeded / int(e2e["count"]), 6)
            if e2e["count"]
            else None
        ),
        "invalid_negative_latency": stats.e2e_invalid_negative,
    })
    summary["e2e_latency"] = e2e
    if stats.key_fairness is not None:
        summary["key_fairness"] = stats.key_fairness.summary()
    if stats.latency_sla:
        summary["latency_sla"] = {
            "rules": [latency.summary() for latency in stats.latency_sla.values()]
        }
    return summary


def load_metadata(path_value: str | None) -> dict[str, object]:
    if not path_value:
        return {}
    path = Path(path_value)
    if not path.is_file():
        raise ValueError(f"metadata file was not found: {path}")
    with path.open("r", encoding="utf-8") as file:
        value = json.load(file)
    if not isinstance(value, dict):
        raise ValueError(f"metadata file must contain a JSON object: {path}")
    return value


def scenario_start_ms(metadata: dict[str, object]) -> int | None:
    value = metadata.get("started_at")
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return round(parsed.timestamp() * 1000)


def load_latency_sla_rules(path_value: str | None) -> tuple[LatencySlaRule, ...]:
    if not path_value:
        return ()
    path = Path(path_value)
    if not path.is_file():
        raise ValueError(f"SLA profile file was not found: {path}")
    with path.open("r", encoding="utf-8") as file:
        profile = json.load(file)
    if not isinstance(profile, dict):
        raise ValueError(f"SLA profile must contain a JSON object: {path}")
    latency = profile.get("latency")
    if latency in (None, ""):
        return ()
    if not isinstance(latency, dict) or not isinstance(latency.get("rules"), list):
        raise ValueError(f"SLA profile latency.rules must be a list: {path}")
    topic_ids_by_name = {name: topic_id for topic_id, name in TOPIC_NAMES.items()}
    used_topics: set[str] = set()
    identifiers: set[str] = set()
    rules = []
    for index, value in enumerate(latency["rules"], start=1):
        if not isinstance(value, dict):
            raise ValueError(f"Latency SLA rule {index} must be an object: {path}")
        rule_id = str(value.get("id") or "")
        if not rule_id or rule_id in identifiers:
            raise ValueError(f"Latency SLA rule ids must be non-empty and unique: {path}")
        identifiers.add(rule_id)
        topics_value = value.get("topics")
        if not isinstance(topics_value, list) or not topics_value:
            raise ValueError(f"Latency SLA rule {rule_id!r} must define topics: {path}")
        topics = tuple(str(topic) for topic in topics_value)
        unknown_topics = sorted(set(topics) - set(topic_ids_by_name))
        if unknown_topics:
            raise ValueError(f"Unknown latency SLA topics {unknown_topics}: {path}")
        overlapping_topics = sorted(set(topics) & used_topics)
        if overlapping_topics:
            raise ValueError(f"Latency SLA topics may occur in only one rule; repeated: {overlapping_topics}")
        used_topics.update(topics)
        max_ms = value.get("max_ms")
        allowed_percent = value.get("allowed_exceed_percent")
        if not isinstance(max_ms, int | float) or max_ms < 0:
            raise ValueError(f"Latency SLA rule {rule_id!r} max_ms must be non-negative: {path}")
        if not isinstance(allowed_percent, int | float) or not 0 <= allowed_percent <= 100:
            raise ValueError(
                f"Latency SLA rule {rule_id!r} allowed_exceed_percent must be between 0 and 100: {path}"
            )
        rules.append(
            LatencySlaRule(
                id=rule_id,
                title=str(value.get("title") or rule_id),
                topic_ids=frozenset(topic_ids_by_name[topic] for topic in topics),
                topics=topics,
                max_ms=round(max_ms),
                allowed_exceed_percent=float(allowed_percent),
            )
        )
    return tuple(rules)


def load_latency_limits(path_value: str | None) -> dict[int, int | float]:
    if not path_value:
        return {}
    value = json.loads(Path(path_value).read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError("Latency limits must contain an object")
    topic_ids = {name: identifier for identifier, name in TOPIC_NAMES.items()}
    result: dict[int, int | float] = {}
    for topic, limit in value.items():
        if topic not in topic_ids or not isinstance(limit, int | float) or isinstance(limit, bool) or limit < 0:
            raise ValueError(f"Invalid latency limit for topic {topic!r}")
        result[topic_ids[topic]] = limit
    return result


def load_measurement_windows(path_value: str | None) -> tuple[MeasurementWindow, ...]:
    if not path_value:
        return ()
    path = Path(path_value)
    if not path.is_file():
        raise ValueError(f"Measurement windows file was not found: {path}")
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, list):
        raise ValueError(f"Measurement windows file must contain a JSON list: {path}")
    windows = []
    names: set[str] = set()
    for index, item in enumerate(value, start=1):
        if not isinstance(item, dict):
            raise ValueError(f"Measurement window {index} must be an object: {path}")
        name = str(item.get("name") or "")
        published_from_ms = item.get("published_from_ms")
        published_until_ms = item.get("published_until_ms")
        if not name or name in names:
            raise ValueError(f"Measurement window names must be non-empty and unique: {path}")
        if (
            not isinstance(published_from_ms, int)
            or isinstance(published_from_ms, bool)
            or not isinstance(published_until_ms, int)
            or isinstance(published_until_ms, bool)
            or published_until_ms <= published_from_ms
        ):
            raise ValueError(f"Measurement window {name!r} must define a non-empty interval: {path}")
        names.add(name)
        windows.append(MeasurementWindow(name, published_from_ms, published_until_ms))
    return tuple(windows)


def aggregate_stats(accumulator: AuditAccumulator, excluded_topics: frozenset[int] = frozenset()) -> AuditStats:
    aggregate = AuditStats(
        open_record_ttl_ms=accumulator.open_record_ttl_ms,
        scenario_start_ms=accumulator.scenario_start_ms,
        latency_sla_rules=accumulator.latency_sla_rules,
    )
    scalar_fields = (
        "published_records",
        "processed_records",
        "failed_records",
        "dropped_records",
        "retry_attempt_records",
        "published_unique",
        "processed_unique",
        "failed_unique",
        "dropped_unique",
        "terminal_unique",
        "missing_terminal",
        "duplicate_published",
        "duplicate_processed",
        "duplicate_failed",
        "duplicate_dropped",
        "processed_without_publish",
        "failed_without_publish",
        "dropped_without_publish",
        "conflicting_terminal_outcomes",
        "replay_dropped_after_processed",
        "lifecycle_handoff_reprocessed",
        "handoff_records",
        "handoff_unique",
        "unexpected_terminal_outcomes",
        "e2e_invalid_negative",
    )
    for topic_id, stats in accumulator.by_topic.items():
        if topic_id in excluded_topics:
            continue
        for field_name in scalar_fields:
            setattr(aggregate, field_name, getattr(aggregate, field_name) + getattr(stats, field_name))
        for reason, count in stats.dropped_by_reason.items():
            aggregate.dropped_by_reason[reason] = aggregate.dropped_by_reason.get(reason, 0) + count
        for reason, count in stats.handoff_by_reason.items():
            aggregate.handoff_by_reason[reason] = aggregate.handoff_by_reason.get(reason, 0) + count
        for reason, count in stats.replay_dropped_after_processed_by_reason.items():
            aggregate.replay_dropped_after_processed_by_reason[reason] = (
                aggregate.replay_dropped_after_processed_by_reason.get(reason, 0) + count
            )
        for latency_ms, count in e2e_histogram(stats).items():
            aggregate.e2e_latency_histogram[latency_ms] = (
                aggregate.e2e_latency_histogram.get(latency_ms, 0) + count
            )
        for target, source in (
            (aggregate.partition_order, stats.partition_order),
            (aggregate.key_order, stats.key_order),
        ):
            target.out_of_order += source.out_of_order
            target.out_of_order_processed += source.out_of_order_processed
            target.out_of_order_failed += source.out_of_order_failed
        for rule_id, source in stats.latency_sla.items():
            target = aggregate.latency_sla[rule_id]
            target.processed += source.processed
            target.measured += source.measured
            target.exceeded += source.exceeded
            target.invalid_negative_latency += source.invalid_negative_latency
            if source.max_observed_ms is not None:
                target.max_observed_ms = (
                    source.max_observed_ms
                    if target.max_observed_ms is None
                    else max(target.max_observed_ms, source.max_observed_ms)
                )
    return aggregate


def _observed_until_second(accumulator: AuditAccumulator) -> int | None:
    if accumulator.observed_until_ms is None or accumulator.scenario_start_ms is None:
        return None
    return math.floor((accumulator.observed_until_ms - accumulator.scenario_start_ms) / 1000)


def target_timeline_from_topics(
    topics: dict[str, dict[str, object]],
    *,
    scenario_start_ms: int | None,
    matching_mode: str,
) -> dict[str, object]:
    points_by_second: dict[int, dict[str, int]] = {}
    for topic in topics.values():
        timeline = topic.get("timeline")
        if not isinstance(timeline, dict):
            continue
        for point in timeline.get("points", []):
            second = int(point["second"])
            target = points_by_second.setdefault(second, {"published": 0, "processed": 0})
            target["published"] += int(point.get("published") or 0)
            target["processed"] += int(point.get("processed") or 0)
    if not points_by_second:
        return TimelineStats(scenario_start_ms).summary(None, matching_mode=matching_mode)
    first_second = min(points_by_second)
    last_second = max(points_by_second)
    points = [
        {
            "second": second,
            "published": points_by_second.get(second, {}).get("published", 0),
            "processed": points_by_second.get(second, {}).get("processed", 0),
            "p99_ms": None,
            "p99_samples": 0,
            "p999_ms": None,
            "p999_samples": 0,
        }
        for second in range(first_second, last_second + 1)
    ]
    return {
        "status": "UNAVAILABLE",
        "episode_status": "UNAVAILABLE",
        "threshold_ms": None,
        "computed_p99_seconds": 0,
        "unavailable_p99_seconds": len(points),
        "scenario_start_ms": scenario_start_ms,
        "step_seconds": TIMELINE_STEP_SECONDS,
        "window_seconds": TIMELINE_WINDOW_SECONDS,
        "p99_min_samples": TIMELINE_P99_MIN_SAMPLES,
        "p999_min_samples": TIMELINE_P999_MIN_SAMPLES,
        "matching_mode": matching_mode,
        "p99_scope": "per_topic",
        "points": points,
        "episodes": [],
        "observed_from_second": first_second,
        "observed_until_second": last_second + 1,
    }


def audit_summary(
    accumulator: AuditAccumulator,
    excluded_topics: frozenset[int] = frozenset(),
    *,
    include_timeline: bool = True,
) -> dict[str, object]:
    observed_until_second = _observed_until_second(accumulator)
    diagnostic_topic_ids = frozenset(accumulator.by_topic) - frozenset(TOPIC_NAMES)
    aggregate_excluded_topics = frozenset(excluded_topics) | diagnostic_topic_ids
    topics = {
        TOPIC_NAMES.get(topic_id, f"unknown-topic-{topic_id}"): stats_summary(
            topic_stats,
            topic_id,
            include_timeline=include_timeline,
            observed_until_second=observed_until_second,
        )
        for topic_id, topic_stats in accumulator.by_topic.items()
        if topic_id not in excluded_topics
    }
    application_topics = {
        name: topic for name, topic in topics.items()
        if name in TOPIC_NAMES.values()
    }
    intervals = sorted(
        (episode["start_second"], episode["end_second"])
        for topic in application_topics.values()
        for episode in topic.get("timeline", {}).get("episodes", [])
    )
    target_episodes: list[dict[str, int]] = []
    for start, end in intervals:
        if target_episodes and start <= target_episodes[-1]["end_second"]:
            target_episodes[-1]["end_second"] = max(target_episodes[-1]["end_second"], end)
        else:
            target_episodes.append({"start_second": start, "end_second": end})
    aggregate = aggregate_stats(accumulator, aggregate_excluded_topics)
    aggregate_summary = stats_summary(aggregate, include_timeline=False)
    timeline = target_timeline_from_topics(
        application_topics if include_timeline else {},
        scenario_start_ms=accumulator.scenario_start_ms,
        matching_mode=("bounded_ttl" if accumulator.open_record_ttl_ms is not None else "exact"),
    )
    timeline["episodes"] = [
        {**episode, "duration_seconds": episode["end_second"] - episode["start_second"]}
        for episode in target_episodes
    ]
    evaluated_topics = [
        topic for topic in application_topics.values()
        if topic.get("timeline", {}).get("status") in {"AVAILABLE", "INCOMPLETE"}
    ]
    unavailable_topics = [
        name for name, topic in application_topics.items()
        if topic.get("timeline", {}).get("status") == "UNAVAILABLE"
    ]
    if not evaluated_topics:
        timeline["status"] = "UNAVAILABLE"
        timeline["episode_status"] = "UNAVAILABLE"
    elif unavailable_topics:
        timeline["status"] = "PARTIAL"
        timeline["episode_status"] = "HAS_EPISODES" if target_episodes else "NO_EPISODES"
    elif any(topic["timeline"]["status"] == "INCOMPLETE" for topic in evaluated_topics):
        timeline["status"] = "INCOMPLETE"
        timeline["episode_status"] = "HAS_EPISODES" if target_episodes else "NO_EPISODES"
    else:
        timeline["status"] = "AVAILABLE"
        timeline["episode_status"] = "HAS_EPISODES" if target_episodes else "NO_EPISODES"
    timeline["evaluated_topics"] = len(evaluated_topics)
    timeline["unavailable_topics"] = unavailable_topics
    timeline["diagnostic_topics"] = [
        TOPIC_NAMES.get(topic_id, f"unknown-topic-{topic_id}")
        for topic_id in sorted(diagnostic_topic_ids)
    ]
    return {
        "records_read": accumulator.record_count,
        "delivery_matching": {
            "mode": "bounded_ttl" if accumulator.open_record_ttl_ms is not None else "exact",
            "open_record_ttl_seconds": (
                round(accumulator.open_record_ttl_ms / 1000, 3)
                if accumulator.open_record_ttl_ms is not None
                else None
            ),
        },
        "totals": aggregate_summary,
        "topics": topics,
        "timeline": timeline,
    }


def clipped_timeline(
    timeline: dict[str, object],
    window: MeasurementWindow,
    scenario_start_ms: int | None,
) -> dict[str, object]:
    """Project the canonical completion timeline onto a publication window."""
    if scenario_start_ms is None:
        return {
            "status": "UNAVAILABLE",
            "episode_status": "UNAVAILABLE",
            "threshold_ms": timeline.get("threshold_ms"),
            "computed_p99_seconds": 0,
            "unavailable_p99_seconds": 0,
            "matching_mode": timeline.get("matching_mode"),
            "source": "full_target_completion_timeline",
            "window_start_second": None,
            "window_end_second": None,
            "observed_from_second": None,
            "observed_until_second": None,
            "points": [],
            "episodes": [],
        }
    start_second = (window.published_from_ms - scenario_start_ms) / 1000
    end_second = (window.published_until_ms - scenario_start_ms) / 1000
    observed_start = timeline.get("observed_from_second")
    observed_end = timeline.get("observed_until_second")
    if observed_start is not None and observed_end is not None:
        observed_start = max(observed_start, start_second)
        observed_end = min(observed_end, end_second)
        if observed_start >= observed_end:
            observed_start = observed_end = None

    def overlaps(point: dict[str, object], start: float, end: float) -> bool:
        second = point["second"]
        return second < end and second + 1 > start

    points = [
        point for point in timeline.get("points", [])
        if observed_start is not None and observed_end is not None
        and overlaps(point, observed_start, observed_end)
    ]
    episodes: list[dict[str, object]] = []
    for episode in timeline.get("episodes", []):
        start = max(float(episode["start_second"]), start_second)
        end = min(float(episode["end_second"]), end_second)
        if end <= start:
            continue
        clipped = dict(episode)
        if "peak_p99_ms" in episode:
            episode_points = [point for point in points if overlaps(point, start, end)]
            for percentile in ("p99", "p999"):
                value_key = f"{percentile}_ms"
                samples_key = f"{percentile}_samples"
                peak = max(
                    (point for point in episode_points if point.get(value_key) is not None),
                    key=lambda point: point[value_key],
                    default={},
                )
                clipped[f"peak_{value_key}"] = peak.get(value_key)
                clipped[f"peak_{samples_key}"] = peak.get(samples_key)
        clipped.update({
            "start_second": int(start) if start.is_integer() else start,
            "end_second": int(end) if end.is_integer() else end,
            "duration_seconds": end - start,
        })
        episodes.append(clipped)
    result = {
        key: value
        for key, value in timeline.items()
        if key not in {"points", "episodes", "observed_from_second", "observed_until_second"}
    }
    result.update({
        "source": "full_target_completion_timeline",
        "window_start_second": start_second,
        "window_end_second": end_second,
        "points": points,
        "episodes": episodes,
        "observed_from_second": observed_start,
        "observed_until_second": observed_end,
    })
    computed_p99_seconds = 0
    unavailable_p99_seconds = 0
    if observed_start is not None and observed_end is not None:
        for point in points:
            second = point["second"]
            duration = min(second + 1, observed_end) - max(second, observed_start)
            if point.get("p99_ms") is None:
                unavailable_p99_seconds += duration
            else:
                computed_p99_seconds += duration
    threshold_ms = result.get("threshold_ms")
    matching_mode = result.get("matching_mode")
    if result.get("p99_scope") == "per_topic":
        result["status"] = timeline.get("status", "UNAVAILABLE")
        result["episode_status"] = "HAS_EPISODES" if episodes else "NO_EPISODES"
    elif threshold_ms is None or computed_p99_seconds == 0:
        result["status"] = "UNAVAILABLE"
        result["episode_status"] = "UNAVAILABLE"
    elif matching_mode != "exact":
        result["status"] = "INCOMPLETE"
        result["episode_status"] = "HAS_EPISODES" if episodes else "NO_EPISODES"
    else:
        result["status"] = "AVAILABLE"
        result["episode_status"] = "HAS_EPISODES" if episodes else "NO_EPISODES"
    # Audit window bounds have millisecond precision.
    result["computed_p99_seconds"] = round(computed_p99_seconds, 3)
    result["unavailable_p99_seconds"] = round(unavailable_p99_seconds, 3)
    return result


def summary_document(
    accumulator: AuditAccumulator | MultiWindowAuditAccumulator,
    metadata: dict[str, object],
    excluded_topics: frozenset[int] = frozenset(),
) -> dict[str, object]:
    if isinstance(accumulator, MultiWindowAuditAccumulator):
        audit = audit_summary(accumulator.complete, excluded_topics)
        audit["measurement_windows"] = []
        for window, window_accumulator in accumulator.windows:
            window_audit = audit_summary(
                window_accumulator,
                excluded_topics,
                include_timeline=False,
            )
            window_audit["timeline"] = clipped_timeline(
                audit["timeline"], window, accumulator.complete.scenario_start_ms
            )
            window_audit["timeline"]["episode_source"] = "full_target_completion_timeline"
            window_topic_timelines: dict[str, dict[str, object]] = {}
            for topic_name, topic_summary in window_audit["topics"].items():
                full_topic = audit["topics"].get(topic_name)
                if isinstance(full_topic, dict) and isinstance(full_topic.get("timeline"), dict):
                    topic_timeline = clipped_timeline(
                        full_topic["timeline"], window, accumulator.complete.scenario_start_ms
                    )
                    topic_summary["episode_intersections"] = topic_timeline["episodes"]
                    if topic_name in TOPIC_NAMES.values():
                        window_topic_timelines[topic_name] = topic_timeline
            evaluated_window_topics = [
                topic for topic in window_topic_timelines.values()
                if topic["status"] in {"AVAILABLE", "INCOMPLETE"}
            ]
            unavailable_window_topics = [
                name for name, topic in window_topic_timelines.items()
                if topic["status"] == "UNAVAILABLE"
            ]
            window_audit["timeline"]["coverage_by_topic"] = {
                name: {
                    "status": topic["status"],
                    "computed_p99_seconds": topic["computed_p99_seconds"],
                    "unavailable_p99_seconds": topic["unavailable_p99_seconds"],
                }
                for name, topic in window_topic_timelines.items()
            }
            if not evaluated_window_topics:
                window_audit["timeline"]["status"] = "UNAVAILABLE"
                window_audit["timeline"]["episode_status"] = "UNAVAILABLE"
            elif unavailable_window_topics:
                window_audit["timeline"]["status"] = "PARTIAL"
                window_audit["timeline"]["episode_status"] = (
                    "HAS_EPISODES" if window_audit["timeline"]["episodes"] else "NO_EPISODES"
                )
            elif any(topic["status"] == "INCOMPLETE" for topic in evaluated_window_topics):
                window_audit["timeline"]["status"] = "INCOMPLETE"
                window_audit["timeline"]["episode_status"] = (
                    "HAS_EPISODES" if window_audit["timeline"]["episodes"] else "NO_EPISODES"
                )
            else:
                window_audit["timeline"]["status"] = "AVAILABLE"
                window_audit["timeline"]["episode_status"] = (
                    "HAS_EPISODES" if window_audit["timeline"]["episodes"] else "NO_EPISODES"
                )
            window_audit["timeline"]["evaluated_topics"] = len(evaluated_window_topics)
            window_audit["timeline"]["unavailable_topics"] = unavailable_window_topics
            audit["measurement_windows"].append({
                "name": window.name,
                "published_from_ms": window.published_from_ms,
                "published_until_ms": window.published_until_ms,
                **window_audit,
            })
    else:
        audit = audit_summary(accumulator, excluded_topics)
    document: dict[str, object] = {"audit": audit}
    if metadata:
        document = {"test": metadata, **document}
    return document


def qualify_warmup_delivery(
    evidence: dict,
    run_id: str,
    input_files: list[str],
    totals: dict,
    mappings: dict[str, tuple[str, str, int, int]],
) -> dict:
    if evidence.get("status") != "passed":
        raise ValueError(evidence.get("error") or "Warm-up scale-up evidence did not pass")
    if not run_id or evidence.get("runId") != run_id:
        raise ValueError("Warm-up scale-up evidence belongs to a different run")
    if (
        totals["missing_terminal"] or totals["failed"] or totals["conflicting_terminal_outcomes"]
        or any(totals["duplicates"].values()) or any(totals["without_publish"].values())
    ):
        raise ValueError(
            f"Source delivery failed: missing_terminal={totals['missing_terminal']}, failed={totals['failed']}, "
            f"duplicates={totals['duplicates']}, without_publish={totals['without_publish']}, "
            f"conflicting_terminal_outcomes={totals['conflicting_terminal_outcomes']}"
        )

    scale_at_ms = int(datetime.fromisoformat(evidence["scaleAt"].replace("Z", "+00:00")).timestamp() * 1000)
    offsets = evidence["offsets"]
    pairs: dict[RecordKey, RecordKey] = {}
    destinations: set[RecordKey] = set()
    destination_topic_ids = {mapping[3] for mapping in mappings.values()}
    by_participant: dict[str, int] = {}
    for participant, (_, _, source_id, destination_id) in mappings.items():
        records = offsets.get(participant)
        if not records:
            raise ValueError(f"No forwarded offsets for {participant}")
        for pair in records:
            source = RecordKey(source_id, *pair["source"])
            destination = RecordKey(destination_id, *pair["destination"])
            if source in pairs or destination in destinations:
                raise ValueError(f"Repeated forwarding coordinates for {participant}: {source} to {destination}")
            pairs[source] = destination
            destinations.add(destination)
        by_participant[participant] = len(records)

    donor_processed_before_scale: Counter[int] = Counter()
    matching: dict[RecordKey, list[tuple[str, str]]] = {key: [] for key in pairs.keys() | destinations}
    for path in input_files:
        with open_text(Path(path)) as lines:
            for line in lines:
                if not line.strip() or line.startswith("S|"):
                    continue
                record = parse_record(line)
                if record.record_type not in {"P", "C", "D", "F"}:
                    continue
                if record.key in matching:
                    matching[record.key].append((record.record_type, record.message_key))
                elif record.key.topic_id in destination_topic_ids:
                    raise ValueError(f"Warm-up audit entry has no matching forwarding event: {record.key}")
                if record.record_type == "C" and record.audit_timestamp_ms < scale_at_ms:
                    donor_processed_before_scale[record.key.topic_id] += 1

    for source, destination in pairs.items():
        destination_rows = matching[destination]
        if len(destination_rows) == 1:
            terminal, key = destination_rows[0]
            if terminal == "C" and sorted(matching[source]) == [("C", key), ("P", key)]:
                continue
        raise ValueError(
            f"Forwarding audit mismatch for {source} to {destination}: "
            f"source={matching[source]}, destination={destination_rows}"
        )
    for participant, (_, _, source_id, _) in mappings.items():
        if not donor_processed_before_scale[source_id]:
            raise ValueError(f"No main records processed before scale-up for {participant}")

    return {
        "status": "passed",
        "session": evidence["session"],
        "donor": evidence["donor"]["pod"],
        "recipient": evidence["recipient"]["pod"],
        "processed_by_participant": by_participant,
    }


def yaml_scalar(value: object) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if value is None:
        return "null"
    if isinstance(value, int | float):
        return str(value)
    text = str(value)
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def print_yaml(value: object, indent: int = 0) -> None:
    prefix = " " * indent
    if isinstance(value, dict):
        for key, nested in value.items():
            if isinstance(nested, dict):
                print(f"{prefix}{key}:")
                print_yaml(nested, indent + 2)
            elif isinstance(nested, list):
                if nested:
                    print(f"{prefix}{key}:")
                    print_yaml(nested, indent + 2)
                else:
                    print(f"{prefix}{key}: []")
            else:
                print(f"{prefix}{key}: {yaml_scalar(nested)}")
    elif isinstance(value, list):
        for item in value:
            if isinstance(item, dict):
                keys = list(item)
                if not keys:
                    print(f"{prefix}- {{}}")
                    continue
                first_key = keys[0]
                first_value = item[first_key]
                if isinstance(first_value, (dict, list)):
                    print(f"{prefix}- {first_key}:")
                    print_yaml(first_value, indent + 4)
                else:
                    print(f"{prefix}- {first_key}: {yaml_scalar(first_value)}")
                for key in keys[1:]:
                    nested = item[key]
                    if isinstance(nested, (dict, list)):
                        print(f"{prefix}  {key}:")
                        print_yaml(nested, indent + 4)
                    else:
                        print(f"{prefix}  {key}: {yaml_scalar(nested)}")
            elif isinstance(item, list):
                print(f"{prefix}-")
                print_yaml(item, indent + 2)
            else:
                print(f"{prefix}- {yaml_scalar(item)}")
    else:
        print(f"{prefix}{yaml_scalar(value)}")


def main() -> int:
    args = parse_args()
    if not args.input_file and not args.input_dir:
        raise ValueError("at least one --input-file or --input-dir is required")
    if args.open_record_ttl_seconds is not None and args.open_record_ttl_seconds <= 0:
        raise ValueError("--open-record-ttl-seconds must be positive")
    if (args.published_from_ms is None) != (args.published_until_ms is None) or (
        args.published_from_ms is not None and args.published_until_ms <= args.published_from_ms
    ):
        raise ValueError("--published-from-ms and --published-until-ms must define a non-empty interval")
    if args.measurement_windows_file and args.published_from_ms is not None:
        raise ValueError("--measurement-windows-file cannot be combined with --published-from-ms")

    open_record_ttl_ms = (
        round(args.open_record_ttl_seconds * 1000)
        if args.open_record_ttl_seconds is not None
        else None
    )
    latency_sla_rules = load_latency_sla_rules(args.sla_profile_file)
    latency_limits_ms = load_latency_limits(args.latency_limits_file)
    measurement_windows = load_measurement_windows(args.measurement_windows_file)
    metadata = load_metadata(args.metadata_file)
    timeline_start_ms = scenario_start_ms(metadata)
    paths = [Path(value) for value in args.input_file]
    if args.input_dir:
        paths.extend(list_chunks(Path(args.input_dir), args.glob))
    inputs = []
    for path in paths:
        if not path.is_file():
            raise ValueError(f"audit input file was not found: {path}")
        inputs.append((path, path.stat().st_size))
    has_index = bool(measurement_windows) or args.published_from_ms is not None
    with ExitStack() as resources:
        accumulator: AuditAccumulator | MultiWindowAuditAccumulator
        if measurement_windows:
            accumulator = MultiWindowAuditAccumulator(
                open_record_ttl_ms=open_record_ttl_ms,
                windows=measurement_windows,
                scenario_start_ms=timeline_start_ms,
                latency_sla_rules=latency_sla_rules,
                latency_limits_ms=latency_limits_ms,
                publications=read_publications(inputs),
                resources=resources,
            )
        else:
            cohort_keys = None
            if args.published_from_ms is not None:
                database = open_publication_database(resources) if open_record_ttl_ms is not None else None
                cohort_keys = DiskPublicationCohort(database, 0) if database is not None else set()
                for record in read_publications(inputs):
                    if args.published_from_ms <= record.audit_timestamp_ms < args.published_until_ms:
                        cohort_keys.add(record.key)
                if database is not None:
                    database.commit()
            accumulator = AuditAccumulator(
                open_record_ttl_ms=open_record_ttl_ms,
                scenario_start_ms=timeline_start_ms,
                latency_sla_rules=latency_sla_rules,
                latency_limits_ms=latency_limits_ms,
                cohort_keys=cohort_keys,
            )
        for line in audit_lines(inputs, phase="analysis", start_percent=50 if has_index else 0, end_percent=100):
            add_line(line.decode("utf-8"), accumulator)
        accumulator.finish()

    print(f"Read {accumulator.record_count} audit records.", file=sys.stderr, flush=True)
    if args.require_records and accumulator.record_count == 0:
        raise ValueError("no audit records were read")

    if not args.warmup_scale_up_evidence:
        print_yaml(summary_document(accumulator, metadata))
        return 0

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from experiment_orchestration.warmup_scale_up import FAILED_EXIT_CODE, MAPPINGS

    excluded_topics = frozenset(mapping[3] for mapping in MAPPINGS.values())
    document = summary_document(accumulator, metadata, excluded_topics)
    try:
        evidence = json.loads(Path(args.warmup_scale_up_evidence).read_text(encoding="utf-8"))
        qualification = qualify_warmup_delivery(evidence, metadata.get("run_id", ""), args.input_file, document["audit"]["totals"], MAPPINGS)
    except (OSError, ValueError, KeyError, TypeError) as error:
        qualification = {"status": "failed", "error": str(error)}
        print(f"Warm-up scale-up qualification failed: {error}", file=sys.stderr, flush=True)
    document["audit"]["warmup_scale_up"] = qualification
    print_yaml(document)
    return 0 if qualification["status"] == "passed" else FAILED_EXIT_CODE


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        print(f"audit analysis failed: {error}", file=sys.stderr)
        raise
