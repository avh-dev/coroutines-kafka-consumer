from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass
class CriterionResult:
    id: str
    title: str
    source: str
    observed: Any
    operator: str
    threshold: Any
    unit: str
    status: str
    detail: str = ""


@dataclass
class LatencySlaResult:
    id: str
    title: str
    topics: list[str]
    max_ms: int
    allowed_exceed_percent: float
    processed: int
    measured: int
    unmeasured: int
    within_sla: int
    exceeded: int
    exceeded_percent: float | None
    max_observed_ms: int | None
    invalid_negative_latency: int
    status: str


@dataclass
class TargetReport:
    name: str
    run_id: str
    run_dir: str
    execution_status: str
    delivery_evaluation_status: str
    latency_evaluation_status: str
    evaluation_status: str
    started_at: str
    ended_at: str
    duration_seconds: float | None
    configuration: dict[str, Any]
    test_definition: dict[str, Any]
    delivery: dict[str, Any]
    window_delivery: dict[str, Any]
    topic_evidence: dict[str, Any]
    window_topic_evidence: dict[str, Any]
    measurements: dict[str, float | None]
    window_measurements: dict[str, float | None]
    measurement_windows: list[dict[str, Any]]
    thread_stats: dict[str, Any]
    packet_captures: dict[str, Any]
    pcap_analysis: dict[str, Any]
    network_counters: dict[str, Any]
    time_series: dict[str, list[dict[str, float]]]
    audit_timeline: dict[str, Any] = field(default_factory=dict)
    audit_collection: dict[str, Any] = field(default_factory=dict)
    resource_windows: list[dict[str, Any]] = field(default_factory=list)
    full_target_budget: dict[str, Any] = field(default_factory=dict)
    warmup: dict[str, Any] = field(default_factory=dict)
    events: list[dict[str, Any]] = field(default_factory=list)
    criteria: list[CriterionResult] = field(default_factory=list)
    latency_sla: list[LatencySlaResult] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    provenance: dict[str, Any] = field(default_factory=dict)
    autoscaling_evidence: dict[str, Any] = field(default_factory=dict)


@dataclass
class ExperimentReport:
    schema_version: int
    generated_at: str
    experiment_set_id: str
    name: str
    description: str
    execution_status: str
    evaluation_status: str
    started_at: str
    ended_at: str
    duration_seconds: float | None
    environment: dict[str, Any]
    test_definition: dict[str, Any]
    sla_profile: dict[str, Any] | None
    targets: list[TargetReport]
    cost_evidence: dict[str, Any] = field(default_factory=dict)
    environment_topologies: list[dict[str, Any]] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    provenance: dict[str, Any] = field(default_factory=dict)
    full_name: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, model: dict[str, Any]) -> ExperimentReport:
        targets = []
        for target in model["targets"]:
            targets.append(TargetReport(**{
                **target,
                "criteria": [CriterionResult(**item) for item in target.get("criteria", [])],
                "latency_sla": [LatencySlaResult(**item) for item in target.get("latency_sla", [])],
            }))
        return cls(**{**model, "targets": targets})
