from __future__ import annotations

import importlib.util
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT.parent / "shared"))

from result_bundle.finalize import build_diagnostics

HELPER = ROOT / "assets/helpers/collect-hpa-events.py"
SPEC = importlib.util.spec_from_file_location("collect_hpa_events", HELPER)
collector = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(collector)


class CollectHpaEventsTest(unittest.TestCase):
    def test_preserve_target_events_and_updates_in_evidence_bundle(self):
        old = {
            "metadata": {"uid": "old", "resourceVersion": "1", "creationTimestamp": "2026-12-20T10:00:00Z"},
        }
        rescale = {
            "metadata": {"uid": "current", "resourceVersion": "2", "creationTimestamp": "2026-12-20T11:00:00Z"},
            "reason": "SuccessfulRescale",
            "message": "New size: 6; reason: external metric s1-prometheus above target",
        }
        repeated = {
            **rescale, "metadata": {**rescale["metadata"], "resourceVersion": "3"},
            "series": {"lastObservedTime": "2026-12-20T11:00:15Z", "count": 2},
        }
        started_at = collector.parse_time("2026-12-20T10:59:59Z")
        seen = {}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            artifact = root / "runs/run-a/diagnostics/hpa-events.jsonl"
            artifact.parent.mkdir(parents=True)
            with artifact.open("w", encoding="utf-8") as output:
                collector.write_events([old, rescale], started_at, seen, output)
                collector.write_events([old, rescale], started_at, seen, output)
                collector.write_events([repeated], started_at, seen, output)
            build_diagnostics(root, root / "evidence", {})
            packaged = root / "evidence/targets/run-a/hpa-events.jsonl"
            self.assertEqual([rescale, repeated], [
                json.loads(line) for line in packaged.read_text(encoding="utf-8").splitlines()
            ])
