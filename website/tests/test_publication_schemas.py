"""Contract checks for the synthetic publications. No lab or downloads required."""

import json
import unittest
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator

WEBSITE = Path(__file__).resolve().parents[1]
EXAMPLES = WEBSITE / "examples" / "publications"
LOCAL = EXAMPLES / "consumer-scaling-20261215"


def validator(name):
    schema = json.loads((WEBSITE / "schemas" / f"{name}.schema.json").read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=Draft202012Validator.FORMAT_CHECKER)


class PublicationSchemasTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.editorial = validator("experiment")
        cls.technical = validator("artifacts")

    def test_examples(self):
        environments = set()
        for directory in EXAMPLES.iterdir():
            with self.subTest(publication=directory.name):
                article = yaml.safe_load((directory / "experiment.yaml").read_text(encoding="utf-8"))
                run = json.loads((directory / "artifacts.json").read_text(encoding="utf-8"))
                self.editorial.validate(article)
                self.technical.validate(run)
                self.assertEqual(directory.name, article["publication_id"])
                self.assertGreaterEqual(article["publication_date"], run["run_date"])
                self.assertTrue((directory / "analysis.md").read_text(encoding="utf-8").strip())
                if (directory / "report").exists():
                    self.assertTrue((directory / "report/report.md").read_text(encoding="utf-8").strip())
                environments.add(run["environment"])
        self.assertEqual(environments, {"internal-lab", "aws"})

    def test_invalid_editorial_fields(self):
        article = yaml.safe_load((LOCAL / "experiment.yaml").read_text(encoding="utf-8"))
        for field, invalid in [
            ("schema_version", 2),
            ("publication_id", "../outside"),
            ("publication_id", "trailing-newline\n"),
            ("publication_date", "2026-02-29"),
            ("summary", "  "),
            ("tags", ["CPU", "CPU"]),
            ("key_findings", []),
            ("experiment_set_id", "duplicate-run-data"),
        ]:
            with self.subTest(field=field):
                self.assertFalse(self.editorial.is_valid({**article, field: invalid}))

    def test_complete_target_workload_override(self):
        run = json.loads((LOCAL / "artifacts.json").read_text(encoding="utf-8"))
        run["targets"][1]["workload"] = {
            "base_tps": 6000,
            "phases": [
                {"duration_seconds": 1200, "start_percent": 0, "end_percent": 100},
                {"duration_seconds": 600, "start_percent": 100, "end_percent": 100},
            ],
        }
        self.technical.validate(run)

        workloads = [target.get("workload", run["workload"]) for target in run["targets"]]
        self.assertEqual([load["base_tps"] for load in workloads], [8000, 6000])
        durations = [sum(phase["duration_seconds"] for phase in load["phases"]) for load in workloads]
        self.assertEqual(durations, [35 * 60, 30 * 60])

    def test_invalid_run_fields(self):
        run = json.loads((LOCAL / "artifacts.json").read_text(encoding="utf-8"))
        target = run["targets"][0]
        for field, invalid in [
            ("schema_version", 2),
            ("experiment_set_id", ""),
            ("run_date", "2026-13-01"),
            ("environment", "unknown"),
            ("source_revision", "main"),
            ("source_revision", "a" * 40 + "\n"),
            ("workload", {"base_tps": 8000, "phases": []}),
            ("targets", []),
            ("targets", [{"name": "missing-run-id"}]),
            ("targets", [{**target, "workload": {"base_tps": 42}}]),
            ("artifacts", {"evidence": None}),
        ]:
            with self.subTest(field=field, value=invalid):
                self.assertFalse(self.technical.is_valid({**run, field: invalid}))

    def test_unavailable_or_complete_download(self):
        run = json.loads((LOCAL / "artifacts.json").read_text(encoding="utf-8"))
        archive = run["artifacts"]["evidence"]
        run["artifacts"] = {"evidence": None, "audit": None}
        self.technical.validate(run)
        for invalid in [
            {},
            {**archive, "url": "http://example.org/archive.tar.gz"},
            {**archive, "url": "https://./archive.tar.gz"},
            {**archive, "url": "https://example.org/archive.tar.gz?token=temporary"},
            {**archive, "size_bytes": 0},
            {**archive, "sha256": "z" * 64},
            {**archive, "sha256": "0" * 63},
            {**archive, "sha256": "0" * 64 + "\n"},
        ]:
            with self.subTest(archive=invalid):
                run["artifacts"]["evidence"] = invalid
                self.assertFalse(self.technical.is_valid(run))
