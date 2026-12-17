"""Offline publication discovery, validation and page generation."""

import json
import shutil
import tempfile
import unittest
from pathlib import Path

import yaml

from website.scripts.prepare_docs import prepare
from website.scripts.publications import PublicationError
from website.scripts.registry import generate

EXAMPLES = Path(__file__).resolve().parents[1] / "examples/publications"
LOCAL = "consumer-scaling-20261215"
AWS = "aws-warmup-20261206"


def update(path, **fields):
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    data.update(fields)
    text = json.dumps(data) if path.suffix == ".json" else yaml.safe_dump(data)
    path.write_text(text, encoding="utf-8")


class RegistryTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.source = Path(tmp.name) / "docs"
        self.root = self.source / "experiments"
        self.stage = Path(tmp.name) / "stage"

    def add(self, example=LOCAL, slug=None):
        directory = self.root / (slug or example)
        shutil.copytree(EXAMPLES / example, directory)
        if slug:
            update(directory / "experiment.yaml", publication_id=slug)
        return directory

    def index(self):
        self.files = generate(self.root)
        return json.loads(self.files[Path("experiments.json")])

    def test_empty_registry_ignores_legacy_directory(self):
        (self.source / "Experiments").mkdir(parents=True)
        for root_exists in (False, True):
            if root_exists:
                self.root.mkdir()
            self.assertEqual(self.index(), {
                "schema_version": 1, "publications": [], "categories": [], "tags": [],
            })
            self.assertIn("No runs", self.files[Path("experiments/index.md")])

    def test_single_publication_with_report_and_checksums(self):
        self.add()
        record, = self.index()["publications"]
        folder = Path("experiments") / LOCAL
        self.assertEqual(record["url"], f"/{folder}/")
        self.assertEqual(record["report_url"], f"/{folder}/report/")
        self.assertEqual(record["target_count"], 2)
        self.assertEqual(record["duration_label"], "35 min × 2 targets")
        self.assertEqual(record["environment_label"], "Bare Metal")
        self.assertIn(f'href="{LOCAL}/"', self.files[Path("experiments/index.md")])
        self.assertIn("Detailed report", self.files[folder / "index.md"])
        self.assertIn("Peak replicas", self.files[folder / "report/index.md"])
        for kind, archive in record["artifacts"].items():
            checksum = folder / f"{kind}.sha256"
            self.assertEqual(archive["checksum_url"], f"/{checksum}")
            filename = archive["url"].split("/")[-1]
            self.assertEqual(self.files[checksum], f"{archive['sha256']}  {filename}\n")
        self.assertEqual(record["artifacts"]["evidence"]["display_size"], "22.0 MiB")

    def test_catalog_groups_cards_and_keeps_materials_in_static_html(self):
        self.add(AWS)
        self.add("scaling-on-aws-20261210")
        self.add()
        page = generate(self.root)[Path("experiments/index.md")]
        self.assertEqual(page.count('class="run-group"'), 2)
        self.assertEqual(page.count('class="run-card"'), 3)
        self.assertLess(page.index(f'href="{LOCAL}/"'), page.index('href="scaling-on-aws-20261210/"'))
        self.assertLess(page.index('href="scaling-on-aws-20261210/"'), page.index(f'href="{AWS}/"'))
        self.assertIn("Dec 16, 2026", page)
        self.assertIn("6 → 4", page)
        self.assertIn(f'href="{LOCAL}/report/"', page)
        self.assertIn(f'href="{LOCAL}/audit.sha256"', page)
        self.assertIn('data-copy="20261215T123800Z"', page)
        self.assertIn("Report unavailable", page)
        self.assertNotIn(f'href="{AWS}/report/"', page)
        self.assertNotIn(f'href="{AWS}/audit.sha256"', page)

    def test_preview_has_separate_pages_index_and_downloads(self):
        prepare(self.source, self.stage, preview=True)
        preview = self.stage / "preview"
        samples = json.loads((preview / "experiments.json").read_text())["publications"]
        self.assertTrue(samples)
        for sample in samples:
            urls = [sample["url"], sample["report_url"]]
            urls.extend(a["checksum_url"] for a in sample["artifacts"].values() if a)
            for url in filter(None, urls):
                self.assertTrue(url.startswith("/preview/experiments/"))
                path = self.stage / url.lstrip("/")
                if url.endswith("/"):
                    path /= "index.md"
                    self.assertIn("search: {exclude: true}", path.read_text())
                self.assertTrue(path.is_file())
        self.assertEqual(json.loads((self.stage / "experiments.json").read_text())["publications"], [])
        prepare(self.source, self.stage)
        self.assertFalse((preview / "experiments.json").exists())
        self.assertFalse((preview / "experiments").exists())

    def test_sorted_registry_and_repeat_runs(self):
        self.add(AWS)
        self.add()
        rerun = self.add(slug="another-run")
        update(rerun / "experiment.yaml", tags=["CPU", "New"], publication_date="2026-12-17")
        update(rerun / "artifacts.json", experiment_set_id="second", run_date="2026-12-17",
               targets=[{"name": "HPA", "target_run_id": "second-hpa"}])
        index = self.index()
        self.assertEqual(index["categories"], ["Autoscaling", "Warm-up"])
        self.assertEqual(index["tags"], ["CPU", "Kubernetes", "New", "Thread Stats"])
        records = index["publications"]
        self.assertEqual([r["publication_id"] for r in records], ["another-run", LOCAL, AWS])
        self.assertEqual([r["related_publications"] for r in records], [[LOCAL], ["another-run"], []])
        self.assertEqual(self.files, generate(self.root))

    def test_missing_audit_and_report(self):
        self.add(AWS)
        record, = self.index()["publications"]
        self.assertIsNone(record["report_url"])
        self.assertIsNone(record["artifacts"]["audit"])
        folder = Path("experiments") / AWS
        self.assertNotIn(folder / "audit.sha256", self.files)
        self.assertNotIn(folder / "report/index.md", self.files)
        self.assertNotIn("audit.sha256", self.files[folder / "index.md"])
        self.assertIn("Audit unavailable", self.files[folder / "index.md"])

    def test_per_target_duration(self):
        path = self.add() / "artifacts.json"
        targets = json.loads(path.read_text())["targets"]
        targets[1]["workload"] = {"base_tps": 6000, "phases": [
            {"duration_seconds": 1800, "start_percent": 100, "end_percent": 100},
        ]}
        update(path, targets=targets)
        record, = self.index()["publications"]
        self.assertEqual([t["load_duration_seconds"] for t in record["targets"]], [2100, 1800])
        self.assertEqual(record["duration_label"], "HPA 35 min, KEDA.no-jit 30 min")

    def test_malformed_and_duplicate_keys(self):
        directory = self.add()
        for filename, text, reason in [
            ("experiment.yaml", "title: [", "while parsing"),
            ("artifacts.json", "{", "Expecting"),
            ("experiment.yaml", "key_findings: [{label: a, label: b}]", "duplicate key 'label'"),
            ("artifacts.json", '{"targets":[{"name":"a","name":"b"}]}', "duplicate key 'name'"),
            ("artifacts.json", '{"value": NaN}', "invalid JSON number"),
        ]:
            with self.subTest(filename=filename, reason=reason):
                path = directory / filename
                path.write_text(text)
                with self.assertRaises(PublicationError) as raised:
                    generate(self.root)
                self.assertIn(str(path), str(raised.exception))
                self.assertIn(reason, str(raised.exception))
                shutil.copyfile(EXAMPLES / LOCAL / filename, path)

    def test_schema_and_cross_file_errors(self):
        directory = self.add()
        for filename, fields, reason in [
            ("experiment.yaml", {"publication_id": "other"}, "publication_id"),
            ("experiment.yaml", {"publication_date": "2026-01-01"}, "publication_date"),
            ("experiment.yaml", {"key_findings": []}, "key_findings"),
            ("artifacts.json", {"run_date": "2026-02-29"}, "run_date"),
            ("artifacts.json", {"environment": "unrecognized"}, "environment"),
        ]:
            with self.subTest(fields=fields):
                path = directory / filename
                update(path, **fields)
                with self.assertRaises(PublicationError) as raised:
                    generate(self.root)
                self.assertIn(str(path), str(raised.exception))
                self.assertIn(reason, str(raised.exception))
                shutil.copyfile(EXAMPLES / LOCAL / filename, path)

    def test_duplicate_publication_and_run(self):
        self.add()
        other = self.add(slug="other")
        with self.assertRaisesRegex(PublicationError, "artifacts.json: duplicate experiment_set_id"):
            generate(self.root)
        update(other / "experiment.yaml", publication_id=LOCAL)
        with self.assertRaisesRegex(PublicationError, "experiment.yaml: duplicate publication_id"):
            generate(self.root)

    def test_duplicate_target_fields(self):
        path = self.add() / "artifacts.json"
        for field in ("target_run_id", "name"):
            with self.subTest(field=field):
                targets = json.loads((EXAMPLES / LOCAL / "artifacts.json").read_text())["targets"]
                targets[1][field] = targets[0][field]
                update(path, targets=targets)
                with self.assertRaises(PublicationError) as raised:
                    generate(self.root)
                self.assertIn(f"{path}: targets[1].{field}", str(raised.exception))

    def test_discontinuous_phases(self):
        path = self.add() / "artifacts.json"
        run = json.loads(path.read_text())
        profile = run["workload"]
        profile["phases"][1]["start_percent"] = 70
        run["targets"][0]["workload"] = profile
        update(path, targets=run["targets"])
        with self.assertRaises(PublicationError) as raised:
            generate(self.root)
        self.assertIn("targets[0].workload.phases[1].start_percent", str(raised.exception))
        update(path, workload=profile)
        with self.assertRaises(PublicationError) as raised:
            generate(self.root)
        self.assertIn("artifacts.json: workload.phases[1].start_percent", str(raised.exception))

    def test_required_materials(self):
        directory = self.add()
        for relative in ("experiment.yaml", "artifacts.json", "analysis.md", "report/report.md"):
            path = directory / relative
            for missing in (True, False):
                with self.subTest(relative=relative, missing=missing):
                    if missing:
                        path.unlink()
                    else:
                        path.write_text("   ")
                    with self.assertRaises(PublicationError) as raised:
                        generate(self.root)
                    self.assertIn(str(path), str(raised.exception))
            shutil.copyfile(EXAMPLES / LOCAL / relative, path)

    def test_local_images_in_markdown_and_html(self):
        directory = self.add()
        for relative, markup in [
            ("analysis.md", "![chart](assets/chart.svg)"),
            ("analysis.md", "![chart][plot]\n\n[plot]: assets/chart.svg"),
            ("analysis.md", '!!! note "Chart"\n\n    ![Chart](assets/chart.svg)'),
            ("analysis.md", '=== "Load"\n\n    ![Chart](assets/chart.svg)'),
            ("report/report.md", '<p><img src="assets/chart.svg"></p>'),
        ]:
            with self.subTest(markup=markup):
                path = directory / relative
                path.write_text(markup)
                image = path.parent / "assets/chart.svg"
                with self.assertRaises(PublicationError) as raised:
                    generate(self.root)
                self.assertIn(str(path), str(raised.exception))
                self.assertIn("assets/chart.svg", str(raised.exception))
                image.parent.mkdir(exist_ok=True)
                image.write_text("<svg/>")
                prepare(self.source, self.stage)
                self.assertEqual((self.stage / image.relative_to(self.source)).read_text(), "<svg/>")
                image.unlink()
                shutil.copyfile(EXAMPLES / LOCAL / relative, path)

    def test_image_must_stay_inside_its_asset_directory(self):
        directory = self.add()
        (directory / "assets").mkdir()
        (directory / "assets/link.svg").symlink_to(directory / "artifacts.json")
        for src in ("assets/link.svg", "assets/../artifacts.json", "assets/%2e%2e/artifacts.json"):
            (directory / "analysis.md").write_text(f"![image]({src})")
            with self.assertRaisesRegex(PublicationError, "analysis.md: .*image"):
                generate(self.root)

    def test_staging_preserves_last_good_pages_and_removes_deleted_runs(self):
        directory = self.add()
        article = directory / "analysis.md"
        article.write_text("~~~markdown\n![example](assets/missing.png)\n~~~")
        prepare(self.source, self.stage)
        index = self.stage / "experiments.json"
        original = index.read_bytes()
        self.assertFalse((self.stage / "experiments" / LOCAL / "artifacts.json").exists())
        article.unlink()
        with self.assertRaises(PublicationError):
            prepare(self.source, self.stage)
        self.assertEqual(index.read_bytes(), original)
        shutil.rmtree(directory)
        prepare(self.source, self.stage)
        self.assertFalse((self.stage / "experiments" / LOCAL).exists())
        self.assertEqual(json.loads(index.read_text())["publications"], [])
