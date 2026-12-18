"""Exercise the real website entry point in a disposable checkout without a lab."""

import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml

WEBSITE = Path(__file__).resolve().parents[1]


class RegistryBuildTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.site = self.root / "build/website/site"
        shutil.copyfile(WEBSITE.parent / "zensical.toml", self.root / "zensical.toml")
        shutil.copytree(WEBSITE.parent / "docs", self.root / "docs",
                        ignore=shutil.ignore_patterns("experiments"))
        destination = self.root / "website"
        destination.mkdir()
        for name in ("templates", "registry_templates", "scripts", "schemas"):
            shutil.copytree(WEBSITE / name, destination / name)
        for name in ("website.sh", "requirements.txt"):
            shutil.copy2(WEBSITE / name, destination / name)
        theme = Path("demo/infra/shared/experiment_report/theme.py")
        (self.root / theme).parent.mkdir(parents=True)
        shutil.copy2(WEBSITE.parent / theme, self.root / theme)
        (destination / ".venv").symlink_to(WEBSITE / ".venv", target_is_directory=True)

    def build(self, expected_error=None):
        result = subprocess.run(["website/website.sh", "build"], cwd=self.root, text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=30)
        if expected_error is None:
            self.assertEqual(result.returncode, 0, result.stdout)
        else:
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn(expected_error, result.stdout)
            self.assertNotIn("Traceback", result.stdout)

    def test_missing_shared_report_palette_explains_required_checkout_path(self):
        theme = Path("demo/infra/shared/experiment_report/theme.py")
        (self.root / theme).unlink()
        self.build(expected_error=f"Missing shared report SVG palette at {theme}")

    def test_saved_report_svg_receives_shared_palette_without_editing_source(self):
        slug = "scaling-on-aws-20261210"
        source = self.root / "docs/experiments" / slug
        shutil.copytree(WEBSITE / "examples/publications" / slug, source)
        asset = source / "report/assets/legacy.svg"
        asset.parent.mkdir(exist_ok=True)
        original = ('<svg xmlns="http://www.w3.org/2000/svg" width="100" height="50">'
                    '<style>text{font-family:-apple-system,BlinkMacSystemFont,Segoe UI,sans-serif;fill:#1f2937}</style>'
                    '<rect width="100" height="50" fill="white"/><text x="5" y="20">12</text></svg>')
        asset.write_text(original)
        report = source / "report/report.md"
        with report.open("a") as stream:
            stream.write("\n\n![Legacy chart](assets/legacy.svg)\n")
        self.build()
        built = (self.site / "experiments" / slug / "report/assets/legacy.svg").read_text()
        self.assertIn('id="ckc-report-color-theme"', built)
        self.assertIn('prefers-color-scheme: dark', built)
        self.assertIn('<text x="5" y="20">12</text>', built)
        self.assertEqual(asset.read_text(), original)

    def test_unicode_metadata_and_images_in_markdown_blocks(self):
        slug = "consumer-scaling-20261215"
        source = self.root / "docs/experiments" / slug
        shutil.copytree(WEBSITE / "examples/publications" / slug, source)
        metadata = source / "experiment.yaml"
        article = yaml.safe_load(metadata.read_text(encoding="utf-8"))
        article["title"] = "CKC 🧪 & Kafka"
        article["summary"] = "Compare throughput 📈 across targets."
        metadata.write_text(yaml.safe_dump(article, allow_unicode=True), encoding="utf-8")
        (source / "assets").mkdir()
        for name in ("note.svg", "load.svg"):
            (source / "assets" / name).write_text('<svg xmlns="http://www.w3.org/2000/svg"/>')
        (source / "analysis.md").write_text(
            '!!! note "Chart"\n\n    ![Chart](assets/note.svg)\n\n'
            '=== "Load"\n\n    ![Load](assets/load.svg)\n'
        )
        self.build()

        page = self.site / "experiments" / slug
        html = (page / "index.html").read_text(encoding="utf-8")
        self.assertIn("<title>CKC 🧪 &amp; Kafka - ", html)
        self.assertIn(f'content="{article["summary"]}"', html)
        self.assertIn("CKC 🧪 &amp; Kafka · Report", (page / "report/index.html").read_text(encoding="utf-8"))
        for name in ("note.svg", "load.svg"):
            self.assertIn(f'src="assets/{name}"', html)
            self.assertTrue((page / "assets" / name).is_file())

    def test_catalog_escapes_text_and_attributes(self):
        slug = "consumer-scaling-20261215"
        source = self.root / "docs/experiments" / slug
        shutil.copytree(WEBSITE / "examples/publications" / slug, source)
        path = source / "experiment.yaml"
        article = yaml.safe_load(path.read_text())
        article.update(title="CKC 🧪 & Kafka", summary="<script>alert(1)</script>",
                       tags=['CPU" autofocus="true'])
        path.write_text(yaml.safe_dump(article))
        self.build()
        catalog = (self.site / "experiments/index.html").read_text()
        self.assertIn("CKC 🧪 &amp; Kafka", catalog)
        self.assertIn("&lt;script&gt;alert(1)&lt;/script&gt;", catalog)
        self.assertNotIn('CPU" autofocus="true', catalog)
        self.assertIn("assets/javascripts/registry.js", catalog)
        self.assertIn("assets/stylesheets/registry.css", catalog)
        self.assertFalse((self.site / "preview").exists())

    def test_analysis_template_with_figures_and_related_run(self):
        experiments = self.root / "docs/experiments"
        slug = "scaling-on-aws-20261210"
        related = "consumer-scaling-20261215"
        for name in (slug, related):
            shutil.copytree(WEBSITE / "examples/publications" / name, experiments / name)
        related_metadata = experiments / related / "artifacts.json"
        data = json.loads(related_metadata.read_text())
        data["artifacts"]["evidence"] = None
        related_metadata.write_text(json.dumps(data))
        with (experiments / related / "report/report.md").open("a") as source:
            source.write("\n\n[Report model](report-model.yaml)\n")
        self.build()

        page = self.site / "experiments" / slug
        html = (page / "index.html").read_text()
        self.assertIn('href="#response-during-the-run"', html)
        self.assertIn('href="#publication-run"', html)
        self.assertIn('href="./" rel="bookmark"', html)
        self.assertIn('href="report/"', html)
        self.assertIn('href="evidence.sha256"', html)
        self.assertIn(f'href="../{related}/"', html)
        self.assertIn("Audit unavailable", html)
        self.assertIn("assets/javascripts/illustrations.js", html)
        self.assertIn("assets/stylesheets/illustrations.css", html)
        self.assertNotIn("analysis-image-dialog", html)
        for image in ("replicas.png", "latency.png"):
            self.assertIn(f'href="assets/{image}"', html)
            self.assertIn(f'src="assets/{image}"', html)
            self.assertTrue((page / "assets" / image).is_file())
        self.assertIn("<figcaption>", html)
        self.assertIn("<table>", html)
        self.assertIn("<pre>", html)
        report = (page / "report/index.html").read_text()
        self.assertIn("ckc-experiment-report", report)
        self.assertIn("assets/javascripts/illustrations.js", report)
        self.assertIn("assets/stylesheets/illustrations.css", report)
        self.assertIn('href="#application-target-configurations"', report)
        self.assertIn('href="../#publication-materials"', report)
        self.assertIn('class="configuration-difference"', report)
        self.assertIn('class="metric-source source-p" title="Prometheus"', report)
        self.assertEqual(report.count('class="report-table-scroll"'), 2)
        self.assertNotIn("<style>table.comparison", report)
        self.assertNotIn('href="report-model.yaml"', report)
        archive = json.loads((experiments / slug / "artifacts.json").read_text())["artifacts"]["evidence"]
        self.assertIn(f'<code>report-model.yaml</code> is available in the <a href="{archive["url"]}">', report)
        fallback = (self.site / "experiments" / related / "report/index.html").read_text()
        self.assertNotIn('href="report-model.yaml"', fallback)
        self.assertIn("<code>report-model.yaml</code> is unavailable because this run has no Evidence Bundle.",
                      fallback)
        css = (self.site / "assets/stylesheets/experiment-report.css").read_text()
        self.assertRegex(css, r"\.ckc-experiment-report table\.comparison\s*\{[^}]*overflow-wrap:\s*normal;")

    def test_adaptive_figures_are_built_with_every_checked_variant(self):
        slug = "queue-capacity-20261214"
        source = self.root / "docs/experiments" / slug
        shutil.copytree(WEBSITE / "examples/publications" / slug, source)
        self.build()
        page = self.site / "experiments" / slug
        html = (page / "index.html").read_text()
        self.assertEqual(html.count('class="analysis-figure adaptive-illustration"'), 3)
        self.assertIn("assets/javascripts/adaptive-images.js", html)
        self.assertIn("<noscript>", html)
        for asset in (source / "assets").rglob("*"):
            if asset.is_file():
                self.assertEqual((page / asset.relative_to(source)).read_bytes(), asset.read_bytes())

    def test_inline_adaptive_declaration_cannot_discard_adjacent_content(self):
        slug = "queue-capacity-20261214"
        source = self.root / "docs/experiments" / slug
        shutil.copytree(WEBSITE / "examples/publications" / slug, source)
        shutil.copy2(source / "assets/recovery-profile/desktop-light.png", source / "assets/first.png")
        self.build()
        page = self.site / "experiments" / slug / "index.html"
        original = page.read_bytes()
        analysis = source / "analysis.md"
        for line in (
            '![First](assets/first.png) see also ![Second](assets/recovery-profile/ "Chart")',
            '![Chart](assets/recovery-profile/ "Chart") [Details](https://example.org "More")',
        ):
            with self.subTest(line=line):
                analysis.write_text(line + "\n")
                self.build(expected_error="must occupy a line by itself")
                self.assertEqual(page.read_bytes(), original)
                self.assertEqual(analysis.read_text(), line + "\n")

    def test_build_reject_and_remove_publication(self):
        slug = "consumer-scaling-20261215"
        source = self.root / "docs/experiments" / slug
        shutil.copytree(WEBSITE / "examples/publications" / slug, source)
        (source / "assets").mkdir()
        (source / "assets/chart.svg").write_text('<svg xmlns="http://www.w3.org/2000/svg"/>')
        (source / "analysis.md").write_text("![Chart](assets/chart.svg)")
        self.build()

        index = self.site / "experiments.json"
        original = index.read_bytes()
        record, = json.loads(original)["publications"]
        page = self.site / "experiments" / slug
        self.assertIn(f'href="{slug}/"', (self.site / "experiments/index.html").read_text())
        self.assertIn('href="report/"', (page / "index.html").read_text())
        self.assertTrue((page / "assets/chart.svg").is_file())
        self.assertTrue((page / "report/index.html").is_file())
        self.assertFalse((page / "experiment.yaml").exists())
        self.assertFalse((page / "artifacts.json").exists())
        self.assertFalse((page / "analysis").exists())
        archive = record["artifacts"]["audit"]
        self.assertEqual((self.site / archive["checksum_url"].lstrip("/")).read_text(),
                         f"{archive['sha256']}  {archive['filename']}\n")
        self.assertIn(record["title"], (self.site / "search.json").read_text())

        (source / "assets/chart.svg").unlink()
        self.build(expected_error=f"{slug}/analysis.md: missing or invalid local image 'assets/chart.svg'")
        self.assertEqual(index.read_bytes(), original)
        self.assertTrue((page / "assets/chart.svg").is_file())

        shutil.rmtree(source)
        self.build()
        self.assertEqual(json.loads(index.read_text())["publications"], [])
        self.assertFalse(page.exists())
        self.assertNotIn(slug, (self.site / "search.json").read_text())
