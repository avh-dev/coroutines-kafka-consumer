"""Check the website adapter for generated reports."""

import unittest
from pathlib import Path

from website.scripts.report import prepare_report


class ReportAdapterTest(unittest.TestCase):
    def test_group_generated_result_subsections(self):
        source = (
            "## Experiment conditions\n### Environment\n"
            "## Results\n### Highlights\n"
            "## Results timeline\n### HPA\n### KEDA.no-jit\n"
            "```markdown\n### Literal example\n```\n"
            "## Measurement windows\n### Peak window\n### Full run\n"
            "## Network diagnostics\n### Counters\n"
            "## Methodology and artifacts\n"
        )
        expected = (
            "## Experiment conditions\n### Environment\n"
            "## Results\n### Highlights\n"
            "### Results timeline\n#### HPA\n#### KEDA.no-jit\n"
            "```markdown\n### Literal example\n```\n"
            "### Measurement windows\n#### Peak window\n#### Full run\n"
            "## Network diagnostics\n### Counters\n"
            "## Methodology and artifacts\n"
        )
        self.assertEqual(prepare_report(source), expected)
        self.assertEqual(prepare_report(expected), expected)

    def test_strip_generator_stylesheet_and_preserve_table_markup(self):
        path = (Path(__file__).resolve().parents[1] / "examples/publications"
                / "scaling-on-aws-20261210/report/report.md")
        source = path.read_text()
        body = prepare_report(source)
        self.assertNotIn("<style>", body)
        self.assertEqual(body.count('class="report-table-scroll"'), 2)
        for markup in ('class="configuration-difference"', 'title="Audit"', 'colspan="2"'):
            self.assertIn(markup, body)
        self.assertEqual(path.read_text(), source)

    def test_preserve_markdown_and_fenced_html_examples(self):
        source = (
            "## Report\n\n"
            "| Metric | Value |\n| --- | --- |\n| Count | 7 |\n\n"
            "```html\n<style>table.comparison{color:red}</style>\n"
            "<table><tr><td>7</td></tr></table>\n"
            "[Report model](report-model.yaml)\n```\n"
        )
        self.assertEqual(prepare_report(source), source)
