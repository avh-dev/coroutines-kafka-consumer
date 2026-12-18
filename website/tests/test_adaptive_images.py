"""Contract checks for adaptive illustration declarations and asset selection."""

import json
import tempfile
import unittest
from html.parser import HTMLParser
from pathlib import Path

from PIL import Image

from website.scripts.adaptive_images import expand_illustrations
from website.scripts.publications import render_markdown


class Figures(HTMLParser):
    def __init__(self):
        super().__init__()
        self.choices = []

    def handle_starttag(self, tag, attrs):
        values = dict(attrs)
        if tag == "figure" and "data-variants" in values:
            self.choices.append(json.loads(values["data-variants"]))


class AdaptiveImagesTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.document = Path(directory.name) / "analysis.md"
        self.folder = self.document.parent / "assets/chart"
        self.folder.mkdir(parents=True)
        self.declaration = '![Throughput & latency](assets/chart/ "Comparison & recovery")'

    def png(self, name, size=(100, 50)):
        Image.new("RGB", size).save(self.folder / name)

    def expand(self, text=None):
        body, assets = expand_illustrations(self.document, text or self.declaration, render_markdown)
        parser = Figures()
        parser.feed(render_markdown(body))
        return body, assets, parser.choices

    def test_exact_variants_and_caption(self):
        for size in ("desktop", "mobile"):
            for theme in ("light", "dark"):
                self.png(f"{size}-{theme}.png", (100, 50) if size == "desktop" else (50, 100))
        body, assets, (choices,) = self.expand()
        self.assertEqual(len(assets), 4)
        for key, value in choices.items():
            self.assertEqual(value["src"], f"assets/chart/{key}.png")
        self.assertEqual(choices["mobile-dark"]["width"], 50)
        self.assertIn('alt="Throughput &amp; latency"', body)
        self.assertIn("<figcaption>Comparison &amp; recovery</figcaption>", body)
        self.assertIn("<noscript>", body)

    def test_partial_sets_prefer_theme_and_generic_variants(self):
        self.png("desktop-light.png")
        self.png("dark.png")
        self.png("mobile-dark.png", (50, 100))
        _, assets, (choices,) = self.expand()
        self.assertEqual(len(assets), 3)
        expected = {"desktop-light": "desktop-light.png", "mobile-light": "desktop-light.png",
                    "desktop-dark": "dark.png", "mobile-dark": "mobile-dark.png"}
        self.assertEqual({k: Path(v["src"]).name for k, v in choices.items()}, expected)

    def test_single_svg_fills_every_slot(self):
        svg = self.folder / "light.svg"
        svg.write_text('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 640 360"/>')
        _, assets, (choices,) = self.expand()
        self.assertEqual(assets, {svg})
        self.assertTrue(all(v == {"src": "assets/chart/light.svg", "width": 640, "height": 360}
                            for v in choices.values()))

    def test_fenced_code_is_not_expanded_and_notes_are(self):
        self.png("light.png")
        code = f"```markdown\n{self.declaration}\n```"
        self.assertEqual(self.expand(code)[:2], (code, set()))
        note = f'{code}\n\n!!! note "Chart"\n\n    {self.declaration}\n'
        body, assets, choices = self.expand(note)
        self.assertIn(code, body)
        self.assertEqual(len(assets), 1)
        self.assertEqual(len(choices), 1)

    def test_mixed_inline_content_is_not_consumed(self):
        self.png("light.png")
        for line in (
            '![First](assets/first.png) see also ![Second](assets/chart/ "Chart")',
            '![Chart](assets/chart/ "Chart") [Details](https://example.org "More")',
            'See ![Chart](assets/chart/ "Chart")',
        ):
            with self.subTest(line=line):
                self.assertEqual(self.expand(line)[:2], (line, set()))

    def test_alt_may_contain_nested_brackets_and_escaped_punctuation(self):
        self.png("light.png")
        body, assets, choices = self.expand(r'![Compare [A] and [B\]]](assets/chart/ "Caption")')
        self.assertIn('alt="Compare [A] and [B]]"', body)
        self.assertEqual(len(assets), 1)
        self.assertEqual(len(choices), 1)

    def test_invalid_filenames_and_assets(self):
        with self.assertRaisesRegex(ValueError, "no variants"):
            self.expand()
        file = self.folder / "desktop-lite.png"
        Image.new("RGB", (10, 10)).save(file)
        with self.assertRaisesRegex(ValueError, "invalid illustration variant"):
            self.expand()
        file.unlink()
        file = self.folder / "desktop-light.png"
        file.write_bytes(b"not a PNG")
        with self.assertRaisesRegex(ValueError, "invalid illustration file"):
            self.expand()
        self.png(file.name)
        file.write_bytes(file.read_bytes()[:-2])
        with self.assertRaisesRegex(ValueError, "invalid illustration file"):
            self.expand()
        self.png(file.name)
        svg = self.folder / "desktop-light.svg"
        svg.write_text('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 100 50"/>')
        with self.assertRaisesRegex(ValueError, "duplicate illustration variant"):
            self.expand()
        svg.unlink()
        with self.assertRaisesRegex(ValueError, "needs alt text and a caption"):
            self.expand('![Chart](assets/chart/)')
        with self.assertRaisesRegex(ValueError, "missing or invalid illustration directory"):
            self.expand('![Chart](assets/missing/ "Caption")')

    def test_symlink_variant_is_rejected(self):
        target = self.document.parent / "outside.png"
        Image.new("RGB", (10, 10)).save(target)
        (self.folder / "light.png").symlink_to(target)
        with self.assertRaisesRegex(ValueError, "invalid illustration variant"):
            self.expand()
