"""Resolve logical illustration declarations into checked, responsive figures."""

import html
import json
import math
import re
from html.parser import HTMLParser
from os import SEEK_END
from pathlib import Path
from xml.etree import ElementTree

from PIL import Image

# A directory target (with trailing slash) distinguishes an adaptive
# declaration from an ordinary Markdown image. Captions use Markdown titles.
_DECLARATION = re.compile(
    # Do not let alt text cross an unescaped closing bracket followed by
    # an opening parenthesis, or let a caption cross its closing quote.
    r'^(?P<indent>[ \t]*)!\[(?:\\[^\r\n]|[^\]\\\r\n]|\](?!\())*\]'
    r'\((?P<path>assets/[a-z0-9][a-z0-9_-]*/)'
    r'(?:[ \t]+"(?:\\[^\r\n]|[^"\\\r\n])*")?\)[ \t]*$', re.MULTILINE,
)
_VARIANT = re.compile(r"(desktop-light|desktop-dark|mobile-light|mobile-dark|light|dark)\.(png|svg)")
_MARKER = "?ckc-illustration="
_PLACEHOLDER = "data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7"


class DeclaredImages(HTMLParser):
    def __init__(self):
        super().__init__()
        self.images = {}

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        src = attributes.get("src", "")
        if tag == "img" and _MARKER in src:
            number = src.rsplit(_MARKER, 1)[1]
            if number.isdecimal():
                self.images[int(number)] = attributes


def dimensions(path: Path) -> tuple[int, int]:
    if path.suffix == ".png":
        with Image.open(path) as image:
            if image.format != "PNG":
                raise ValueError(f"{path}: expected PNG contents")
            size = image.size
            image.verify()
        # Pillow accepts some truncated IEND chunks. The generated snapshot
        # must contain the complete PNG end marker and its CRC.
        with path.open("rb") as stream:
            stream.seek(-12, SEEK_END)
            if stream.read() != b"\x00\x00\x00\x00IEND\xae\x42\x60\x82":
                raise ValueError(f"{path}: missing or incomplete PNG end marker")
        # Verify the compressed pixel data as well as the PNG container.
        with Image.open(path) as image:
            image.load()
        return size

    root = ElementTree.parse(path).getroot()
    if root.tag != "{http://www.w3.org/2000/svg}svg":
        raise ValueError(f"{path}: expected an SVG document")

    def absolute_length(value):
        if value and re.fullmatch(r"(?:\d+(?:\.\d*)?|\.\d+)(?:px)?", value):
            return float(value.removesuffix("px"))
        return None

    width = absolute_length(root.get("width"))
    height = absolute_length(root.get("height"))
    if width is None or height is None:
        viewbox = [float(part) for part in re.split(r"[\s,]+", root.get("viewBox", "").strip()) if part]
        if len(viewbox) != 4 or not all(math.isfinite(part) for part in viewbox):
            raise ValueError(f"{path}: SVG needs dimensions or a positive viewBox")
        width, height = viewbox[2:]
    if not all(math.isfinite(value) and value > 0 for value in (width, height)):
        raise ValueError(f"{path}: invalid SVG dimensions")
    return max(1, round(width)), max(1, round(height))


def variants(document: Path, logical_path: str) -> tuple[dict, set[Path]]:
    folder = document.parent / logical_path
    if not folder.is_dir() or folder.resolve() != folder.absolute():
        raise ValueError(f"{document}: missing or invalid illustration directory {logical_path!r}")
    assets = set()
    variants = {}
    for path in sorted(folder.iterdir()):
        match = _VARIANT.fullmatch(path.name)
        if not match or not path.is_file() or path.resolve() != path.absolute():
            raise ValueError(f"{document}: invalid illustration variant {path.name!r} in {logical_path}")
        key = match[1]
        if key in variants:
            raise ValueError(f"{document}: duplicate illustration variant {key!r} in {logical_path}")
        try:
            width, height = dimensions(path)
        except (OSError, ValueError, SyntaxError, ElementTree.ParseError, Image.DecompressionBombError) as error:
            raise ValueError(f"{document}: invalid illustration file {path}: {error}") from error
        variants[key] = {"src": path.relative_to(document.parent).as_posix(), "width": width, "height": height}
        assets.add(path)
    if not variants:
        raise ValueError(f"{document}: no variants in {logical_path!r}")

    def choose(size, theme):
        other_size = "mobile" if size == "desktop" else "desktop"
        other_theme = "dark" if theme == "light" else "light"
        order = (f"{size}-{theme}", theme, f"{other_size}-{theme}",
                 f"{size}-{other_theme}", other_theme, f"{other_size}-{other_theme}")
        return next(variants[key] for key in order if key in variants)

    selections = {f"{size}-{theme}": choose(size, theme)
                  for size in ("desktop", "mobile") for theme in ("light", "dark")}
    return selections, assets


def figure_markup(choices: dict, alt: str, caption: str) -> str:
    escape = html.escape
    fallback = choices["desktop-light"]
    fallback_src = escape(fallback["src"])
    sizes = f'width="{fallback["width"]}" height="{fallback["height"]}"'
    ratios = ";".join(f"--adaptive-{key}:{value['width']}/{value['height']}"
                      for key, value in choices.items())
    data = escape(json.dumps(choices, ensure_ascii=False, separators=(",", ":")))
    return (
        f'<figure class="analysis-figure adaptive-illustration" data-variants="{data}" style="{ratios}">'
        f'<a class="adaptive-render" href="{fallback_src}">'
        f'<img data-adaptive-image src="{_PLACEHOLDER}" alt="{escape(alt)}" {sizes} loading="lazy"></a>'
        f'<noscript><a href="{fallback_src}"><img src="{fallback_src}" alt="{escape(alt)}" {sizes}></a></noscript>'
        f'<figcaption>{escape(caption)}</figcaption></figure>'
    )


def expand_illustrations(document: Path, text: str, render_markdown) -> tuple[str, set[Path]]:
    """Expand actual standalone Markdown images, preserving fenced code examples.

    Tag candidate URLs temporarily and let the existing Markdown renderer
    decide which candidates are images (including inside notes and tabs).
    """
    matches = list(_DECLARATION.finditer(text))
    if not matches:
        return text, set()
    marked = []
    end = 0
    for number, match in enumerate(matches):
        marked.extend((text[end:match.end("path")], f"{_MARKER}{number}"))
        end = match.end("path")
    marked.append(text[end:])
    parsed = DeclaredImages()
    parsed.feed(render_markdown("".join(marked)))
    parsed.close()

    output = []
    assets = set()
    end = 0
    for number, match in enumerate(matches):
        output.append(text[end:match.start()])
        attributes = parsed.images.get(number)
        if attributes is None or attributes["src"] != f"{match['path']}{_MARKER}{number}":
            output.append(match[0])
        else:
            standalone = render_markdown(match[0].strip())
            if not re.fullmatch(r"<p>\s*<img\b[^<>]*>\s*</p>", standalone):
                raise ValueError(f"{document}: adaptive illustration must occupy a line by itself")
            alt = attributes.get("alt", "").strip()
            caption = attributes.get("title", "").strip()
            if not alt or not caption:
                raise ValueError(f"{document}: adaptive illustration {match['path']!r} needs alt text and a caption")
            choices, paths = variants(document, match["path"])
            assets.update(paths)
            output.append(match["indent"] + figure_markup(choices, alt, caption))
        end = match.end()
    output.append(text[end:])
    return "".join(output), assets
