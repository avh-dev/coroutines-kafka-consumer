"""Read and validate the files of a CKC publication without accessing the lab."""

import json
import math
from dataclasses import dataclass
from functools import cache
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit

import markdown
import yaml
from jsonschema import Draft202012Validator, SchemaError

from website.scripts.adaptive_images import expand_illustrations

SCHEMAS = Path(__file__).resolve().parents[1] / "schemas"


class PublicationError(ValueError):
    """A problem with a publication source, suitable for displaying on the CLI."""


def read_text(path: Path) -> str:
    if path.is_symlink() or not path.is_file():
        raise PublicationError(f"{path}: expected a regular file")
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as error:
        raise PublicationError(f"{path}: {error}") from error
    if not text.strip():
        raise PublicationError(f"{path}: empty file")
    return text


def unique_mapping(pairs):
    result = {}
    for key, value in pairs:
        if not isinstance(key, str):
            raise PublicationError(f"expected a string key, got {key!r}")
        if key in result:
            raise PublicationError(f"duplicate key {key!r}")
        result[key] = value
    return result


class MetadataLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        return unique_mapping(self.construct_pairs(node, deep=deep))


def finite_number(value):
    number = float(value)
    if not math.isfinite(number):
        raise PublicationError(f"invalid JSON number {value}")
    return number


@cache
def validator(name: str):
    path = SCHEMAS / f"{name}.schema.json"
    text = read_text(path)
    try:
        schema = json.loads(text, object_pairs_hook=unique_mapping)
        Draft202012Validator.check_schema(schema)
    except (ValueError, SchemaError) as error:
        raise PublicationError(f"{path}: {error}") from error
    return Draft202012Validator(schema, format_checker=Draft202012Validator.FORMAT_CHECKER)


def metadata(path: Path) -> dict:
    text = read_text(path)
    try:
        if path.suffix == ".yaml":
            data = yaml.load(text, Loader=MetadataLoader)
        else:
            data = json.loads(text, object_pairs_hook=unique_mapping,
                              parse_constant=finite_number, parse_float=finite_number)
    except (ValueError, yaml.YAMLError) as error:
        raise PublicationError(f"{path}: {error}") from error

    error = next(validator(path.stem).iter_errors(data), None)
    if error:
        raise PublicationError(f"{path}: {error.json_path}: {error.message}")
    return data


class ImageReferences(HTMLParser):
    def __init__(self):
        super().__init__()
        self.urls = []

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        if tag == "img":
            self.urls.append(attributes.get("src") or "")
        if tag in ("img", "source") and attributes.get("srcset"):
            for item in attributes["srcset"].split(","):
                if item.strip():
                    self.urls.append(item.split()[0])
        if tag == "a" and (attributes.get("href") or "").startswith(("assets/", "./assets/")):
            self.urls.append(attributes["href"])


def render_markdown(text: str) -> str:
    return markdown.markdown(
        text,
        extensions=["extra", "admonition", "pymdownx.superfences", "pymdownx.tabbed"],
        extension_configs={"pymdownx.tabbed": {"alternate_style": True}},
    )


def local_images(document: Path, text: str) -> set[Path]:
    # Parse rendered Markdown so reference links and HTML work, but code samples
    # containing example image markup do not introduce dependencies.
    references = ImageReferences()
    references.feed(render_markdown(text))
    references.close()
    images = set()
    for url in references.urls:
        try:
            parts = urlsplit(url)
        except ValueError as error:
            raise PublicationError(f"{document}: invalid image URL {url!r}") from error
        if parts.scheme in ("https", "http", "data") or parts.netloc:
            continue
        relative = Path(unquote(parts.path))
        image = document.parent / relative
        if relative.is_relative_to("assets") and parts.path.endswith("/"):
            raise PublicationError(f"{document}: adaptive illustration {url!r} must occupy a line by itself")
        if (parts.scheme or not relative.is_relative_to("assets") or ".." in relative.parts
                or not image.is_file() or image.resolve() != image.absolute()):
            raise PublicationError(f"{document}: missing or invalid local image {url!r} under assets/")
        images.add(image)
    return images


def check_phases(workload: dict, path: Path, field: str) -> None:
    phases = workload["phases"]
    for i, phase in enumerate(phases[1:], 1):
        previous = phases[i - 1]["end_percent"]
        if phase["start_percent"] != previous:
            raise PublicationError(f"{path}: {field}.phases[{i}].start_percent: expected {previous}")


@dataclass
class Publication:
    directory: Path
    data: dict
    analysis: str
    report: str | None
    images: set[Path]


def read_publication(directory: Path) -> Publication:
    editorial = directory / "experiment.yaml"
    technical = directory / "artifacts.json"
    article = metadata(editorial)
    run = metadata(technical)
    if article["publication_date"] < run["run_date"]:
        raise PublicationError(f"{editorial}: publication_date precedes artifacts.json run_date")

    check_phases(run["workload"], technical, "workload")
    seen = {"name": set(), "target_run_id": set()}
    for i, target in enumerate(run["targets"]):
        for key, values in seen.items():
            value = target[key]
            if value in values:
                raise PublicationError(f"{technical}: targets[{i}].{key}: duplicate {value!r}")
            values.add(value)
        if "workload" in target:
            check_phases(target["workload"], technical, f"targets[{i}].workload")

    analysis_path = directory / "analysis.md"
    analysis = read_text(analysis_path)
    try:
        analysis, adaptive_assets = expand_illustrations(analysis_path, analysis, render_markdown)
    except ValueError as error:
        raise PublicationError(str(error)) from error
    images = local_images(analysis_path, analysis) | adaptive_assets
    report = None
    report_dir = directory / "report"
    if report_dir.is_symlink():
        raise PublicationError(f"{report_dir}: expected a local report directory")
    if report_dir.exists():
        report_path = report_dir / "report.md"
        report = read_text(report_path)
        images.update(local_images(report_path, report))
    return Publication(directory, {**article, **run}, analysis, report, images)


def discover(root: Path) -> list[Publication]:
    if root.is_symlink() or (root.exists() and not root.is_dir()):
        raise PublicationError(f"{root}: expected a local publication directory")
    if not root.exists():
        return []
    publications = []
    ids = {}
    runs = {}
    for directory in sorted(root.iterdir()):
        if directory.is_symlink():
            raise PublicationError(f"{directory}: publication cannot be a symbolic link")
        if not directory.is_dir():
            continue
        publication = read_publication(directory)
        data = publication.data
        slug = data["publication_id"]
        if slug in ids:
            raise PublicationError(f"{directory}/experiment.yaml: duplicate publication_id {slug!r} "
                                   f"also in {ids[slug]}")
        ids[slug] = directory
        key = (data["environment"], data["experiment_id"], data["experiment_set_id"])
        if key in runs:
            raise PublicationError(f"{directory}/artifacts.json: duplicate experiment_set_id for "
                                   f"run {key!r} also in {runs[key]}")
        runs[key] = directory
        publications.append(publication)

    for slug, directory in ids.items():
        if slug != directory.name:
            raise PublicationError(f"{directory}/experiment.yaml: publication_id {slug!r} "
                                   "must match the directory name")
    # Discovery in slug order gives a stable tie breaker for same-day publications.
    return sorted(publications, key=lambda p: p.data["publication_date"], reverse=True)
