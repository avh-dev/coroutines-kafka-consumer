"""Generate registry pages and downloads as a set of virtual source files."""

import html
import json
import re
from collections import defaultdict
from datetime import date
from pathlib import Path

from jinja2 import Environment, FileSystemLoader, StrictUndefined
from zensical_ui import get_theme_dir

from website.scripts.publications import Publication, discover
from website.scripts.report import load_svg_theme, prepare_report

TEMPLATES = Path(__file__).resolve().parents[1] / "registry_templates"


def plain(text: str) -> str:
    """Keep author-supplied metadata literal inside Markdown headings and links."""
    return re.sub(r"[\\`*_{}\[\]<>#!|~]", lambda m: f"&#{ord(m[0])};", html.escape(text, quote=False))


def display_size(size: int) -> str:
    for unit, scale in (("GiB", 2**30), ("MiB", 2**20), ("KiB", 2**10)):
        if size >= scale:
            return f"{size / scale:.1f} {unit}"
    return f"{size} B"


def duration(seconds: int) -> str:
    minutes, remainder = divmod(seconds, 60)
    if not remainder:
        return f"{minutes} min"
    return f"{minutes} min {remainder} s" if minutes else f"{remainder} s"


def display_date(value: str) -> str:
    day = date.fromisoformat(value)
    month = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()[day.month - 1]
    return f"{month} {day.day}, {day.year}"


def derive(publication: Publication, prefix: str) -> None:
    data = publication.data
    url = f"{prefix}/experiments/{data['publication_id']}/"
    data["url"] = url
    data["report_url"] = f"{url}report/" if publication.report else None
    data["environment_label"] = {"internal-lab": "Bare Metal", "aws": "AWS"}[data["environment"]]
    targets = data["targets"]
    data["target_count"] = len(targets)
    for target in targets:
        phases = target.get("workload", data["workload"])["phases"]
        target["load_duration_seconds"] = sum(int(phase["duration_seconds"]) for phase in phases)
    durations = [duration(target["load_duration_seconds"]) for target in targets]
    if len(targets) == 1:
        data["duration_label"] = f"{durations[0]} × 1 target"
    elif len(set(durations)) == 1:
        data["duration_label"] = f"{durations[0]} × {len(targets)} targets"
    else:
        data["duration_label"] = ", ".join(
            f"{target['name']} {label}" for target, label in zip(targets, durations)
        )
    for kind, archive in data["artifacts"].items():
        if archive:
            archive["filename"] = archive["url"].rsplit("/", 1)[1]
            archive["display_size"] = display_size(archive["size_bytes"])
            archive["checksum_url"] = f"{url}{kind}.sha256"


def generate(root: Path, *, preview: bool = False) -> dict[Path, str | Path]:
    """Map site-relative paths to generated text or verified local asset paths."""
    themed_svg = load_svg_theme()
    publications = discover(root)
    groups = defaultdict(list)
    categories = defaultdict(list)
    for publication in publications:
        derive(publication, "/preview" if preview else "")
        data = publication.data
        categories[data["category"]].append(data)
        groups[data["experiment_id"]].append(data)

    templates = Environment(
        loader=FileSystemLoader([TEMPLATES, get_theme_dir()]), undefined=StrictUndefined,
        # Escape HTML metadata and pass authored Markdown through explicitly.
        autoescape=lambda name: name in {"index.md.j2", "card.html.j2", "analysis.md.j2"},
        trim_blocks=True, lstrip_blocks=True, keep_trailing_newline=True,
    )
    # Zensical's YAML front matter reader rejects JSON surrogate pairs.
    templates.policies["json.dumps_kwargs"] = {"ensure_ascii": False, "sort_keys": True}
    templates.globals["preview"] = preview
    templates.filters["plain"] = plain
    templates.filters["display_date"] = display_date
    templates.filters["duration"] = duration
    files = {}
    for publication in publications:
        data = publication.data
        slug = data["publication_id"]
        related = [run for run in groups[data["experiment_id"]] if run is not data]
        data["related_publications"] = [run["publication_id"] for run in related]
        folder = Path("experiments") / slug
        files[folder / "index.md"] = templates.get_template("analysis.md.j2").render(
            item=data, body=publication.analysis, related=related)
        if publication.report:
            evidence = data["artifacts"]["evidence"]
            files[folder / "report/index.md"] = templates.get_template("report.md.j2").render(
                item=data, body=prepare_report(
                    publication.report, evidence_url=evidence["url"] if evidence else None))
        for image in publication.images:
            relative = image.relative_to(publication.directory)
            if relative.is_relative_to("report/assets") and image.suffix.lower() == ".svg":
                try:
                    original = image.read_text(encoding="utf-8")
                except UnicodeError:
                    files[folder / relative] = image
                    continue
                adapted = themed_svg(original)
                files[folder / relative] = adapted if adapted != original else image
            else:
                files[folder / relative] = image
        for kind, archive in data["artifacts"].items():
            if archive:
                files[folder / f"{kind}.sha256"] = f"{archive['sha256']}  {archive['filename']}\n"

    records = [p.data for p in publications]
    index = {
        "schema_version": 1,
        "categories": sorted(categories),
        "tags": sorted({tag for r in records for tag in r["tags"]}),
        "publications": records,
    }
    files[Path("experiments/index.md")] = templates.get_template("index.md.j2").render(
        groups=categories, tags=index["tags"], total=len(records))
    files[Path("experiments.json")] = json.dumps(index, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    return files
