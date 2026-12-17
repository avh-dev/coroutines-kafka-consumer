"""Combine authored pages with the generated registry for Zensical."""

import filecmp
import shutil
import signal
import subprocess
import sys
from pathlib import Path

from jinja2 import TemplateError

from website.scripts.publications import SCHEMAS, PublicationError, validator
from website.scripts.registry import TEMPLATES, generate

SOURCE = Path("docs")
EXAMPLES = Path("website/examples/publications")
STAGE = Path("build/website/docs")


def prepare(source: Path, stage: Path, *, preview: bool = False) -> None:
    # Validate everything before changing the last good preview.
    files = generate(source / "experiments")
    if preview:
        for path, content in generate(EXAMPLES, preview=True).items():
            files[Path("preview") / path] = content
    for path in source.rglob("*"):
        relative = path.relative_to(source)
        if relative.parts[0] in ("experiments", "Experiments") or not path.is_file():
            continue
        if relative in files or relative == Path("experiments.md"):
            raise PublicationError(f"{path}: conflicts with a generated registry file")
        files[relative] = path

    # Preserve unchanged files so Zensical only reloads pages that changed.
    for path in sorted(stage.rglob("*"), reverse=True):
        if path.is_dir():
            if not any(path.iterdir()):
                path.rmdir()
        elif path.relative_to(stage) not in files:
            path.unlink()
    for relative, content in files.items():
        dest = stage / relative
        dest.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, Path):
            if not dest.exists() or not filecmp.cmp(content, dest, shallow=False):
                shutil.copyfile(content, dest)
        elif not dest.exists() or dest.read_text(encoding="utf-8") != content:
            dest.write_text(content, encoding="utf-8")


def snapshot() -> dict[Path, int]:
    # Include directories: an empty report/ should trigger validation too.
    return {path: path.lstat().st_mtime_ns for root in (SOURCE, SCHEMAS, TEMPLATES, EXAMPLES)
            for path in root.rglob("*")}


def serve(args: list[str], previous: dict) -> int:
    def stop(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    server = subprocess.Popen([sys.executable, "-I", "-m", "zensical", "serve", *args])
    try:
        while True:
            try:
                return server.wait(timeout=0.5)
            except subprocess.TimeoutExpired:
                pass
            try:
                current = snapshot()
                if current != previous:
                    previous = current
                    validator.cache_clear()
                    prepare(SOURCE, STAGE, preview=True)
            except (PublicationError, OSError, TemplateError) as error:
                print(f"Website preview: {error}", file=sys.stderr)
    finally:
        if server.poll() is None:
            server.terminate()
            server.wait()


if __name__ == "__main__":
    try:
        preview = sys.argv[1:2] == ["serve"]
        if preview:
            previous = snapshot()
        prepare(SOURCE, STAGE, preview=preview)
        if preview:
            sys.exit(serve(sys.argv[2:], previous))
    except (PublicationError, OSError, TemplateError) as error:
        sys.exit(f"Website: {error}")
    except KeyboardInterrupt:
        sys.exit(130)
