"""Make shared modules available when helpers execute directly from a checkout."""

import sys
from pathlib import Path


def add_shared_import_path() -> None:
    assets = Path(__file__).resolve().parent.parent
    shared = assets.parent.parent / "shared"
    if assets.name == "assets" and shared.is_dir():
        sys.path.insert(0, str(shared))
