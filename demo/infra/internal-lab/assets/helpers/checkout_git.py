"""Verify the worktree before building or running checkout experiments."""

import subprocess
from pathlib import Path


def clean_head(repository: Path) -> str:
    changes = subprocess.check_output(
        ["git", "-C", str(repository), "status", "--porcelain=v1", "--untracked-files=all", "--ignore-submodules=none"],
        text=True,
    )
    if changes:
        raise ValueError(f"Commit or remove these checkout changes before using the lab:\n{changes.rstrip()}")
    return subprocess.check_output(["git", "-C", str(repository), "rev-parse", "HEAD"], text=True).strip()
