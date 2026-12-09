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


def checkout_revision(lab_root: Path) -> dict[str, str | list[str]] | None:
    if not (lab_root / "config/kubeconfig").is_file():
        return None
    catalog = lab_root / "experiments"
    sha = clean_head(catalog)
    branch = subprocess.run(
        ["git", "-C", str(catalog), "symbolic-ref", "--quiet", "--short", "HEAD"],
        text=True, capture_output=True,
    )
    tags = subprocess.check_output(
        ["git", "-C", str(catalog), "tag", "--points-at", sha, "--sort=refname"],
        text=True,
    ).splitlines()
    revision: dict[str, str | list[str]] = {"sha": sha}
    if branch.returncode == 0:
        revision["branch"] = branch.stdout.strip()
    if tags:
        revision["tags"] = tags
    return revision


def verify_revision(lab_root: Path, expected: dict[str, str | list[str]]) -> None:
    actual = checkout_revision(lab_root)
    if actual is None or actual["sha"] != expected["sha"]:
        sha = actual["sha"] if actual else "unavailable"
        raise ValueError(f"Checkout changed after submission (expected {expected['sha']}, found {sha}). Submit the experiment again.")
