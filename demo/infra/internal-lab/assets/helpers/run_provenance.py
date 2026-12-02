"""Accepted checkout revisions and observed workload image identities."""

import json
import subprocess
from pathlib import Path
from typing import Any

from checkout_git import clean_head
from registry_images import check_checkout_launch


def checkout_revision(lab_root: Path) -> dict[str, str] | None:
    if not (lab_root / "config/kubeconfig").is_file():
        return None
    catalog = lab_root / "experiments"
    sha = clean_head(catalog)
    branch = subprocess.run(
        ["git", "-C", str(catalog), "symbolic-ref", "--quiet", "--short", "HEAD"],
        text=True, capture_output=True,
    )
    return {"sha": sha, **({"branch": branch.stdout.strip()} if branch.returncode == 0 else {})}


def verify_revision(lab_root: Path, expected: dict[str, str]) -> None:
    actual = checkout_revision(lab_root)
    if actual is None or actual["sha"] != expected["sha"]:
        sha = actual["sha"] if actual else "unavailable"
        raise ValueError(f"Checkout changed after submission (expected {expected['sha']}, found {sha}). Submit the experiment again.")


def resolved_definitions(resolved: Any) -> dict[str, Any]:
    # Normalize JSON object keys consistently between acceptance and execution.
    return json.loads(json.dumps({
        "experiment": resolved.snapshot,
        "test": resolved.test.definition,
        "targets": {target.id: target.test.definition for target in resolved.targets},
    }))


def accept_checkout(lab_root: Path, paths: list[Path]) -> dict[str, Any] | None:
    revision = checkout_revision(lab_root)
    if revision is None:
        return None
    check_checkout_launch(lab_root)
    from experiment_test import resolve_internal_lab_experiment

    catalog = (lab_root / "experiments").resolve()
    for path in paths:
        if path.resolve().parent != catalog or subprocess.run(
            ["git", "-C", str(catalog), "ls-files", "--error-unmatch", "--", str(path.resolve())],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        ).returncode:
            raise ValueError(f"{path}: checkout experiments must be tracked in {catalog}")
    definitions = {
        path.name: resolved_definitions(resolve_internal_lab_experiment(path)[0])
        for path in dict.fromkeys(paths)
    }
    verify_revision(lab_root, revision)
    return {"revision": revision, "definitions": definitions}


def record_run_provenance(
    run_dir: Path, revision: dict[str, str], builds: dict[str, Any],
) -> dict[str, Any]:
    metadata_path = run_dir / "run-metadata.json"
    if not metadata_path.is_file():
        return {}
    observations_path = run_dir / "image-observations.jsonl"
    observations = []
    if observations_path.is_file():
        for line in observations_path.read_text(encoding="utf-8").splitlines():
            try:
                observations.append(json.loads(line))
            except json.JSONDecodeError:
                # The observer may have been killed during its last write.
                continue
    known = {
        f"{build['registry']}/ckc-perf/{service}@{build['digest']}": (service, build)
        for service, build in builds.items()
    }
    images = {}
    for observation in observations:
        reference = observation["image"]
        service, build = known.get(reference, (None, None))
        image = images.setdefault(reference, {
            "reference": reference,
            **({"service": service, "build": build} if build else {}),
            "containers": [],
        })
        container = {key: value for key, value in observation.items() if key != "image"}
        if container not in image["containers"]:
            image["containers"].append(container)
    provenance = {"revision": revision, "images": list(images.values())}
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    metadata["provenance"] = provenance
    temporary = metadata_path.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    temporary.replace(metadata_path)
    return provenance
