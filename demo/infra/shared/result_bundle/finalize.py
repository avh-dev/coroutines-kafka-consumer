from __future__ import annotations

import json
import gzip
import os
import re
import shutil
import tarfile
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import yaml

from .loki_snapshot import build_loki_snapshot


FINAL_STATUSES = {"complete", "failed", "interrupted"}
SENSITIVE_NAMES = {".terraform", "terraform.tfstate", "terraform.tfstate.backup", "kubeconfig", "secrets"}
SENSITIVE_KEY = re.compile(r"(?:password|passwd|secret|token|credential|private[_-]?key|access[_-]?key)", re.I)
TEXT_SECRET = re.compile(
    r"(?im)(\b(?:password|passwd|secret|token|credential|private[_-]?key|access[_-]?key)\b\s*[:=]\s*)([^\s,;]+)"
)
AWS_ACCESS_KEY = re.compile(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b")
RESTORE_FILES = {
    "docker-compose.yml",
    "import-grafana-annotations.py",
    "import-loki.py",
    "loki.yaml",
    "select_port.py",
}


def redact_value(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: "<redacted>" if SENSITIVE_KEY.search(str(key)) else redact_value(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [redact_value(item) for item in value]
    if isinstance(value, str):
        return AWS_ACCESS_KEY.sub(
            "<redacted-aws-access-key>",
            TEXT_SECRET.sub(r"\1<redacted>", value),
        )
    return value


def portable_value(value: Any, replacements: dict[str, str]) -> Any:
    if isinstance(value, dict):
        return {key: portable_value(item, replacements) for key, item in value.items()}
    if isinstance(value, list):
        return [portable_value(item, replacements) for item in value]
    if isinstance(value, str):
        for source, target in replacements.items():
            value = value.replace(source, target)
    return value


def copy_evidence_file(source: Path, target: Path, replacements: dict[str, str] | None = None) -> None:
    replacements = replacements or {}
    if source.suffix.lower() == ".jsonl":
        with source.open(encoding="utf-8") as input_stream, target.open("w", encoding="utf-8") as output_stream:
            for line_number, line in enumerate(input_stream, 1):
                try:
                    document = json.loads(line)
                except json.JSONDecodeError as error:
                    raise ValueError(f"Invalid JSONL in {source} at line {line_number}: {error}") from error
                transformed = portable_value(redact_value(document), replacements)
                output_stream.write(json.dumps(transformed, sort_keys=True) + "\n")
        shutil.copystat(source, target)
        return
    if source.suffix.lower() == ".json":
        try:
            document = json.loads(source.read_text(encoding="utf-8"))
            target.write_text(
                json.dumps(portable_value(redact_value(document), replacements), indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            return
        except (UnicodeDecodeError, json.JSONDecodeError):
            pass
    if source.suffix.lower() in {".yaml", ".yml"}:
        try:
            document = yaml.load(source.read_text(encoding="utf-8"), Loader=getattr(yaml, "CSafeLoader", yaml.SafeLoader))
            target.write_text(
                yaml.dump(
                    portable_value(redact_value(document), replacements),
                    Dumper=getattr(yaml, "CSafeDumper", yaml.SafeDumper),
                    sort_keys=False,
                ),
                encoding="utf-8",
            )
            return
        except (UnicodeDecodeError, yaml.YAMLError):
            pass
    if source.suffix.lower() in {".env", ".log", ".txt", ".properties", ".sh", ".tftpl", ".jsonl"} or source.name in {"stdout", "stderr"}:
        try:
            content = source.read_text(encoding="utf-8")
            content = TEXT_SECRET.sub(r"\1<redacted>", content)
            content = AWS_ACCESS_KEY.sub("<redacted-aws-access-key>", content)
            for source_path, portable_path in replacements.items():
                content = content.replace(source_path, portable_path)
            target.write_text(content, encoding="utf-8")
            shutil.copystat(source, target)
            return
        except UnicodeDecodeError:
            pass
    shutil.copy2(source, target)


def copy_portable(source: Path, target: Path, replacements: dict[str, str]) -> bool:
    if not source.is_file():
        return False
    target.parent.mkdir(parents=True, exist_ok=True)
    copy_evidence_file(source, target, replacements)
    return True


def copy_report_model(source: Path, target: Path, replacements: dict[str, str]) -> None:
    if not source.is_file():
        return
    with source.open(encoding="utf-8") as stream:
        model = yaml.load(stream, Loader=getattr(yaml, "CSafeLoader", yaml.SafeLoader))
    if not isinstance(model, dict):
        raise ValueError(f"Expected a YAML mapping in {source}")
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", encoding="utf-8") as stream:
        yaml.dump(
            portable_value(redact_value(model), replacements), stream,
            Dumper=getattr(yaml, "CSafeDumper", yaml.SafeDumper), sort_keys=False,
        )


def copy_portable_tree(
    source: Path,
    target: Path,
    replacements: dict[str, str],
    *,
    suffixes: set[str] | None = None,
) -> None:
    if not source.is_dir():
        return
    for path in sorted(source.rglob("*")):
        if not path.is_file() or any(part in SENSITIVE_NAMES for part in path.relative_to(source).parts):
            continue
        if suffixes is not None and path.suffix.lower() not in suffixes and path.name not in suffixes:
            continue
        copy_portable(path, target / path.relative_to(source), replacements)


def copy_compressed_audit_log(source: Path, destination: Path) -> bool:
    sources = sorted(source.glob("chunks/audit-*.log.gz"))
    sources += sorted(source.glob("chunks/audit-*.log"))
    sources += sorted(source.glob("audit-*.log.gz"))
    sources += sorted(source.glob("audit-*.log"))
    if not sources:
        return False
    with destination.open("wb") as output:
        for path in sources:
            if path.name.endswith(".gz"):
                with path.open("rb") as input_stream:
                    shutil.copyfileobj(input_stream, output)
            else:
                with path.open("rb") as input_stream, gzip.GzipFile(
                    fileobj=output,
                    mode="wb",
                    compresslevel=1,
                    mtime=0,
                ) as compressed:
                    shutil.copyfileobj(input_stream, compressed)
    return True


def run_directories(result_root: Path) -> list[Path]:
    summary = result_root / "summary.json"
    if summary.is_file():
        value = json.loads(summary.read_text(encoding="utf-8"))
        paths = []
        for experiment in value.get("experiments", []):
            for target in experiment.get("targets", []):
                configured_value = str(target.get("run_dir") or "").strip()
                if not configured_value:
                    continue
                configured = Path(configured_value)
                if not configured.is_absolute():
                    configured = result_root / configured
                try:
                    if configured.is_dir():
                        paths.append(configured)
                except OSError:
                    # Relocated results can retain an absolute controller path
                    # that is absent or not traversable on the archive host.
                    # Fall back to the bundled result/runs directories below.
                    continue
        if paths:
            return paths
    nested = result_root / "runs"
    if nested.is_dir():
        return sorted(path for path in nested.iterdir() if path.is_dir())
    return [result_root] if (result_root / "run-metadata.json").is_file() else []


def create_archive(source: Path, target: Path, root_name: str) -> None:
    partial = target.with_suffix(target.suffix + ".partial")
    partial.unlink(missing_ok=True)
    with tarfile.open(partial, "w:gz", compresslevel=1) as archive:
        archive.add(source, arcname=root_name, recursive=True)
    os.replace(partial, target)


def strip_legacy_report_links(markdown: str) -> str:
    markdown = markdown.replace(" · [Detailed diagnostics](report-diagnostics.md)", "")
    return re.sub(
        r"^#{2,3} Full evidence\n\n"
        r"(?:Evidence bundle and audit archive links are added when the result is finalized\."
        r"|\[Evidence bundle(?: index)?\]\([^\n]+)[ \t]*\n?",
        "",
        markdown,
        flags=re.MULTILINE,
    )


def copy_report(
    report_dir: Path,
    output_dir: Path,
    *,
    experiment: str,
    environment: str,
    status: str,
    replacements: dict[str, str] | None = None,
    embedded: bool = False,
) -> None:
    report = report_dir / "report.md"
    output_dir.mkdir(parents=True, exist_ok=True)
    temporary = output_dir / "report.md.partial"
    markdown = (
        report.read_text(encoding="utf-8")
        if report.is_file()
        else f"# Experiment {experiment}\n\n- Environment: `{environment}`\n- Status: `{status}`\n\nNo generated metrics report was available.\n"
    )
    if report.is_file() and '<header class="report-header">' not in markdown:
        lines = markdown.splitlines(keepends=True)
        insertion = 1 if lines and lines[0].startswith("#") else 0
        lines[insertion:insertion] = [f"\n> Environment: `{environment}` · Status: `{status}`\n"]
        markdown = "".join(lines)
    markdown = strip_legacy_report_links(markdown)
    if embedded:
        for source in sorted((report_dir / "raw").glob("*-audit-summary.yaml")):
            copy_portable(source, output_dir / "audit" / source.name, replacements or {})
    copy_report_model(report_dir / "report-model.yaml", output_dir / "report-model.yaml", replacements or {})
    asset_names = {
        path.name for path in report_dir.iterdir()
        if report_dir.is_dir() and path.is_file() and path.suffix.lower() in {".svg", ".png", ".webp", ".jpg", ".jpeg"}
    } if report_dir.is_dir() else set()
    for name in asset_names:
        markdown = re.sub(rf"\((?:\./)?{re.escape(name)}\)", f"(assets/{name})", markdown)
    temporary.write_text(markdown, encoding="utf-8")
    os.replace(temporary, output_dir / "report.md")
    assets_partial = output_dir / "assets.partial"
    if assets_partial.exists():
        shutil.rmtree(assets_partial)
    assets_partial.mkdir()
    for path in sorted(report_dir.iterdir()) if report_dir.is_dir() else []:
        if path.is_file() and path.suffix.lower() in {".svg", ".png", ".webp", ".jpg", ".jpeg"}:
            shutil.copy2(path, assets_partial / path.name)
    assets = output_dir / "assets"
    if assets.exists():
        shutil.rmtree(assets)
    os.replace(assets_partial, assets)


def timestamp_from(value: str) -> str | None:
    match = re.search(r"(20\d{6})[T-]?(\d{6})Z?", value)
    return f"{match.group(1)}T{match.group(2)[:4]}Z" if match else None


def result_identity(experiment: str, result_root: Path) -> str:
    timestamp = timestamp_from(result_root.name) or timestamp_from(result_root.parent.name)
    summary = result_root / "summary.json"
    document = json.loads(summary.read_text(encoding="utf-8")) if summary.is_file() else {}
    timestamp = timestamp or timestamp_from(str(document.get("experiment_set_id") or ""))
    if timestamp is None:
        starts = [
            str(target.get("started_at") or "")
            for item in document.get("experiments", [])
            for target in item.get("targets", [])
            if target.get("started_at")
        ]
        if starts:
            parsed = datetime.fromisoformat(min(starts).replace("Z", "+00:00"))
            timestamp = parsed.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    timestamp = timestamp or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    name = re.sub(r"[^a-zA-Z0-9._-]+", "-", experiment.strip().lower()).strip("-") or "experiment"
    return f"ckc-experiment-{name}-{timestamp}"


def evidence_readme(identity: str, experiment: str, environment: str, status: str) -> str:
    return f"""# Experiment evidence: {identity}

| Field | Value |
| --- | --- |
| Experiment | `{experiment}` |
| Environment | `{environment}` |
| Status | `{status}` |
| Result | `{identity}` |

Read `report/report.md` directly in a Markdown viewer. Its images are included in `report/assets/`.

## Restore the Grafana dashboard

Inspect `start-grafana.sh`, `stop-grafana.sh`, and `restore/_implementation/` before running the restore. If the publication provides a SHA-256 checksum, compare it with the output of `sha256sum` on the downloaded archive.

The restore uses public Docker Hub images from `grafana/grafana`, `grafana/loki`, and either `prom/prometheus` or `victoriametrics/victoria-metrics`, depending on the included metrics snapshot. The Compose file and launcher specify the exact image digests. Docker needs access to the registry if those images are not already cached.

Compose mounts the dashboard and service configuration read-only from the extracted bundle. It stages the preserved metrics in `restore/_implementation/.runtime/`, which also holds the container runtime data. Loki opens its prepared chunks and TSDB index directly from the writable `restore/loki-data/` directory when the bundle includes logs. Grafana and Loki bind to `127.0.0.1` by default, starting at host ports `3002` and `3102`. The metrics service is reachable inside the Compose network.

Run `./start-grafana.sh` to open the dashboard with preserved metrics and logs. Docker with Compose, Python 3, and curl are required. The command prints the selected Grafana URL and leaves the containers running in the background. Grafana opens without a login or password and permits Explore and ad-hoc query editing. Keep the loopback binding when using anonymous access. Run `./stop-grafana.sh` when you are finished.

## Contents

- `report/` — the Markdown report and its images.
- `restore/` — only the dashboard, Loki and metrics snapshots, and private restore implementation.
- `deployment/` — resolved experiment inputs, generated Kubernetes resources, and execution logs.
- `lab/` — environment construction commands and, for AWS, the exact Terraform sources and resolved inputs.
- `diagnostics/` — stub preparation identity, raw Thread Stats snapshots, Kafka metadata, HPA rescale events, packet captures, capture metadata, and packet-analysis outputs.
"""


def audit_readme(identity: str, experiment: str, status: str) -> str:
    return f"""# Experiment audit: {identity}

Independent raw audit evidence for experiment `{experiment}` with final status `{status}`.
Each target is stored below `targetN.<name>/`. A target contains its summary, analyzer progress, and one gzip-compressed `audit.log.gz`; `summary.yaml` at this level combines the target summaries.
"""


def repository_root() -> Path | None:
    source = Path(__file__).resolve()
    relative = Path("demo/infra/shared/result_bundle/finalize.py")
    for candidate in source.parents:
        if (candidate / relative).resolve() == source:
            return candidate
    return None


def portable_replacements(
    result_root: Path, *, lab_root: Path | None = None, checkout: Path | None = None,
) -> dict[str, str]:
    result = result_root.resolve()
    values = {
        str(result): "$RESULT_DIR",
        "/opt/ckc-lab": "$LAB_ROOT",
        "/opt/ckc-runner": "$RUNNER_ROOT",
    }
    if lab_root is not None:
        values.setdefault(str(lab_root.resolve()), "$LAB_ROOT")
    repository = checkout.resolve() if checkout is not None else repository_root()
    if repository is not None:
        values[str(repository)] = "$REPOSITORY"
    if result.name == "result":
        values[str(result.parent)] = "$SESSION_DIR"
    return dict(sorted(values.items(), key=lambda item: len(item[0]), reverse=True))


def build_restore(
    result_root: Path,
    destination: Path,
    restore_sources: Iterable[Path],
    replacements: dict[str, str],
) -> None:
    implementation = destination / "_implementation"
    for source in tuple(restore_sources) or (Path(__file__).with_name("restore"),):
        if not source.is_dir():
            continue
        for name in RESTORE_FILES:
            copy_portable(source / name, implementation / name, replacements)
        copy_portable_tree(source / "provisioning", implementation / "provisioning", replacements)
        copy_portable(source / "start-grafana.sh", destination.parent / "start-grafana.sh", replacements)
        copy_portable(source / "stop-grafana.sh", destination.parent / "stop-grafana.sh", replacements)
    run_dirs = run_directories(result_root)
    metrics_path = "metrics/victoriametrics-data.tar.gz"
    metrics_root = next(
        (root for root in (result_root, *run_dirs) if (root / metrics_path).is_file()),
        result_root,
    )
    dashboard_path = "config/ckc-experiment.json"
    for root in (result_root, metrics_root, *run_dirs):
        if copy_portable(root / dashboard_path, destination / "dashboard/ckc-experiment.json", replacements):
            copy_portable(root / "config/ckc-annotations.json", destination / "dashboard/ckc-annotations.json", replacements)
            break
    root_loki = sorted((result_root / "logs/loki").glob("*.jsonl"))
    loki_sources = [(path, path.name) for path in root_loki] or [
        (path, f"{run_dir.name}-{path.name}")
        for run_dir in run_dirs
        for path in sorted((run_dir / "logs/loki").glob("*.jsonl"))
    ]
    if loki_sources:
        with tempfile.TemporaryDirectory(prefix="loki-records-", dir=destination.parent) as temporary:
            records = []
            for source, name in loki_sources:
                target = Path(temporary) / name
                copy_portable(source, target, replacements)
                records.append(target)
            build_loki_snapshot(implementation, records, destination / "loki-data")
    metrics_archive = metrics_root / metrics_path
    if metrics_archive.is_file():
        copy_portable(metrics_archive, destination / "victoriametrics-data.tar.gz", replacements)
    else:
        copy_portable_tree(result_root / "metrics/prometheus", destination / "prometheus", replacements)


def materialized_roots(result_root: Path) -> list[Path]:
    roots = sorted(path for path in result_root.glob("*-materialized") if path.is_dir())
    session_materialized = (result_root.parent if result_root.name == "result" else result_root) / "materialized"
    if session_materialized.is_dir():
        roots.append(session_materialized)
    return roots


def target_names_by_run(result_root: Path) -> dict[str, str]:
    summary = result_root / "summary.json"
    document = json.loads(summary.read_text(encoding="utf-8")) if summary.is_file() else {}
    return {
        Path(str(target.get("run_dir"))).name: str(target.get("target") or target.get("name"))
        for experiment in document.get("experiments", [])
        for target in experiment.get("targets", [])
        if target.get("run_dir") and (target.get("target") or target.get("name"))
    }


def build_deployment(result_root: Path, report_dir: Path, destination: Path, replacements: dict[str, str]) -> None:
    raw = report_dir / "raw"
    for name in ("accepted-checkout.json", "hardware-snapshot.json"):
        copy_portable(result_root / name, destination / name, replacements)
    for name in ("experiment.yaml", "resolved-experiment.yaml", "acceptance.yaml"):
        copy_portable(raw / name, destination / name, replacements)
    for root in materialized_roots(result_root):
        copy_portable(root / "implementation-profiles.yaml", destination / "implementation-profiles.yaml", replacements)
        if not (destination / "resolved-experiment.yaml").is_file():
            copy_portable(root / "resolved-experiment.yaml", destination / "resolved-experiment.yaml", replacements)
        for target_dir in sorted(path for path in root.iterdir() if path.is_dir()):
            target = destination / "targets" / target_dir.name
            for source in sorted(target_dir.glob("*.yaml")):
                section = "kubernetes" if source.name in {"load-test.yaml", "project-deployment.yaml"} else "definition"
                copy_portable(source, target / section / source.name, replacements)
    target_names = target_names_by_run(result_root)
    for run_dir in run_directories(result_root):
        target = destination / "targets" / target_names.get(run_dir.name, run_dir.name)
        for name in ("run-metadata.json", "run-status.json", "final-delivery.json", "consumer-drain.json"):
            copy_portable(run_dir / name, target / "definition" / name, replacements)
        copy_portable_tree(run_dir / "generated", target / "kubernetes", replacements, suffixes={".yaml", ".yml"})
        copy_portable(run_dir / "logs/runner/session.log", target / "execution.log", replacements)
    logs = sorted(result_root.glob("*.log"))
    if logs:
        copy_portable(logs[0], destination / "commands.log", replacements)


def build_diagnostics(result_root: Path, destination: Path, replacements: dict[str, str]) -> None:
    target_names = target_names_by_run(result_root)
    for run_dir in run_directories(result_root):
        target = destination / "targets" / target_names.get(run_dir.name, run_dir.name)
        diagnostics = run_dir / "diagnostics"
        copy_portable(diagnostics / "kafka-metadata.json", target / "kafka-metadata.json", replacements)
        copy_portable(diagnostics / "hpa-events.jsonl", target / "hpa-events.jsonl", replacements)
        copy_portable(diagnostics / "stubs-preparation.json", target / "stubs-preparation.json", replacements)
        copy_portable(diagnostics / "warmup-scale-up.json", target / "warmup-scale-up.json", replacements)
        copy_portable_tree(diagnostics / "thread-stats", target / "thread-stats", replacements)
        copy_portable_tree(diagnostics / "tcpdump", target / "tcpdump", replacements)
        copy_portable_tree(diagnostics / "pcap-analysis", target / "pcap-analysis", replacements)
        copy_portable(run_dir / "cluster-diagnostics/pod-health.json", target / "pod-health.json", replacements)
        warmup = run_dir / "warmup-kafka"
        if warmup.is_dir():
            copy_portable_tree(warmup, target / "warmup-kafka", replacements)
            for broker_log in sorted((run_dir / "logs").glob("ckc-app-ckc-warmup-kafka-*.log")):
                copy_portable(broker_log, target / "warmup-kafka" / broker_log.name, replacements)
            for previous_log in sorted((run_dir / "cluster-diagnostics/previous-logs").glob("ckc-app-ckc-warmup-kafka-*.log")):
                copy_portable(previous_log, target / "warmup-kafka/previous-logs" / previous_log.name, replacements)


def build_lab(result_root: Path, destination: Path, environment: str, replacements: dict[str, str]) -> None:
    if environment == "aws":
        session = result_root.parent if result_root.name == "result" else result_root
        copy_portable(session / "commands.log", destination / "commands.log", replacements)
        cost_destination = destination / "warmup-node-cost.json"
        if not copy_portable(session / "cost-evidence/warmup-node.json", cost_destination, replacements):
            copy_portable(result_root / "cost/warmup-node.json", cost_destination, replacements)
        copy_portable(session / "cleanup-report.json", destination / "cleanup-report.json", replacements)
        repository = repository_root()
        if repository is None:
            raise RuntimeError("AWS evidence finalization requires a repository checkout")
        copy_portable(
            repository / "demo/infra/aws/runner-assets/bin/create-lab.sh",
            destination / "scripts/create-lab.sh",
            replacements,
        )
        terraform_root = destination / "terraform"
        modules = {
            "load-lab": repository / "demo/infra/aws/assets/terraform/load-lab",
            "runner": repository / "demo/infra/aws/terraform/runner",
            "session-artifacts": repository / "demo/infra/aws/terraform/session-artifacts",
        }
        for name, source in modules.items():
            copy_portable_tree(
                source,
                terraform_root / name,
                replacements,
                suffixes={".tf", ".hcl", ".tftpl"},
            )
        state_path = session / "session.json"
        state = json.loads(state_path.read_text(encoding="utf-8")) if state_path.is_file() else {}
        stack_names = {"lab": "load-lab", "runner": "runner", "artifacts": "session-artifacts"}
        for stack, target_name in stack_names.items():
            variables = (state.get("terraform", {}).get(stack, {}) or {}).get("variables")
            if isinstance(variables, dict):
                target = terraform_root / target_name / "resolved.auto.tfvars.json"
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(
                    json.dumps(portable_value(redact_value(variables), replacements), indent=2, sort_keys=True) + "\n",
                    encoding="utf-8",
                )
        for run_dir in run_directories(result_root):
            copy_portable_tree(run_dir / "config/lab-evidence/helm", destination / "helm", replacements)
        destination.mkdir(parents=True, exist_ok=True)
        (destination / "README.md").write_text(
            "# AWS lab construction\n\n`commands.log` preserves the executed controller commands and Terraform apply output. `terraform/` contains the exact module sources and resolved variables used for the disposable lab, runner, and artifact transport. `scripts/create-lab.sh` is the runner-side lab configuration entrypoint; generated third-party chart values are under `helm/` when Helm was used. Terraform state and credentials are intentionally excluded.\n",
            encoding="utf-8",
        )
    else:
        destination.mkdir(parents=True, exist_ok=True)
        (destination / "README.md").write_text(
            "# Internal lab\n\nThe experiment used the pre-existing internal lab; it did not provision or destroy the lab. Deployment commands and generated Kubernetes inputs are preserved under `../deployment/`.\n",
            encoding="utf-8",
        )


def build_audit(
    result_root: Path,
    destination: Path,
    identity: str,
    experiment: str,
    status: str,
    replacements: dict[str, str],
) -> None:
    destination.mkdir(parents=True, exist_ok=True)
    (destination / "README.md").write_text(audit_readme(identity, experiment, status), encoding="utf-8")
    summaries: list[dict[str, Any]] = []
    target_names = target_names_by_run(result_root)
    for index, run_dir in enumerate(run_directories(result_root), start=1):
        audit = run_dir / "audit"
        if audit.is_dir():
            target_name = re.sub(r"[^A-Za-z0-9._-]+", "-", target_names.get(run_dir.name, run_dir.name)).strip("-") or run_dir.name
            target = destination / f"target{index}.{target_name}"
            target.mkdir(parents=True, exist_ok=True)
            for name in ("summary.yaml", "analyzer-progress.log", "acceptance.json"):
                source = audit / name
                if source.is_file():
                    copy_portable(source, target / name, replacements)
            copy_portable(run_dir / "diagnostics" / "warmup-scale-up.json", target / "warmup-scale-up.json", replacements)
            copy_compressed_audit_log(audit, target / "audit.log.gz")
            summary = audit / "summary.yaml"
            if summary.is_file():
                summaries.append({
                    "target": target.name,
                    "summary": portable_value(
                        redact_value(yaml.safe_load(summary.read_text(encoding="utf-8"))),
                        replacements,
                    ),
                })
    if summaries:
        (destination / "summary.yaml").write_text(
            yaml.safe_dump({"targets": summaries}, sort_keys=False, allow_unicode=True),
            encoding="utf-8",
        )


def finalize(
    *,
    result_root: Path,
    report_dir: Path,
    output_dir: Path,
    experiment: str,
    environment: str,
    status: str,
    restore_sources: Iterable[Path] = (),
    replace: bool = False,
) -> dict[str, Path]:
    if status not in FINAL_STATUSES:
        raise ValueError(f"Unsupported final artifact status: {status}")
    result_root = result_root.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    identity = result_identity(experiment, result_root)
    final_dir = output_dir / identity
    if final_dir.exists() and not replace:
        raise FileExistsError(f"Final experiment result already exists: {final_dir}")
    replacements = portable_replacements(result_root)
    with tempfile.TemporaryDirectory(prefix="ckc-finalize-", dir=output_dir) as temporary:
        staging = Path(temporary)
        publish_root = staging / identity
        evidence_root = staging / "evidence"
        audit_root = staging / "audit"
        publish_root.mkdir()
        evidence_root.mkdir()
        build_audit(result_root, audit_root / "audit", identity, experiment, status, replacements)
        audit_name = f"{identity}-audit.tar.gz"
        audit_target = publish_root / audit_name
        create_archive(audit_root, audit_target, identity)
        (evidence_root / "README.md").write_text(
            evidence_readme(identity, experiment, environment, status), encoding="utf-8"
        )
        copy_report(
            report_dir, evidence_root / "report", experiment=experiment,
            environment=environment, status=status, replacements=replacements, embedded=True,
        )
        build_restore(result_root, evidence_root / "restore", restore_sources, replacements)
        build_deployment(result_root, report_dir, evidence_root / "deployment", replacements)
        build_lab(result_root, evidence_root / "lab", environment, replacements)
        build_diagnostics(result_root, evidence_root / "diagnostics", replacements)
        evidence_name = f"{identity}-evidence.tar.gz"
        evidence_target = publish_root / evidence_name
        create_archive(evidence_root, evidence_target, identity)
        copy_report(
            report_dir,
            publish_root / "report",
            experiment=experiment,
            environment=environment,
            status=status,
            replacements=replacements,
        )
        if final_dir.exists():
            shutil.rmtree(final_dir)
        os.replace(publish_root, final_dir)
    return {
        "root": final_dir,
        "report": final_dir / "report/report.md",
        "report_assets": final_dir / "report/assets",
        "evidence": final_dir / f"{identity}-evidence.tar.gz",
        "audit": final_dir / f"{identity}-audit.tar.gz",
    }
