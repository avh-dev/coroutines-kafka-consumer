#!/usr/bin/env python3

from __future__ import annotations

import argparse
from pathlib import Path

from checkout_imports import add_shared_import_path

add_shared_import_path()

from experiment_report import generate_experiment_reports
from experiment_report.analyze import load_yaml
from experiment_report.generate import write_report
from experiment_report.model import ExperimentReport


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate Markdown and SVG reports for an internal-lab experiment set.")
    parser.add_argument("summary", help="Experiment summary path, result directory, or saved model with --from-model")
    parser.add_argument("--lab-root", default="/opt/ckc-lab")
    parser.add_argument("--prometheus-url", default="http://127.0.0.1:30090")
    parser.add_argument(
        "--reanalyze-audit",
        action="store_true",
        help="Rebuild audit summaries with the current resolved SLA profile before rendering reports.",
    )
    parser.add_argument("--from-model", action="store_true", help="Render from report-model.yaml without collecting evidence")
    parser.add_argument("--output-dir", type=Path, help="Output directory for --from-model")
    args = parser.parse_args()
    if args.from_model and args.reanalyze_audit:
        parser.error("--from-model cannot be combined with --reanalyze-audit")
    if args.output_dir and not args.from_model:
        parser.error("--output-dir requires --from-model")
    return args


def main() -> int:
    args = parse_args()
    summary = Path(args.summary)
    if args.from_model:
        report_dir = args.output_dir or summary.parent
        write_report(report_dir, ExperimentReport.from_dict(load_yaml(summary)))
        print(report_dir / "report.md")
        return 0
    if summary.is_dir():
        summary = summary / "summary.json"
    for report in generate_experiment_reports(
        summary,
        Path(args.lab_root),
        args.prometheus_url,
        reanalyze_audit=args.reanalyze_audit,
    ):
        print(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
