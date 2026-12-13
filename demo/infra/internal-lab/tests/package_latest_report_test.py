from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
import zipfile
from pathlib import Path

import yaml


SCRIPT = Path(__file__).resolve().parents[1] / "assets/bin/package-latest-report.sh"


class PackageLatestReportTest(unittest.TestCase):
    def test_installed_lab_discovers_checkout_reports_without_counting_a_link_twice(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            installed = root / "installed"
            checkout = root / "repository"
            checkout_lab = checkout / ".demo-infra/internal-lab"
            installed_results = installed / "results/experiments"
            checkout_results = checkout_lab / "results/experiments"
            aws_root = checkout / ".demo-infra/experiments/aws"
            (installed / "config").mkdir(parents=True)
            (installed / "config/repository.env").write_text(f"CKC_REPOSITORY_ROOT={checkout}\n")

            for experiment, label, mtime in (
                (installed_results / "001", "installed", 100),
                (aws_root / "session/result", "aws", 200),
                (checkout_results / "002", "checkout", 300),
            ):
                reports = experiment / "reports" / label
                reports.mkdir(parents=True)
                (experiment / "summary.json").write_text("{}")
                report = reports / "report.md"
                report.write_text(label)
                os.utime(report, (mtime, mtime))

            with (checkout_results / "002/reports/checkout/report-model.yaml").open("w") as model:
                yaml.safe_dump({"config_path": str(checkout_lab / "config/lab.env")}, model)
            env = {**os.environ, "LAB_ROOT": str(installed)}
            for key in ("CKC_REPOSITORY_ROOT", "AWS_EXPERIMENTS_ROOT", "INTERNAL_EXPERIMENTS_ROOT", "EXPORTS_ROOT"):
                env.pop(key, None)

            def package(*args: str, **overrides: str) -> tuple[str, str, dict | None]:
                result = subprocess.run(
                    ["bash", str(SCRIPT), *args], env={**env, **overrides},
                    text=True, capture_output=True, check=True,
                )
                with zipfile.ZipFile(result.stdout.strip()) as archive:
                    model = yaml.safe_load(archive.read("report-model.yaml")) if "report-model.yaml" in archive.namelist() else None
                    return result.stderr, archive.read("report.md").decode(), model

            source, report, model = package()
            self.assertIn(f"source=internal-lab:{checkout_results / '002'}", source)
            self.assertEqual("checkout", report)
            self.assertEqual({"config_path": "$LAB_ROOT/config/lab.env"}, model)
            self.assertEqual("aws", package("1")[1])
            self.assertEqual("installed", package("2")[1])
            self.assertEqual("aws", package(INTERNAL_EXPERIMENTS_ROOT=str(installed_results))[1])

            (installed_results / "001").rename(checkout_results / "001")
            installed_results.rmdir()
            installed_results.symlink_to(checkout_results, target_is_directory=True)
            self.assertEqual("checkout", package()[1])
            self.assertEqual({"config_path": "$LAB_ROOT/config/lab.env"}, package()[2])
            self.assertEqual("aws", package("1")[1])
            self.assertEqual("installed", package("2")[1])

    def test_packages_newest_completed_report_across_internal_lab_and_aws(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            lab_root = Path(directory)
            aws_root = lab_root / "aws"
            internal = lab_root / "results/experiments/001"
            internal_report = internal / "reports/internal"
            internal_report.mkdir(parents=True)
            (internal / "summary.json").write_text("{}", encoding="utf-8")
            (internal_report / "report.md").write_text("internal", encoding="utf-8")
            os.utime(internal_report / "report.md", (100, 100))

            aws = aws_root / "s-001/result"
            aws_report = aws / "reports/aws"
            aws_report.mkdir(parents=True)
            (aws / "summary.json").write_text("{}", encoding="utf-8")
            (aws_report / "report.md").write_text(
                "aws\n\n[Report model](report-model.yaml) · [Detailed diagnostics](report-diagnostics.md)\n\n"
                "## Full evidence\n\n[Evidence bundle](../evidence.tar.gz) · [Audit archive](../audit.tar.gz)\n",
                encoding="utf-8",
            )
            (aws_report / "load-profile.svg").write_text("<svg/>", encoding="utf-8")
            model = aws_report / "report-model.yaml"
            original = (
                f"run_dir: {aws}/runs/run-a\n"
                f"lab_config: {lab_root}/config/example.yaml\n"
                "settings:\n  api_token: test-only-token\n"
            )
            model.write_text(original, encoding="utf-8")
            (aws_report / "report-diagnostics.md").write_text("[Main report](report.md)", encoding="utf-8")
            os.utime(aws_report / "report.md", (200, 200))

            incomplete = aws_root / "s-002/result"
            incomplete.mkdir(parents=True)
            (incomplete / "summary.json").write_text("{}", encoding="utf-8")
            result = subprocess.run(
                ["bash", str(SCRIPT)],
                env={
                    **os.environ,
                    "LAB_ROOT": str(lab_root),
                    "AWS_EXPERIMENTS_ROOT": str(aws_root),
                },
                text=True,
                capture_output=True,
                check=True,
            )

            archive = lab_root / "results/exports/latest-report.zip"
            self.assertEqual(str(archive), result.stdout.strip())
            self.assertIn("source=aws:", result.stderr)
            with zipfile.ZipFile(archive) as package:
                self.assertEqual(
                    ["load-profile.svg", "report-model.yaml", "report.md"],
                    sorted(package.namelist()),
                )
                self.assertEqual("aws\n\n[Report model](report-model.yaml)", package.read("report.md").decode().strip())
                self.assertEqual({
                    "run_dir": "$RESULT_DIR/runs/run-a",
                    "lab_config": "$LAB_ROOT/config/example.yaml",
                    "settings": {"api_token": "<redacted>"},
                }, yaml.safe_load(package.read("report-model.yaml")))
            self.assertEqual(original, model.read_text(encoding="utf-8"))

            previous_archive = archive.read_bytes()
            model.write_text("settings: [unterminated", encoding="utf-8")
            invalid = subprocess.run(
                ["bash", str(SCRIPT)],
                env={**os.environ, "LAB_ROOT": str(lab_root), "AWS_EXPERIMENTS_ROOT": str(aws_root)},
                capture_output=True,
            )
            self.assertNotEqual(0, invalid.returncode)
            self.assertEqual(previous_archive, archive.read_bytes())
            model.write_text(original, encoding="utf-8")

            previous = subprocess.run(
                ["bash", str(SCRIPT), "1"],
                env={
                    **os.environ,
                    "LAB_ROOT": str(lab_root),
                    "AWS_EXPERIMENTS_ROOT": str(aws_root),
                },
                text=True,
                capture_output=True,
                check=True,
            )
            self.assertIn("source=internal-lab:", previous.stderr)
            self.assertIn("offset=1", previous.stderr)
            with zipfile.ZipFile(archive) as package:
                self.assertEqual("internal", package.read("report.md").decode())

            os.utime(internal_report / "report.md", (300, 300))
            result = subprocess.run(
                ["bash", str(SCRIPT)],
                env={
                    **os.environ,
                    "LAB_ROOT": str(lab_root),
                    "AWS_EXPERIMENTS_ROOT": str(aws_root),
                },
                text=True,
                capture_output=True,
                check=True,
            )
            self.assertIn("source=internal-lab:", result.stderr)
            with zipfile.ZipFile(archive) as package:
                self.assertEqual("internal", package.read("report.md").decode())

            unavailable = subprocess.run(
                ["bash", str(SCRIPT), "2"],
                env={
                    **os.environ,
                    "LAB_ROOT": str(lab_root),
                    "AWS_EXPERIMENTS_ROOT": str(aws_root),
                },
                text=True,
                capture_output=True,
            )
            self.assertEqual(1, unavailable.returncode)
            self.assertIn("Report offset 2 is unavailable; 2 completed report(s) found.", unavailable.stderr)

    def test_rejects_invalid_report_offset(self) -> None:
        result = subprocess.run(
            ["bash", str(SCRIPT), "previous"],
            text=True,
            capture_output=True,
        )
        self.assertEqual(2, result.returncode)
        self.assertIn("REPORT_OFFSET must be a non-negative integer", result.stderr)

    def test_reports_a_stale_aws_results_path(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            lab_root = Path(directory)
            internal = lab_root / "results/experiments/001"
            internal_report = internal / "reports/internal"
            internal_report.mkdir(parents=True)
            (internal / "summary.json").write_text("{}", encoding="utf-8")
            (internal_report / "report.md").write_text("internal", encoding="utf-8")
            missing_aws_root = lab_root / "removed-worktree/.demo-infra/experiments/aws"

            result = subprocess.run(
                ["bash", str(SCRIPT)],
                env={
                    **os.environ,
                    "LAB_ROOT": str(lab_root),
                    "AWS_EXPERIMENTS_ROOT": str(missing_aws_root),
                },
                text=True,
                capture_output=True,
                check=True,
            )

            self.assertIn(
                f"Warning: AWS experiment results directory does not exist: {missing_aws_root}",
                result.stderr,
            )

if __name__ == "__main__":
    unittest.main()
