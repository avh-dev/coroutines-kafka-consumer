#!/usr/bin/env bash

set -euo pipefail

if (( $# > 1 )); then
  echo "Usage: $0 [REPORT_OFFSET]" >&2
  exit 2
fi
REPORT_OFFSET="${1:-0}"
if [[ ! "${REPORT_OFFSET}" =~ ^(0|[1-9][0-9]*)$ ]]; then
  echo "REPORT_OFFSET must be a non-negative integer: ${REPORT_OFFSET}" >&2
  exit 2
fi

LAB_ROOT="${LAB_ROOT:-/opt/ckc-lab}"
script_dir="$(cd -- "$(dirname -- "$(realpath -- "${BASH_SOURCE[0]}")")" && pwd)"
repo_helpers="${script_dir}/../../../shared"
REPOSITORY_ENV="${LAB_ROOT}/config/repository.env"
if [[ -z "${CKC_REPOSITORY_ROOT:-}" && -f "${REPOSITORY_ENV}" ]]; then
  # shellcheck disable=SC1090
  source "${REPOSITORY_ENV}"
fi
if [[ -z "${CKC_REPOSITORY_ROOT:-}" && -f "${repo_helpers}/result_bundle/finalize.py" ]]; then
  CKC_REPOSITORY_ROOT="$(cd -- "${script_dir}/../../../../.." && pwd)"
fi
checkout_lab="${CKC_REPOSITORY_ROOT:+${CKC_REPOSITORY_ROOT}/.demo-infra/internal-lab}"
AWS_EXPERIMENTS_ROOT="${AWS_EXPERIMENTS_ROOT:-${CKC_REPOSITORY_ROOT:+${CKC_REPOSITORY_ROOT}/.demo-infra/experiments/aws}}"
EXPORTS_ROOT="${EXPORTS_ROOT:-${LAB_ROOT}/results/exports}"
ARCHIVE="${EXPORTS_ROOT}/latest-report.zip"

if [[ -n "${AWS_EXPERIMENTS_ROOT}" && ! -d "${AWS_EXPERIMENTS_ROOT}" ]]; then
  printf 'Warning: AWS experiment results directory does not exist: %s\n' \
    "${AWS_EXPERIMENTS_ROOT}" >&2
fi

report_candidates=()

consider_report_root() {
  local summary_file="$1"
  local candidate_report_root="$2"
  local source="$3"
  local source_lab="$4"
  local report_file timestamp candidate_timestamp
  local -a candidate_report_files=()

  [[ -f "${summary_file}" && -d "${candidate_report_root}" ]] || return 0
  mapfile -d '' candidate_report_files < <(
    find "${candidate_report_root}" -mindepth 2 -type f -name report.md -print0 | sort -z
  )
  (( ${#candidate_report_files[@]} > 0 )) || return 0

  timestamp=-1
  for report_file in "${candidate_report_files[@]}"; do
    candidate_timestamp="$(stat -c '%Y' "${report_file}")"
    if (( candidate_timestamp > timestamp )); then
      timestamp="${candidate_timestamp}"
    fi
  done
  report_candidates+=("${timestamp}"$'\t'"${candidate_report_root}"$'\t'"${source}"$'\t'"${source_lab}")
}

consider_internal_experiments() {
  local root="$1" source_lab="$2" candidate
  [[ -d "${root}" ]] || return 0
  while IFS= read -r -d '' candidate; do
    consider_report_root "${candidate}/summary.json" "${candidate}/reports" "internal-lab:${candidate}" "${source_lab}"
  done < <(find "${root%/}/" -mindepth 1 -maxdepth 1 -type d -print0)
}

if [[ -n "${INTERNAL_EXPERIMENTS_ROOT:-}" ]]; then
  consider_internal_experiments "${INTERNAL_EXPERIMENTS_ROOT}" "${LAB_ROOT}"
else
  installed_results="${LAB_ROOT}/results/experiments"
  if [[ -n "${checkout_lab}" && -d "${checkout_lab}/results/experiments" ]]; then
    consider_internal_experiments "${checkout_lab}/results/experiments" "${checkout_lab}"
  fi
  if [[ -z "${checkout_lab}" || ! "${checkout_lab}/results/experiments" -ef "${installed_results}" ]]; then
    consider_internal_experiments "${installed_results}" "${LAB_ROOT}"
  fi
fi

if [[ -n "${AWS_EXPERIMENTS_ROOT}" && -d "${AWS_EXPERIMENTS_ROOT}" ]]; then
  while IFS= read -r -d '' candidate; do
    consider_report_root "${candidate}/result/summary.json" "${candidate}/result/reports" "aws:${candidate}" "${LAB_ROOT}"
  done < <(find "${AWS_EXPERIMENTS_ROOT}" -mindepth 1 -maxdepth 1 -type d -print0)
fi

if (( ${#report_candidates[@]} == 0 )); then
  echo "No completed report was found under internal-lab or AWS experiment results." >&2
  exit 1
fi

mapfile -t sorted_report_candidates < <(
  printf '%s\n' "${report_candidates[@]}" | sort -t $'\t' -k1,1nr -k2,2
)
if (( REPORT_OFFSET >= ${#sorted_report_candidates[@]} )); then
  printf 'Report offset %s is unavailable; %s completed report(s) found.\n' \
    "${REPORT_OFFSET}" "${#sorted_report_candidates[@]}" >&2
  exit 1
fi

IFS=$'\t' read -r selected_timestamp report_root report_source source_lab \
  <<< "${sorted_report_candidates[REPORT_OFFSET]}"
mapfile -d '' report_files < <(find "${report_root}" -mindepth 2 -type f -name report.md -print0 | sort -z)

mkdir -p "${EXPORTS_ROOT}"
temporary_dir="$(mktemp -d "${EXPORTS_ROOT}/.latest-report.XXXXXX")"
temporary_archive="${temporary_dir}/latest-report.zip"
trap 'rm -rf -- "${temporary_dir}"' EXIT

helpers="${LAB_ROOT}/helpers"
if [[ -f "${repo_helpers}/result_bundle/finalize.py" ]]; then
  helpers="${repo_helpers}"
fi
PYTHONPATH="${helpers}${PYTHONPATH:+:${PYTHONPATH}}" \
  python3 - "${temporary_archive}" "${report_root}" "${source_lab}" "${CKC_REPOSITORY_ROOT:-}" "${report_files[@]}" <<'PY'
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile

from result_bundle.finalize import copy_report_model, portable_replacements, strip_legacy_report_links

archive_path, reports_path, lab_path, checkout, *report_files = sys.argv[1:]
reports_root = Path(reports_path)
replacements = portable_replacements(
    reports_root.parent, lab_root=Path(lab_path), checkout=Path(checkout) if checkout else None,
)
with TemporaryDirectory(dir=Path(archive_path).parent) as staging, ZipFile(
    archive_path, "w", compression=ZIP_DEFLATED, strict_timestamps=False,
) as archive:
    for report_file in report_files:
        directory = Path(report_file).parent
        base = directory if len(report_files) == 1 else reports_root
        for asset in sorted(directory.rglob("*")):
            if asset.is_symlink() or not asset.is_file():
                continue
            name = asset.relative_to(base)
            if asset.name == "report-model.yaml":
                portable = Path(staging) / "report-model.yaml"
                copy_report_model(asset, portable, replacements)
                archive.write(portable, name)
            elif asset.name == "report.md":
                archive.writestr(name.as_posix(), strip_legacy_report_links(asset.read_text(encoding="utf-8")))
            elif asset.suffix == ".svg":
                archive.write(asset, name)
PY

chmod 0644 "${temporary_archive}"
mv -f -- "${temporary_archive}" "${ARCHIVE}"
rmdir -- "${temporary_dir}"
trap - EXIT
printf 'source=%s\noffset=%s\n' "${report_source}" "${REPORT_OFFSET}" >&2
printf '%s\n' "${ARCHIVE}"
