#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
arguments=("$@")
if [[ "${1:-}" == "--config" && $# -ge 2 ]]; then
  shift 2
elif [[ "${1:-}" == --config=* ]]; then
  shift
fi
python=python3
if ! python3 -c 'import yaml' 2>/dev/null; then
  if /usr/bin/python3 -c 'import yaml' 2>/dev/null; then
    python=/usr/bin/python3
  elif [[ "${1:-}" == "setup" ]]; then
    if [[ " $* " == *" --dry-run "* || " $* " == *" --help "* || " $* " == *" -h "* ]]; then
      echo "Install python3-yaml to inspect the setup plan: sudo apt-get install python3-yaml" >&2
      exit 1
    fi
    sudo apt-get update
    sudo apt-get install -y python3-yaml
    python=/usr/bin/python3
  fi
fi
exec "${python}" "${SCRIPT_DIR}/lab.py" "${arguments[@]}"
