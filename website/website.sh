#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
python=website/.venv/bin/python
output=build/website
requirements=website/requirements.txt

usage() {
    echo "Usage: website/website.sh {setup|serve [--dev-addr IP:PORT] [--external-origin URL]|build|validate|clean}"
}

setup() {
    local interpreter=${PYTHON:-python3}
    "$interpreter" -I -c 'import sys; sys.version_info >= (3, 11, 5) or sys.exit("Python 3.11.5+ is required")'
    "$interpreter" -I -m venv --without-pip website/.venv
    if ! "$python" -I -c 'import pip' 2>/dev/null; then
        if "$python" -I -c 'import ensurepip' 2>/dev/null; then
            "$python" -I -m ensurepip
        else
            "$python" -I website/scripts/bootstrap_pip.py
        fi
    fi
    "$python" -I -m pip install --disable-pip-version-check --no-deps -r "$requirements"
    "$python" -I -m pip check
    require_setup
}

require_setup() {
    if [[ ! -x "$python" || ! -f website/.venv/pyvenv.cfg ]]; then
        echo "Website environment is missing. Run website/website.sh setup." >&2
        exit 1
    fi
    "$python" -I website/scripts/check_requirements.py "$requirements"
}

restore_previous() {
    if [[ ! -e "$output/site" && -d "$output/previous" ]]; then
        mv -T -- "$output/previous" "$output/site"
    fi
}

publish_site() {
    trap restore_previous EXIT
    if [[ -d "$output/site" ]]; then
        mv -T -- "$output/site" "$output/previous"
    fi
    mv -T -- "$output/work" "$output/site"
    trap - EXIT
    rm -rf -- "$output/previous"
    echo "Website built in $output/site/"
}

if [[ $# -gt 1 && $1 != serve ]]; then
    usage >&2
    exit 2
fi

case "${1:-}" in
    -h|--help) usage; exit 0 ;;
    setup|serve|build|validate|clean) ;;
    *) usage >&2; exit 2 ;;
esac

# Lock a stable directory outside the tree removed by clean. The preview
# inherits this descriptor across exec and holds it until the server stops.
exec 9<website
if ! flock -n 9; then
    echo "Website is busy. Stop the preview or wait for the other command to finish." >&2
    exit 1
fi

case "$1" in
    setup) setup ;;
    serve)
        require_setup
        shift
        exec "$python" -E -s -m website.scripts.prepare_docs serve "$@"
        ;;
    build|validate)
        if [[ $1 == build ]]; then
            # Recover if an earlier build was killed before its EXIT trap ran.
            restore_previous
            rm -rf -- "$output/previous"
        fi
        require_setup
        "$python" -I -m pip check
        "$python" -E -s -m website.scripts.prepare_docs
        "$python" -I -m zensical build --strict
        if [[ ! -s "$output/work/index.html" ]]; then
            echo "Missing website entry point. Check docs/index.md." >&2
            exit 1
        fi
        if [[ $1 == build ]]; then
            publish_site
        fi
        ;;
    clean) rm -rf -- "$output" ;;
esac
