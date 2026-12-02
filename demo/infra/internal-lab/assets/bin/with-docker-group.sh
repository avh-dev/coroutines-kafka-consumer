#!/usr/bin/env bash
set -euo pipefail

# The login and its user service manager can predate bootstrap's usermod.
if [[ " $(id -Gn) " == *" docker "* ]]; then
  exec "$@"
fi
if [[ " $(id -Gn "$(id -un)") " != *" docker "* ]]; then
  echo "The current user needs the docker group. Run lab setup first." >&2
  exit 1
fi
command="$(python3 -c 'import shlex, sys; print(shlex.join(sys.argv[1:]))' "$@")"
exec sg docker -c "exec ${command}"
