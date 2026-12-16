"""Compare installed distributions with the website's exact version pins."""

import sys
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

requirements = Path(sys.argv[1])
errors = []
for number, line in enumerate(requirements.read_text(encoding="utf-8").splitlines(), 1):
    pin = line.partition("#")[0].strip()
    if not pin:
        continue
    name, _, expected = pin.partition("==")
    if not name or not expected:
        sys.exit(f"{requirements}:{number}: expected package==version, got {pin!r}")
    try:
        installed = version(name)
    except PackageNotFoundError:
        installed = "not installed"
    if installed != expected:
        errors.append(f"{requirements}:{number}: expected {pin}, found {installed}")

if errors:
    sys.exit("\n".join([*errors, "Run website/website.sh setup."]))
