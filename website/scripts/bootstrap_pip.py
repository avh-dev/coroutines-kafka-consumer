"""Install pip inside a new venv on Python distributions without ensurepip."""

import hashlib
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.request import urlopen

WHEEL = "pip-26.1.2-py3-none-any.whl"
URL = (
    "https://files.pythonhosted.org/packages/5d/95/"
    "6b5cb3461ea5673ba0995989746db58eb18b91b54dbf331e72f569540946/" + WHEEL
)
SHA256 = "382ff9f685ee3bc25864f820aa50505825f10f5458ffff07e30a6d96e5715cab"

if sys.prefix == sys.base_prefix:
    sys.exit("Run this helper only in the website virtual environment.")

with tempfile.TemporaryDirectory() as directory:
    wheel = Path(directory) / WHEEL
    with urlopen(URL, timeout=30) as response:
        data = response.read()
    if hashlib.sha256(data).hexdigest() != SHA256:
        sys.exit(f"SHA-256 mismatch for {WHEEL}")
    wheel.write_bytes(data)
    subprocess.run(
        [sys.executable, "-m", "pip", "install", "--no-index", "--ignore-installed", str(wheel)],
        env={"PYTHONPATH": str(wheel)},
        check=True,
    )
