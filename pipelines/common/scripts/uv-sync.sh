#!/bin/sh
set -eu

requirements_file="$(mktemp)"
trap 'rm -f "$requirements_file"' EXIT

uv sync --all-packages --frozen --no-dev --no-build \
    --no-install-package thrift \
    --no-install-package pure-sasl

python - "$requirements_file" <<'PYTHON'
import sys
import tomllib
from pathlib import Path

exceptions = ("thrift", "pure-sasl")
lock = tomllib.loads(Path("uv.lock").read_text())
packages = {package["name"]: package for package in lock["package"]}
requirements = []

for name in exceptions:
    package = packages.get(name)
    source = package.get("sdist") if package else None
    if source is None:
        raise RuntimeError(f"Expected a locked source distribution for {name}")
    requirements.append(f"{name} @ {source['url']} --hash={source['hash']}")

Path(sys.argv[1]).write_text("\n".join(requirements) + "\n")
PYTHON

# Build only the locked source-only exceptions; all other packages remain no-build.
uv pip install --python .venv/bin/python --no-deps --require-hashes -r "$requirements_file"
