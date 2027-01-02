# SPDX-License-Identifier: MIT
"""Load a script of scripts/ci as a module."""

import importlib.util
import sys
from pathlib import Path

import pytest

FOLDER = Path(__file__).resolve().parents[2] / "scripts" / "ci"


def load(name):
    if not (FOLDER / f"{name}.py").is_file():
        pytest.skip("not a source checkout", allow_module_level=True)
    # scripts/ci on sys.path would hide the PyPI package `packaging`.
    if name != "github_api" and "github_api" not in sys.modules:
        sys.modules["github_api"] = load("github_api")
    if name.startswith("local/") and str(FOLDER / "local") not in sys.path:
        sys.path.append(str(FOLDER / "local"))
    spec = importlib.util.spec_from_file_location(f"{name}_script", FOLDER / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module
