# SPDX-License-Identifier: MIT
"""Load the extension first, and name the missing package when its libraries are absent."""

from __future__ import annotations

import importlib.util
import os
import sys
from pathlib import Path

NATIVE_DIR = "dftracer_utils_native"


def library_dirs(extension: Path) -> list[Path]:
    """The folders where the extension at ``extension`` looks for the libraries."""
    package = extension.parent.parent
    folder = "bin" if sys.platform == "win32" else "lib"
    dirs = (package / folder, package.parent / NATIVE_DIR / folder)
    if sys.platform == "win32":
        # The tools are in such a folder too, and an old install can leave a part.
        names = ("dftracer_utils.dll", "dftracer_utils_arrow.dll")
        return [path for path in dirs if all((path / name).is_file() for name in names)]
    return [path for path in dirs if path.is_dir()]


_EXTENSION = f"{__package__}.dftracer_utils_ext"

if sys.platform == "win32" and _EXTENSION not in sys.modules:
    # Windows has no rpath. Python looks for a DLL only in the folders added here.
    _spec = importlib.util.find_spec(_EXTENSION)
    if _spec is not None and _spec.origin is not None:
        # One folder, for the order in which Python looks through more is not known.
        for _path in library_dirs(Path(_spec.origin).resolve())[:1]:
            os.add_dll_directory(str(_path))

try:
    from . import dftracer_utils_ext  # noqa: F401
except ImportError as exc:
    spec = importlib.util.find_spec(_EXTENSION)
    if spec is None or spec.origin is None or library_dirs(Path(spec.origin)):
        raise
    raise ImportError(
        "the libraries of dftracer-utils are not beside it in "
        f"{Path(spec.origin).parents[2]}; reinstall both packages in one environment: "
        f"pip install --force-reinstall dftracer-utils dftracer-utils-native ({exc})"
    ) from exc
