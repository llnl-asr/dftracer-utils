# SPDX-License-Identifier: MIT
"""The compile pipeline that plugins and jitted bodies share."""

import os
import shutil
import sys

import pytest

from dftracer.utils import _build
from dftracer.utils import dftracer_utils_ext as _ext
from dftracer.utils.errors import DFTUtilsError

from .jit_common import requires_cxx

only_windows = pytest.mark.skipif(sys.platform != "win32", reason="a rule of Windows")


@requires_cxx
def test_the_error_of_the_compiler_comes_first(tmp_path):
    # The source cannot be kept beside the library, which matters less.
    (tmp_path / "broken.cpp").mkdir()
    with pytest.raises(_build.BuildError, match="no_such_name"):
        _build.compile_source(
            "int x = no_such_name;", "broken", out=tmp_path / f"broken{_build.LIBRARY_SUFFIX}"
        )
    assert os.listdir(tmp_path) == ["broken.cpp"]


@requires_cxx
def test_an_output_needs_no_suffix(tmp_path):
    assert _build.compile_source("int unused;", "plain", out=tmp_path / "plain") == str(
        tmp_path / "plain"
    )
    assert (tmp_path / "plain").is_file()


@requires_cxx
def test_a_long_name_builds(tmp_path):
    # With the folder it stays below the 260 characters that Windows allows by default.
    name = "p" * (220 - len(str(tmp_path)))
    assert name
    out = tmp_path / f"{name}{_build.LIBRARY_SUFFIX}"
    assert _build.compile_source("int unused;", name, out=out) == str(out)
    assert out.is_file()


@requires_cxx
def test_a_failed_build_keeps_the_source_and_nothing_else(tmp_path):
    with pytest.raises(_build.BuildError):
        _build.compile_source(
            "no_such_type x;", "broken", out=tmp_path / f"broken{_build.LIBRARY_SUFFIX}"
        )
    assert os.listdir(tmp_path) == ["broken.cpp"]


def test_the_named_cache_needs_no_home(tmp_path, monkeypatch):
    for name in ("HOME", "USERPROFILE", "LOCALAPPDATA"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DFTRACER_UTILS_JIT_CACHE", str(tmp_path / "jit"))
    assert _build.cache_dir() == tmp_path / "jit"


@only_windows
def test_a_compiler_in_the_current_folder_is_not_taken(tmp_path, monkeypatch):
    shutil.copy(sys.executable, tmp_path / "clang-cl.exe")
    shutil.copy(sys.executable, tmp_path / "cl.exe")
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("CXX", raising=False)
    monkeypatch.setenv("PATH", os.environ["SystemRoot"])
    monkeypatch.setenv("ProgramFiles(x86)", str(tmp_path / "nothing"))
    with pytest.raises(_build.BuildError, match="no C\\+\\+ compiler found"):
        _build.compiler()
    monkeypatch.setenv("CXX", "cl")
    with pytest.raises(_build.BuildError, match="CXX names is not in PATH"):
        _build.compiler()
    monkeypatch.setenv("CXX", str(tmp_path / "gone" / "cl.exe"))
    with pytest.raises(_build.BuildError, match="CXX names is not there"):
        _build.compiler()
    monkeypatch.delenv("CXX")
    monkeypatch.setenv("PATH", f'"{tmp_path}"')
    assert _build.compiler() == str(tmp_path / "clang-cl.exe")


@only_windows
def test_cl_outside_visual_studio_says_so(tmp_path, monkeypatch):
    monkeypatch.delenv("INCLUDE", raising=False)
    with pytest.raises(_build.BuildError, match="no Visual Studio folder"):
        _build._compiler_env(str(tmp_path / "cl.exe"))


@only_windows
@requires_cxx
def test_flags_for_the_linker_are_taken(tmp_path):
    flags = ["/link", "/OUT:" + str(tmp_path / "other.dll")]
    with pytest.raises(FileNotFoundError):  # the linker wrote the other name
        _build.compile_source("int unused;", "plain", out=tmp_path / "p.dll", extra_flags=flags)
    assert (tmp_path / "other.dll").is_file()


def test_a_lock_of_a_closed_descriptor_is_an_error():
    with pytest.raises((OSError, DFTUtilsError)):
        _ext._try_lock(9999)
