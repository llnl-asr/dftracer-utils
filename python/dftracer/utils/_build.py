# SPDX-License-Identifier: MIT
"""The one compile pipeline for DFTracer plugins and ops: resolve the ABI include
dir, select a compiler, and build a source text or file to a loadable shared object.

``@jit.plugin``, ``@jit.op``, ``@dft.udf`` and the ``dftracer_plugin`` console
script all build through it. Include-dir resolution order:
(1) ``DFTRACER_UTILS_PLUGIN_INCLUDE``, (2) headers bundled in the installed package or in
``dftracer-utils-native`` (``<pkg>/include``), (3) the source-tree parent walk (dev checkout).

The compiler, the flags and the digest of everything but the source are resolved
once per environment (:func:`toolchain`), so a cached build costs one hash of its
source and one ``stat``.
"""

from __future__ import annotations

import contextlib
import functools
import hashlib
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import NamedTuple, Sequence, Tuple

from . import dftracer_utils_ext
from .dftracer_utils_ext import PLUGIN_ABI_VERSION

LIBRARY_SUFFIX = ".dll" if sys.platform == "win32" else ".so"


class BuildError(Exception):
    """Include-dir resolution failed or the compiler rejected the source."""


class Toolchain(NamedTuple):
    """What every build in one environment shares."""

    include: str
    cxx: str
    flags: Tuple[str, ...]
    stamp: str
    """A digest of the compiler, the include dir, the platform and the ABI headers;
    a source digest starts from it, so a change to any of them is a new cache key."""


def include_dir() -> str:
    """Resolve the directory that contains ``dftracer/utils/plugins/abi.h``."""
    env = os.environ.get("DFTRACER_UTILS_PLUGIN_INCLUDE")
    if env:
        return env
    rel = Path("dftracer") / "utils" / "plugins" / "abi.h"
    # dftracer/include in a self-contained install, dftracer_utils_native/include
    # in a PyPI install, include/ in a source checkout.
    for base in Path(__file__).resolve().parents:
        for include in (base / "include", base / "dftracer_utils_native" / "include"):
            if (include / rel).is_file():
                return str(include)
    raise BuildError("cannot locate the plugin include dir; set DFTRACER_UTILS_PLUGIN_INCLUDE")


def _native_file(name: str) -> str:
    # The extension, not this file: an editable install keeps the tools beside it.
    package = Path(dftracer_utils_ext.__file__).resolve().parent.parent
    for root in (package, package.parent / "dftracer_utils_native"):
        path = root / name
        if path.is_file():
            return str(path)
    raise BuildError(f"cannot find {name} beside {package}")


def tool(name: str) -> str:
    """The path of the installed command line tool ``name``."""
    return _native_file(f"bin/{name}.exe" if sys.platform == "win32" else f"bin/{name}")


def compiler() -> str:
    if sys.platform == "win32":
        cxx = os.environ.get("CXX")
        if not cxx:
            return _windows_compiler()
        if os.path.dirname(cxx):
            if shutil.which(cxx) is None:
                raise BuildError(f"the compiler {cxx} that CXX names is not there")
            return cxx
        found = _on_path(cxx)
        if found is None:
            raise BuildError(f"the compiler {cxx} that CXX names is not in PATH")
        return found
    return os.environ.get("CXX") or shutil.which("c++") or shutil.which("clang++") or "c++"


def _on_path(program: str) -> str | None:
    # shutil.which looks in the current folder first, where anyone may have put a file.
    name = program if program.lower().endswith(".exe") else f"{program}.exe"
    for entry in os.environ.get("PATH", "").split(os.pathsep):
        folder = entry.strip('"')
        path = os.path.join(folder, name)
        if os.path.isabs(folder) and os.path.isfile(path):
            return path
    return None


def _windows_compiler() -> str:
    on_path = _on_path("clang-cl") or _on_path("cl")
    if on_path:
        return on_path
    # Visual Studio puts its compilers in PATH only in its own command prompt.
    programs = os.environ.get("ProgramFiles(x86)") or r"C:\Program Files (x86)"
    vswhere = Path(programs) / "Microsoft Visual Studio" / "Installer" / "vswhere.exe"
    if vswhere.is_file():
        query = [str(vswhere), "-latest", "-products", "*", "-utf8"]
        query += ["-requires", "Microsoft.VisualStudio.Component.VC.Tools.x86.x64"]
        found = _run([*query, "-property", "installationPath"]).stdout.strip()
        if found:
            tools = Path(found) / "VC" / "Tools"
            clang = tools / "Llvm" / "x64" / "bin" / "clang-cl.exe"
            if clang.is_file():
                return str(clang)
            versions = sorted((tools / "MSVC").glob("*/bin/Hostx64/x64/cl.exe"))
            if versions:
                return str(versions[-1])
    raise BuildError(
        "no C++ compiler found; install the Visual Studio Build Tools with "
        "'Desktop development with C++', or name a compiler in CXX"
    )


def _run(
    command: Sequence[str], env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        command, capture_output=True, encoding="utf-8", errors="replace", env=env, check=False
    )


def _takes_cl_flags(cxx: str) -> bool:
    return Path(cxx).stem.lower() in ("cl", "clang-cl")


def _compiler_env(cxx: str) -> dict[str, str] | None:
    """The environment ``cxx`` needs, or None for the one of this process."""
    # clang-cl finds the headers of Visual Studio by itself, and cl does not.
    if Path(cxx).stem.lower() != "cl" or os.environ.get("INCLUDE"):
        return None
    return {**os.environ, **_visual_studio_env(cxx)}


@functools.cache
def _visual_studio_env(cxx: str) -> dict[str, str]:
    toolset = next((folder for folder in Path(cxx).parents if folder.name.upper() == "VC"), None)
    if toolset is None or not toolset.is_absolute():
        raise BuildError(f"{cxx} is in no Visual Studio folder; run in its command prompt")
    setup = toolset / "Auxiliary" / "Build" / "vcvars64.bat"
    shell = os.environ.get("COMSPEC") or "cmd.exe"
    # /u: `set` prints UTF-16, and else the code page of the console.
    proc = subprocess.run(
        f'"{shell}" /d /u /s /c ""{setup}" >nul 2>&1 && set"', capture_output=True, check=False
    )
    lines = proc.stdout.decode("utf-16-le", errors="replace").splitlines()
    variables = dict(line.split("=", 1) for line in lines if "=" in line[1:])
    wanted = {name.upper(): value for name, value in variables.items()}
    if "INCLUDE" not in wanted:
        raise BuildError(f"{setup} did not set up the compiler {cxx}")
    return {name: wanted[name] for name in ("INCLUDE", "LIB", "LIBPATH", "PATH") if name in wanted}


@functools.cache
def _is_gcc(cxx: str) -> bool:
    # GCC binds the statics of inline functions and templates as GNU unique
    # symbols, which keep a dlopen-ed plugin mapped after dlclose.
    try:
        proc = _run([cxx, "--version"])
    except OSError:
        return False
    text = proc.stdout.lower()
    return "clang" not in text and ("free software foundation" in text or "gcc" in text)


@functools.cache
def _cxx_version(cxx: str) -> str:
    # A compiler upgraded in place keeps its path; its version line must still
    # change the cache key.
    try:
        proc = _run([cxx, "--version"])
    except OSError:
        return ""
    # cl prints its version to stderr.
    return proc.stdout + proc.stderr


def _plugin_abi_headers(base: Path) -> list[Path]:
    # plugins/abi.h plus every part header it includes (plugins/abi/*.h),
    # sorted so the cache key hashes them in a fixed order.
    plugins_dir = base / "plugins"
    headers = [plugins_dir / "abi.h"]
    headers += sorted((plugins_dir / "abi").glob("*.h"))
    return headers


def _host_abi_version() -> int:
    # The loaded extension is the host a JIT plugin is loaded into, so its
    # version is the one the plugin must carry.
    return int(PLUGIN_ABI_VERSION)


def _ensure_abi_version_header(include: str) -> str | None:
    """Write dftracer/utils/plugins/abi_version.h into the JIT cache when
    ``include`` has none (a source checkout, where CMake writes the header into
    its build tree), stamped with the loaded host's plugin ABI version. Returns
    the extra include directory to add, or None when ``include`` already has
    one (an installed package or a CMake build tree)."""
    rel = Path("dftracer") / "utils" / "plugins" / "abi_version.h"
    if (Path(include) / rel).is_file():
        return None
    version = _host_abi_version()
    overlay = cache_dir() / f"abi_version_include-{version:x}"
    header_path = overlay / rel
    header_path.parent.mkdir(parents=True, exist_ok=True)
    text = (
        "#ifndef DFTRACER_UTILS_PLUGINS_ABI_VERSION_H\n"
        "#define DFTRACER_UTILS_PLUGINS_ABI_VERSION_H\n\n"
        f"#define DFTRACER_UTILS_PLUGIN_ABI_VERSION_MAJOR {version >> 16}\n"
        f"#define DFTRACER_UTILS_PLUGIN_ABI_VERSION_MINOR {(version >> 8) & 0xFF}\n"
        f"#define DFTRACER_UTILS_PLUGIN_ABI_VERSION_PATCH {version & 0xFF}\n"
        f"#define DFTRACER_UTILS_PLUGIN_ABI_VERSION 0x{version:X}u\n\n"
        "#endif  // DFTRACER_UTILS_PLUGINS_ABI_VERSION_H\n"
    )
    if not header_path.is_file() or header_path.read_text() != text:
        # Whole or not at all, for another process may compile with it now.
        tmp = header_path.with_name(f"{rel.name}.{_unique()}")
        tmp.write_text(text)
        _publish(tmp, header_path, is_cached=True)
    return str(overlay)


def cache_dir() -> Path:
    env = os.environ.get("DFTRACER_UTILS_JIT_CACHE")
    if env:
        base = Path(env)
    else:
        local = os.environ.get("LOCALAPPDATA") if sys.platform == "win32" else None
        caches = Path(local) if local else Path.home() / ".cache"
        base = caches / "dftracer-utils" / "jit"
    base.mkdir(parents=True, exist_ok=True)
    return base


def _abi_fingerprint(include: str) -> str:
    # A compiled plugin's struct layout depends on the ABI headers, so a change
    # to them must invalidate the cache - the emitted source text alone would
    # not, silently reusing a .so built against an incompatible layout.
    h = hashlib.sha256()
    base = Path(include) / "dftracer" / "utils"
    for path in _plugin_abi_headers(base):
        try:
            h.update(path.read_bytes())
        except OSError:
            h.update(b"\0")
    try:
        h.update((base / "dataframe/c_api.h").read_bytes())
    except OSError:
        h.update(b"\0")
    return h.hexdigest()[:16]


def _make_toolchain() -> Toolchain:
    include = include_dir()
    cxx = compiler()
    gcc = _is_gcc(cxx)
    if _takes_cl_flags(cxx):
        flags = ["/nologo", "/std:c++20", "/utf-8", "/EHsc", "/bigobj", "/MD", "/LD"]
        flags.append(f"-I{include}")
        if Path(cxx).stem.lower() == "cl":
            flags.append("/Zc:preprocessor")
    else:
        flags = ["-std=c++20", "-shared", f"-I{include}"]
        if sys.platform != "win32":
            flags.append("-fPIC")
    if sys.platform == "win32":
        # A DLL names the library of each function it calls when it is linked.
        flags.append(_native_file("lib/dftracer_utils.lib"))
    if gcc:
        flags.append("-fno-gnu-unique")
    overlay = _ensure_abi_version_header(include)
    if overlay:
        flags.append(f"-I{overlay}")
    if sys.platform == "darwin":
        flags += ["-undefined", "dynamic_lookup"]
    parts = [
        include,
        cxx,
        _cxx_version(cxx),
        "no-gnu-unique" if gcc else "",
        sys.platform,
        _abi_fingerprint(include),
        str(_host_abi_version()),
    ]
    stamp = hashlib.sha256("\0".join(parts).encode("utf-8")).hexdigest()
    return Toolchain(include, cxx, tuple(flags), stamp)


_TOOLCHAIN_ENV = (
    "CXX",
    "PATH",
    "HOME",
    "LOCALAPPDATA",
    "DFTRACER_UTILS_PLUGIN_INCLUDE",
    "DFTRACER_UTILS_JIT_CACHE",
)
_TOOLCHAINS: dict[tuple[str | None, ...], Toolchain] = {}


def toolchain() -> Toolchain:
    """The compiler, flags and cache stamp for the current environment, computed on
    the first call and again only when the compiler, ``PATH``, the include dir or
    the cache dir changes."""
    key = tuple(os.environ.get(name) for name in _TOOLCHAIN_ENV)
    tc = _TOOLCHAINS.get(key)
    if tc is None:
        tc = _TOOLCHAINS[key] = _make_toolchain()
    return tc


def cflags() -> list[str]:
    """Compile flags a plugin needs: C++20 and a shared library."""
    return list(toolchain().flags)


def source_digest(source: str, extra_flags: Sequence[str] = ()) -> str:
    """The cache key of ``source`` built with ``extra_flags`` in this environment."""
    h = hashlib.sha256(toolchain().stamp.encode("utf-8"))
    for flag in extra_flags:
        h.update(b"\0" + flag.encode("utf-8"))
    h.update(b"\0\0" + source.encode("utf-8"))
    return h.hexdigest()[:16]


def _unique() -> str:
    return f"{os.getpid()}.{threading.get_ident()}"


def _publish(tmp: Path, out: Path, *, is_cached: bool) -> None:
    # Windows refuses to replace a loaded library, and for a moment also a file that a
    # virus scanner reads.
    attempts = 10 if sys.platform == "win32" else 1
    for attempt in range(1, attempts + 1):
        try:
            os.replace(tmp, out)
            return
        except PermissionError:
            if sys.platform == "win32" and is_cached and out.is_file():
                break  # it is the same build
            if attempt == attempts:
                raise
            time.sleep(0.02)
    with contextlib.suppress(OSError):
        tmp.unlink()


def _compile(src: Path, out: Path, extra_flags: Sequence[str], *, is_cached: bool) -> None:
    # Built in a folder beside the final name and renamed, so a process or thread that
    # builds the same source at the same time never loads a half-written library.
    # cl opens no path past 260 characters, so the folder does not repeat the name.
    tc = toolchain()
    with tempfile.TemporaryDirectory(
        prefix=".build.", dir=out.parent, ignore_cleanup_errors=True
    ) as folder:
        tmp = Path(folder) / out.name
        cmd = [tc.cxx, *tc.flags]
        if _takes_cl_flags(tc.cxx):
            # It adds the suffix itself to a name that has none.
            tmp = tmp.with_suffix(LIBRARY_SUFFIX)
            # /Tp: a .c source is C++ here too, as with the other compilers.
            cmd += [f"/Tp{src}", f"/Fo{folder}{os.sep}", f"/Fe{tmp}"]
            has_link = any(flag.lower() in ("/link", "-link") for flag in extra_flags)
            cmd += [*extra_flags, *([] if has_link else ["/link"]), "/Brepro"]
        else:
            cmd += [*extra_flags, "-o", str(tmp), str(src)]
        proc = _run(cmd, _compiler_env(tc.cxx))
        if proc.returncode != 0:
            # cl prints its errors to stdout.
            raise BuildError(proc.stderr + proc.stdout)
        _publish(tmp, out, is_cached=is_cached)


def compile_source(
    source: str,
    name: str,
    *,
    out: str | os.PathLike[str] | None = None,
    cache: str | os.PathLike[str] | None = None,
    extra_flags: Sequence[str] = (),
    group: str = "",
) -> str:
    """Compile the C++ ``source`` to a loadable library and return its path.

    With ``out`` unset the library is ``<cache>/<group>/<digest>/<name>.so`` (``.dll`` on
    Windows), where
    the digest covers the source, the flags and the toolchain, so an unchanged
    source never recompiles; ``cache`` replaces the default cache dir; ``name`` is the library's file stem, which the host
    uses to name a plugin and its store namespaces. With ``out`` set it always
    compiles to that path. The source is kept beside the library as ``.cpp``.
    Raises :class:`BuildError` on a compile failure."""
    extra = list(extra_flags)
    if out is not None:
        out_path = Path(out)
    else:
        base = Path(cache) if cache is not None else cache_dir()
        out_path = base / group / source_digest(source, extra) / f"{name}{LIBRARY_SUFFIX}"
        if out_path.is_file():
            return str(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    src_path = out_path.with_suffix(".cpp")
    tmp_src = out_path.with_name(f"{name}.{_unique()}.cpp")
    tmp_src.write_text(source, encoding="utf-8")
    is_cached = out is None
    try:
        _compile(tmp_src, out_path, extra, is_cached=is_cached)
    except Exception:
        # The source stays for the reader of the error, which matters more.
        with contextlib.suppress(OSError):
            _publish(tmp_src, src_path, is_cached=is_cached)
        with contextlib.suppress(OSError):
            tmp_src.unlink()
        raise
    _publish(tmp_src, src_path, is_cached=is_cached)
    return str(out_path)


def compile_file(src: str | os.PathLike[str], out: str | os.PathLike[str] | None = None) -> str:
    """Compile the source file ``src`` to a loadable library and return its path.

    With ``out`` unset, the output is a content-hashed path in the cache dir named
    after ``src``'s stem, so an unchanged source never recompiles."""
    src_path = Path(src)
    if out is not None:
        out_path = Path(out)
    else:
        digest = source_digest(src_path.read_text(encoding="utf-8"))
        out_path = cache_dir() / digest / f"{src_path.stem}{LIBRARY_SUFFIX}"
        if out_path.is_file():
            return str(out_path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
    _compile(src_path, out_path, (), is_cached=out is None)
    return str(out_path)
