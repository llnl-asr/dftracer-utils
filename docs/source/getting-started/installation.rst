:description: Install dftracer-utils with pip, or link its C++ libraries and C ABI from your own CMake project.

Installation
============

Install the Python package with pip. No compiler is needed on Linux
(x86_64 and aarch64, glibc 2.28 or later) and on macOS (arm64).

.. code-block:: bash

   pip install dftracer-utils

pip also installs ``dftracer-utils-native``, which holds the libraries, the
command line tools and the C and C++ headers. Each version of
``dftracer-utils`` needs one exact version of it, so do not install or upgrade it
on its own. On another platform pip builds both packages from source.

Verify it:

.. code-block:: bash

   python -c "import dftracer.utils as d; print(d.__version__)"

Development builds
------------------

A development build of the ``develop`` branch comes out after a night in which
all tests pass:

.. code-block:: bash

   pip install --pre dftracer-utils
   uv pip install --prerelease allow dftracer-utils

uv needs the option also when you name one development version, because that
version needs a development version of ``dftracer-utils-native``.

Check where a file comes from
-----------------------------

Each file on PyPI and in a GitHub release has a signed record of the commit and the
workflow that built it. PyPI shows it on the page of the file. To check a file
that you downloaded, use the GitHub CLI:

.. code-block:: bash

   gh attestation verify <file> --repo llnl-asr/dftracer-utils

Build from source
-----------------

To build from source, with the CMake presets and build options, see
:doc:`../developers`. A build from source gives you the C++ libraries and the C
ABI.

Link against dftracer-utils
---------------------------

Each `GitHub release <https://github.com/llnl-asr/dftracer-utils/releases>`_ has a
package with the libraries, the headers and the tools for Linux (x86_64 and
aarch64) and macOS (arm64). Unpack it, and use it from your own CMake project:

.. code-block:: cmake

   find_package(dftracer_utils REQUIRED)

   add_executable(my_tool main.cpp)
   target_link_libraries(my_tool PRIVATE dftracer::utils)

.. code-block:: bash

   mkdir dftracer-utils
   tar -xzf dftracer-utils-<version>-linux-x86_64.tar.gz -C dftracer-utils
   cmake -S . -B build -DCMAKE_PREFIX_PATH="$PWD/dftracer-utils"

On Linux, the shared libraries work with GCC 12 or later. The static libraries
need GCC 14 or later.

The file ``dftracer-utils-<version>-wasm.tar.gz`` has the headers and static libraries for a
browser or Node, as 64-bit WebAssembly with threads and SIMD. It has no tools.
Build your program with the Emscripten version that
`install_emsdk.sh <https://github.com/llnl-asr/dftracer-utils/blob/develop/scripts/ci/install_emsdk.sh>`_
names, because another version can break the link:

.. code-block:: bash

   emcmake cmake -S . -B build \
     -DCMAKE_PREFIX_PATH="$PWD/dftracer-utils" -DCMAKE_FIND_ROOT_PATH="$PWD/dftracer-utils" \
     -DCMAKE_C_FLAGS="-pthread -m64" -DCMAKE_CXX_FLAGS="-pthread -m64" \
     -DCMAKE_EXE_LINKER_FLAGS="-sPROXY_TO_PTHREAD=1 -sALLOW_MEMORY_GROWTH=1 -sMAXIMUM_MEMORY=4GB"

For a program in Node, add ``-sNODERAWFS=1 -sEXIT_RUNTIME=1`` to the linker flags, so it
sees the files of the host and ends when ``main()`` returns.
A page needs the headers ``Cross-Origin-Opener-Policy: same-origin`` and
``Cross-Origin-Embedder-Policy: require-corp``, or the browser gives it no threads.

The libraries replace ``malloc``, ``memset`` and ``memcpy`` of the C library. This prevents
a crash in Chrome and Node when one thread grows the memory while another one writes to a
new block.

A page keeps its files in memory and loses them when it closes. To keep an index or a
trace, add ``-sWASMFS=1`` to the linker flags and mount the storage of the browser before
the first file call, off the main thread of the page:

.. code-block:: cpp

   #include <dftracer/utils/dstd/browser_storage.h>

   auto mounted = dftracer::utils::dstd::mount_browser_storage("/data");
   if (!mounted) fail(mounted.error());  // such as a second tab of the website

Files under ``/data`` are there again on the next visit. The browser can still delete
them when the disk is full, unless ``await navigator.storage.persist()`` in the page
returns ``true``.

:ref:`webassembly` lists what differs from a native build.

To use your own build instead, build as described in :doc:`../developers`, install it
(``cmake --install build/build-dev``) and point ``CMAKE_PREFIX_PATH`` at the
install folder.

The exported targets are:

- ``dftracer::utils`` (the default alias: shared, falling back to static).
- ``dftracer_utils::shared``.
- ``dftracer_utils::static``.
- ``dftracer_utils_arrow::shared`` and ``dftracer_utils_arrow::static``, from
  ``find_package(dftracer_utils_arrow REQUIRED)``, for the Arrow headers in
  ``dftracer/utils/arrow/``.

Linking any of the first three pulls in all the component libraries and their include directories transitively, so no manual ``-I`` / ``-l`` is needed.
The stable C ABI (``dftu_dataframe_*``, ``dftu_duql_*`` and the plugin ``abi.h``) ships in the same libraries.
A C consumer links the same target and includes the C headers.

For non-CMake build systems, a pkg-config file is installed for each library
under ``<prefix>/lib/pkgconfig``:

.. code-block:: console

   $ pkg-config --cflags --libs dftracer_utils_domains

Compile with ``-std=c++20``. Each file requires the libraries of ours that it needs. For a static link, add
``--static`` to get the archives of the bundled third-party libraries too.

The install holds only our own headers under ``<prefix>/include``. A static build
also installs the archives and CMake configs of its bundled libraries (simdjson,
zlib-ng, libdeflate, zstd, nanoarrow, pcre2, Highway), but no header
of theirs.

Next
----

You have it installed. Continue with your
:doc:`first analysis <../tutorials/first-analysis>`.
