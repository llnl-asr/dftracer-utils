# SPDX-License-Identifier: MIT
# PythonHelpers.cmake - Utilities for Python packaging with scikit-build-core

#[=[
Creates a shell wrapper script in venv/bin that calls the actual binary in site-packages.
On Windows it is a small program in venv/Scripts instead of a script.

This is useful for wheel builds where binaries are installed to site-packages/package/bin/
but need to be accessible from the virtualenv's bin directory.

Usage:
  create_python_wrapper(target_name)

Arguments:
  target_name - The name of the executable target to create a wrapper for

Example:
  create_python_wrapper(dftracer_reader)

This will:
1. Create a shell script that locates the real binary in site-packages
2. Install it to venv/bin/ with the same name as the binary
3. The wrapper forwards all arguments to the real binary using exec
#]=]
function(create_python_wrapper target_name)
  if(NOT SKBUILD)
    message(
      WARNING
        "create_python_wrapper called but SKBUILD is not set. Skipping wrapper creation."
    )
    return()
  endif()

  # The native package has no wrappers: 0.0.14 owns their names in bin/.
  if(NOT DFTRACER_UTILS_BUILD_PYTHON)
    return()
  endif()
  # pyproject.toml gives this name to a Python script.
  if(target_name STREQUAL "dftracer_plugin")
    return()
  endif()

  if(NOT DEFINED CMAKE_INSTALL_VENV_BIN_DIR)
    message(
      FATAL_ERROR
        "create_python_wrapper requires CMAKE_INSTALL_VENV_BIN_DIR to be set")
  endif()

  if(WIN32)
    if(NOT TARGET dftracer_utils_start_tool)
      add_executable(dftracer_utils_start_tool
                     ${PROJECT_SOURCE_DIR}/cmake/tools/start_tool.cpp)
      target_compile_features(dftracer_utils_start_tool PRIVATE cxx_std_20)
      # With the C runtime inside, it starts without a search for its DLLs.
      set_target_properties(dftracer_utils_start_tool
                            PROPERTIES MSVC_RUNTIME_LIBRARY MultiThreaded)
      target_compile_definitions(
        dftracer_utils_start_tool
        PRIVATE UNICODE _UNICODE NOMINMAX "TOOL_FOLDER=\"${DFTRACER_UTILS_NATIVE_DIR}/bin\"")
    endif()
    install(
      PROGRAMS $<TARGET_FILE:dftracer_utils_start_tool>
      DESTINATION ${CMAKE_INSTALL_VENV_BIN_DIR}
      RENAME ${target_name}.exe)
    return()
  endif()

  # Generate the shell wrapper script
  file(
    GENERATE
    OUTPUT ${CMAKE_BINARY_DIR}/venv_wrapper_${target_name}
    CONTENT
      "#!/bin/sh
# Wrapper script for ${target_name}
# Binary is in site-packages/${DFTRACER_UTILS_NATIVE_DIR}/bin/, wrapper is in venv/bin/

# Get the directory of this wrapper script
wrapper_dir=\$(cd \"\$(dirname \"\$0\")\" && pwd)

# Several Python versions can share one prefix, so take the first with the binary
for site_pkg in \"\$wrapper_dir\"/../lib*/python*/*-packages; do
  binary=\"\$site_pkg/${DFTRACER_UTILS_NATIVE_DIR}/bin/${target_name}\"
  if [ -f \"\$binary\" ]; then
    exec \"\$binary\" \"\$@\"
  fi
done

echo \"Error: Could not find ${DFTRACER_UTILS_NATIVE_DIR}/bin/${target_name}\" >&2
echo \"Wrapper location: \$wrapper_dir\" >&2
echo \"Site-packages search: \$wrapper_dir/../lib*/python*/*-packages\" >&2
exit 1
")

  # Install the wrapper to venv/bin with the same name as the target
  install(
    PROGRAMS ${CMAKE_BINARY_DIR}/venv_wrapper_${target_name}
    DESTINATION ${CMAKE_INSTALL_VENV_BIN_DIR}
    RENAME ${target_name})

  dftracer_utils_ok(
    "Created Python wrapper for ${target_name} -> ${CMAKE_INSTALL_VENV_BIN_DIR}/${target_name}"
  )
endfunction()
