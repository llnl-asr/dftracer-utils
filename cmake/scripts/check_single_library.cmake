# SPDX-License-Identifier: MIT
# Check that a build with DFTRACER_UTILS_SINGLE_LIBRARY links exactly one
# library of ours, dftracer_utils, into the Python extension and into a CLI
# tool. A library per area in the list means the split libraries leaked in.
# The extension may also link dftracer_utils_arrow, which stays its own
# library in this mode.
#
# Usage: cmake -DEXTENSION=<file> -DTOOL=<file> -P check_single_library.cmake
# On Windows also -DTOOLS_DIR=<folder of the compiler>, which has the reader.

cmake_minimum_required(VERSION 3.20)

foreach(_var EXTENSION TOOL)
  if(NOT DEFINED ${_var})
    message(FATAL_ERROR "check_single_library.cmake requires -D${_var}=...")
  endif()
endforeach()

set(_extra_extension_libraries dftracer_utils_arrow)

if(APPLE)
  find_program(_reader otool REQUIRED)
  set(_reader_args -L)
elseif(WIN32)
  # Beside the compiler: Visual Studio has one of them for cl and for clang-cl.
  find_program(_reader NAMES dumpbin llvm-readobj HINTS "${TOOLS_DIR}" REQUIRED)
  if(_reader MATCHES "readobj")
    set(_reader_args --needed-libs)
  else()
    set(_reader_args -nologo -dependents)
  endif()
else()
  find_program(_reader readelf REQUIRED)
  set(_reader_args -d)
endif()

set(_prefix lib)
set(_suffix "")
if(WIN32)
  # The name of the file itself ends in .exe or .pyd and is no library.
  set(_prefix "")
  set(_suffix "dll")
endif()

set(_failed FALSE)
foreach(_file "${EXTENSION}" "${TOOL}")
  execute_process(
    COMMAND ${_reader} ${_reader_args} "${_file}"
    RESULT_VARIABLE _status
    OUTPUT_VARIABLE _output
    ERROR_VARIABLE _error)
  if(NOT _status EQUAL 0)
    message(FATAL_ERROR "${_reader} failed on ${_file}: ${_error}")
  endif()

  string(REGEX MATCHALL "${_prefix}(dftracer_utils[A-Za-z0-9_]*)\\.${_suffix}" _entries
               "${_output}")
  set(_names "")
  foreach(_entry ${_entries})
    string(REGEX MATCH "dftracer_utils[A-Za-z0-9_]*" _name "${_entry}")
    list(APPEND _names "${_name}")
  endforeach()
  list(REMOVE_DUPLICATES _names)

  set(_want dftracer_utils)
  if(_file STREQUAL EXTENSION)
    list(APPEND _want ${_extra_extension_libraries})
  endif()
  list(SORT _want)
  list(SORT _names)

  if(NOT "${_names}" STREQUAL "${_want}")
    message(SEND_ERROR "${_file} links: '${_names}', want '${_want}'")
    set(_failed TRUE)
  else()
    message(STATUS "${_file} links only ${_want}")
  endif()
endforeach()

if(_failed)
  message(FATAL_ERROR "single_library: split libraries are linked")
endif()
