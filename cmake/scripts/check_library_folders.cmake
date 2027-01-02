# SPDX-License-Identifier: MIT
# Check that every source of a library sits in that library's folder: a file
# compiled into dftracer_utils_<name>_objects must be under
# src/dftracer/utils/<name>/. A nested backend library has its own folder
# inside its parent's: the sources of comm_mpi sit in comm/mpi/, and no source
# of another library, comm included, sits there.
#
# Usage: cmake -DCOMPILE_COMMANDS=<build>/compile_commands.json -P check_library_folders.cmake

if(NOT DEFINED COMPILE_COMMANDS)
  message(FATAL_ERROR "check_library_folders.cmake requires -DCOMPILE_COMMANDS=...")
endif()

# string(JSON) parses the whole file again for each entry, which took minutes.
set(key output)
if(CMAKE_VERSION VERSION_LESS 3.26)
  set(key command)
endif()
file(STRINGS "${COMPILE_COMMANDS}" outputs REGEX "^ *\"${key}\": ")
set(errors "")
set(checked 0)
foreach(output IN LISTS outputs)
  if(NOT output MATCHES
     "dftracer_utils_([a-z_]+)_objects\\.dir/([A-Za-z]+/)?(dftracer/utils/([a-z_]+)/[^\" ]*)\\.o")
    continue()
  endif()
  set(lib "${CMAKE_MATCH_1}")
  set(file "${CMAKE_MATCH_3}")
  set(folder "${CMAKE_MATCH_4}")
  if(file MATCHES "^dftracer/utils/comm/mpi/")
    set(folder "comm_mpi")
  endif()
  math(EXPR checked "${checked} + 1")
  if(NOT folder STREQUAL lib)
    string(APPEND errors "  src/${file} is compiled into ${lib} but sits in ${folder}/\n")
  endif()
endforeach()

if(checked EQUAL 0)
  message(FATAL_ERROR "library folders: no library source found in ${COMPILE_COMMANDS}")
endif()
if(errors)
  message(FATAL_ERROR "library sources outside their folder:\n${errors}")
endif()
message(STATUS "library folders ok (${checked} sources)")
