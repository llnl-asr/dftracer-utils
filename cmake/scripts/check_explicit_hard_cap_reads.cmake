# SPDX-License-Identifier: MIT
# Holds the number of reads of explicit_hard_cap() outside memory/. An
# operation that asks a Holder for its memory needs no path of its own for a
# hard cap, so a new read fails, and a removed one lowers MOST_READS.
#
# Usage: cmake -DSOURCE_DIR=<repo root> -P check_explicit_hard_cap_reads.cmake

if(NOT SOURCE_DIR)
  message(FATAL_ERROR "check_explicit_hard_cap_reads.cmake requires -DSOURCE_DIR=...")
endif()

set(MOST_READS 113)

file(GLOB_RECURSE _files RELATIVE "${SOURCE_DIR}" "${SOURCE_DIR}/src/*.cpp" "${SOURCE_DIR}/src/*.h"
     "${SOURCE_DIR}/include/*.h")
set(_reads 0)
set(_where "")
foreach(_file IN LISTS _files)
  if(_file MATCHES "^(src|include)/dftracer/utils/memory/")
    continue()
  endif()
  file(STRINGS "${SOURCE_DIR}/${_file}" _lines REGEX "explicit_hard_cap[ ]*\\(")
  set(_count 0)
  foreach(_line IN LISTS _lines)
    string(REGEX REPLACE "//.*" "" _line "${_line}")
    string(REGEX MATCHALL "explicit_hard_cap[ ]*\\(" _found "${_line}")
    list(LENGTH _found _n)
    math(EXPR _count "${_count} + ${_n}")
  endforeach()
  if(_count GREATER 0)
    math(EXPR _reads "${_reads} + ${_count}")
    string(APPEND _where "  ${_file}: ${_count}\n")
  endif()
endforeach()

if(_reads GREATER MOST_READS)
  message(FATAL_ERROR "explicit_hard_cap() is read ${_reads} times outside memory/, at most ${MOST_READS} are allowed. "
                      "Ask a Holder for the memory instead.\n${_where}")
elseif(_reads LESS MOST_READS)
  message(FATAL_ERROR "explicit_hard_cap() is read ${_reads} times outside memory/. Set MOST_READS to that number.")
endif()
