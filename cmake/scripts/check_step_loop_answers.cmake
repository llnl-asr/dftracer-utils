# SPDX-License-Identifier: MIT
# Fails when dataframe code looks at the Answer of a Holder itself. StepLoop
# does what an answer says for the joins and the group-by. The sort has a loop of
# its own, and the spool of column types looks at one answer.
#
# Usage: cmake -DSOURCE_DIR=<repo root> -P check_step_loop_answers.cmake

if(NOT SOURCE_DIR)
  message(FATAL_ERROR "check_step_loop_answers.cmake requires -DSOURCE_DIR=...")
endif()

set(_dir "src/dftracer/utils/dataframe")
set(_loops ${_dir}/internal/holder.h ${_dir}/holder.cpp ${_dir}/internal/step_loop.h
           ${_dir}/step_loop.cpp ${_dir}/lazy/spill_sort.cpp)
# The spool of column types.
set(_most_${_dir}/lazyframe.cpp 1)

file(GLOB_RECURSE _files RELATIVE "${SOURCE_DIR}" "${SOURCE_DIR}/${_dir}/*.cpp"
     "${SOURCE_DIR}/${_dir}/*.h")
if(NOT _files)
  message(FATAL_ERROR "no source under ${SOURCE_DIR}/${_dir}")
endif()
set(_hits "")
foreach(_file IN LISTS _files)
  list(FIND _loops "${_file}" _at)
  if(NOT _at EQUAL -1)
    continue()
  endif()
  file(STRINGS "${SOURCE_DIR}/${_file}" _lines REGEX "Answer")
  set(_found "")
  set(_count 0)
  foreach(_line IN LISTS _lines)
    string(REGEX REPLACE "//.*" "" _line "${_line}")
    if(_line MATCHES "(^|[^A-Za-z0-9_])Answer([^A-Za-z0-9_]|$)")
      math(EXPR _count "${_count} + 1")
      string(STRIP "${_line}" _line)
      string(APPEND _found "  ${_file}: ${_line}\n")
    endif()
  endforeach()
  if(DEFINED "_most_${_file}")
    if(_count LESS "${_most_${_file}}")
      message(FATAL_ERROR "${_file} looks at ${_count} answers. Lower its number in this script.")
    elseif(_count EQUAL "${_most_${_file}}")
      continue()
    endif()
  endif()
  string(APPEND _hits "${_found}")
endforeach()

if(_hits)
  message(FATAL_ERROR "code outside StepLoop looks at an Answer. Ask through StepLoop instead.\n${_hits}")
endif()
