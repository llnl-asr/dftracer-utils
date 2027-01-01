# SPDX-License-Identifier: MIT
# Fails where an alias template of dstd has no template arguments, as in
# `dstd::Span(x)`, `dstd::Pair{a, b}` or `dstd::Vector v = f();`. Apple clang
# and GCC deduce them, Clang before 19 does not. The names come from the headers
# in include/dftracer/utils/dstd/ but its vendor/. Comments and string literals
# are not checked.
#
# Usage: cmake -DSOURCE_DIR=<repo root> -P check_alias_template_args.cmake
#        cmake -DSOURCE_DIR=<repo root> -DSELF_TEST=ON -P check_alias_template_args.cmake

cmake_minimum_required(VERSION 3.20)

if(NOT SOURCE_DIR)
  message(FATAL_ERROR "check_alias_template_args.cmake requires -DSOURCE_DIR=...")
endif()

set(_space "[ \t\n]*")
set(_word "[A-Za-z_][A-Za-z0-9_]*")

function(_strip text_var)
  set(text "${${text_var}}")
  string(REGEX REPLACE "/\\*([^*]|\\*+[^*/])*\\*+/" " " text "${text}")
  string(REGEX REPLACE "\"([^\"\\\\\n]|\\\\.)*\"" "\"\"" text "${text}")
  string(REGEX REPLACE "//[^\n]*" "" text "${text}")
  set(${text_var} "${text}" PARENT_SCOPE)
endfunction()

function(_sources dir out)
  file(GLOB_RECURSE files "${dir}/*.h" "${dir}/*.hpp" "${dir}/*.inl"
       "${dir}/*.cc" "${dir}/*.cpp")
  list(FILTER files EXCLUDE REGEX "/dftracer/utils/dstd/vendor/")
  set(${out} "${files}" PARENT_SCOPE)
endfunction()

# The names of the alias templates of dstd, joined with `|`.
function(_alias_names root out)
  set(names "")
  _sources("${root}/include/dftracer/utils/dstd" files)
  foreach(file IN LISTS files)
    file(READ "${file}" text)
    _strip(text)
    string(REGEX MATCHALL
           "template${_space}<[^;{}]*>${_space}using[ \t\n]+${_word}${_space}="
           aliases "${text}")
    foreach(alias IN LISTS aliases)
      string(REGEX REPLACE ".*[ \t\n](${_word})${_space}=$" "\\1" name "${alias}")
      list(APPEND names "${name}")
    endforeach()
  endforeach()
  list(REMOVE_DUPLICATES names)
  list(JOIN names "|" names)
  set(${out} "${names}" PARENT_SCOPE)
endfunction()

function(_check_tree root names out_hits)
  set(bare "dstd::(${names})${_space}(${_word}${_space}=|(${_word}${_space})?[({])")
  set(hits "")
  foreach(dir IN ITEMS include src tests benchmarks)
    _sources("${root}/${dir}" files)
    foreach(file IN LISTS files)
      file(READ "${file}" text)
      if(NOT text MATCHES "${bare}")
        continue()
      endif()
      _strip(text)
      string(REGEX MATCHALL "${bare}" found "${text}")
      foreach(use IN LISTS found)
        string(REGEX REPLACE "[ \t\n]+" " " use "${use}")
        file(RELATIVE_PATH relative "${root}" "${file}")
        list(APPEND hits "${relative}: ${use}")
      endforeach()
    endforeach()
  endforeach()
  set(${out_hits} "${hits}" PARENT_SCOPE)
endfunction()

_alias_names("${SOURCE_DIR}" _names)

if(SELF_TEST)
  foreach(_name IN ITEMS Span Pair Vector HashMap Optional)
    if(NOT "|${_names}|" MATCHES "\\|${_name}\\|")
      message(FATAL_ERROR "alias_template_args self test: ${_name} is not found in: ${_names}")
    endif()
  endforeach()
  set(_root "${CMAKE_CURRENT_BINARY_DIR}/alias_template_args_self")
  file(REMOVE_RECURSE "${_root}")
  function(_expect want line)
    file(WRITE "${_root}/src/a.cpp" "int a;\n${line}\nint b;\n")
    _check_tree("${_root}" "${_names}" hits)
    if(want AND NOT hits)
      message(FATAL_ERROR "alias_template_args self test: not found: ${line}")
    elseif(NOT want AND hits)
      message(FATAL_ERROR "alias_template_args self test: ${line}\n${hits}")
    endif()
  endfunction()
  foreach(_line IN ITEMS
          "return dstd::Span(all).subspan(1);"
          "return dstd::Pair{a, b};"
          "const dstd::Span cells(all);"
          "dstd::Vector cells = f();"
          "dstd::Optional one{1};"
          "const auto x = dftracer::utils::dstd::Pair {a, b};"
          "const dstd::Span\n    cells = all;")
    _expect(TRUE "${_line}")
  endforeach()
  foreach(_line IN ITEMS
          "return dstd::Span<const int>(all);"
          "return dstd::Pair<int, int>{a, b};"
          "const dstd::Vector<int> cells = f();"
          "using dstd::Vector;"
          "using Lists = List<dstd::Vector>;"
          "dstd::String text(size, ' ');"
          "// dstd::Span(all)"
          "/* dstd::Pair{a, b} */"
          "const char* text = \"dstd::Pair{a, b}\";")
    _expect(FALSE "${_line}")
  endforeach()
  file(REMOVE_RECURSE "${_root}")
  return()
endif()

if(NOT _names)
  message(FATAL_ERROR "alias_template_args: no alias template in include/dftracer/utils/dstd")
endif()
_check_tree("${SOURCE_DIR}" "${_names}" _hits)
if(_hits)
  list(JOIN _hits "\n  " _hits)
  message(FATAL_ERROR "alias_template_args: write the template arguments:\n  ${_hits}")
endif()
