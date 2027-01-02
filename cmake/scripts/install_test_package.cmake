# SPDX-License-Identifier: MIT
# Installs the build for the package tests, and removes what an earlier install
# left that this one does not have, or a test would still find it. The headers go
# first: an install keeps a file that has the time of its source.
#
# Usage: cmake -DBUILD_DIR=<build tree> -DPREFIX=<install prefix> -P this file

cmake_minimum_required(VERSION 3.20)

foreach(var BUILD_DIR PREFIX)
  if(NOT ${var})
    message(FATAL_ERROR "install_test_package.cmake requires -D${var}=...")
  endif()
endforeach()

file(REMOVE_RECURSE "${PREFIX}/include")
execute_process(COMMAND "${CMAKE_COMMAND}" --install "${BUILD_DIR}" --prefix
                        "${PREFIX}" RESULT_VARIABLE rc)
if(rc)
  message(FATAL_ERROR "the install into ${PREFIX} failed: ${rc}")
endif()

file(STRINGS "${BUILD_DIR}/install_manifest.txt" installed)
file(GLOB_RECURSE old LIST_DIRECTORIES false "${PREFIX}/*")
list(REMOVE_ITEM old ${installed})
if(old)
  file(REMOVE ${old})
endif()
