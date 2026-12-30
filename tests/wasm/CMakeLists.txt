# SPDX-License-Identifier: MIT
# The target wasm_tests builds the C++ tests that can run as WebAssembly. The
# test preset wasm-tests runs them and leaves the source checks to the native
# build. Tools and plugins stay out: they need child processes and dlopen.

# For set_property(TEST ... DIRECTORY).
cmake_minimum_required(VERSION 3.28)

set(wasm_test_targets "")
foreach(folder fileio domains trace arrow json yaml duql dataframe memory
               layout)
  get_property(targets DIRECTORY ${CMAKE_SOURCE_DIR}/tests/${folder}
               PROPERTY BUILDSYSTEM_TARGETS)
  list(APPEND wasm_test_targets ${targets})
endforeach()
get_property(targets DIRECTORY ${CMAKE_SOURCE_DIR}/tests
             PROPERTY BUILDSYSTEM_TARGETS)
list(FILTER targets INCLUDE REGEX
     "^(dstd|common|coro|runtime|comm|store|fileio|domains|trace)_")
list(APPEND wasm_test_targets ${targets})
list(FILTER wasm_test_targets INCLUDE REGEX "_test_")
list(REMOVE_ITEM wasm_test_targets trace_index_test_input_syscalls
     trace_index_test_indexer_abi_c memory_test_heap_interposed)
add_custom_target(wasm_tests DEPENDS ${wasm_test_targets})

# These take 4 to 7 GB, and a CI machine has 16 GB for the four that run at a
# time, so each counts as more than one.
function(set_test_slots folder slots names)
  set(directory ${CMAKE_SOURCE_DIR}/tests/${folder})
  get_property(tests DIRECTORY ${directory} PROPERTY TESTS)
  list(FILTER tests INCLUDE REGEX "/test_(${names})(_part[0-9]+)?$")
  if(NOT tests)
    message(FATAL_ERROR "no test ${names} in tests/${folder}")
  endif()
  set_property(TEST ${tests} DIRECTORY ${directory}
               PROPERTY PROCESSORS ${slots})
endfunction()
set_test_slots(memory 3 "heap_threads|pool_threads")
set_test_slots(memory 2 "heap|heap_page_heap")
set_test_slots(. 2 "viz_run")
set_test_slots(yaml 2 "line_index")
set_test_slots(dataframe 2 "cap_gaps|group_kept")
