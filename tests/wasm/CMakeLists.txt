# SPDX-License-Identifier: MIT
# The target wasm_tests builds the C++ tests that can run as WebAssembly. The
# test preset wasm-tests runs them and leaves the source checks to the native
# build. Tools and plugins stay out: they need child processes and dlopen.

# For set_property(TEST ... DIRECTORY).
cmake_minimum_required(VERSION 3.28)

set(wasm_test_targets "")
foreach(folder artifact fileio domains trace arrow json yaml duql dataframe
               memory layout)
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

# Tests that run in Chromium on the storage of the browser. They link the
# objects of the Node programs again, with WasmFS and the mount.
add_library(browser_mount OBJECT browser_mount.cpp)
target_link_libraries(browser_mount PRIVATE doctest::doctest dftracer_utils)

function(add_browser_program target name)
  add_executable(${target} ${ARGN})
  target_link_libraries(${target} PRIVATE wasm_shutdown_listener)
  target_link_options(${target} PRIVATE -sNODERAWFS=0 -sWASMFS=1)
  get_filename_component(folder ${name} DIRECTORY)
  get_filename_component(file ${name} NAME)
  set_target_properties(
    ${target}
    PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}/${folder}
               OUTPUT_NAME ${file})
endfunction()

set(browser_targets "")
foreach(
  test
  dstd/test_dir
  dstd/test_file
  dstd/test_fs
  common/test_spill_dir
  common/test_spill_file
  store/test_snapshot
  dataframe/test_spill
  dataframe/test_spill_external
  artifact/test_round_trip
  artifact/test_changes
  artifact/test_partitions
  artifact/test_part_files
  artifact/test_lock
  trace/index/test_index_api
  trace/index/test_concurrent_build
  trace/views/test_sharded_view)
  string(REPLACE "/" "_" target ${test})
  add_browser_program(browser_${target} browser/tests/${test}
                      $<TARGET_OBJECTS:${target}>)
  get_target_property(libraries ${target} LINK_LIBRARIES)
  target_link_libraries(browser_${target} PRIVATE browser_mount ${libraries}
                                                   dftracer_utils_global_new)
  list(APPEND browser_targets browser_${target})
  add_test(
    NAME browser/${test}
    COMMAND node ${CMAKE_CURRENT_SOURCE_DIR}/browser.mjs
            $<TARGET_FILE:browser_${target}>)
  set_tests_properties(browser/${test} PROPERTIES TIMEOUT 600)
endforeach()

add_browser_program(browser_storage_test browser/test_browser_storage
                    test_browser_storage.cpp)
target_link_libraries(browser_storage_test PRIVATE doctest::doctest
                                                   testing_utilities)
add_test(NAME browser/test_browser_storage
         COMMAND node ${CMAKE_CURRENT_SOURCE_DIR}/browser_storage.mjs
                 $<TARGET_FILE:browser_storage_test>)
set_tests_properties(browser/test_browser_storage PROPERTIES TIMEOUT 600)
add_custom_target(browser_tests DEPENDS ${browser_targets} browser_storage_test)
