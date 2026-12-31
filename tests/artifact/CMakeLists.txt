# SPDX-License-Identifier: MIT
# ##############################################################################
# Artifact File Tests
#
# The `.dfa` file: round trips, changes, crash images, damaged files, pruning.
# ##############################################################################

set(ARTIFACT_TEST_SOURCES
    test_round_trip.cpp
    test_changes.cpp
    test_lock.cpp
    test_partitions.cpp
    test_part_files.cpp
    test_scan.cpp
    test_damage.cpp
    test_pruning.cpp
    test_golden.cpp
    test_verify.cpp
)

foreach(test_file ${ARTIFACT_TEST_SOURCES})
  string(REPLACE ".cpp" "" bin_exec ${test_file})
  set(target_name "artifact_${bin_exec}")

  add_executable(${target_name} ${test_file})
  target_include_directories(${target_name} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/..)
  target_compile_definitions(${target_name} PRIVATE
      ARTIFACT_TEST_DATA="${CMAKE_CURRENT_SOURCE_DIR}/data")
  target_link_libraries(${target_name} PRIVATE doctest::doctest ${DFTU_TEST_LIBRARY} testing_utilities)
  target_set_warnings(${target_name})
  target_enable_coroutine(${target_name})
  set_target_properties(${target_name} PROPERTIES OUTPUT_NAME ${bin_exec})

  if(DFTRACER_UTILS_COVERAGE AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(${target_name} PRIVATE --coverage -fprofile-arcs
                                                   -ftest-coverage)
    target_link_libraries(${target_name} PRIVATE --coverage)
  endif()

  set(test_working_directory
      "${CMAKE_CURRENT_BINARY_DIR}/workdirs/${target_name}")
  file(MAKE_DIRECTORY "${test_working_directory}")

  add_test(NAME artifact/${bin_exec} COMMAND ${target_name})
  set_tests_properties(artifact/${bin_exec} PROPERTIES
                       WORKING_DIRECTORY "${test_working_directory}")
endforeach()
# It measures how long a writer waits.
set_tests_properties(artifact/test_lock PROPERTIES RUN_SERIAL TRUE)
