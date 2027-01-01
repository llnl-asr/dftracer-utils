# SPDX-License-Identifier: MIT
# The server may use only the headers that are installed. ALLOWED holds the
# private headers it still includes; an entry that no file includes any more
# fails too, so the list can only shrink.
#
# Usage: cmake -DSOURCE_DIR=<repo root> -P check_server_public_headers.cmake

cmake_minimum_required(VERSION 3.20)

if(NOT DEFINED SOURCE_DIR)
  message(FATAL_ERROR "check_server_public_headers.cmake requires -DSOURCE_DIR")
endif()

set(ALLOWED
    common/column_name.h
    common/field_ref.h
    common/input_stat.h
    dataframe/batch_ops.h
    dataframe/flame_arena.h
    dstd/os_error.h
    duql/builtin_field.h
    duql/evaluator.h
    fileio/file_helpers.h
    json/dom_form.h
    json/json_value.h
    json/record_parser.h
    memory/detail/manager.h
    trace/index/extensions/kinds/time_bounds.h
    trace/index/gzip/member.h
    trace/index/index.h
    trace/index/plan/prune.h
    trace/index/plan/rowsets.h
    trace/index/plan/view_resolver.h
    trace/index/record_schema.h
    trace/index/schemas/dft/agg/reserved_args.h
    trace/index/store/root_layout.h
    trace/index/tables.h
    trace/internal/utils.h
    trace/metadata_collector_utility.h
    trace/schema.h
    trace/time_metric_event.h
    trace/views/view_definition.h
)

file(GLOB_RECURSE files ${SOURCE_DIR}/src/dftracer/utils/domains/server/*.h
     ${SOURCE_DIR}/src/dftracer/utils/domains/server/*.cpp)
if(NOT files)
  message(FATAL_ERROR "no server source under ${SOURCE_DIR}")
endif()

set(found)
set(bad)
foreach(file ${files})
  file(STRINGS ${file} lines REGEX "^[ \t]*#[ \t]*include")
  foreach(line ${lines})
    if(NOT line MATCHES "<dftracer/utils/([^>]+)>")
      continue()
    endif()
    set(header ${CMAKE_MATCH_1})
    if(header MATCHES "^domains/server/")
      continue()
    endif()
    if(EXISTS ${SOURCE_DIR}/include/dftracer/utils/${header}
       AND NOT header MATCHES "(^|/)detail/")
      continue()
    endif()
    list(APPEND found ${header})
    if(NOT header IN_LIST ALLOWED)
      file(RELATIVE_PATH rel ${SOURCE_DIR} ${file})
      string(APPEND bad "\n  ${rel}: ${header}")
    endif()
  endforeach()
endforeach()

foreach(header ${ALLOWED})
  if(NOT header IN_LIST found)
    string(APPEND bad "\n  no file includes ${header}: remove it from ALLOWED")
  endif()
endforeach()
if(bad)
  message(FATAL_ERROR "private headers in the server:${bad}")
endif()
