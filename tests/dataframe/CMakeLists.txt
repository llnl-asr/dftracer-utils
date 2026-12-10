# SPDX-License-Identifier: MIT
# ##############################################################################
# DataFrame Library Tests
# ##############################################################################

set(DATAFRAME_TEST_SOURCES test_mask.cpp test_series.cpp test_series_math_bitwise.cpp test_methods.cpp
                           test_types_compute.cpp test_large_types_compute.cpp
                           test_types_matrix.cpp test_types_tail.cpp
                           test_types_lazy.cpp
                           test_types_windowed.cpp test_types_reshape.cpp
                           test_field.cpp test_op_registry.cpp test_op_parity.cpp test_op_peak_memory.cpp
                           test_lazyframe.cpp test_join.cpp test_concat.cpp test_lazy_frame_ops.cpp
                           test_lazyframe_abi.cpp test_drop_rename_by_name.cpp test_lazy_ops.cpp test_lazy_plan.cpp test_source_hooks.cpp test_spill.cpp test_native_frame.cpp test_native_frame_alignment.cpp test_frame_buffers.cpp test_join_spill.cpp test_agg_state.cpp
                           test_agg_extended_ops.cpp test_sketch_quantile.cpp
                           test_expr_string.cpp test_expr_string_ops.cpp test_expr_duql.cpp test_filter_duql.cpp
                           test_expr_infer_type.cpp
                           test_type_parameter_propagation.cpp
                           test_lazyframe_output_schema.cpp
                           test_node_registry.cpp
                           test_morsel_ordering.cpp
                           test_order.cpp test_sort_nulls.cpp test_value_ids_parallel.cpp test_frame_window.cpp test_output_morsels.cpp
                           test_frame_gap_fill.cpp test_frame_asof.cpp test_lazy_asof_interval.cpp
                           test_frame_ops.cpp test_frame_index.cpp test_series_index.cpp test_label_lookup.cpp test_reindex.cpp test_reduce_types.cpp
                           test_count_nulls.cpp test_set_union.cpp test_cast_pairs.cpp
                           test_filter_columns.cpp test_rank_pct.cpp test_rank_nan.cpp test_cut_flags.cpp test_fillna_bool_string.cpp test_cast_followups.cpp test_nan_missing.cpp
                           test_where_null.cpp test_constant_column.cpp
                           test_variance_stable.cpp
                           test_covariance_stable.cpp
                           test_join_null_keys.cpp test_join_contract.cpp
                           test_concat_large_string.cpp test_concat_nested.cpp test_nested_chunk_join.cpp
                           test_nested_take_where.cpp test_nested_view.cpp
                           test_groupby_scale.cpp test_group_kept.cpp test_cap_gaps.cpp
                           test_group_by_memory.cpp
                           test_group_transform_unknown_types.cpp
                           test_float16_transforms.cpp
                           test_float_keys.cpp
                           test_string_simd.cpp test_string_match.cpp test_expr_string_methods.cpp
                           test_concat_text.cpp test_concat_edge_types.cpp test_struct_concat_by_name.cpp
                           test_rest_column.cpp
                           test_string_view.cpp
                           test_c_api_buffers.cpp
                           test_groupby_string_encodings.cpp
                           test_kernels_keep_layouts.cpp
                           test_parallel_region.cpp
                           test_shared_series_threads.cpp
                           test_collect_concat.cpp
                           test_slice_views.cpp
                           test_chunked_columns.cpp
                           test_collect_spill.cpp
                           test_spill_external.cpp
                           test_eval_inputs_in_place.cpp
                           test_distinct_on_ids.cpp
                           test_hash_arena.cpp
                           test_governor.cpp
                           test_ddsketch.cpp test_distinct_sketch.cpp
                           test_field_stat.cpp test_log2_histogram.cpp
                           test_validate.cpp test_reader_probe.cpp
                           test_plugin_frame.cpp test_udf_adapter.cpp
                           test_timestamp_histogram.cpp test_tz.cpp
                           test_tz_kernels.cpp)

foreach(test_file ${DATAFRAME_TEST_SOURCES})
  string(REPLACE ".cpp" "" bin_exec ${test_file})
  string(REPLACE "/" "_" target_name "dataframe_${bin_exec}")

  add_executable(${target_name} ${test_file})
  target_include_directories(${target_name} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/..)
  target_link_libraries(${target_name} PRIVATE doctest::doctest dftracer_utils testing_utilities)
  # Some tests include internal SIMD kernel headers (e.g. kernels/sort.h ->
  # hwy/contrib/sort/vqsort.h). The dataframe library links Highway PRIVATE, so
  # its include dir is not propagated to consumers; bring it in for the tests
  # that include those headers directly. Add only the include path: the Highway
  # libraries are already provided through the dataframe library's link, so
  # relinking them here put libhwy.a on the command twice.
  if(TARGET hwy)
    target_include_directories(${target_name} SYSTEM PRIVATE
                               $<TARGET_PROPERTY:hwy,INTERFACE_INCLUDE_DIRECTORIES>)
  endif()
  if(TARGET hwy_contrib)
    target_include_directories(${target_name} SYSTEM PRIVATE
                               $<TARGET_PROPERTY:hwy_contrib,INTERFACE_INCLUDE_DIRECTORIES>)
  endif()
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

  # test_group_kept runs in parts, below.
  if(NOT bin_exec STREQUAL "test_group_kept")
    add_test(NAME dataframe/${bin_exec} COMMAND ${target_name})
    set_tests_properties(dataframe/${bin_exec} PROPERTIES
                         WORKING_DIRECTORY "${test_working_directory}")
  endif()
  # Its caps sweep ops that make hundreds of MiB, as test_group_kept does.
  if(bin_exec STREQUAL "test_cap_gaps")
    set_tests_properties(dataframe/${bin_exec} PROPERTIES RESOURCE_LOCK
                                                          group_kept)
  endif()
  if(bin_exec STREQUAL "test_tz" OR bin_exec STREQUAL "test_tz_kernels")
    target_compile_definitions(
      ${target_name} PRIVATE
      DFTRACER_UTILS_TZ_DATA_DIR="${CMAKE_CURRENT_SOURCE_DIR}/data/tz")
  endif()
  # 1.2M rows folded per case on every thread count, which is slower still
  # under coverage.
  if(bin_exec STREQUAL "test_groupby_scale")
    set(scale_timeout 900)
    if(DFTRACER_UTILS_COVERAGE OR DFTRACER_UTILS_ENABLE_TSAN
       OR DFTRACER_UTILS_ENABLE_ASAN)
      set(scale_timeout 1800)
    endif()
    set_tests_properties(dataframe/${bin_exec} PROPERTIES TIMEOUT ${scale_timeout})
  endif()
  # Runs every op in a child process at several budgets.
  # It is CPU-bound and reads peak memory, so it runs serially.
  # Under the full suite it can time out.
  if(bin_exec STREQUAL "test_op_peak_memory")
    set(peak_timeout 300)
    if(DFTRACER_UTILS_COVERAGE OR DFTRACER_UTILS_ENABLE_TSAN
       OR DFTRACER_UTILS_ENABLE_ASAN)
      set(peak_timeout 900)
    endif()
    set_tests_properties(dataframe/${bin_exec} PROPERTIES TIMEOUT ${peak_timeout}
                                                          RUN_SERIAL TRUE)
  endif()
  # Sweeps hard caps over ops that make hundreds of MiB each, which a debug
  # sanitizer build runs many times slower. Its cases run in parts, in file
  # order, so each part stays under the time limit; the last part takes all
  # the cases past it.
  if(bin_exec STREQUAL "test_group_kept")
    set(kept_parts 1 26 30 31 32 34 42 54)
    set(kept_ends 25 29 30 31 33 41 53 100000)
    foreach(part RANGE 7)
      list(GET kept_parts ${part} kept_first)
      list(GET kept_ends ${part} kept_last)
      set(kept_name dataframe/${bin_exec}_part${part})
      add_test(NAME ${kept_name}
               COMMAND ${target_name} --order-by=file --first=${kept_first}
                       --last=${kept_last})
      # Each part sweeps caps of up to a few GiB, so the parts take turns.
      set(kept_dir "${test_working_directory}/part${part}")
      file(MAKE_DIRECTORY "${kept_dir}")
      set_tests_properties(${kept_name} PROPERTIES WORKING_DIRECTORY
                                                   "${kept_dir}"
                                                   RESOURCE_LOCK group_kept)
      if(DFTRACER_UTILS_COVERAGE OR DFTRACER_UTILS_ENABLE_TSAN
         OR DFTRACER_UTILS_ENABLE_ASAN OR DFTRACER_UTILS_ENABLE_UBSAN)
        set_tests_properties(${kept_name} PROPERTIES TIMEOUT 1800)
      endif()
    endforeach()
  endif()
  # A thread polls live bytes for the peak; under a parallel run it gets too
  # little CPU and misses the peak, so it runs serially.
  if(bin_exec STREQUAL "test_group_by_memory")
    set_tests_properties(dataframe/${bin_exec} PROPERTIES RUN_SERIAL TRUE)
  endif()
endforeach()

# ##############################################################################
# DFTU_SCALAR_* C macros (guarded #ifndef __cplusplus in c_api.h; needs a C TU)
# ##############################################################################

add_executable(dataframe_test_scalar_macros_c test_scalar_macros_c.c)
target_include_directories(dataframe_test_scalar_macros_c PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/..)
target_link_libraries(dataframe_test_scalar_macros_c PRIVATE dftracer_utils)
target_set_warnings(dataframe_test_scalar_macros_c)
set_target_properties(dataframe_test_scalar_macros_c PROPERTIES OUTPUT_NAME test_scalar_macros_c)
add_test(NAME dataframe/test_scalar_macros_c COMMAND dataframe_test_scalar_macros_c)
