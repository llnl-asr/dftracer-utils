// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#define DFTRACER_UTILS_TYPE_PARAMETER_SUITE \
    "dataframe_type_parameter_propagation"
#include <dataframe/type_parameter_cases.h>

// gather_column (kernels/filter.cpp) and dftu_series_slice (c_api.cpp) used to
// copy a source column's TypeId but not its time_unit/timezone/
// decimal_precision/decimal_scale/fixed_size, so every op built on take/slice
// (head, tail, take, sort, unique, reverse, drop_nulls, DataFrame::head/
// filter/slice, and the group_by key) silently dropped those parameters. This
// asserts every parametric type keeps its parameters (and correct values)
// through every reachable op, so a future `new dftu_series()` site that forgets
// them fails here instead of shipping a silent wrong-answer.

namespace dftracer::utils::dataframe::test_types {

Series type_parameter_through(const Series& s) { return s.share(); }

}  // namespace dftracer::utils::dataframe::test_types
