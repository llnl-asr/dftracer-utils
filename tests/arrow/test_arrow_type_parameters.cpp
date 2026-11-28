// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#define DFTRACER_UTILS_TYPE_PARAMETER_SUITE "arrow_type_parameter_propagation"
#include <arrow/arrow_helpers.h>
#include <dataframe/type_parameter_cases.h>

// Every parametric type keeps its parameters through each op that gathers or
// slices rows and then through Arrow export and import: Decimal128/256 and
// Time32 once crashed on export after a gather, and Timestamp, Time64 and
// Duration once exported with the wrong unit or timezone.

namespace dftracer::utils::dataframe::test_types {

Series type_parameter_through(const Series& s) {
    arrow::Batch out = exported(s);
    REQUIRE(out.is_valid());
    Series back = import_series(out.schema(), out.array());
    REQUIRE(back.valid());
    return back;
}

}  // namespace dftracer::utils::dataframe::test_types
