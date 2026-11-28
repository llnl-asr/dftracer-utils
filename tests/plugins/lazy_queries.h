// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_LAZY_QUERIES_H
#define DFTRACER_UTILS_TESTS_PLUGINS_LAZY_QUERIES_H
// LazyFrame queries over the sources a plugin registers.

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/provider_registry.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <cstdint>

namespace dftracer::utils::plugin_test {

inline dataframe::LazyFrame provider(dstd::StringView name) {
    auto factory = dataframe::find_provider(name);
    REQUIRE(factory != nullptr);
    return dataframe::LazyFrame::scan(factory->make_source());
}

inline dataframe::Expr cmp_i64(dataframe::CmpOp op, std::int32_t column,
                               std::int64_t value) {
    dftu_scalar s;
    s.kind = DFTU_SCALAR_TAG_I64;
    s.value.i = value;
    return dataframe::expr_cmp(op, dataframe::col(column), s);
}

inline dataframe::Expr id_above(std::int64_t value) {
    return cmp_i64(dataframe::CmpOp::Gt, 0, value);
}

inline dstd::String analyze(const dataframe::LazyFrame& lf) {
    return dftu_utils_test::ok(
        default_runtime().submit(lf.explain_analyze()).get());
}

// The Int64 values of column `name`, none for a frame with no rows.
inline dstd::Vector<std::int64_t> int64_values(const dataframe::DataFrame& df,
                                               dstd::StringView name) {
    if (df.num_rows() == 0) return {};
    dataframe::Series column = df.column(name);
    REQUIRE(column.valid());
    if (!column.is_flat()) column = column.materialize();
    const std::int64_t* data = column.data<std::int64_t>();
    return data ? dstd::Vector<std::int64_t>(data, data + column.length())
                : dstd::Vector<std::int64_t>{};
}

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_LAZY_QUERIES_H
