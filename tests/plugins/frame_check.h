// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_FRAME_CHECK_H
#define DFTRACER_UTILS_TESTS_PLUGINS_FRAME_CHECK_H
// Drives the broken_frame fixture, with the plugin check on or off.

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/provider_registry.h>
#include <dftracer/utils/dataframe/internal/validate.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/udaf.h>
#include <dftracer/utils/dataframe/udaf_registry.h>
#include <dftracer/utils/dataframe/udaf_states.h>
#include <dftracer/utils/dataframe/udf.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/plugins/host/plugins.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <plugins/test_plugin_common.h>
#include <span_list.h>
#include <testing_utilities.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>

#ifndef BROKEN_FRAME_PLUGIN_PATH
#error "BROKEN_FRAME_PLUGIN_PATH must be defined by CMake"
#endif

namespace dftracer::utils::plugin_test {

inline dstd::Optional<plugins::host::Plugins> load_fixture() {
    auto built = plugins::host::Plugins::Builder()
                     .add(dstd::Path(BROKEN_FRAME_PLUGIN_PATH))
                     .build();
    if (!built) {
        MESSAGE("load failed: " << built.error().message());
        return dstd::nullopt;
    }
    return std::move(built).value();
}

// A file the fixture's format claims by its magic, at `path`.
inline dstd::String write_sample(dstd::PathView path) {
    std::FILE* f = std::fopen(dstd::String(path.str()).c_str(), "wb");
    REQUIRE(f != nullptr);
    std::fputs("BFRAME\none\ntwo\n", f);
    std::fclose(f);
    return dstd::String(path.str());
}

// The fixture's broken UDF over the rows {1, 2, 3}.
inline auto eval_bad_udf() {
    auto call = dataframe::udf("broken_frame.bad_udf");
    REQUIRE(call.has_value());
    const std::int64_t xs[] = {1, 2, 3};
    const dataframe::Series in = dataframe::Series::flat_i64(xs, 3);
    return dataframe::eval(
        (*call)(dataframe::col(0)),
        dftu_utils_test::span_of<const dataframe::Series*>({&in}));
}

// The fixture's broken UDAF over the rows {1, 2, 3} in one group, finalized.
inline auto finalize_bad_udaf() {
    auto record = dataframe::find_udaf("broken_frame.bad_udaf");
    REQUIRE(record);
    const dataframe::DataType type =
        dataframe::scalar(dataframe::TypeId::Int64);
    auto bound = dataframe::bind_udaf(
        std::move(record), dstd::Span<const dataframe::DataType>(&type, 1), {});
    REQUIRE(bound.has_value());
    dataframe::UdafStates table(std::move(*bound));
    REQUIRE(table.grow(1).has_value());
    const std::int64_t xs[] = {1, 2, 3};
    const dataframe::Series col_xs = dataframe::Series::flat_i64(xs, 3);
    const dataframe::Series* args[] = {&col_xs};
    REQUIRE(
        table.update(dstd::Vector<std::int64_t>{0, 0, 0}, args).has_value());
    return table.finalize();
}

// The fixture's broken op and its argument, the rows {1, 2, 3}.
struct BadOpCall {
    const dftu_op_desc* op = dftu_op_find("broken_frame.bad_op");
    const std::int64_t xs[3] = {1, 2, 3};
    const dataframe::Series in = dataframe::Series::flat_i64(xs, 3);
    const dftu_series* ins[1] = {in.handle()};
    BadOpCall() { REQUIRE(op != nullptr); }
};

inline bool says(dstd::StringView text, dstd::StringView part) {
    return text.find(part) != dstd::StringView::npos;
}

// With the check on: `got` failed, naming `name`, the broken `rule` and the
// missing bitmap. `accepted` is logged when it did not fail.
template <class R>
void check_broken(const R& got, dstd::StringView accepted,
                  dstd::StringView name, dstd::StringView rule) {
    if (got) MESSAGE(accepted);
    REQUIRE_FALSE(got.has_value());
    const dstd::StringView why = got.error().message();
    MESSAGE("error: " << why);
    CHECK(says(why, name));
    CHECK(says(why, rule));
    CHECK(says(why, "nulls but no validity bitmap"));
}

// With the check off: the broken frame comes through with its two rows.
template <class R>
void check_passed(const R& got) {
    if (!got) MESSAGE("the scan failed: " << got.error().message());
    REQUIRE(got.has_value());
    CHECK(got->num_rows() == 2);
}

// The error of running `set` over one trace of 8 events, or empty.
inline dstd::String transform_error(plugins::host::Plugins& set,
                                    dstd::StringView tag) {
    dftu_utils_test::TestEnvironment env(8);
    const trace::views::ViewFile file = test_plugin_common::index_trace(
        test_plugin_common::write_events_trace(env, "t", 8));
    const trace::views::View view = trace::views::View::from_files(
        dstd::Vector<trace::views::ViewFile>{file});
    Runtime rt(4);
    dstd::String why;
    auto task = coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
        auto run = co_await set.run(view);
        if (!run) why = dstd::String(run.error().message());
        co_return;
    });
    dftu_utils_test::ok(rt.submit(std::move(task), tag).wait());
    rt.shutdown();
    return why;
}

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_FRAME_CHECK_H
