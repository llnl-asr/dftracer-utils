// SPDX-License-Identifier: MIT
// A value column whose plan type is Unknown: the source declares no type, so a
// group transform learns the real one only when the row arrives.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <cmath>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

dstd::Result<DataFrame> run_result(coro::CoroTask<dstd::Result<DataFrame>> t) {
    return dftracer::utils::default_runtime().submit(std::move(t)).get();
}

// One morsel: the key column and a value column whose real type the caller
// chose, though the schema declares the value as of any type.
class Step : public Cursor {
   public:
    Step(Series k, Series v) : k_(std::move(k)), v_(std::move(v)) {}

    coro::CoroTask<MorselResult> next(std::int64_t) override {
        if (done_) co_return MorselResult(dstd::nullopt);
        done_ = true;
        Morsel m;
        m.rows = k_.length();
        m.columns.push_back(k_.share());
        m.columns.push_back(v_.share());
        co_return MorselResult(std::move(m));
    }

   private:
    Series k_;
    Series v_;
    bool done_ = false;
};

class UnknownValueSource : public Source {
   public:
    UnknownValueSource(Series k, Series v)
        : k_(std::move(k)), v_(std::move(v)) {}

    Schema schema() const override {
        Schema out;
        out.fields = {Field{"k", scalar(TypeId::Int64), true},
                      Field{"v", scalar(TypeId::Unknown), true}};
        return out;
    }

    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.cursor = dstd::make_unique<Step>(k_.share(), v_.share());
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

   private:
    Series k_;
    Series v_;
};

dstd::SharedPtr<const Source> source_of(Series v) {
    const std::int64_t n = v.length();
    const dstd::Vector<std::int64_t> k(static_cast<std::size_t>(n), 1);
    return dstd::make_shared<const UnknownValueSource>(
        Series::flat_i64(k.data(), n), std::move(v));
}

dstd::Result<DataFrame> collect_transform(dstd::SharedPtr<const Source> source,
                                          GroupwiseOp op) {
    const dstd::Vector<dstd::String> keys = {"k"};
    auto plan = LazyFrame::scan(std::move(source))
                    .group_by(keys)
                    .transform(op, 0, RankMethod::Average, true);
    if (!plan) return plan.error();
    return run_result(plan->collect());
}

// The message a failed collect gave.
dstd::StringView failure_of(dstd::Result<DataFrame>& r) {
    if (r) return {};
    return r.error().message();
}

// The one column a transform of `v` gives, of type `want`, with the lagged
// first row null.
Series only_column(Series v, GroupwiseOp op, TypeId want) {
    auto got = collect_transform(source_of(std::move(v)), op);
    REQUIRE(got);
    REQUIRE(got->columns.size() == 1);
    Series c = got->columns[0].materialize();
    REQUIRE(c.type() == want);
    CHECK(c.is_null(0));
    return c;
}

// Nanosecond Duration ticks 1, 2, 4.
Series durations() {
    const std::int64_t ticks[3] = {1, 2, 4};
    Series d = Series::flat_i64(ticks, 3);
    d.handle()->type = TypeId::Duration;
    d.handle()->set_time_unit(TimeUnit::Nano);
    return d;
}

}  // namespace

TEST_CASE("a diff or pct_change of a bool column of unknown type is refused") {
    for (const GroupwiseOp op : {GroupwiseOp::Diff, GroupwiseOp::PctChange}) {
        const std::uint8_t bits[2] = {1, 0};
        auto got = collect_transform(
            source_of(Series::flat(TypeId::Bool, bits, 2)), op);
        REQUIRE_FALSE(got);
        CHECK(failure_of(got).find("bool") != dstd::String::npos);
    }
}

TEST_CASE("a pct_change of a column of unknown type is a ratio") {
    // A Duration under no declared type changes by its tick ratio, as a
    // number does.
    const std::int64_t v[3] = {1, 2, 4};
    Series ins[2] = {durations(), Series::flat_i64(v, 3)};
    for (Series& in : ins) {
        const Series c =
            only_column(std::move(in), GroupwiseOp::PctChange, TypeId::Float64);
        CHECK(c.data<double>()[1] == 1.0);
        CHECK(c.data<double>()[2] == 1.0);
    }
}

TEST_CASE("a diff of a duration column of unknown type keeps its ticks") {
    const Series c =
        only_column(durations(), GroupwiseOp::Diff, TypeId::Duration);
    CHECK(c.handle()->time_unit() == TimeUnit::Nano);
    CHECK(c.data<std::int64_t>()[1] == 1);
    CHECK(c.data<std::int64_t>()[2] == 2);
}

TEST_CASE("a diff of a date column of unknown type is a duration of seconds") {
    const std::int32_t days[3] = {1, 3, 6};
    const Series c = only_column(Series::flat(TypeId::Date32, days, 3),
                                 GroupwiseOp::Diff, TypeId::Duration);
    CHECK(c.handle()->time_unit() == TimeUnit::Second);
    CHECK(c.data<std::int64_t>()[1] == 2 * 86400);
    CHECK(c.data<std::int64_t>()[2] == 3 * 86400);
}

TEST_CASE(
    "a pct_change of a timestamp, date or time of unknown type is refused") {
    // pandas refuses each; a cast would give a ratio of raw ticks.
    const std::int64_t ticks[3] = {1, 2, 4};
    const std::int32_t days[3] = {1, 2, 4};
    Series ins[3] = {Series::flat_i64(ticks, 3),
                     Series::flat(TypeId::Date32, days, 3),
                     Series::flat_i64(ticks, 3)};
    ins[0].handle()->type = TypeId::Timestamp;
    ins[0].handle()->set_time_unit(TimeUnit::Micro);
    ins[2].handle()->type = TypeId::Time64;
    ins[2].handle()->set_time_unit(TimeUnit::Micro);
    for (Series& in : ins) {
        auto got =
            collect_transform(source_of(std::move(in)), GroupwiseOp::PctChange);
        CHECK_FALSE(got);
    }
}
