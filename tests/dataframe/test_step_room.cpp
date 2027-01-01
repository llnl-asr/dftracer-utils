// SPDX-License-Identifier: MIT
// An operation on a table in memory under a hard limit gives the right rows or
// an OutOfMemory error in its own name, and never ends the process.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/frame_values.h>
#include <dataframe/little_room.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/dataframe_handle.h>
#include <dftracer/utils/dataframe/internal/frame_native.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cstddef>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;
using dftu_utils_test::check_rooms;
using dftu_utils_test::check_steps;
using dftu_utils_test::ok;
using dftu_utils_test::run_step;
using dftu_utils_test::Step;

namespace {

using Names = dstd::Vector<dstd::String>;

constexpr std::int64_t ROWS = 100'000;

// k repeats each value `REPEATS` times, id is a permutation, u is a text that
// no two rows share, v has nulls, few has 7 values and l holds 0 to 3 items.
DataFrame input(std::int64_t rows) {
    constexpr std::int64_t REPEATS = 20;
    dstd::Vector<std::int64_t> id, k, few, ts, items;
    dstd::Vector<bool> has_v;
    dstd::Vector<dstd::String> u;
    dstd::Vector<std::int32_t> offsets{0};
    for (std::int64_t i = 0; i < rows; ++i) {
        const std::int64_t mixed = i * 7919 % rows;
        id.push_back(mixed);
        k.push_back(mixed % (rows / REPEATS));
        few.push_back(mixed % 7);
        ts.push_back(i * 10 + mixed % 9);
        has_v.push_back(i % 31 != 5);
        u.push_back(dstd::fmt<"unique-text-value-{}">(mixed));
        for (std::int64_t j = 0; j < i % 4; ++j) items.push_back(mixed + j);
        offsets.push_back(static_cast<std::int32_t>(items.size()));
    }
    Series v = i64s(id, pack_bits(has_v));
    return frame({"id", "k", "few", "ts", "v", "u", "l"}, i64s(std::move(id)),
                 i64s(std::move(k)), i64s(std::move(few)), i64s(std::move(ts)),
                 std::move(v), Series::strings(u),
                 Series::list(offsets, i64s(std::move(items))));
}

dstd::String frame_bytes(const DataFrame& df) {
    return dftu_utils_test::text_of(ok(frame_to_native(df)));
}

// Checks an operation `Run` of two tables that gives one.
template <dstd::Result<DataFrame> (*Run)(const DataFrame& df,
                                         const DataFrame& other)>
void check_frame(const Step& step) {
    const DataFrame df = input(ROWS);
    const DataFrame other = input(ROWS / 4);
    check_rooms(step, [&] { return Run(df, other); }, frame_bytes);
}

dstd::Result<DataFrame> collect(LazyFrame plan) {
    return default_runtime().submit(plan.collect()).get();
}

dstd::Vector<std::int64_t> backwards(std::int64_t rows) {
    dstd::Vector<std::int64_t> out;
    out.reserve(static_cast<std::size_t>(rows));
    for (std::int64_t i = rows - 1; i >= 0; --i) out.push_back(i);
    return out;
}

template <JoinHow How>
dstd::Result<DataFrame> join(const DataFrame& df, const DataFrame& other) {
    const Names on{"k"};
    return df.join(other, on, on, How);
}

dstd::Result<DataFrame> hash_partition_all(const DataFrame& df,
                                           const DataFrame&) {
    const Names keys{"k"};
    auto parts = hash_partition(df, keys, 4);
    if (!parts) return parts.error();
    return std::move(parts->front());
}

void check_to_bytes(const Step& step) {
    const DataFrame df = input(ROWS);
    const DataFrame picked = df.take(backwards(ROWS));
    check_rooms(
        step, [&] { return frame_to_native(picked); },
        [](const dstd::RawBuffer<char>& bytes) {
            return dftu_utils_test::text_of(bytes);
        });
}

dstd::Result<DataFrame> sorted(const DataFrame& df, const DataFrame&) {
    return df.sort_by("u", false);
}
dstd::Result<DataFrame> lazy_take(const DataFrame& df, const DataFrame&) {
    return collect(df.lazy().take(backwards(df.num_rows())));
}
dstd::Result<DataFrame> lazy_reverse(const DataFrame& df, const DataFrame&) {
    return collect(df.lazy().reverse());
}
dstd::Result<DataFrame> lazy_drop_nulls(const DataFrame& df, const DataFrame&) {
    return collect(df.lazy().drop_nulls());
}
dstd::Result<DataFrame> unique_text(const DataFrame& df, const DataFrame&) {
    const Names keys{"u"};
    return df.unique(keys);
}
dstd::Result<DataFrame> value_counts_text(const DataFrame& df,
                                          const DataFrame&) {
    return df.column("u").value_counts();
}
dstd::Result<DataFrame> duplicated(const DataFrame& df, const DataFrame&) {
    const Names flat{"id", "k", "u"};
    auto flags = ok(df.select(flat)).is_duplicated();
    if (!flags) return flags.error();
    return frame({"d"}, std::move(*flags));
}
dstd::Result<DataFrame> melt(const DataFrame& df, const DataFrame&) {
    const Names keep{"id"};
    const Names values{"k", "v", "few", "ts"};
    return df.unpivot(keep, values);
}
dstd::Result<DataFrame> exploded(const DataFrame& df, const DataFrame&) {
    return df.explode("l");
}
dstd::Result<DataFrame> asof_time(const DataFrame& df, const DataFrame& other) {
    return asof(df, other, "ts", {}, AsofDirection::Backward, dstd::nullopt);
}
dstd::Result<DataFrame> asof_by(const DataFrame& df, const DataFrame& other) {
    const Names by{"few"};
    return asof(df, other, "ts", by, AsofDirection::Backward, dstd::nullopt);
}
dstd::Result<DataFrame> filled(const DataFrame&, const DataFrame& other) {
    const Names by{"few"};
    const Names values{"v"};
    const Names columns{"few", "ts", "v"};
    return gap_fill(ok(other.select(columns)), by, "ts", 1, values,
                    GapFillMode::Locf, dstd::nullopt);
}

// A C entry gives NULL for a refusal and leaves the error in the open scope;
// its frame is taken over the C ABI.
template <class Call>
dstd::Result<DataFrame> through_c(Call call) {
    RefusalScope refusals;
    dftu_dataframe* out = call();
    if (out != nullptr) return dataframe_handle_take(out);
    if (auto refused = refusals.take()) return dstd::Unexpected(*refused);
    return common::make_error<"a C entry gave NULL and left no error">(
        common::ErrorCode::Internal);
}

// The columns of `df` behind a C handle until it ends.
class Handle {
   public:
    explicit Handle(const DataFrame& df)
        : handle_(dataframe_handle_wrap(df.share())) {}
    ~Handle() { dftu_dataframe_free(handle_); }
    Handle(const Handle&) = delete;
    Handle& operator=(const Handle&) = delete;
    const dftu_dataframe* get() const { return handle_; }

   private:
    dftu_dataframe* handle_;
};

dstd::Result<DataFrame> c_concat(const DataFrame& df, const DataFrame& other) {
    const Handle first(df);
    const Handle second(other);
    const dftu_dataframe* parts[] = {first.get(), second.get(), first.get()};
    return through_c(
        [&] { return dftu_dataframe_concat(parts, 3, DFTU_CONCAT_VERTICAL); });
}
dstd::Result<DataFrame> c_take(const DataFrame& df, const DataFrame&) {
    const Handle held(df);
    const auto rows = backwards(df.num_rows());
    return through_c([&] {
        return dftu_dataframe_take(held.get(), rows.data(), df.num_rows());
    });
}

const Step STEPS[] = {
    // With no room for a copy of the rows it gives a view of them.
    {"sort", "sort", check_frame<sorted>, std::size_t{1} << 20},
    {"take", "take", check_frame<lazy_take>},
    {"C take", "take", check_frame<c_take>},
    {"reverse", "reverse", check_frame<lazy_reverse>},
    {"drop_nulls", "drop_nulls", check_frame<lazy_drop_nulls>},
    {"unique", "unique", check_frame<unique_text>},
    {"value_counts", "value_counts", check_frame<value_counts_text>},
    {"is_duplicated", "is_duplicated", check_frame<duplicated>},
    {"unpivot", "unpivot", check_frame<melt>},
    {"explode", "explode", check_frame<exploded>},
    {"inner join", "join", check_frame<join<JoinHow::Inner>>},
    {"outer join", "join", check_frame<join<JoinHow::Outer>>},
    {"nest join", "join", check_frame<join<JoinHow::Nest>>},
    {"asof", "asof", check_frame<asof_time>},
    {"asof by", "asof", check_frame<asof_by>},
    {"gap_fill", "gap_fill", check_frame<filled>},
    {"hash_partition", "hash_partition", check_frame<hash_partition_all>},
    {"C concat", "concat", check_frame<c_concat>},
    {"to_bytes", "to_bytes", check_to_bytes},
};

}  // namespace

TEST_CASE("one step under growing hard limits" * doctest::skip()) {
    run_step(STEPS);
}

TEST_CASE("a step with little room gives an error or the right rows") {
    check_steps(STEPS, "one step under growing hard limits");
}
