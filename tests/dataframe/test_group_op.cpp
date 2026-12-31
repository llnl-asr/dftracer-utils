// SPDX-License-Identifier: MIT
// The group-by operator folds on many threads, waits for room under a hard cap
// and sends its groups to disk, and gives the answers of one fold in memory. A
// lazy group-by runs it, and an eager one that a hard cap refuses.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/frame_values.h>
#include <dataframe/group_by_runs.h>
#include <dataframe/heap_room.h>
#include <dataframe/peak_sampler.h>
#include <dataframe/series_reprs.h>
#include <dataframe/total_udaf.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg_expr.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/quantile_lerp.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/view_builder.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/udaf.h>
#include <dftracer/utils/dataframe/udaf_adapter.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <few_files.h>
#include <grown_room.h>
#include <kept_spill_names.h>
#include <memory/fresh_process.h>
#include <scoped_env.h>
#include <small_files.h>
#include <spill_folders.h>
#include <stdlib.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <unix_process.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <numeric>
#include <thread>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::group_runs;
using dftu_utils_test::ok;
using ops::GroupByProbe;

namespace {

// k: `groups` keys in no order. x: whole doubles, so each sum of them is exact,
// with a null now and then. d: doubles whose sums round. i, t: many equal
// values in a group, so a tie shows the row order.
DataFrame make_frame(std::int64_t rows, std::int64_t groups) {
    dstd::Vector<std::int64_t> k, i;
    dstd::Vector<double> x, d;
    dstd::Vector<dstd::String> t;
    dstd::Vector<std::uint8_t> valid(static_cast<std::size_t>(rows / 8 + 1),
                                     0xFF);
    for (std::int64_t r = 0; r < rows; ++r) {
        k.push_back((r * 7919 + r / 5) % groups);
        i.push_back((r * 17) % 13);
        x.push_back(static_cast<double>((r * 31) % 1001 - 500));
        d.push_back(1.0 / static_cast<double>(r % 9973 + 3));
        t.push_back(dstd::fmt<"a text of row {}">(r));
        if (r % 19 == 0)
            valid[static_cast<std::size_t>(r >> 3)] &=
                static_cast<std::uint8_t>(~(1U << (r & 7)));
    }
    return test_types::frame(
        {"k", "i", "x", "d", "t"}, Series::flat_i64(k.data(), rows),
        Series::flat_i64(i.data(), rows),
        Series::flat_f64(x.data(), rows, valid.data()),
        Series::flat_f64(d.data(), rows),
        Series::strings(dstd::Span<const dstd::String>(t)));
}

// Aggregates whose value no order of the merges may change by a bit.
dstd::Vector<GroupAgg> exact_aggs() {
    return {agg(Agg::Count, "", "n"),
            agg(Agg::Sum, "x", "sum"),
            agg(Agg::Mean, "x", "mean"),
            agg(Agg::Min, "d", "min"),
            agg(Agg::Max, "d", "max"),
            agg(Agg::Sum, "i", "isum"),
            agg(Agg::CountValid, "x", "valid"),
            agg(Agg::First, "t", "first"),
            agg(Agg::Last, "t", "last"),
            agg(Agg::ArgMax, "t", "argmax", 0.0, "i"),
            agg(Agg::ListSorted, "t", "list", 5.0, "i"),
            agg(Agg::Quantile, "x", "median", 0.5)};
}

dstd::Vector<GroupAgg> rounded_aggs() {
    return {agg(Agg::Sum, "d", "dsum"), agg(Agg::Mean, "d", "dmean"),
            agg(Agg::Var, "d", "dvar")};
}

DataFrame eager(const DataFrame& frame, dstd::Span<const GroupAgg> aggs) {
    return ok(frame.group_by(by_k(), aggs));
}

void check_near(const DataFrame& got, const DataFrame& want) {
    REQUIRE(got.columns.size() == want.columns.size());
    REQUIRE(got.num_rows() == want.num_rows());
    for (std::size_t c = 1; c < want.columns.size(); ++c) {
        const Series a = got.columns[c].materialize();
        const Series b = want.columns[c].materialize();
        std::int64_t far_off = 0;
        for (std::int64_t r = 0; r < a.length(); ++r) {
            const double x = a.data<double>()[r], y = b.data<double>()[r];
            far_off += std::fabs(x - y) > 1e-12 * std::fabs(y) ? 1 : 0;
        }
        INFO("column " << want.names[c].view().data());
        CHECK(far_off == 0);
    }
}

// make_frame with more kinds of keys. k32: k as Int32. s: k as text. w: s with
// wide offsets. n: k with nulls. f: k as a double. r: the row.
DataFrame make_wide_frame(std::int64_t rows, std::int64_t groups) {
    DataFrame f = make_frame(rows, groups);
    const std::int64_t* k = f.columns[0].data<std::int64_t>();
    dstd::Vector<std::int32_t> narrow;
    dstd::Vector<dstd::String> text;
    dstd::Vector<double> real;
    dstd::Vector<std::int64_t> row;
    dstd::Vector<std::uint8_t> valid(static_cast<std::size_t>(rows / 8 + 1),
                                     0xFF);
    for (std::int64_t r = 0; r < rows; ++r) {
        narrow.push_back(static_cast<std::int32_t>(k[r]));
        text.push_back(dstd::fmt<"some-longer-key-{}">(k[r]));
        real.push_back(static_cast<double>(k[r]) / 4);
        row.push_back(r);
        if (k[r] % 101 == 0)
            valid[static_cast<std::size_t>(r >> 3)] &=
                static_cast<std::uint8_t>(~(1U << (r & 7)));
    }
    const auto add = [&f](dstd::StringView name, Series column) {
        f.names.push_back(dstd::SharedString{dstd::String(name)});
        f.columns.push_back(std::move(column));
    };
    add("n", Series::flat_i64(k, rows, valid.data()));
    add("k32", Series::flat(TypeId::Int32, narrow.data(), rows));
    add("s", Series::strings(dstd::Span<const dstd::String>(text)));
    add("w", f.columns.back().cast(TypeId::LargeString));
    add("f", Series::flat_f64(real.data(), rows));
    add("r", Series::flat_i64(row.data(), rows));
    return f;
}

struct EagerShape {
    const char* name;
    dstd::Vector<dstd::String> keys;
    dstd::Vector<GroupAgg> aggs;
    // MiB of room from which it has to answer.
    std::size_t least;
};

// Each gives `at`, the first row of a group.
const dstd::Vector<EagerShape>& eager_shapes() {
    static const dstd::Vector<EagerShape> SHAPES = [] {
        const GroupAgg at = agg(Agg::Min, "r", "at");
        const dstd::Vector<GroupAgg> numbers{at, agg(Agg::Sum, "x", "sum"),
                                             agg(Agg::Mean, "x", "mean"),
                                             agg(Agg::Count, "", "n")};
        return dstd::Vector<EagerShape>{
            {"int key", {"k"}, numbers, 24},
            {"narrow key", {"k32"}, numbers, 24},
            {"float key", {"f"}, numbers, 24},
            {"null keys", {"n"}, numbers, 24},
            {"text key", {"s"}, numbers, 24},
            {"wide text",
             {"w"},
             {at, agg(Agg::First, "w", "first"), agg(Agg::Last, "w", "last")},
             48},
            {"two keys", {"s", "i"}, numbers, 48},
            {"median", {"k"}, {at, agg(Agg::Quantile, "x", "q", 0.5)}, 24},
            {"position", {"k"}, {at, agg(Agg::ArgMaxPos, "i", "p")}, 24},
            {"first and last",
             {"k"},
             {at, agg(Agg::First, "t", "first"), agg(Agg::Last, "t", "last"),
              agg(Agg::First, "x", "fx")},
             48},
            {"lists",
             {"k"},
             {at, agg(Agg::ListSorted, "t", "list", 5.0, "i")},
             48},
        };
    }();
    return SHAPES;
}

DataFrame eager(const DataFrame& frame, const EagerShape& shape) {
    return ok(frame.group_by(shape.keys, shape.aggs));
}

DataFrame in_first_order(const DataFrame& f) {
    return ok(f.sort_by("at", false));
}

// `run` with `room` MiB of the hard cap free for data.
template <class Run>
dstd::Result<DataFrame> capped(std::size_t room, Run run) {
    const std::size_t cap = cap_with(room * MIB);
    const CapGuard guard(cap);
    return run();
}

// Cuts each file to `sixteenths` of its size.
void truncate_files(const SpillDir& dir, std::size_t sixteenths) {
    for (const auto& e : dftu_utils_test::walk_dir(dir.dir.path()))
        if (e.kind == dstd::fs::FileKind::File)
            REQUIRE(dstd::fs::resize_file(e.path, e.size / 16 * sixteenths)
                        .has_value());
}

// A sum that two threads must not feed at once; `g_most` counts who did.
std::atomic<int> g_active{0};
std::atomic<int> g_most{0};
// Its next combine fails.
std::atomic<bool> g_fail{false};
// Each update is out of memory.
std::atomic<bool> g_full{false};
struct OneThreadSum {
    static constexpr const char* NAME = "group_op_one_thread_sum";
    static constexpr UdafFlag FLAGS = UdafFlag::None;
    struct State {
        std::int64_t total = 0;
        // A state larger than the other cells of its group.
        std::array<std::int64_t, 8> spare{};
    };
    static dstd::Result<dstd::UniquePtr<OneThreadSum>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<OneThreadSum>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch& batch) const {
        if (g_full)
            return dstd::Error::from_format<"the update has no room">(
                dstd::Condition::OutOfMemory);
        g_most = std::max(g_most.load(), g_active.fetch_add(1) + 1);
        const auto in = batch.arg(0).values<std::int64_t>();
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i])
                s->total += in[static_cast<std::size_t>(i)];
        g_active.fetch_sub(1);
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        g_most = std::max(g_most.load(), g_active.fetch_add(1) + 1);
        into.total += from.total;
        std::this_thread::yield();
        g_active.fetch_sub(1);
        if (g_fail.exchange(false))
            return dstd::Error::from_format<"the combine failed">(
                dstd::Condition::InvalidArgument);
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        dstd::Vector<std::int64_t> out;
        for (std::uint64_t i = 0; i < states.size(); ++i)
            out.push_back(states[i]->total);
        return Column::from_int64(std::move(out));
    }
};

struct SumCell {
    std::int64_t total = 0;
};
// How often the callbacks of CountedSum ran.
std::atomic<std::int64_t> g_binds{0};
std::atomic<std::int64_t> g_rows_fed{0};
struct CountedSum : test_types::TotalUdaf<CountedSum, SumCell> {
    static constexpr const char* NAME = "group_op_counted_sum";
    static dstd::Result<dstd::UniquePtr<CountedSum>> bind(UdfBind& bind) {
        ++g_binds;
        return TotalUdaf::bind(bind);
    }
    dstd::Result<void> update(UdafStateSet<SumCell>& states,
                              const UdfBatch& batch) const {
        g_rows_fed += static_cast<std::int64_t>(states.size());
        return TotalUdaf::update(states, batch);
    }
};

// The rows of a group, kept in memory of its own.
struct RowsCell {
    std::int64_t total = 0;
    dstd::Vector<std::int64_t> rows;
};
std::atomic<int> g_in_rows{0};
std::atomic<int> g_most_in_rows{0};
// Counts the threads that are in a callback at the same time.
struct InRows {
    InRows() { g_most_in_rows = std::max(g_most_in_rows.load(), ++g_in_rows); }
    ~InRows() { --g_in_rows; }
    InRows(const InRows&) = delete;
    InRows& operator=(const InRows&) = delete;
};
struct KeepRows : test_types::TotalUdaf<KeepRows, RowsCell> {
    static constexpr const char* NAME = "group_op_keep_rows";
    static constexpr UdafFlag FLAGS = UdafFlag::None;
    dstd::Result<void> update(UdafStateSet<RowsCell>& states,
                              const UdfBatch& batch) const {
        const InRows in;
        const auto rows = batch.arg(0).values<std::int64_t>();
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (RowsCell* s = states[i])
                s->rows.push_back(rows[static_cast<std::size_t>(i)]);
        return TotalUdaf::update(states, batch);
    }
    dstd::Result<void> combine(RowsCell& into, const RowsCell& from) const {
        const InRows in;
        into.rows.insert(into.rows.end(), from.rows.begin(), from.rows.end());
        return TotalUdaf::combine(into, from);
    }
    void serialize(const RowsCell& s, dstd::String& out) const {
        const InRows in;
        out.append(reinterpret_cast<const char*>(s.rows.data()),
                   s.rows.size() * sizeof(std::int64_t));
    }
    dstd::Result<void> deserialize(RowsCell& s, dstd::StringView in) const {
        s.rows.resize(in.size() / sizeof(std::int64_t));
        if (!in.empty()) std::memcpy(s.rows.data(), in.data(), in.size());
        for (const std::int64_t v : s.rows) s.total += v;
        return {};
    }
};
// Its state is small, and the blob of a group with a total is long.
constexpr std::size_t LONG_BLOB = 4 * MIB;
struct TotalCell {
    std::int64_t total = 0;
    dstd::String text;
};
struct LongBlob : test_types::TotalUdaf<LongBlob, TotalCell> {
    static constexpr const char* NAME = "group_op_long_blob";
    void serialize(const TotalCell& s, dstd::String& out) const {
        out.append(reinterpret_cast<const char*>(&s.total), sizeof(s.total));
        if (s.total != 0) out.resize(LONG_BLOB);
    }
    dstd::Result<void> deserialize(TotalCell& s, dstd::StringView in) const {
        std::memcpy(&s.total, in.data(), sizeof(s.total));
        return {};
    }
};
// Fails at its sixth batch.
std::atomic<int> g_late_calls{0};
struct FailLate : test_types::TotalUdaf<FailLate, SumCell> {
    static constexpr const char* NAME = "group_op_fail_late";
    dstd::Result<void> update(UdafStateSet<SumCell>&, const UdfBatch&) const {
        if (++g_late_calls < 6) return {};
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  "a late row");
    }
};
GroupAgg udaf_of(dstd::CStringView name) {
    GroupAgg out = agg(Agg::Udaf, "i", "u");
    out.fn = name.c_str();
    return out;
}

// The rows of a frame in the layouts that a fold cannot all read in place: the
// rows a filter keeps, chunks that end inside a morsel, dictionaries of text.
struct Layouts {
    explicit Layouts(const DataFrame& flat) {
        const std::int64_t* const i = flat.columns[1].data<std::int64_t>();
        dstd::Vector<std::int64_t> kept;
        for (std::int64_t r = 0; r < flat.num_rows(); ++r)
            if (i[r] > 2) kept.push_back(r);
        selected.names = flat.names;
        selected.columns = select_rows(flat.columns, kept);
        for (const Series& c : selected.columns)
            REQUIRE(c.encoding() == Encoding::Selection);
        chunked.names = flat.names;
        encoded.names = flat.names;
        const std::int64_t rows = flat.num_rows();
        const std::int64_t cut = rows / 3 + 1;
        for (const Series& c : flat.columns) {
            dstd::Vector<Series> parts;
            parts.push_back(c.slice(0, cut));
            parts.push_back(c.slice(cut, rows - cut));
            chunked.columns.push_back(ok(chunked_column(std::move(parts))));
            encoded.columns.push_back(
                c.type() == TypeId::String ? c.dictionary_encode() : c.share());
        }
        REQUIRE(chunked.columns[0].encoding() == Encoding::Chunked);
        REQUIRE(encoded.columns[4].encoding() == Encoding::Dictionary);
    }
    DataFrame selected, chunked, encoded;
};

// The bytes of the text of a group. The text reaches it as one flat column.
struct TextBytes {
    static constexpr const char* NAME = "group_op_text_bytes";
    struct State {
        std::int64_t total = 0;
    };
    static dstd::Result<dstd::UniquePtr<TextBytes>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<TextBytes>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch& batch) const {
        const auto text = batch.arg(0);
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i])
                s->total += static_cast<std::int64_t>(
                    text.string_at(static_cast<std::int64_t>(i)).size());
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        into.total += from.total;
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        dstd::Vector<std::int64_t> out;
        for (std::uint64_t i = 0; i < states.size(); ++i)
            out.push_back(states[i]->total);
        return Column::from_int64(std::move(out));
    }
};

// `f` with the columns "dict" and "view": each row has one of `texts` texts of
// `bytes` bytes, held once.
DataFrame with_big_text(DataFrame f, std::int64_t texts, std::size_t bytes) {
    dstd::Vector<dstd::String> pool;
    for (std::int64_t t = 0; t < texts; ++t) {
        pool.push_back(dstd::fmt<"{}:">(t));
        pool.back().resize(bytes - static_cast<std::size_t>(t), 'x');
    }
    const Series all = Series::strings(dstd::Span<const dstd::String>(pool));
    dstd::Vector<std::int32_t> codes;
    ViewBuilder views;
    for (std::int64_t r = 0; r < f.num_rows(); ++r) {
        codes.push_back(static_cast<std::int32_t>(r * 7 % texts));
        views.append_row(*all.handle(), codes.back());
    }
    f.names.push_back(dstd::SharedString{dstd::String("dict")});
    f.columns.push_back(dictionary_from_codes(codes, all.share(), nullptr));
    f.names.push_back(dstd::SharedString{dstd::String("view")});
    f.columns.push_back(views.finish(TypeId::String, false));
    return f;
}

const dstd::Vector<std::size_t>& thread_counts() {
    static const dstd::Vector<std::size_t> COUNTS{
        1, 2, 8, dstd::Thread::hardware_concurrency()};
    return COUNTS;
}

AggStatePtr folded(const DataFrame& f, dstd::Vector<AggSpec> specs) {
    AggStatePtr st = agg_new(std::move(specs));
    dstd::Vector<const Series*> values;
    for (const Series& c : f.columns) values.push_back(&c);
    const Series* key = &f.columns[0];
    ok(agg_accumulate_exact(*st, dstd::Span<const Series* const>(&key, 1),
                            values, {}, f.num_rows()));
    return st;
}

DataFrame keys_only(dstd::Span<const std::int64_t> k, double value) {
    const dstd::Vector<double> v(k.size(), value);
    const auto rows = static_cast<std::int64_t>(k.size());
    return test_types::frame({"k", "v"}, Series::flat_i64(k.data(), rows),
                             Series::flat_f64(v.data(), rows));
}

}  // namespace

TEST_CASE("the threads and the batches change no order, no type and no value") {
    constexpr std::int64_t ROWS = 60'000;
    for (const std::int64_t groups : {std::int64_t{40}, std::int64_t{9000}}) {
        const DataFrame in = make_frame(ROWS, groups);
        const DataFrame want = eager(in, exact_aggs());
        const DataFrame nearby = eager(in, rounded_aggs());
        for (const std::size_t threads : thread_counts())
            for (const std::int64_t batch : {700, 4096}) {
                CAPTURE(groups);
                CAPTURE(threads);
                CAPTURE(batch);
                const Threads pool(threads);
                const Counts before;
                const LazyFrame plan = scan(in, {batch});
                check_same(
                    ok(collected(plan.group_by(by_k(), exact_aggs()), batch)),
                    want);
                CHECK(before.since().partials > 8);
                check_near(
                    ok(collected(plan.group_by(by_k(), rounded_aggs()), batch)),
                    nearby);
            }
    }
}

TEST_CASE("small morsels make no partial after the first batch") {
    constexpr std::int64_t ROWS = 100'000;
    const Threads pool(8);
    for (const std::int64_t groups : {1000, 50'000}) {
        const DataFrame in = make_frame(ROWS, groups);
        const DataFrame want = eager(in, exact_aggs());
        const DataFrame nearby = eager(in, rounded_aggs());
        const auto partials_of = [&](std::int64_t morsel) {
            const LazyFrame plan = scan(in, {morsel});
            const Counts before;
            check_same(
                ok(collected(plan.group_by(by_k(), exact_aggs()), morsel)),
                want);
            const std::uint64_t made = before.since().partials;
            check_near(
                ok(collected(plan.group_by(by_k(), rounded_aggs()), morsel)),
                nearby);
            return made;
        };
        CAPTURE(groups);
        CHECK(partials_of(256) <= lazy_internal::MAX_ACCUMULATE_BATCH);
        CHECK(partials_of(512) > lazy_internal::MAX_ACCUMULATE_BATCH);
    }
}

TEST_CASE("partials with more groups than the base keep the row order") {
    // The first morsels hold 1000 keys and each later one 1500, the most of
    // them the same.
    dstd::Vector<std::int64_t> k;
    for (std::int64_t r = 0; r < 2000; ++r) k.push_back(r % 1000);
    for (std::int64_t r = 0; r < 60'000; ++r) k.push_back(1499 - r % 1500);
    const DataFrame in = keys_only(k, 1.0);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "s")};
    const DataFrame want = eager(in, aggs);
    for (const std::size_t threads : thread_counts()) {
        CAPTURE(threads);
        const Threads pool(threads);
        const Counts before;
        check_same(
            ok(collected(scan(in, {1000, 1000, 3000}).group_by(by_k(), aggs),
                         3000)),
            want);
        CHECK(before.since().partials > 4);
    }
}

TEST_CASE("a column that changes its type between morsels folds as in turn") {
    constexpr std::int64_t ROWS = 4096;
    const auto n = static_cast<std::size_t>(ROWS);
    const dstd::Vector<std::int64_t> ones(n, 1), twos(n, 2);
    const dstd::Vector<double> halves(n, 1.5);
    const dstd::Vector<dstd::String> texts(n, dstd::String("a"));
    const dstd::Vector<std::uint8_t> none(n / 8, 0);
    const Series key = Series::flat_i64(ones.data(), ROWS);
    const Series text = Series::strings(dstd::Span<const dstd::String>(texts));
    const Series ints = Series::flat_i64(twos.data(), ROWS);
    const Series nulls = Series::flat_i64(ones.data(), ROWS, none.data());
    const Series floats = Series::flat_f64(halves.data(), ROWS);
    using Rows = dstd::Pair<const Series*, const Series*>;
    const Rows typed{&key, &ints}, blank{&key, &nulls}, wide{&key, &floats};
    const Rows named{&text, &ints};
    const dstd::Vector<dstd::Vector<dstd::Vector<Rows>>> runs{
        {{blank, blank}, {wide, typed}},
        {{blank, blank}, {typed, wide}},
        {{typed, typed}, {named, named}},
        {{named, named}, {typed, typed}},
        {{typed, named, typed, named}},
        {{typed, typed}, {named, typed, named, named}}};
    const auto fold = [&](dstd::Span<const dstd::Vector<Rows>> batches,
                          bool in_turn) {
        ops::GroupBySpec spec;
        spec.columns = {"k", "x"};
        spec.keys = by_k();
        spec.aggs = {agg(Agg::First, "x", "first"), agg(Agg::Last, "x", "last"),
                     agg(Agg::Sum, "x", "sum"), agg(Agg::Count, "", "n")};
        auto op = ok(ops::GroupByOp::bind(std::move(spec), 0));
        std::int64_t base = 0;
        for (const dstd::Vector<Rows>& batch : batches) {
            dstd::Vector<Morsel> morsels;
            dstd::Vector<std::int64_t> row_base;
            for (const auto& [k, x] : batch) {
                Morsel m;
                m.rows = ROWS;
                m.columns.push_back(k->share());
                m.columns.push_back(x->share());
                morsels.push_back(std::move(m));
                row_base.push_back(base);
                base += ROWS;
            }
            const std::size_t step = in_turn ? 1 : morsels.size();
            for (std::size_t at = 0; at < morsels.size(); at += step)
                ok(fold_rows(
                    *op, dstd::Span<const Morsel>(morsels).subspan(at, step),
                    dstd::Span<const std::int64_t>(row_base).subspan(at,
                                                                     step)));
        }
        auto out = ok(op->finish_next());
        REQUIRE(out.has_value());
        return std::move(*out);
    };
    const Threads pool(8);
    for (std::size_t r = 0; r < runs.size(); ++r) {
        CAPTURE(r);
        const DataFrame want = fold(runs[r], true);
        const Counts before;
        const DataFrame got = fold(runs[r], false);
        CHECK(before.since().partials > 0);
        check_same(got, want);
    }
}

TEST_CASE("a refusal at each fold keeps the answers and loses no row") {
    constexpr std::int64_t ROWS = 6000;
    constexpr std::int64_t MORSEL = 1000;
    const DataFrame in = make_frame(ROWS, 700);
    dstd::Vector<GroupAgg> aggs = exact_aggs();
    aggs.push_back(agg(Agg::ArgMaxPos, "i", "hi"));
    aggs.push_back(agg(Agg::ArgMinPos, "x", "lo"));
    const DataFrame want = eager(in, aggs);
    const DataFrame want_by_key = by_key(want);
    const std::size_t cap = heap_base() + 1024 * MIB;
    std::uint64_t splits = 0, spilled = 0;
    for (std::int64_t at = GroupByProbe::EVERY; at < 8; ++at)
        for (const std::uint64_t refusals : {1, 2, 4}) {
            // Two refusals of every fold cut the rest of a morsel to one row.
            if (at == GroupByProbe::EVERY && refusals > 1) continue;
            CAPTURE(at);
            CAPTURE(refusals);
            const Forced forced;
            ops::group_by_probe().refuse_at = at;
            ops::group_by_probe().refusals = refusals;
            const CapGuard guard(cap);
            const Counts before;
            const DataFrame got = ok(
                collected(scan(in, {MORSEL}).group_by(by_k(), aggs), MORSEL));
            const Counts did = before.since();
            CHECK(did.rows == static_cast<std::uint64_t>(ROWS));
            CHECK(did.partials == 0);
            splits += did.splits;
            spilled += did.written;
            if (did.written == 0) check_same(got, want);
            check_same(by_key(got), want_by_key);
        }
    CHECK(splits > 0);
    CHECK(spilled > 0);
}

TEST_CASE("a fold that is always refused ends in a typed error") {
    const DataFrame in = make_frame(512, 50);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s")};
    const std::size_t cap = heap_base() + 1024 * MIB;
    for (const std::int64_t at : {0, 1}) {
        CAPTURE(at);
        const Forced forced;
        ops::group_by_probe().refuse_at = at;
        ops::group_by_probe().refusals = GroupByProbe::ALWAYS;
        const CapGuard guard(cap);
        if (!cap_holds()) return;
        const Counts before;
        const dstd::Result<DataFrame> got =
            collected(scan(in, {4}).group_by(by_k(), aggs), 4);
        REQUIRE(!got.has_value());
        CHECK(got.error().condition() == dstd::Condition::OutOfMemory);
        CHECK(dstd::StringView(got.error().format()).find("bytes") !=
              dstd::StringView::npos);
        const Counts did = before.since();
        CHECK(did.folds == static_cast<std::uint64_t>(at));
        // A state in memory goes to disk, one time.
        CHECK(did.written == static_cast<std::uint64_t>(at));
        // Each ask names all sizes, so one more follows the write alone.
        CHECK(ops::group_by_probe().most_asks.load() ==
              1 + static_cast<std::uint64_t>(at));
    }
}

TEST_CASE("a float sum that passes the largest double on the way is finite") {
    // 1500 keys in each morsel; key 0 alone has the large values.
    constexpr std::int64_t GROUPS = 1500;
    constexpr std::int64_t ROWS = 30'000;
    const dstd::Vector<double> large{1e308, 1e308, -1e308, -1e308};
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "s"),
                                      agg(Agg::Mean, "v", "m")};
    // In one morsel, one in each morsel, one in each batch.
    for (const std::int64_t apart : {1, 2, 9}) {
        dstd::Vector<std::int64_t> k;
        dstd::Vector<double> v;
        for (std::int64_t r = 0; r < ROWS; ++r) {
            k.push_back(r % GROUPS);
            v.push_back(k.back() == 0 ? 0.0 : 1.0);
        }
        if (apart == 1)
            for (std::size_t z = 0; z < large.size(); ++z) {
                k[z] = 0;
                v[z] = large[z];
            }
        else
            for (std::size_t z = 0; z < large.size(); ++z)
                v[z * static_cast<std::size_t>(apart / 2 * GROUPS)] = large[z];
        const DataFrame in =
            test_types::frame({"k", "v"}, Series::flat_i64(k.data(), ROWS),
                              Series::flat_f64(v.data(), ROWS));
        for (const std::size_t threads : thread_counts())
            for (const std::int64_t spill :
                 {GroupByProbe::NONE, std::int64_t{1}}) {
                CAPTURE(apart);
                CAPTURE(threads);
                CAPTURE(spill);
                const Threads pool(threads);
                const Forced forced;
                ops::group_by_probe().spill_at = spill;
                const DataFrame got = by_key(ok(collected(
                    scan(in, {GROUPS}).group_by(by_k(), aggs), GROUPS)));
                CHECK(got.columns[1].materialize().data<double>()[0] == 0.0);
                CHECK(got.columns[2].materialize().data<double>()[0] == 0.0);
            }
    }
}

TEST_CASE("a UDAF beside sums near the largest double sees a row one time") {
    auto reg = make_udaf<CountedSum>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t GROUPS = 50;
    constexpr std::int64_t ROWS = 4000;
    DataFrame in = make_frame(ROWS, GROUPS);
    dstd::Vector<double> v;
    for (std::int64_t r = 0; r < ROWS; ++r)
        v.push_back((r / GROUPS % 4 < 2 ? 1e308 : -1e308) /
                    static_cast<double>(r % 7 + 1));
    in.names.push_back(dstd::SharedString{dstd::String("v")});
    in.columns.push_back(Series::flat_f64(v.data(), ROWS));
    GroupAgg counted = agg(Agg::Udaf, "i", "u");
    counted.fn = CountedSum::NAME;
    // The sums are not the first field, so the parts number them otherwise.
    const dstd::Vector<GroupAgg> all{agg(Agg::Min, "d", "least"),
                                     agg(Agg::Quantile, "v", "q", 0.5),
                                     agg(Agg::Max, "x", "most"),
                                     agg(Agg::Sum, "v", "sum"),
                                     counted,
                                     agg(Agg::Mean, "v", "mean"),
                                     agg(Agg::Sum, "d", "dsum")};
    dstd::Vector<DataFrame> alone;
    for (const GroupAgg& a : all)
        if (a.op != Agg::Udaf)
            alone.push_back(by_key(ok(collected(
                scan(in, {ROWS}).group_by(by_k(), dstd::Vector<GroupAgg>{a}),
                ROWS))));
    g_rows_fed = 0;
    const DataFrame got =
        by_key(ok(collected(scan(in, {ROWS}).group_by(by_k(), all), ROWS)));
    CHECK(g_rows_fed.load() == ROWS);
    std::size_t next = 0;
    for (const GroupAgg& a : all) {
        if (a.op == Agg::Udaf) continue;
        const DataFrame one =
            ok(got.select(dstd::Vector<dstd::String>{"k", a.out}));
        // The rounding of a plain sum depends on what is folded beside it.
        if (a.out == "dsum")
            check_near(one, alone[next++]);
        else
            check_same(one, alone[next++]);
    }
    const DataFrame total =
        by_key(eager(in, dstd::Vector<GroupAgg>{agg(Agg::Sum, "i", "u")}));
    check_same(ok(got.select(dstd::Vector<dstd::String>{"k", "u"})), total);
}

TEST_CASE("partial sums that pass the largest double together are finite") {
    // The base holds 300 keys. Then four morsels of 251 keys each: key 0 sums
    // to 1.05e308 in the first two and to its opposite in the next two.
    constexpr std::int64_t MORSEL = 1500;
    dstd::Vector<std::int64_t> k;
    dstd::Vector<double> v;
    for (std::int64_t r = 0; r < 2000; ++r) {
        k.push_back(r % 300);
        v.push_back(0.0);
    }
    std::int64_t small = 0;
    for (const double sign : {1.0, 1.0, -1.0, -1.0})
        for (std::int64_t r = 0; r < MORSEL; ++r) {
            const bool large = r % 10 < 7;
            k.push_back(large ? 0 : 1 + small++ % 250);
            v.push_back(large ? sign * 1e305 : 0.0);
        }
    const DataFrame in = test_types::frame(
        {"k", "v"},
        Series::flat_i64(k.data(), static_cast<std::int64_t>(k.size())),
        Series::flat_f64(v.data(), static_cast<std::int64_t>(v.size())));
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "s")};
    for (const std::size_t threads : thread_counts()) {
        CAPTURE(threads);
        const Threads pool(threads);
        const Counts before;
        const DataFrame got = ok(collected(
            scan(in, {1000, 1000, MORSEL}).group_by(by_k(), aggs), MORSEL));
        CHECK(before.since().partials == 6);
        CHECK(got.columns[1].materialize().data<double>()[0] == 0.0);
    }
}

TEST_CASE("specs that need the row order fold on one thread") {
    auto reg = make_udaf<OneThreadSum>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t MORSEL = 500;
    const DataFrame in = make_frame(50 * MORSEL, 60);
    GroupAgg one = agg(Agg::Udaf, "i", "u");
    one.fn = OneThreadSum::NAME;
    const Threads pool(8);
    for (const bool udaf : {false, true}) {
        CAPTURE(udaf);
        const dstd::Vector<GroupAgg> aggs =
            udaf ? dstd::Vector<GroupAgg>{one}
                 : dstd::Vector<GroupAgg>{agg(Agg::ArgMaxPos, "i", "hi"),
                                          agg(Agg::ArgMinPos, "x", "lo")};
        const DataFrame want = eager(
            in, udaf ? dstd::Vector<GroupAgg>{agg(Agg::Sum, "i", "u")} : aggs);
        g_most = 0;
        const Counts before;
        check_same(
            ok(collected(scan(in, {MORSEL}).group_by(by_k(), aggs), MORSEL)),
            want);
        CHECK(before.since().runs == 1);
        CHECK(before.since().partials == 0);
        CHECK(g_most.load() == (udaf ? 1 : 0));
    }
    // The write of a state copies its groups, also on one thread at a time.
    const SpillDir dir;
    const DataFrame many = make_frame(20'000, 10'000);
    g_most = 0;
    const Counts before;
    check_same(
        by_key(ok(collected(
            scan(many, {MORSEL}).group_by(by_k(), {{one}}).memory_budget(MIB),
            MORSEL))),
        by_key(eager(many, {{agg(Agg::Sum, "i", "u")}})));
    CHECK(before.since().written > 0);
    CHECK(g_most.load() == 1);
    if (memory::config().backend != memory::Backend::System) {
        const DataFrame wide = make_frame(200'000, 60'000);
        g_most = 0;
        const Counts eager_before;
        check_same(by_key(ok(capped(
                       16, [&] { return wide.group_by(by_k(), {{one}}); }))),
                   by_key(eager(wide, {{agg(Agg::Sum, "i", "u")}})));
        CHECK(eager_before.since().written > 0);
        CHECK(g_most.load() == 1);
    }
    // The first combine is the copy of a group for the write.
    const Forced forced;
    ops::group_by_probe().spill_at = 0;
    g_fail = true;
    const dstd::Result<DataFrame> failed = collected(
        scan(many, {MORSEL}).group_by(by_k(), {{one}}).memory_budget(64 * MIB),
        MORSEL);
    CHECK(!g_fail.exchange(false));
    REQUIRE(!failed.has_value());
    CHECK(dstd::StringView(failed.error().format()).find("combine failed") !=
          dstd::StringView::npos);
    CHECK(dir.empty());
}

TEST_CASE("a spill after any fold keeps the groups and their values") {
    constexpr std::int64_t ROWS = 40'000;
    constexpr std::int64_t MORSEL = 200;
    const DataFrame in = make_frame(ROWS, 3000);
    const DataFrame want = by_key(eager(in, exact_aggs()));
    const DataFrame nearby = by_key(eager(in, rounded_aggs()));
    const SpillDir dir;
    for (const std::int64_t at : {std::int64_t{0}, std::int64_t{1},
                                  std::int64_t{4}, GroupByProbe::EVERY}) {
        CAPTURE(at);
        const Forced forced;
        ops::group_by_probe().spill_at = at;
        const LazyFrame plan = scan(in, {MORSEL});
        const Counts before;
        check_same(
            by_key(ok(collected(plan.group_by(by_k(), exact_aggs()), MORSEL))),
            want);
        const Counts did = before.since();
        CHECK(did.partials > 0);
        CHECK(did.folds > 5);
        // The states of the folds, and of the rows after the last spill.
        CHECK(did.written ==
              (at == GroupByProbe::EVERY ? did.folds : std::uint64_t{2}));
        check_near(by_key(ok(collected(plan.group_by(by_k(), rounded_aggs()),
                                       MORSEL))),
                   nearby);
        CHECK(dir.empty());
    }
    CHECK(ops::group_by_probe().most_writing.load() == 1);
}

TEST_CASE("a budget of one byte spills and gives the answer") {
    const DataFrame in = make_frame(1500, 200);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s"),
                                      agg(Agg::Quantile, "x", "q", 0.5)};
    const DataFrame want = by_key(eager(in, aggs));
    // The writes are those of the folds.
    const Forced forced;
    ops::group_by_probe().max_depth = 0;
    const Counts before;
    check_same(
        by_key(ok(collected(
            scan(in, {100}).group_by(by_k(), aggs).memory_budget(1), 100))),
        want);
    const Counts did = before.since();
    CHECK(did.rows == 1500);
    CHECK(did.folds > 1);
    CHECK(did.spills > 1);
    // The states of the spills, and of the rows after the last one.
    CHECK(did.written == did.spills + 1);
    CHECK(did.sorted == 0);
}

// Whether the group-by went to disk, or never held as much as half of `room`.
static bool wrote_or_fits(const Counts& before, std::size_t room) {
    return before.since().written > 0 ||
           2 * ops::group_by_probe().most_held < room;
}

TEST_CASE("a small hard cap sends the groups to disk and gives the answer") {
    // The state has to leave room to write itself out, at any cap.
    const DataFrame in = make_frame(200'000, 60'000);
    const dstd::Vector<GroupAgg> numbers{agg(Agg::Sum, "x", "s"),
                                         agg(Agg::Quantile, "x", "q", 0.5)};
    const dstd::Vector<GroupAgg> texts{agg(Agg::Sum, "x", "s"),
                                       agg(Agg::First, "t", "f"),
                                       agg(Agg::Max, "i", "m")};
    for (const bool text : {false, true}) {
        const dstd::Vector<GroupAgg>& aggs = text ? texts : numbers;
        const DataFrame want = by_key(eager(in, aggs));
        const std::size_t least = text ? 20 : 8;
        std::uint64_t written = 0;
        for (std::size_t room = least; room <= 64; room += 4) {
            CAPTURE(text);
            CAPTURE(room);
            const std::size_t cap = cap_with(room * MIB);
            ops::group_by_probe().most_held = 0;
            const Counts before;
            const dstd::Result<DataFrame> got = [&] {
                const CapGuard guard(cap);
                return collected(scan(in, {8192}).group_by(by_k(), aggs), 8192);
            }();
            // The first run can live on pages that the eager one freed.
            if (room > least) CHECK(wrote_or_fits(before, room * MIB));
            written += before.since().written;
            const dstd::String why =
                got ? dstd::String() : got.error().format();
            INFO("error: " << doctest::String(why.data()));
            CHECK(got.has_value());
            if (got) check_same(by_key(*got), want);
        }
        CHECK(written > 0);
    }
}

TEST_CASE("few groups fold side by side under a hard cap") {
    constexpr std::int64_t ROWS = 2'000'000;
    const DataFrame in = make_frame(ROWS, 1000);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s"),
                                      agg(Agg::Count, "", "n")};
    const DataFrame want = eager(in, aggs);
    const Threads pool(8);
    const CapGuard guard(cap_with(256 * MIB));
    const Counts before;
    check_same(ok(collected(scan(in, {65536}).group_by(by_k(), aggs), 65536)),
               want);
    // All but the first morsels, which show what a partial takes.
    CHECK(before.since().partials > 20);
}

TEST_CASE("a budget or a hard cap with free room keeps the bits of a sum") {
    // More morsels than one batch takes.
    constexpr std::int64_t ROWS = 3'000'000;
    const DataFrame in = make_frame(ROWS, 1000);
    const auto run = [&](std::size_t budget) {
        LazyFrame plan = scan(in, {65536}).group_by(by_k(), rounded_aggs());
        return ok(collected(budget ? plan.memory_budget(budget) : plan, 65536));
    };
    const Threads pool(8);
    const DataFrame want = run(0);
    check_same(run(512 * MIB), want);
    const CapGuard guard(cap_with(1024 * MIB));
    check_same(run(0), want);
}

TEST_CASE("many threads with just the room they ask for give the answer") {
    constexpr std::int64_t ROWS = 500'000;
    constexpr std::int64_t MORSEL = 4096;
    const DataFrame in = make_frame(ROWS, 50);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s"),
                                      agg(Agg::First, "t", "f")};
    const DataFrame want = by_key(eager(in, aggs));
    for (const std::size_t threads : {8, 30, 96}) {
        const Threads pool(threads);
        for (std::size_t room = 24; room <= 160; room += 4) {
            CAPTURE(threads);
            CAPTURE(room);
            const CapGuard guard(cap_with(room * MIB));
            const Counts before;
            const auto got =
                collected(scan(in, {MORSEL}).group_by(by_k(), aggs), MORSEL);
            const dstd::String why =
                got ? dstd::String() : got.error().format();
            INFO("error: " << doctest::String(why.data()));
            CHECK(got.has_value());
            if (got) check_same(by_key(*got), want);
            CHECK(before.since().partials > 0);
        }
    }
}

TEST_CASE("partials that cost more than a fold are not made under a hard cap") {
    constexpr std::int64_t ROWS = 400'000;
    const DataFrame in = make_frame(ROWS, 1000);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s")};
    const DataFrame want = eager(in, aggs);
    const auto partials_of = [&](std::size_t threads, std::int64_t morsel) {
        const Threads pool(threads);
        const CapGuard guard(cap_with(256 * MIB));
        const Counts before;
        check_same(
            ok(collected(scan(in, {morsel}).group_by(by_k(), aggs), morsel)),
            want);
        return before.since().partials;
    };
    CHECK(partials_of(8, 65536) > 0);
    CHECK(partials_of(8, 256) == 0);
    CHECK(partials_of(1, 65536) == 0);
}

TEST_CASE("groups that become many keep to the room a hard cap leaves") {
    // The first rows show few groups, and all the next ones have their own.
    constexpr std::int64_t MORSEL = 65536;
    constexpr std::int64_t ROWS = 9 * MORSEL;
    dstd::Vector<std::int64_t> k, v;
    for (std::int64_t r = 0; r < ROWS; ++r) {
        k.push_back(r < MORSEL ? r % 16 : r);
        v.push_back(r % 1001);
    }
    const DataFrame in =
        test_types::frame({"k", "v"}, Series::flat_i64(k.data(), ROWS),
                          Series::flat_i64(v.data(), ROWS));
    const dstd::Vector<GroupAgg> aggs{
        agg(Agg::Sum, "v", "s"), agg(Agg::Mean, "v", "m"),
        agg(Agg::Max, "v", "x"), agg(Agg::Quantile, "v", "q", 0.5)};
    const DataFrame want = by_key(eager(in, aggs));
    for (const std::size_t threads : {8, 96}) {
        const Threads pool(threads);
        for (std::size_t room = 48; room <= 192; room += 8) {
            CAPTURE(threads);
            CAPTURE(room);
            const std::int64_t rows = threads == 8 ? MORSEL : MORSEL / 16;
            const std::size_t cap = cap_with(room * MIB);
            const dstd::Result<DataFrame> got = [&] {
                const CapGuard guard(cap);
                return collected(scan(in, {rows}).group_by(by_k(), aggs), rows);
            }();
            const dstd::String why =
                got ? dstd::String() : got.error().format();
            INFO("error: " << doctest::String(why.data()));
            CHECK(got.has_value());
            if (got) check_same(by_key(*got), want);
        }
    }
}

TEST_CASE("an eager group-by a hard cap refuses goes to disk and answers") {
    const DataFrame in = make_wide_frame(200'000, 60'000);
    const SpillDir dir;
    for (const EagerShape& shape : eager_shapes()) {
        INFO("shape: " << doctest::String(shape.name));
        const DataFrame free = eager(in, shape);
        const DataFrame want = in_first_order(free);
        std::uint64_t answered = 0;
        for (const std::size_t room : {16, 24, 32, 48, 64, 96}) {
            CAPTURE(room);
            Counts before;
            const dstd::Result<DataFrame> got = capped(
                room, [&] { return in.group_by(shape.keys, shape.aggs); });
            const Counts did = before.since();
            CHECK(dir.empty());
            CHECK(did.runs <= 1);
            const dstd::String why =
                got ? dstd::String() : got.error().format();
            INFO("error: " << doctest::String(why.data()));
            if (room >= shape.least) CHECK(got.has_value());
            if (!got) {
                CHECK(got.error().condition() == dstd::Condition::OutOfMemory);
                continue;
            }
            answered += did.written > 0 ? 1 : 0;
            if (did.runs == 1) CHECK(did.rows == 200'000);
            for (std::size_t c = 0; c < free.columns.size(); ++c)
                CHECK(got->columns[c].type() == free.columns[c].type());
            check_same(in_first_order(*got), want);
        }
        if (memory::config().backend != memory::Backend::System)
            CHECK(answered > 0);
    }
}

TEST_CASE("an eager group-by that fits, or has no hard cap, runs no operator") {
    const DataFrame in = make_wide_frame(200'000, 60'000);
    const EagerShape& shape = eager_shapes().front();
    Counts before;
    const DataFrame want = eager(in, shape);
    CHECK(before.since().runs == 0);
    const dstd::Result<DataFrame> got =
        capped(1024, [&] { return in.group_by(shape.keys, shape.aggs); });
    CHECK(before.since().runs == 0);
    REQUIRE(got.has_value());
    // The order of the rows too.
    check_same(*got, want);

    // With no hard cap an error of the same kind is the answer.
    auto reg = make_udaf<OneThreadSum>();
    REQUIRE(reg.has_value());
    GroupAgg full = agg(Agg::Udaf, "i", "u");
    full.fn = OneThreadSum::NAME;
    g_full = true;
    const dstd::Result<DataFrame> failed = in.group_by(by_k(), {{full}});
    g_full = false;
    CHECK(before.since().runs == 0);
    dftu_utils_test::expect_condition(failed, dstd::Condition::OutOfMemory);
}

TEST_CASE("an eager group-by on disk keeps its float sums") {
    // Sums that round, and rows of one group that pass the largest double on
    // the way to a sum of 0 or stay past it.
    constexpr std::int64_t ROWS = 200'000;
    constexpr std::int64_t GROUPS = 50'000;
    constexpr double WIDE = 1e308;
    dstd::Vector<std::int64_t> k, r;
    dstd::Vector<double> big, d;
    for (std::int64_t i = 0; i < ROWS; ++i) {
        k.push_back(i % GROUPS);
        r.push_back(i);
        const bool late = i / GROUPS >= 2;
        big.push_back(i % GROUPS % 3 == 0   ? (late ? -WIDE : WIDE)
                      : i % GROUPS % 3 == 1 ? WIDE
                                            : 1.0);
        d.push_back(1.0 / static_cast<double>(i % 9973 + 3));
    }
    const DataFrame in = test_types::frame(
        {"k", "r", "big", "d"}, Series::flat_i64(k.data(), ROWS),
        Series::flat_i64(r.data(), ROWS), Series::flat_f64(big.data(), ROWS),
        Series::flat_f64(d.data(), ROWS));
    const EagerShape wide{"wide",
                          {"k"},
                          {agg(Agg::Min, "r", "at"), agg(Agg::Sum, "big", "s"),
                           agg(Agg::Mean, "big", "m")},
                          0};
    dstd::Vector<GroupAgg> rounded = rounded_aggs();
    rounded.insert(rounded.begin(), agg(Agg::Min, "r", "at"));
    const DataFrame want = in_first_order(eager(in, wide));
    CHECK(want.columns[2].materialize().data<double>()[0] == 0.0);
    const DataFrame want_near =
        in_first_order(ok(in.group_by(by_k(), rounded)));
    for (const std::size_t room : {48, 64}) {
        CAPTURE(room);
        const Counts before;
        const Forced forced;
        ops::group_by_probe().spill_at = GroupByProbe::EVERY;
        const DataFrame got = in_first_order(
            ok(capped(room, [&] { return in.group_by(by_k(), wide.aggs); })));
        const DataFrame nearby = in_first_order(
            ok(capped(room, [&] { return in.group_by(by_k(), rounded); })));
        if (memory::config().backend != memory::Backend::System) {
            CHECK(before.since().runs == 2);
            CHECK(before.since().written > 0);
        }
        check_same(got, want);
        // `at` is an integer column.
        check_same(ok(nearby.select(dstd::Vector<dstd::String>{"k", "at"})),
                   ok(want_near.select(dstd::Vector<dstd::String>{"k", "at"})));
        const dstd::Vector<dstd::String> cols{"k", "dsum", "dmean", "dvar"};
        check_near(ok(nearby.select(cols)), ok(want_near.select(cols)));
    }
}

TEST_CASE("a group-by over columns that are not flat goes to disk") {
    const DataFrame flat = make_wide_frame(200'000, 60'000);
    dstd::Vector<GroupAgg> aggs = eager_shapes().front().aggs;
    aggs.push_back(agg(Agg::First, "t", "first"));
    aggs.push_back(agg(Agg::Last, "s", "last"));
    const Layouts in(flat);
    const DataFrame* const inputs[] = {&in.selected, &in.chunked, &in.encoded};
    for (const DataFrame* f : inputs)
        for (const dstd::StringView key : {"k", "s"}) {
            CAPTURE(static_cast<int>(f->columns[4].encoding()));
            const dstd::Vector<dstd::String> keys{dstd::String(key)};
            const DataFrame want = in_first_order(ok(f->group_by(keys, aggs)));
            Counts before;
            check_same(in_first_order(ok(capped(
                           64, [&] { return f->group_by(keys, aggs); }))),
                       want);
            if (memory::config().backend != memory::Backend::System)
                CHECK(before.since().written > 0);
            before = Counts{};
            check_same(
                in_first_order(ok(collected(
                    f->lazy().group_by(keys, aggs).memory_budget(4 * MIB),
                    8192))),
                want);
            CHECK(before.since().written > 0);
        }
}

TEST_CASE("an expression group-by a hard cap refuses goes to disk") {
    const DataFrame flat = make_wide_frame(200'000, 60'000);
    const Layouts other(flat);
    // Columns 0, 1, 2 are k, i, x; 7 is s and 10 is r.
    const Expr doubled = expr_binary(BinaryOp::Mul, col(2), lit(2.0));
    const Expr odd = expr_binary(BinaryOp::Add, col(1), col(0));
    const dstd::Vector<AggExprSpec> numbers{
        agg_min(expr_binary(BinaryOp::Add, col(10), lit(std::int64_t{0})),
                "at"),
        agg_sum(doubled, "sum"),
        agg_mean(doubled, "mean"),
        agg_max(odd, "max"),
        agg_sum(col(1), "plain"),
        agg_count("n")};
    const dstd::Vector<AggExprSpec> bare{
        agg_min(col(10), "at"), agg_sum(col(2), "sum"), agg_count("n")};
    struct Case {
        const char* name;
        const DataFrame* in;
        dstd::Vector<Expr> keys;
        const dstd::Vector<AggExprSpec>* aggs;
    };
    const Case cases[] = {
        {"int key", &flat, {col(0)}, &numbers},
        {"text key", &flat, {col(7)}, &numbers},
        {"two keys", &flat, {col(7), col(1)}, &numbers},
        {"computed key",
         &flat,
         {expr_binary(BinaryOp::Add, col(0), col(1))},
         &numbers},
        {"bare columns", &flat, {col(0)}, &bare},
        {"selected rows", &other.selected, {col(0)}, &numbers},
        {"chunks", &other.chunked, {col(7)}, &numbers}};
    const SpillDir dir;
    for (const Case& c : cases) {
        INFO("case: " << doctest::String(c.name));
        const auto run = [&] { return c.in->group_by(c.keys, *c.aggs); };
        const DataFrame free = ok(run());
        const DataFrame want = in_first_order(free);
        for (const std::size_t room : {32, 40}) {
            CAPTURE(room);
            ops::group_by_probe().most_held = 0;
            const Counts before;
            const dstd::Result<DataFrame> got = capped(room, run);
            CHECK(dir.empty());
            const dstd::String why =
                got ? dstd::String() : got.error().format();
            INFO("error: " << doctest::String(why.data()));
            CHECK(got.has_value());
            if (!got) continue;
            if (memory::config().backend != memory::Backend::System) {
                CHECK(before.since().runs == 1);
                CHECK(wrote_or_fits(before, room * MIB));
            }
            for (std::size_t k = 0; k < free.columns.size(); ++k)
                CHECK(got->columns[k].type() == free.columns[k].type());
            check_same(in_first_order(*got), want);
        }
    }
    // One group is a fold in memory, and with no cap no operator runs.
    const Counts before;
    ok(flat.group_by(dstd::Span<const Expr>{}, numbers));
    ok(flat.group_by(cases[0].keys, numbers));
    CHECK(before.since().runs == 0);
}

TEST_CASE("each aggregate reads a computed value as it reads a column") {
    const DataFrame in = make_wide_frame(200'000, 60'000);
    // Column 7 is s, a text; 1 and 10 are the numbers i and r.
    const Expr text = expr_str_map(StrMapOp::Upper, col(7));
    const Expr number =
        expr_binary(BinaryOp::Mul, col(1), lit(std::int64_t{3}));
    const Expr by = expr_binary(BinaryOp::Sub, col(1), col(10));
    dstd::Vector<const Series*> inputs;
    for (const Series& c : in.columns) inputs.push_back(&c);
    DataFrame made = in.share();
    for (const Expr& e : {text, number, by}) {
        made.names.push_back(dstd::SharedString{
            dstd::String(dstd::fmt<"made{}">(made.columns.size()))});
        made.columns.push_back(ok(eval(e, inputs)));
    }
    const auto specs = [](const Expr& t, const Expr& n, const Expr& b) {
        const auto spec = [](AggOp op, const Expr& value, dstd::String out,
                             double param = 0.0, Expr by_value = Expr{}) {
            AggExprSpec s{op, value, std::move(out), param};
            s.by = std::move(by_value);
            return s;
        };
        return dstd::Vector<AggExprSpec>{
            agg_min(col(10), "at"),
            agg_set_union(t, "union"),
            agg_set_union(n, "typed", true),
            spec(AggOp::Distinct, t, "distinct", 1024),
            spec(AggOp::Distinct, n, "distinct_n", 1024),
            spec(AggOp::ListSorted, n, "sorted", 0, b),
            spec(AggOp::TopK, n, "top", 2, b),
            spec(AggOp::BottomK, t, "bottom", 2, b),
            spec(AggOp::ApproxTopK, n, "heavy", 16),
            spec(AggOp::Sample, n, "sample", 3),
            spec(AggOp::ArgMax, t, "argmax", 0, b),
            spec(AggOp::ArgMin, n, "argmin", 0, b)};
    };
    const dstd::Vector<AggExprSpec> computed = specs(text, number, by);
    const dstd::Vector<AggExprSpec> bare = specs(col(11), col(12), col(13));
    const auto check_rows = [](const DataFrame& got, const DataFrame& want) {
        check_same(in_first_order(got), in_first_order(want));
    };
    struct Keys {
        const char* name;
        dstd::Vector<Expr> keys;
    };
    const Keys shapes[] = {
        {"many groups", {col(0)}},
        {"text key", {col(7)}},
        {"few groups",
         {expr_arith(ArithOp::Mod, col(0), lit(std::int64_t{7}))}},
        {"no key", {}}};
    for (const Keys& shape : shapes) {
        INFO("keys: " << doctest::String(shape.name));
        const dstd::Result<DataFrame> got = in.group_by(shape.keys, computed);
        const dstd::String why = got ? dstd::String() : got.error().format();
        INFO("error: " << doctest::String(why.data()));
        REQUIRE(got.has_value());
        check_rows(*got, ok(made.group_by(shape.keys, bare)));
    }
    const SpillDir dir;
    const auto run = [&] { return in.group_by(shapes[0].keys, computed); };
    const DataFrame want = ok(run());
    for (const std::size_t room : {128, 96}) {
        CAPTURE(room);
        const dstd::Result<DataFrame> got = capped(room, run);
        const dstd::String why = got ? dstd::String() : got.error().format();
        INFO("error: " << doctest::String(why.data()));
        CHECK(dir.empty());
        if (got) check_rows(*got, want);
        CHECK(got.has_value());
    }
}

TEST_CASE("an expression group-by on disk keeps its wide float sums") {
    constexpr std::int64_t ROWS = 200'000;
    constexpr std::int64_t GROUPS = 50'000;
    dstd::Vector<std::int64_t> k;
    dstd::Vector<double> x;
    for (std::int64_t r = 0; r < ROWS; ++r) {
        k.push_back(r % GROUPS);
        x.push_back(r / GROUPS >= 2 ? -0.5e308 : 0.5e308);
    }
    const DataFrame in =
        test_types::frame({"k", "x"}, Series::flat_i64(k.data(), ROWS),
                          Series::flat_f64(x.data(), ROWS));
    const dstd::Vector<Expr> keys{col(0)};
    const dstd::Vector<AggExprSpec> aggs{
        agg_sum(expr_binary(BinaryOp::Mul, col(1), lit(2.0)), "s")};
    const auto run = [&] { return in.group_by(keys, aggs); };
    const DataFrame want = by_key(ok(run()));
    CHECK(want.columns[1].materialize().data<double>()[0] == 0.0);
    // The largest room first, as the first run takes heap pages that stay.
    for (const std::size_t room : {24, 20, 16, 12, 10}) {
        CAPTURE(room);
        check_same(by_key(ok(capped(room, run))), want);
    }
}

TEST_CASE("a frame of no row has the same types and errors through disk") {
    const DataFrame in = make_wide_frame(64, 8).slice(0, 0);
    struct Case {
        dstd::Vector<std::size_t> keys;
        std::size_t value;
        AggOp op;
    };
    const Case cases[] = {{{0}, 2, AggOp::Sum},
                          {{0}, 1, AggOp::Sum},
                          {{7}, 1, AggOp::Max},
                          {{9, 6}, 4, AggOp::First},
                          {{5}, 4, AggOp::Max},
                          {{8}, 2, AggOp::ListSorted},
                          {{0}, 1, AggOp::SetUnion},
                          // An error: the op reads text.
                          {{0}, 1, AggOp::SketchQuantile},
                          {{0}, 4, AggOp::ArgMaxPos}};
    for (const Case& c : cases) {
        CAPTURE(static_cast<int>(c.op));
        dstd::Vector<const Series*> keys;
        dstd::Vector<dstd::String> names;
        for (const std::size_t k : c.keys) {
            keys.push_back(&in.columns[k]);
            names.push_back(dstd::String(in.names[k].view()));
        }
        const Series* const value = &in.columns[c.value];
        AggSpec spec;
        spec.op = c.op;
        spec.out = "v";
        spec.value_col = 0;
        spec.by_col = 0;
        const dstd::Span<const Series* const> values(&value, 1);
        const auto want = group_agg_in_memory(keys, values, {spec}, names);
        const auto got = ops::group_columns(keys, values, {spec}, names);
        REQUIRE(got.has_value() == want.has_value());
        if (!want) {
            CHECK(got.error().format() == want.error().format());
            continue;
        }
        CHECK(got->num_rows() == 0);
        REQUIRE(got->columns.size() == want->columns.size());
        for (std::size_t k = 0; k < want->columns.size(); ++k) {
            CHECK(got->names[k].view() == want->names[k].view());
            CHECK(got->columns[k].type() == want->columns[k].type());
        }
    }
}

TEST_CASE("a lazy group-by of columns that are not flat fits a small cap") {
    // The text of the rows folded at once takes most of the room.
    DataFrame flat = make_wide_frame(80'000, 40'000);
    dstd::Vector<dstd::String> wide;
    for (std::int64_t r = 0; r < flat.num_rows(); ++r) {
        wide.push_back(dstd::fmt<"{}:">(r % 50));
        wide.back().resize(1024, 'x');
    }
    flat.names.push_back(dstd::SharedString{dstd::String("big")});
    flat.columns.push_back(
        Series::strings(dstd::Span<const dstd::String>(wide)));
    wide = {};
    dstd::Vector<GroupAgg> aggs = eager_shapes().front().aggs;
    aggs.push_back(agg(Agg::CountValid, "big", "texts"));
    const Layouts in(flat);
    const DataFrame* const inputs[] = {&in.selected, &in.chunked, &in.encoded};
    for (const DataFrame* frame : inputs) {
        CAPTURE(static_cast<int>(frame->columns[4].encoding()));
        const LazyFrame plan = frame->lazy().group_by(by_k(), aggs);
        const DataFrame want = in_first_order(ok(collected(plan, 8192)));
        // The first run also takes heap pages that stay, so it has most room.
        for (const std::size_t room : {24, 20, 16, 12, 10}) {
            CAPTURE(room);
            const Counts before;
            const dstd::Result<DataFrame> got =
                capped(room, [&] { return collected(plan, 8192); });
            const dstd::String why =
                got ? dstd::String() : got.error().format();
            INFO("error: " << doctest::String(why.data()));
            CHECK(got.has_value());
            if (!got) continue;
            check_same(in_first_order(*got), want);
            if (memory::config().backend != memory::Backend::System)
                CHECK(before.since().written > 0);
        }
    }
}

TEST_CASE("a few long texts among short ones fit a small cap") {
    // 64 rows in a row hold 1 MiB each, more than the cap has room for at once.
    constexpr std::int64_t ROWS = 80'000;
    constexpr std::int64_t LONG_AT = 40'000;
    constexpr std::int64_t LONG = 64;
    dstd::Vector<std::int64_t> k, n, r;
    dstd::Vector<dstd::String> t;
    for (std::int64_t i = 0; i < ROWS; ++i) {
        k.push_back(i % 59'999);
        n.push_back(i % 13);
        r.push_back(i);
        t.push_back(dstd::fmt<"text {}">(i));
        if (i >= LONG_AT && i < LONG_AT + LONG) t.back().resize(MIB, 'x');
    }
    const Layouts layouts(test_types::frame(
        {"k", "i", "r", "f", "t"}, Series::flat_i64(k.data(), ROWS),
        Series::flat_i64(n.data(), ROWS), Series::flat_i64(r.data(), ROWS),
        Series::flat_i64(r.data(), ROWS),
        Series::strings(dstd::Span<const dstd::String>(t))));
    t = {};
    const DataFrame& in = layouts.selected;
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Min, "r", "at"),
                                      agg(Agg::CountValid, "t", "n")};
    const DataFrame want = in_first_order(ok(in.group_by(by_k(), aggs)));
    const LazyFrame plan = in.lazy().group_by(by_k(), aggs);
    ok(collected(plan, 8192));
    for (const bool lazy : {false, true}) {
        CAPTURE(lazy);
        const Counts before;
        const dstd::Result<DataFrame> got = capped(24, [&] {
            return lazy ? collected(plan, 8192) : in.group_by(by_k(), aggs);
        });
        const dstd::String why = got ? dstd::String() : got.error().format();
        INFO("error: " << doctest::String(why.data()));
        CHECK(got.has_value());
        if (memory::config().backend != memory::Backend::System)
            CHECK(before.since().runs == 1);
        if (got) check_same(in_first_order(*got), want);
    }
}

TEST_CASE("a UDAF over text held by reference fits a small cap") {
    auto reg = make_udaf<TextBytes>();
    REQUIRE(reg.has_value());
    const DataFrame in =
        with_big_text(make_wide_frame(100'000, 50'000), 40, 2048);
    REQUIRE(in.columns[11].encoding() == Encoding::Dictionary);
    REQUIRE(in.columns[12].encoding() == Encoding::View);
    for (const dstd::StringView column : {"dict", "view"}) {
        INFO("column: " << doctest::String(column.data()));
        GroupAgg bytes = agg(Agg::Udaf, column, "bytes");
        bytes.fn = TextBytes::NAME;
        const dstd::Vector<GroupAgg> aggs{agg(Agg::Min, "r", "at"), bytes};
        const DataFrame want = in_first_order(ok(in.group_by(by_k(), aggs)));
        const LazyFrame plan = in.lazy().group_by(by_k(), aggs);
        ok(collected(plan, 8192));
        for (const std::size_t room : {12, 16, 20, 24})
            for (const bool lazy : {false, true}) {
                CAPTURE(room);
                CAPTURE(lazy);
                const Counts before;
                const dstd::Result<DataFrame> got = capped(room, [&] {
                    return lazy ? collected(plan, 8192)
                                : in.group_by(by_k(), aggs);
                });
                const dstd::String why =
                    got ? dstd::String() : got.error().format();
                INFO("error: " << doctest::String(why.data()));
                CHECK(got.has_value());
                if (memory::config().backend != memory::Backend::System)
                    CHECK(before.since().runs == 1);
                if (got) check_same(in_first_order(*got), want);
            }
    }
}

TEST_CASE("an eager group-by with no room at all is a typed error") {
    const DataFrame in = make_wide_frame(200'000, 60'000);
    const EagerShape& shape = eager_shapes().front();
    const SpillDir dir;
    if (memory::config().backend != memory::Backend::System) {
        // No room to start the operator. Idle workers give their pages back
        // first, so none come free during the call.
        std::this_thread::sleep_for(std::chrono::milliseconds(600));
        const Counts before;
        const dstd::Result<DataFrame> none = [&] {
            const CapGuard guard(heap_base() + 4 * MIB);
            return in.group_by(shape.keys, shape.aggs);
        }();
        CHECK(before.since().runs == 0);
        dftu_utils_test::expect_condition(none, dstd::Condition::OutOfMemory);
        CHECK(dir.empty());
    }
    const Forced forced;
    ops::group_by_probe().refuse_at = GroupByProbe::EVERY;
    ops::group_by_probe().refusals = GroupByProbe::ALWAYS;
    const Counts before;
    const dstd::Result<DataFrame> got =
        capped(16, [&] { return in.group_by(shape.keys, shape.aggs); });
    if (memory::config().backend == memory::Backend::System) return;
    CHECK(before.since().runs == 1);
    REQUIRE_FALSE(got.has_value());
    CHECK(got.error().condition() == dstd::Condition::OutOfMemory);
    const dstd::String why = got.error().format();
    CHECK(why.find("to fold a morsel") != dstd::String::npos);
    CHECK(why.find(" bytes") != dstd::String::npos);
    CHECK(dir.empty());
}

TEST_CASE("eager group-bys on every pool worker go to disk and finish") {
    const DataFrame in = make_wide_frame(100'000, 60'000);
    const EagerShape& shape = eager_shapes().front();
    const DataFrame want = in_first_order(eager(in, shape));
    Runtime& runtime = default_runtime();
    const std::size_t tasks = runtime.threads() + 2;
    // One task alone, which has no room to finish in memory, then more than the
    // pool has workers.
    for (const std::size_t count : {std::size_t{1}, tasks}) {
        CAPTURE(count);
        const Counts before;
        const std::uint64_t disk_runs = ops::group_columns_runs();
        dstd::Vector<dstd::Result<DataFrame>> got;
        const std::size_t cap = cap_with((47 + count) * MIB);
        {
            const CapGuard guard(cap);
            auto group = [](const DataFrame& frame, const EagerShape& how)
                -> coro::CoroTask<dstd::Result<DataFrame>> {
                co_return frame.group_by(how.keys, how.aggs);
            };
            dstd::Vector<TypedTaskHandle<dstd::Result<DataFrame>>> running;
            for (std::size_t t = 0; t < count; ++t)
                running.push_back(runtime.submit(group(in, shape)));
            for (auto& task : running) got.push_back(task.get());
        }
        const Counts did = before.since();
        std::uint64_t answered = 0;
        for (const dstd::Result<DataFrame>& one : got) {
            if (!one) {
                CHECK(one.error().condition() == dstd::Condition::OutOfMemory);
                continue;
            }
            ++answered;
            check_same(in_first_order(*one), want);
        }
        CHECK(answered > 0);
        if (memory::config().backend != memory::Backend::System) {
            CHECK(ops::group_columns_runs() > disk_runs);
            // The tasks that hold the room can leave none for the others, which
            // cannot wait on a worker.
            if (count == 1) CHECK(did.runs > 0);
        }
    }
}

// A group-by while idle workers hold the freed pages that fill the cap. With
// `scarce` only 3 MiB can come back, less than a run takes with ease.
static void group_beside_idle_pages(bool scarce) {
    dstd::Optional<Threads> alone;
    if (scarce) {
        // A few workers keep few pages of their own. No runtime is up yet.
        ::setenv("DFTRACER_UTILS_THREADS", "4", 1);
        alone.emplace(1U);
    }
    const DataFrame in = scarce ? make_wide_frame(20'000, 5'000)
                                : make_wide_frame(100'000, 60'000);
    const EagerShape& shape = eager_shapes().front();
    const DataFrame want = in_first_order(eager(in, shape));
    Runtime& runtime = default_runtime();
    const std::size_t workers = runtime.threads();
    if (scarce) CHECK(workers == 4);
    using Block = std::array<char, 4096>;
    // The tasks wait for each other, so that each takes a worker. Nothing makes
    // all the workers run at once, so the wait has an end.
    auto fill = [](std::atomic<std::size_t>& missing, std::size_t top,
                   std::size_t most) -> coro::CoroTask<bool> {
        missing.fetch_sub(1);
        const auto end = dstd::steady_now() + std::chrono::milliseconds(200);
        while (missing.load() != 0 && dstd::steady_now() < end)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        dstd::Vector<dstd::UniquePtr<Block>> held;
        while (held.size() < most &&
               memory::detail::backed_total() + MIB / 2 < top)
            held.push_back(dstd::make_unique<Block>());
        co_return true;
    };
    const auto fill_all = [&](std::size_t top, std::size_t most) {
        std::atomic<std::size_t> missing{workers};
        dstd::Vector<TypedTaskHandle<bool>> filled;
        for (std::size_t w = 0; w < workers; ++w)
            filled.push_back(runtime.submit(fill(missing, top, most)));
        for (auto& task : filled) CHECK(ok(task.get()));
    };
    // The heap base has the heap of every worker.
    fill_all(std::numeric_limits<std::size_t>::max(), 1);
    const std::size_t cap = cap_with(24 * MIB);
    const std::size_t limit = memory::detail::fallible_cap_for(cap);
    const CapGuard guard(cap);
    if (!cap_holds()) return;
    dstd::Vector<char> held;
    if (scarce) {
        held.resize(limit - heap_base() - 3 * MIB);
        CHECK(memory::detail::Manager::get().stats().live + 8 * MIB > limit);
    }
    // Each worker fills its own heap with small blocks and frees them. Only it
    // can give the pages back, so the cap has no room for a while. On a busy
    // machine some give them back before the last is done, and all fill again.
    const std::size_t most = 48 * MIB / sizeof(Block) / workers;
    const auto full = [&] {
        return memory::detail::backed_total() + (scarce ? 1 : 6) * MIB > limit;
    };
    for (int tries = 0; tries < 50 && !full(); ++tries) fill_all(limit, most);
    CHECK(full());

    const Counts before;
    const dstd::Result<DataFrame> got = in.group_by(shape.keys, shape.aggs);
    const dstd::String why = got ? dstd::String() : got.error().format();
    INFO("error: " << doctest::String(why.data()));
    REQUIRE(got.has_value());
    CHECK(before.since().runs == 1);
    check_same(in_first_order(*got), want);
}

TEST_CASE("an eager group-by waits for the freed pages of idle workers") {
    group_beside_idle_pages(false);
}

TEST_CASE("a wait for few freed pages scenario" * doctest::skip()) {
    fresh_process::announce();
    group_beside_idle_pages(true);
}

// The pages that the workers of other cases keep would be past the room.
TEST_CASE("an eager group-by waits for few freed pages") {
    const auto result =
        fresh_process::run("a wait for few freed pages scenario");
    CHECK(result.ok());
}

TEST_CASE("a merge that fails before a spill is an error") {
    const dstd::Vector<std::int64_t> k(4096, 1);
    const auto rows = static_cast<std::int64_t>(k.size());
    const dstd::Vector<std::uint8_t> none(k.size() / 8, 0);
    const auto morsel = [&](TimeUnit unit, bool blank = false) {
        Morsel m;
        m.rows = rows;
        m.columns.push_back(Series::flat_i64(k.data(), rows));
        Series t = test_types::make_timestamp(dstd::Span<const std::int64_t>(k),
                                              unit, "");
        if (blank) test_types::set_validity(t.handle(), none.data(), rows);
        m.columns.push_back(std::move(t));
        return m;
    };
    ops::GroupBySpec spec;
    spec.columns = {"k", "t"};
    spec.keys = by_k();
    spec.aggs = {agg(Agg::First, "t", "first")};
    const SpillDir dir;
    const Threads pool(8);
    auto op = ok(ops::GroupByOp::bind(std::move(spec), 0));
    SUBCASE("after rows with a time") {}
    SUBCASE("after rows with no time") {
        dstd::Vector<Morsel> blanks;
        blanks.push_back(morsel(TimeUnit::Milli, true));
        blanks.push_back(morsel(TimeUnit::Milli, true));
        ok(fold_rows(*op, blanks,
                     dstd::Vector<std::int64_t>{-2 * rows, -rows}));
    }
    dstd::Vector<Morsel> morsels;
    morsels.push_back(morsel(TimeUnit::Second));
    morsels.push_back(morsel(TimeUnit::Milli));
    const dstd::Vector<std::int64_t> row_base{0, rows};
    CHECK_FALSE(fold_rows(*op, morsels, row_base).has_value());
}

TEST_CASE("an error of the source comes back and leaves nothing behind") {
    // The last error comes after a full batch.
    const DataFrame in = make_frame(40'000, 5000);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s")};
    const DataFrame want = by_key(eager(in, aggs));
    const SpillDir dir;
    for (const std::int64_t bad : {0, 1, 7, 39}) {
        CAPTURE(bad);
        const Forced forced;
        ops::group_by_probe().spill_at = GroupByProbe::EVERY;
        const Cursor* cursor = nullptr;
        std::uint64_t held = 0;
        const LazyFrame plan =
            scan(in, {1000}, [&](std::int64_t m) -> dstd::Result<void> {
                if (cursor) held = std::max(held, cursor->resident_bytes());
                if (m < bad) return {};
                return common::make_error<"the source ends at morsel {}">(
                    common::ErrorCode::Io, m);
            }).group_by(by_k(), aggs);
        auto opened = ok(plan.open_cursor());
        cursor = opened.get();
        const Counts before;
        const MorselResult got =
            default_runtime().submit(opened->next(1000)).get();
        dftu_utils_test::expect_error(got, common::ErrorCode::Io);
        CHECK(dstd::StringView(got.error().c_str()).find("the source ends") !=
              dstd::StringView::npos);
        if (bad == 39) {
            CHECK(before.since().written > 0);
            CHECK(held > 0);
        }
        CHECK(opened->resident_bytes() == 0);
        CHECK(dir.empty());
    }
    check_same(
        by_key(ok(collected(scan(in, {1000}).group_by(by_k(), aggs), 1000))),
        want);
}

TEST_CASE("a part file that cannot be written is an error") {
    const DataFrame in = make_frame(20'000, 5000);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s")};
    const LazyFrame plan = scan(in, {1000}).group_by(by_k(), aggs);
    const SpillDir dir;
    const dstd::Result<DataFrame> got = [&] {
        const Forced forced;
        ops::group_by_probe().spill_at = 0;
        const dftu_utils_test::SmallFiles guard(64);
        return collected(plan, 1000);
    }();
    dftu_utils_test::expect_error(got, dftu_utils_test::PAST_LIMIT_CODE);
    CHECK(dstd::StringView(got.error().c_str()).find("cannot write") !=
          dstd::StringView::npos);
    CHECK(dir.empty());
    check_same(by_key(ok(collected(plan, 1000))), by_key(eager(in, aggs)));

    // An eager call that a hard cap sends to disk gives the same error.
    if (memory::config().backend == memory::Backend::System) return;
    const DataFrame wide = make_wide_frame(800'000, 600'000);
    const EagerShape& shape = eager_shapes().front();
    const dstd::Result<DataFrame> full = capped(24, [&] {
        const dftu_utils_test::SmallFiles guard(64);
        return wide.group_by(shape.keys, shape.aggs);
    });
    dftu_utils_test::expect_error(full, dftu_utils_test::PAST_LIMIT_CODE);
    CHECK(dir.empty());
}

TEST_CASE("a part file cut short and a stream left half read end cleanly") {
    const dftu_utils_test::KeptSpillNames names;
    const DataFrame in = make_frame(20'000, 5000);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s")};
    const LazyFrame plan = scan(in, {1000}).group_by(by_k(), aggs);
    const SpillDir dir;
    // 16 is no cut.
    for (const std::size_t kept : {16, 15, 1, 0}) {
        CAPTURE(kept);
        const Forced forced;
        ops::group_by_probe().spill_at = 0;
        {
            auto opened = ok(plan.open_cursor());
            const MorselResult first =
                default_runtime().submit(opened->next(1000)).get();
            REQUIRE(first.has_value());
            REQUIRE(first->has_value());
            CHECK(!dir.empty());
            if (kept == 16) {
                opened.reset();
                CHECK(dir.empty());
                continue;
            }
            truncate_files(dir, kept);
            dstd::Optional<dstd::Error> failed;
            for (bool more = true; more;) {
                MorselResult next =
                    default_runtime().submit(opened->next(1000)).get();
                if (!next) failed = next.error();
                more = next.has_value() && next->has_value();
            }
            REQUIRE(failed.has_value());
            CHECK(common::errorcode_of(*failed) == common::ErrorCode::Io);
            CHECK(dstd::StringView(failed->c_str()).find("was cut from") !=
                  dstd::StringView::npos);
            CHECK(opened->resident_bytes() == 0);
        }
        CHECK(dir.empty());
    }
    check_same(by_key(ok(collected(plan, 1000))), by_key(eager(in, aggs)));
}

namespace {

// The text 7 for each group, in a column marked JSON at every other finalize.
std::atomic<int> g_finals{0};
std::atomic<bool> g_encoded{false};
struct SometimesJson {
    static constexpr const char* NAME = "group_op_sometimes_json";
    struct State {
        std::int64_t rows = 0;
    };
    static dstd::Result<dstd::UniquePtr<SometimesJson>> bind(UdfBind& bind) {
        bind.result(TypeId::String);
        return dstd::make_unique<SometimesJson>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch&) const {
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i]) ++s->rows;
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        into.rows += from.rows;
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        const dstd::Vector<dstd::StringView> words(states.size(), "7");
        Series text = Series::strings(words);
        if (g_encoded) text = text.dictionary_encode();
        if (g_finals++ % 2 != 0) text = text.as_json();
        return Column(text.release());
    }
};

// A group-by of `groups` keys of one row each whose groups are all on disk.
dstd::UniquePtr<ops::GroupByOp> spilled_op(std::int64_t groups,
                                           dstd::Vector<GroupAgg> aggs = {
                                               agg(Agg::Sum, "v", "s")}) {
    dstd::Vector<std::int64_t> k;
    for (std::int64_t r = 0; r < groups; ++r) k.push_back(r);
    Morsel m;
    m.rows = groups;
    m.columns = std::move(keys_only(k, 1.0).columns);
    ops::GroupBySpec spec;
    spec.columns = {"k", "v"};
    spec.keys = by_k();
    spec.aggs = std::move(aggs);
    auto op = ok(ops::GroupByOp::bind(std::move(spec), 0));
    dstd::Vector<Morsel> morsels;
    morsels.push_back(std::move(m));
    ok(fold_rows(*op, morsels, dstd::Vector<std::int64_t>{0}));
    CHECK(ok(op->spill()));
    return op;
}

}  // namespace

TEST_CASE("the groups read before a part that fails leave before its error") {
    const dftu_utils_test::KeptSpillNames names;
    constexpr std::int64_t GROUPS = 640;
    const SpillDir dir;
    const auto op = spilled_op(GROUPS);
    // The start of the file belongs to one part.
    int spoiled = 0;
    for (const auto& e : dftu_utils_test::walk_dir(dir.dir.path())) {
        if (e.kind != dstd::fs::FileKind::File) continue;
        const auto file =
            ok(dstd::File::open(e.path, {.access = dstd::Access::Write}));
        const dstd::String junk(16, '\xff');
        spoiled += file.write_all_at(0, {junk.data(), junk.size()}) ? 1 : 0;
    }
    REQUIRE(spoiled == 1);
    std::int64_t rows = 0;
    dstd::Result<dstd::Optional<DataFrame>> next = op->finish_next();
    for (; next && *next; next = op->finish_next()) rows += (*next)->num_rows();
    dftu_utils_test::expect_error(next, common::ErrorCode::Parse);
    CHECK(rows > 0);
    CHECK(rows < GROUPS);
}

TEST_CASE("a pull of one group reads no more parts than it needs") {
    constexpr std::int64_t GROUPS = 640;
    const SpillDir dir;
    const auto op = spilled_op(GROUPS);
    const DataFrame first = std::move(*ok(op->finish_next(1)));
    CHECK(first.num_rows() < GROUPS / 8);
    std::int64_t rows = first.num_rows();
    while (const auto next = ok(op->finish_next())) rows += next->num_rows();
    CHECK(rows == GROUPS);
}

TEST_CASE("small pieces wait in one page of the heap, their columns counted") {
    // Each part holds one group or none.
    constexpr std::int64_t GROUPS = 64;
    std::int64_t columns = 9;
    std::size_t name_size = 0;
    SUBCASE("many columns") {}
    SUBCASE("a long name") {
        columns = 2;
        name_size = 8192;
    }
    const SpillDir dir;
    ops::GroupBySpec spec;
    spec.columns = {"k", "v"};
    spec.keys = by_k();
    for (std::int64_t c = 1; c < columns; ++c)
        spec.aggs.push_back(
            agg(Agg::Sum, "v",
                dstd::fmt<"s{}{}">(c, dstd::String(name_size, 'x'))));
    auto op = ok(ops::GroupByOp::bind(std::move(spec), 0));
    dstd::Vector<std::int64_t> k;
    for (std::int64_t r = 0; r < GROUPS; ++r) k.push_back(r);
    Morsel m;
    m.rows = GROUPS;
    m.columns.push_back(Series::flat_i64(k.data(), GROUPS));
    m.columns.push_back(Series::flat_i64(k.data(), GROUPS));
    dstd::Vector<Morsel> morsels;
    morsels.push_back(std::move(m));
    ok(fold_rows(*op, morsels, dstd::Vector<std::int64_t>{0}));
    CHECK(ok(op->spill()));
    std::int64_t rows = 0;
    std::int64_t pieces = 0;
    while (const auto next = ok(op->finish_next())) {
        rows += next->num_rows();
        ++pieces;
    }
    CHECK(rows == GROUPS);
    CHECK(pieces > 1);
}

TEST_CASE("small pieces of plain text and of JSON do not join") {
    constexpr std::int64_t GROUPS = 640;
    auto reg = make_udaf<SometimesJson>();
    REQUIRE(reg.has_value());
    GroupAgg text = agg(Agg::Udaf, "v", "t");
    text.fn = SometimesJson::NAME;
    for (const bool encoded : {false, true}) {
        CAPTURE(encoded);
        g_encoded = encoded;
        const SpillDir dir;
        const auto op = spilled_op(GROUPS, {text});
        std::int64_t rows = 0, other = 0;
        while (const auto next = ok(op->finish_next())) {
            const Series t = next->columns[1].materialize();
            for (std::int64_t r = 0; r < t.length(); ++r, ++rows)
                other += t.string_at(r) == "7" ? 0 : 1;
        }
        CHECK(rows == GROUPS);
        CHECK(other == 0);
    }
}

static coro::CoroTask<std::int64_t> rows_of(
    coro::AsyncGenerator<dstd::Result<DataFrame>>& pieces) {
    std::int64_t rows = 0;
    while (auto piece = co_await pieces.next())
        rows += ok(std::move(*piece)).num_rows();
    co_return rows;
}

TEST_CASE("a stream that ended holds no frame of its plan") {
    constexpr std::int64_t ROWS = 4 * MIB / sizeof(std::int64_t);
    const LazyFrame plan = defer_frame(
        make_frame(10, 2).lazy(), "large",
        [](DataFrame) -> dstd::Result<DataFrame> {
            const dstd::Vector<std::int64_t> k(ROWS, 1);
            return test_types::frame({"k"}, Series::flat_i64(k.data(), ROWS));
        });
    auto pieces = plan.stream(1000);
    const std::size_t start = memory::detail::Manager::get().stats().live;
    CHECK(dftu_utils_test::run_here(rows_of(pieces)) == ROWS);
    CHECK(memory::detail::Manager::get().stats().live < start + 2 * MIB);
}

TEST_CASE("small pieces with no room to join them leave one by one") {
    constexpr std::int64_t GROUPS = 6400;
    const SpillDir dir;
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "s")};
    const CapGuard guard(cap_with(256 * MIB));
    // Room to merge a part, and not for a joined piece of 64 KiB.
    const memory::PoolHandle small = memory::root_pool().child(
        "small", memory::PoolKind::Scratch, {std::size_t{60} << 10});
    const auto op = spilled_op(GROUPS);
    const memory::detail::Scope scope{*small};
    dstd::Vector<bool> seen(GROUPS, false);
    std::int64_t rows = 0, pieces = 0;
    dstd::Result<dstd::Optional<DataFrame>> next = op->finish_next();
    for (; next && *next; next = op->finish_next()) {
        ++pieces;
        const Series& k = (*next)->columns[0];
        const Series& s = (*next)->columns[1];
        for (std::int64_t r = 0; r < k.length(); ++r, ++rows) {
            const auto key =
                static_cast<std::size_t>(k.data<std::int64_t>()[r]);
            CHECK_FALSE(seen[key]);
            seen[key] = true;
            CHECK(s.data<double>()[r] == 1.0);
        }
    }
    const dstd::String why = next ? dstd::String() : next.error().format();
    INFO("error: " << doctest::String(why.data()));
    CHECK(next.has_value());
    CHECK(rows == GROUPS);
    CHECK(pieces > 1);
}

TEST_CASE("a lazy collect and a lazy stream each run one operator") {
    const DataFrame in = make_frame(20'000, 500);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s")};
    const DataFrame want = eager(in, aggs);
    const LazyFrame plan = scan(in, {1000}).group_by(by_k(), aggs);
    Counts before;
    check_same(ok(collected(plan, 1000)), want);
    CHECK(before.since().runs == 1);
    CHECK(before.since().rows == 20'000);
    before = Counts{};
    const std::int64_t rows =
        ok(default_runtime()
               .submit([](LazyFrame from) -> coro::CoroTask<std::int64_t> {
                   auto parts = from.stream(100);
                   std::int64_t seen = 0;
                   while (auto part = co_await parts.next())
                       seen += ok(std::move(*part)).num_rows();
                   co_return seen;
               }(plan))
               .get());
    CHECK(rows == want.num_rows());
    CHECK(before.since().runs == 1);
    CHECK(before.since().rows == 20'000);
}

TEST_CASE("a lazy group-by a hard cap refuses goes to disk one time") {
    const DataFrame in = make_wide_frame(200'000, 60'000);
    const EagerShape& shape = eager_shapes().front();
    // The first collect starts the pool, and a group-by with no pool needs less
    // room.
    const LazyFrame grouped = in.lazy().group_by(shape.keys, shape.aggs);
    const DataFrame want = in_first_order(ok(collected(grouped, 0)));
    const std::size_t cap = cap_with(24 * MIB);
    for (const bool sorted : {false, true}) {
        CAPTURE(sorted);
        const LazyFrame plan =
            sorted ? grouped.sort_by(shape.keys.front()) : grouped;
        const std::uint64_t eager_runs = ops::group_columns_runs();
        const Counts before;
        const dstd::Result<DataFrame> got = [&] {
            const CapGuard guard(cap);
            return collected(plan, 0);
        }();
        if (memory::config().backend == memory::Backend::System) return;
        const dstd::String why = got ? dstd::String() : got.error().format();
        INFO("error: " << doctest::String(why.data()));
        REQUIRE(got.has_value());
        CHECK(before.since().runs == 1);
        // A plan that ends in the group-by streams it. Any other plan has no
        // second way, so the eager call goes to disk.
        CHECK(ops::group_columns_runs() - eager_runs == (sorted ? 1 : 0));
        check_same(in_first_order(*got), want);
    }
}

TEST_CASE("the partials of a batch stay within their share of the budget") {
    // Three rows are a group, and the first morsels are far shorter than the
    // next.
    constexpr std::int64_t ROWS = 400'000;
    constexpr std::size_t BUDGET = 16 * MIB;
    dstd::Vector<std::int64_t> k;
    for (std::int64_t r = 0; r < ROWS; ++r)
        k.push_back((r / 3 * 7919) % ROWS * 1'000'003);
    const DataFrame in = keys_only(k, 1.0);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "v", "s")};
    const Threads pool(14);
    ops::group_by_probe().most_partial_bytes = 0;
    const Counts before;
    CHECK(ok(collected(
                 scan(in, {65536}).group_by(by_k(), aggs).memory_budget(BUDGET),
                 65536))
              .num_rows() == ROWS / 3 + 1);
    CHECK(before.since().partials >= 4);
    CHECK(ops::group_by_probe().most_partial_bytes.load() <=
          BUDGET / share::CHUNK);
}

static coro::CoroTask<dstd::Result<DataFrame>> first_piece(
    coro::AsyncGenerator<dstd::Result<DataFrame>> pieces) {
    auto piece = co_await pieces.next();
    if (!piece) co_return DataFrame{};
    co_return std::move(*piece);
}

namespace {

// Plans in a process of their own on this thread alone, so that the heap stays
// below the cap without room and the small blocks of a refusal find a page.
struct StartRoom {
    DataFrame in = make_frame(1000, 10);
    LazyFrame rows = in.lazy();
    LazyFrame groups = rows.group_by(by_k(), exact_aggs());
    // This one waits for its input frame, so it runs in two steps.
    LazyFrame wide = rows.pivot("k", "i", "x").head(2);
    std::size_t live = memory::detail::Manager::get().stats().live;

    std::size_t cap(bool room) const {
        return live + (room ? 128 * MIB : 3 * MIB - MIB / 16);
    }
    template <class Task>
    static auto run(Task task) {
        return dftu_utils_test::run_here(std::move(task));
    }
    template <class Got>
    static void check(bool room, const Got& got) {
        if (room)
            CHECK(got.has_value());
        else
            dftu_utils_test::expect_condition(got,
                                              dstd::Condition::OutOfMemory);
    }
};

// Counts the scans of its rows, as a source that gives them once must.
struct CountedScans final : public Source {
    Cut rows;
    mutable int scans = 0;
    explicit CountedScans(DataFrame frame) : rows(std::move(frame), {1000}) {}
    Schema schema() const override { return rows.schema(); }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ++scans;
        return rows.scan(req);
    }
};

// Runs made while there is room or not, and started when it is the other way.
void start_with(bool room) {
    fresh_process::announce();
    StartRoom at;
    auto made = [&] {
        const CapGuard guard(at.cap(!room));
        return dstd::make_pair(
            at.groups.collect(),
            dstd::make_pair(at.groups.stream(), at.wide.stream()));
    }();
    const CapGuard guard(at.cap(room));
    if (!cap_holds()) return;
    at.check(room, at.run(std::move(made.first)));
    at.check(room, at.run(first_piece(std::move(made.second.first))));
    at.check(room, at.run(first_piece(std::move(made.second.second))));
}

}  // namespace

TEST_CASE("a run made with no room scenario" * doctest::skip()) {
    start_with(true);
}

TEST_CASE("a run started with no room scenario" * doctest::skip()) {
    start_with(false);
}

TEST_CASE("a run asks for its room when it starts, not when it is made") {
    CHECK(fresh_process::run("a run made with no room scenario").ok());
    CHECK(fresh_process::run("a run started with no room scenario").ok());
}

TEST_CASE("a lazy plan with no room to start scenario" * doctest::skip()) {
    fresh_process::announce();
    StartRoom at;
    for (const bool room : {false, true}) {
        CAPTURE(room);
        const CapGuard guard(at.cap(room));
        if (!cap_holds()) return;
        at.check(room, at.run(at.groups.collect()));
        at.check(room, at.run(collect_all({at.groups, at.rows})));
        dftu_utils_test::expect_error(
            at.run(collect_all(
                {at.groups, at.rows.rename_columns({"k", "v"}, {"c"})})),
            common::ErrorCode::InvalidArgument);
        at.check(room, at.run(at.groups.explain_analyze()));
        at.check(room,
                 at.run(at.rows.collect_group_state(by_k(), exact_aggs())));
        at.check(room, at.groups.open_cursor());
        const auto once = dstd::make_shared<CountedScans>(at.in.share());
        const LazyFrame all = LazyFrame::scan(once);
        at.check(room, all.open_cursor());
        at.check(room, at.run(first_piece(all.stream())));
        at.check(room, at.run(all.collect()));
        CHECK(once->scans == (room ? 3 : 0));
        dftu_utils_test::expect_error(at.wide.open_cursor(),
                                      common::ErrorCode::InvalidArgument);
        dftu_utils_test::expect_error(
            at.rows.rename_columns({"k", "v"}, {"c"}).open_cursor(),
            common::ErrorCode::InvalidArgument);
        at.check(room, at.run(first_piece(at.groups.stream())));
    }
}

TEST_CASE("a lazy plan with no room to start is a typed error") {
    CHECK(
        fresh_process::run("a lazy plan with no room to start scenario").ok());
}

TEST_CASE("the system heap starts a plan in little room scenario" *
          doctest::skip()) {
    fresh_process::announce();
    StartRoom at;
    const CapGuard guard(at.live + MIB);
    CHECK(at.run(at.rows.collect()).has_value());
    CHECK(at.rows.open_cursor().has_value());
}

TEST_CASE("the system heap starts a plan in little room") {
    const dftu_utils_test::ScopedEnv backend(
        memory::detail::constants::MEMORY_BACKEND_ENV, "system");
    CHECK(fresh_process::run(
              "the system heap starts a plan in little room scenario")
              .ok());
}

TEST_CASE("the pieces written at once stay within their share of the budget") {
    constexpr std::int64_t ROWS = 200'000;
    constexpr std::size_t BUDGET = 16 * MIB;
    ops::GroupByProbe& probe = ops::group_by_probe();
    dstd::Vector<std::int64_t> k;
    dstd::Vector<dstd::String> t;
    for (std::int64_t r = 0; r < ROWS; ++r)
        k.push_back((r * 7919) % ROWS * 1'000'003);
    const DataFrame each = keys_only(k, 1.0);
    dstd::Vector<dstd::String> names;
    for (std::int64_t r = 0; r < ROWS; ++r)
        names.push_back(dstd::fmt<"{:0100}">(r));
    const dstd::Vector<double> ones(static_cast<std::size_t>(ROWS), 1.0);
    const DataFrame text_keys = test_types::frame(
        {"k", "v"}, Series::strings(dstd::Span<const dstd::String>(names)),
        Series::flat_f64(ones.data(), ROWS));
    // One key in ten rows holds a text of each of its rows.
    for (std::int64_t r = 0; r < ROWS; ++r) {
        if (r % 10 == 0) k[static_cast<std::size_t>(r)] = -1;
        t.push_back(dstd::fmt<"a text that is long enough of row {}">(r));
    }
    const DataFrame heavy =
        test_types::frame({"k", "t"}, Series::flat_i64(k.data(), ROWS),
                          Series::strings(dstd::Span<const dstd::String>(t)));
    const dstd::Vector<GroupAgg> sums{agg(Agg::Sum, "v", "s")};
    const dstd::Vector<GroupAgg> lists{
        agg(Agg::ListSorted, "t", "l", static_cast<double>(ROWS), "k")};
    const DataFrame want_sums = by_key(eager(each, sums));
    const DataFrame want_texts = by_key(eager(text_keys, sums));
    const DataFrame want_lists = by_key(eager(heavy, lists));
    for (const std::size_t threads : thread_counts()) {
        CAPTURE(threads);
        const Threads pool(threads);
        const std::uint64_t batches = probe.piece_batches;
        probe.most_piece_bytes = 0;
        check_same(by_key(ok(collected(scan(each, {65536})
                                           .group_by(by_k(), sums)
                                           .memory_budget(BUDGET),
                                       65536))),
                   want_sums);
        CHECK(probe.piece_batches.load() > batches);
        CHECK(probe.most_piece_bytes.load() > 0);
        CHECK(probe.most_piece_bytes.load() <= BUDGET / share::SMALL);
        check_same(by_key(ok(collected(scan(text_keys, {65536})
                                           .group_by(by_k(), sums)
                                           .memory_budget(BUDGET),
                                       65536))),
                   want_texts);
        CHECK(probe.most_piece_bytes.load() <= BUDGET / share::SMALL);
        check_same(by_key(ok(collected(scan(heavy, {65536})
                                           .group_by(by_k(), lists)
                                           .memory_budget(BUDGET),
                                       65536))),
                   want_lists);
        CHECK(probe.most_piece_bytes.load() <= BUDGET / share::SMALL);
    }
}

TEST_CASE("morsels of one row fold many at a time") {
    constexpr std::int64_t ROWS = 3200;
    const DataFrame in = make_frame(ROWS, 100);
    const Counts before;
    check_same(ok(collected(scan(in, {1}).group_by(by_k(), exact_aggs()), 1)),
               eager(in, exact_aggs()));
    const Counts did = before.since();
    CHECK(did.folds <= static_cast<std::uint64_t>(ROWS) /
                               lazy_internal::MAX_ACCUMULATE_BATCH +
                           1);
    // Those of the first batch: until then the size of a state is not known.
    CHECK(did.partials == lazy_internal::MAX_ACCUMULATE_BATCH);
}

TEST_CASE("a write asks room for the cells that its state has") {
    const DataFrame in = make_frame(1000, 1000);
    for (const Agg op : {Agg::Sum, Agg::Skew}) {
        CAPTURE(op);
        dstd::Vector<GroupAgg> aggs;
        dstd::Vector<AggSpec> specs;
        for (const std::int32_t c : {1, 2, 3}) {
            aggs.push_back(agg(op, in.names[static_cast<std::size_t>(c)],
                               dstd::fmt<"s{}">(c)));
            specs.push_back({op == Agg::Sum ? AggOp::Sum : AggOp::Skew, c,
                             aggs.back().out});
        }
        const AggStatePtr st = folded(in, specs);
        REQUIRE(st->light_on == (op == Agg::Sum));
        const std::size_t cap = heap_base() + 1024 * MIB;
        const Forced forced;
        ops::group_by_probe().spill_at = 0;
        const CapGuard guard(cap);
        ops::group_by_probe().split_room = 0;
        check_same(by_key(ok(collected(scan(in, {1000}).group_by(by_k(), aggs),
                                       1000))),
                   by_key(eager(in, aggs)));
        if (!cap_holds()) return;
        // The order of the groups, and one piece with its blob.
        const auto groups = static_cast<std::size_t>(agg_group_count(*st));
        const AggSpecBytes of = agg_spec_bytes(specs);
        const std::size_t cell = (st->light_on ? of.light : of.group) +
                                 GROUP_KEY_BYTES + KEY_CELL_BYTES;
        const std::size_t asked = ops::group_by_probe().split_room;
        CHECK(asked >= groups * sizeof(std::int64_t) +
                           2 * (of.empty + groups * cell / 16));
        CHECK(asked <= 2 * groups * sizeof(std::int64_t) +
                           2 * (of.empty + groups * cell / 4));
    }
}

TEST_CASE("a direct key table refused for few rows is made for more") {
    const dstd::Vector<AggSpec> specs{{AggOp::Sum, 1, "s"}};
    auto spread = [](std::int64_t rows, std::int64_t span) {
        dstd::Vector<std::int64_t> k;
        for (std::int64_t r = 0; r < rows; ++r)
            k.push_back(r == 1 ? span - 1 : (r * 7919) % span);
        return keys_only(k, 1.0);
    };
    auto fold = [](AggState& st, const DataFrame& f) {
        const Series* key = &f.columns[0];
        const Series* values[] = {&f.columns[0], &f.columns[1]};
        ok(agg_accumulate_exact(st, dstd::Span<const Series* const>(&key, 1),
                                values, {}, f.num_rows()));
    };
    AggStatePtr st = agg_new(specs);
    fold(*st, spread(1024, 20'000));
    CHECK(st->direct_groups.empty());
    CHECK(st->direct_refused == 20'000);
    fold(*st, spread(1024, 20'000));
    CHECK(st->direct_groups.empty());
    fold(*st, spread(65'536, 20'000));
    CHECK(st->direct_groups.size() == 20'000);
    // Keys too wide for any call are refused one time.
    st = agg_new(specs);
    fold(*st, spread(1024, std::int64_t{1} << 40));
    CHECK(st->direct_refused == AggState::NO_DIRECT);
    fold(*st, spread(65'536, 20'000));
    CHECK(st->direct_groups.empty());
}

TEST_CASE("many partials merged at once keep the bound and the arrays") {
    const dstd::Vector<AggSpec> specs{{AggOp::Sum, 1, "s"}};
    dstd::Vector<std::int64_t> many, few;
    for (std::int64_t r = 0; r < 1000; ++r) many.push_back(r);
    for (std::int64_t r = 990; r < 1010; ++r) few.push_back(r);
    dstd::Vector<AggStatePtr> parts;
    parts.push_back(folded(keys_only(many, 2.0), specs));
    const std::size_t room = parts[0]->counts.capacity();
    REQUIRE(room >= 1010);
    double bound = parts[0]->float_bound;
    while (1000 + 10 * (parts.size() - 1) <= room) {
        parts.push_back(folded(keys_only(few, 2.0), specs));
        bound += parts.back()->float_bound;
    }
    const AggStatePtr all = agg_merge_many(parts);
    CHECK(agg_group_count(*all) == 1010);
    CHECK(all->counts.capacity() == room);
    CHECK(all->float_bound == bound);
}

TEST_CASE("a spec that names a missing value column is refused") {
    auto reg = make_udaf<OneThreadSum>();
    REQUIRE(reg.has_value());
    const dstd::Vector<std::int64_t> k{1, 2, 2};
    const DataFrame f = keys_only(k, 2.0);
    const Series* key = &f.columns[0];
    const Series* value = &f.columns[1];
    const dstd::Vector<dstd::String> names{"k"};
    auto refused = [&](AggSpec spec) {
        const auto got =
            group_agg(dstd::Span<const Series* const>(&key, 1),
                      dstd::Span<const Series* const>(&value, 1),
                      dstd::Vector<AggSpec>{std::move(spec)}, names);
        return !got &&
               got.error().condition() == dstd::Condition::InvalidArgument;
    };
    constexpr std::int32_t MISSING = std::int32_t{1} << 28;
    AggSpec udaf{AggOp::Udaf, MISSING, "u"};
    udaf.fn = OneThreadSum::NAME;
    CHECK(refused(udaf));
    udaf.value_col = 0;
    udaf.args = {MISSING};
    CHECK(refused(udaf));
    CHECK(refused({AggOp::Sum, MISSING, "s"}));
    AggSpec by{AggOp::ArgMax, 0, "a"};
    by.by_col = MISSING;
    CHECK(refused(by));
    CHECK_FALSE(refused({AggOp::Count, MISSING, "n"}));
}

TEST_CASE("a percentile with no value column answers a row a group") {
    const dstd::Vector<std::int64_t> k{1, 2, 2};
    const DataFrame f = keys_only(k, 2.0);
    const Series* key = &f.columns[0];
    const Series* value = &f.columns[1];
    const DataFrame got =
        ok(group_agg(dstd::Span<const Series* const>(&key, 1),
                     dstd::Span<const Series* const>(&value, 1),
                     dstd::Vector<AggSpec>{AggSpec{AggOp::Pct, -1, "p", 0.5}},
                     dstd::Vector<dstd::String>{"k"}));
    CHECK(got.num_rows() == 2);
}

namespace {

// `large` rows for each of the keys 0 to `hot` - 1 and 5 rows for each of the
// `small` keys after them. x has a null and a NaN now and then, and only nulls
// in each seventh small key. Each sum of y is exact.
DataFrame hot_frame(std::int64_t hot, std::int64_t large, std::int64_t small) {
    const std::int64_t rows = hot * large + 5 * small;
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(rows)), i(k.size());
    dstd::Vector<double> x(k.size()), y(k.size());
    dstd::Vector<bool> valid(k.size());
    for (std::int64_t r = 0; r < rows; ++r) {
        // The rows of a small group lie apart.
        const std::int64_t past = r - hot * large;
        const auto at = static_cast<std::size_t>(r);
        k[at] = past < 0 ? r % hot : hot + past % small;
        i[at] = r % 13;
        x[at] = r % 97 == 0 ? std::nan("")
                            : static_cast<double>((r * 7919) % 1'000'003);
        y[at] = static_cast<double>((r * 104'729) % 999'983) / 4.0;
        valid[at] = r % 19 != 0 && (past < 0 || k[at] % 7 != 0);
    }
    return test_types::frame({"k", "i", "x", "y"},
                             Series::flat_i64(k.data(), rows),
                             Series::flat_i64(i.data(), rows),
                             test_types::f64s(x, test_types::bits_of(valid)),
                             Series::flat_f64(y.data(), rows));
}

dstd::Vector<GroupAgg> median_aggs() {
    return {agg(Agg::Quantile, "y", "median", 0.5),
            agg(Agg::Quantile, "y", "high", 0.99),
            agg(Agg::Quantile, "y", "least", 0.0)};
}

// Each interpolation over two columns, with aggregates that a value counted
// twice would change.
dstd::Vector<GroupAgg> hot_aggs() {
    dstd::Vector<GroupAgg> out{
        agg(Agg::Count, "", "n"),          agg(Agg::Sum, "y", "sum"),
        agg(Agg::CountValid, "x", "seen"), agg(Agg::First, "i", "first"),
        agg(Agg::Last, "y", "last"),       agg(Agg::Max, "y", "max")};
    for (const Interpolation interp :
         {Interpolation::Linear, Interpolation::Nearest, Interpolation::Lower,
          Interpolation::Higher, Interpolation::Midpoint})
        for (const double q : {0.0, 0.3, 0.5, 0.999, 1.0})
            for (const char* column : {"x", "y"}) {
                out.push_back(agg(Agg::Quantile, column, "", q));
                out.back().interp = interp;
                out.back().out = dstd::fmt<"q{}">(out.size());
            }
    GroupAgg udaf = agg(Agg::Udaf, "i", "u");
    udaf.fn = OneThreadSum::NAME;
    out.push_back(udaf);
    return out;
}

DataFrame collected_in(const DataFrame& in, dstd::Vector<GroupAgg> aggs,
                       std::uint64_t budget) {
    return by_key(ok(collected(scan(in, {4096})
                                   .group_by(by_k(), std::move(aggs))
                                   .memory_budget(budget),
                               4096)));
}

// One key whose y counts 0 to `rows` - 1 in no order, made as it is read, so
// that no input is held.
class OneKey final : public Source {
   public:
    explicit OneKey(std::int64_t rows) : rows_(rows) {}
    Schema schema() const override {
        Schema out;
        for (const char* name : {"k", "y"})
            out.fields.push_back(Field{
                name,
                DataType{
                    name[0] == 'k' ? TypeId::Int64 : TypeId::Float64, {}, {}},
                true});
        return out;
    }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult out;
        out.filters.assign(req.filters.size(), Pushed::No);
        out.cursor = dstd::make_unique<Rows>(rows_);
        return out;
    }

   private:
    class Rows final : public Cursor {
       public:
        explicit Rows(std::int64_t rows) : rows_(rows) {}
        coro::CoroTask<MorselResult> next(std::int64_t) override {
            if (at_ >= rows_) co_return MorselResult(dstd::nullopt);
            Morsel out;
            out.rows = std::min<std::int64_t>(8192, rows_ - at_);
            const dstd::Vector<std::int64_t> k(
                static_cast<std::size_t>(out.rows));
            dstd::Vector<double> y(k.size());
            for (double& v : y) v = static_cast<double>(at_++ * 7919 % rows_);
            out.columns.push_back(Series::flat_i64(k.data(), out.rows));
            out.columns.push_back(Series::flat_f64(y.data(), out.rows));
            co_return MorselResult(std::move(out));
        }

       private:
        std::int64_t rows_;
        std::int64_t at_ = 0;
    };
    std::int64_t rows_;
};

void check_one_key(const DataFrame& got, std::int64_t rows) {
    REQUIRE(got.num_rows() == 1);
    const dstd::Vector<GroupAgg> aggs = median_aggs();
    for (std::size_t c = 0; c < aggs.size(); ++c) {
        const QuantileForm form = QuantileForm::PandasGroup;
        const QuantileSlot at =
            quantile_slot(static_cast<std::size_t>(rows), aggs[c].param,
                          Interpolation::Linear, form);
        const auto low = static_cast<double>(at.lo);
        CHECK(got.columns[c + 1].data<double>()[0] ==
              slot_value(at, low, std::min(low + 1, double(rows - 1)),
                         Interpolation::Linear, form));
    }
}

// Counts rows. Once a group has combined `g_at_rows` of them for the last of
// `g_passes` times, and the merge has let go of its room, only 64 KiB of the
// hard cap are left until that group is destroyed. `g_on_combine` runs first.
std::int64_t g_at_rows = -1;
int g_passes = 0;
bool g_take = false;
dstd::Vector<memory::Reservation> g_taken;
dstd::Function<void()> g_on_combine;
struct RoomTaker {
    static constexpr const char* NAME = "group_op_room_taker";
    struct State {
        std::int64_t rows = 0;
        bool holds = false;
        ~State() {
            if (holds)
                g_taken.clear();
            else if (g_take)
                g_taken = leave_only(MIB / 16);
            g_take = false;
        }
    };
    static dstd::Result<dstd::UniquePtr<RoomTaker>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<RoomTaker>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch&) const {
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i]) ++s->rows;
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        if (g_on_combine) g_on_combine();
        const bool was_less = into.rows < g_at_rows;
        into.rows += from.rows;
        if (was_less && into.rows >= g_at_rows && --g_passes == 0) {
            g_take = into.holds = true;
        }
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        dstd::Vector<std::int64_t> out;
        for (std::uint64_t i = 0; i < states.size(); ++i)
            out.push_back(states[i]->rows);
        return Column::from_int64(std::move(out));
    }
    void serialize(const State& state, dstd::String& out) const {
        out.append(reinterpret_cast<const char*>(&state.rows),
                   sizeof state.rows);
    }
    dstd::Result<void> deserialize(State& state, dstd::StringView in) const {
        std::memcpy(&state.rows, in.data(), sizeof state.rows);
        return {};
    }
};

void sink_rows(ops::GroupByOp& op, const DataFrame& in, std::int64_t at,
               std::int64_t count) {
    const Morsel morsel = lazy_internal::morsel_of(in.slice(at, count));
    ok(fold_rows(op, {&morsel, 1}, {&at, 1}));
}

struct Merged {
    dstd::Vector<DataFrame> parts;
    dstd::Optional<dstd::Error> failed;
    std::size_t held = 0;
};

// Row k of `want` is the answer of key k. The parts hold each row once.
void check_parts(dstd::Span<const DataFrame> parts, const DataFrame& want) {
    dstd::Vector<int> seen(static_cast<std::size_t>(want.num_rows()));
    for (const DataFrame& part : parts) {
        const Series keys = part.columns[0].materialize();
        const dstd::Span<const std::int64_t> k(
            keys.data<std::int64_t>(), static_cast<std::size_t>(keys.length()));
        for (const std::int64_t key : k)
            ++seen.at(static_cast<std::size_t>(key));
        check_same(part, want.take(k));
    }
    CHECK(std::all_of(seen.begin(), seen.end(), [](int n) { return n == 1; }));
}

// Merges what `op` has on disk with `room` bytes of the hard cap left.
Merged merge_with(ops::GroupByOp& op, std::size_t room) {
    // Pages that the heap or a worker gives back later would add to the room.
    heap_base();
    const auto taken = leave_only(room);
    Merged out;
    const std::size_t start = dftu_utils_test::live();
    dftu_utils_test::PeakSampler peak;
    while (true) {
        auto part = op.finish_next();
        if (!part) out.failed = part.error();
        if (!part || !*part) break;
        out.parts.push_back(std::move(**part));
    }
    out.held = peak.stop() - start;
    return out;
}

}  // namespace

TEST_CASE("a group-by binds a UDAF one time") {
    auto reg = make_udaf<CountedSum>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t ROWS = 32 * 1024;
    const DataFrame in = make_frame(3 * ROWS, 20'000);
    GroupAgg counted = agg(Agg::Udaf, "i", "u");
    counted.fn = CountedSum::NAME;
    const DataFrame want =
        by_key(eager(in, dstd::Vector<GroupAgg>{agg(Agg::Sum, "i", "u")}));
    const SpillDir dir;
    for (const std::size_t threads : {std::size_t{1}, std::size_t{8}}) {
        CAPTURE(threads);
        const Threads pool(threads);
        const Forced forced;
        ops::group_by_probe().max_depth = 2;
        auto op = group_op(in, {counted}, 4 << 10, {}, memory::NO_SPILL_BUDGET);
        g_binds = 0;
        g_rows_fed = 0;
        const Counts before;
        for (std::int64_t s = 0; s < 3; ++s) {
            dstd::Vector<Morsel> batch;
            dstd::Vector<std::int64_t> at;
            for (std::int64_t m = 0; m < 32; ++m) {
                at.push_back(s * ROWS + m * 1024);
                batch.push_back(
                    lazy_internal::morsel_of(in.slice(at.back(), 1024)));
            }
            ok(fold_rows(*op, batch, at));
            CHECK(ok(op->spill()));
        }
        dstd::Vector<DataFrame> parts;
        {
            // An output with no room splits its part, so some blobs are read
            // more than one time.
            const CapGuard guard(heap_base() + 512 * MIB);
            if (!cap_holds()) return;
            ops::group_by_probe().refused_outputs = 1;
            while (auto part = ok(op->finish_next()))
                parts.push_back(std::move(*part));
        }
        CHECK(before.since().partials == 3 * 32);
        CHECK(before.since().written > 3);
        CHECK(g_binds.load() == 1);
        CHECK(g_rows_fed.load() == 3 * ROWS);
        check_parts(parts, want);
    }
}

TEST_CASE("one group of 10 times the budget finishes within 3 budgets") {
    constexpr std::size_t BUDGET = 4 * MIB;
    constexpr std::int64_t ROWS = 10 * BUDGET / sizeof(double);
    // Its workers' memory is not the query's.
    default_runtime();
    const SpillDir dir;
    for (const std::size_t threads : {std::size_t{1}, thread_counts().back()}) {
        CAPTURE(threads);
        const Threads pool(threads);
        const LazyFrame plan = LazyFrame::scan(dstd::make_shared<OneKey>(ROWS))
                                   .group_by(by_k(), median_aggs())
                                   .memory_budget(BUDGET);
        ops::group_by_probe().longest_blob = 0;
        const Counts before;
        const std::size_t start = dftu_utils_test::live();
        dftu_utils_test::PeakSampler peak;
        const DataFrame got = ok(collected(plan, 8192));
        const std::size_t held = peak.stop() - start;
        const Counts did = before.since();
        CAPTURE(held);
        // A list that grows past the budget holds its old and new values.
        CHECK(held < 3 * BUDGET);
        CHECK(did.sorted == 1);
        CHECK(did.sort_runs > 1);
        CHECK(did.slices > did.sliced);
        CHECK(ops::group_by_probe().longest_blob.load() < BUDGET / 8 + 4096);
        check_one_key(got, ROWS);
        CHECK(dir.empty());
    }
}

TEST_CASE("one group of 10 times a hard cap finishes" * doctest::skip()) {
    fresh_process::announce();
    // The runtime sets the memory configuration when it starts.
    default_runtime();
    // Spill files on tmpfs count in the hard cap, and the system temp directory
    // may be tmpfs.
    const dstd::Path on_disk = ok(dstd::fs::current_path());
    if (common::is_memory_filesystem(common::filesystem_kind(on_disk.str()))) {
        MESSAGE("the working directory is tmpfs; test not run");
        return;
    }
    constexpr std::size_t ROOM = 12 * MIB;
    // Data that the process holds leaves a small part of the cap free.
    for (const std::size_t held : {std::size_t{0}, 96 * MIB}) {
        CAPTURE(held);
        const dstd::Vector<char> data(held);
        const std::size_t cap = cap_with(ROOM);
        // The cap keeps back up to 64 MiB for the heaps of many processors, so
        // 10 times the room is past it, and 10 times the cap takes minutes.
        const auto rows = static_cast<std::int64_t>(10 * ROOM / sizeof(double));
        if (held == 0) CHECK(10 * ROOM > cap);
        const SpillDir dir(on_disk);
        const Counts before;
        {
            const CapGuard guard(cap);
            if (!cap_holds()) return;
            check_one_key(
                ok(collected(LazyFrame::scan(dstd::make_shared<OneKey>(rows))
                                 .group_by(by_k(), median_aggs()),
                             8192)),
                rows);
            CHECK(memory::detail::backed_total() <= cap);
        }
        CHECK(before.since().sorted == 1);
        CHECK(dir.empty());
    }
}

TEST_CASE("a group past a hard cap is sorted on disk in a new process") {
    CHECK(
        fresh_process::run("one group of 10 times a hard cap finishes", 300'000)
            .ok());
}

#ifndef _WIN32
TEST_CASE("a group-by on disk opens few files") {
    constexpr std::int64_t GROUPS = 20'000;
    const DataFrame in = make_frame(2 * GROUPS, GROUPS);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s")};
    const DataFrame want = by_key(eager(in, aggs));
    const SpillDir dir;
    auto op = group_op(in, aggs, 64 << 10);
    const Counts before;
    dstd::Vector<DataFrame> parts;
    {
        // A part is read from one file while it is split into another.
        dftu_utils_test::FewFiles few;
        few.leave(2);
        for (const std::int64_t at : {std::int64_t{0}, GROUPS}) {
            sink_rows(*op, in, at, GROUPS);
            REQUIRE(ok(op->spill()));
        }
        while (auto part = ok(op->finish_next()))
            parts.push_back(std::move(*part));
    }
    // Two writes are the spills, the others split a part.
    CHECK(before.since().written > 2);
    check_parts(parts, want);
}
#endif

TEST_CASE("a damaged list of the groups on disk is an error") {
    const dftu_utils_test::KeptSpillNames names;
    // Enough spills that the parts keep a list of their pieces in the file.
    constexpr std::int64_t ROWS = 1000;
    constexpr std::int64_t SPILLS = 200;
    const DataFrame in = make_frame(ROWS * SPILLS, 2 * ROWS);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s")};
    const SpillDir dir;
    auto op = group_op(in, aggs, 0);
    for (std::int64_t i = 0; i < SPILLS; ++i) {
        sink_rows(*op, in, i * ROWS, ROWS);
        REQUIRE(ok(op->spill()));
    }
    int spoiled = 0;
    for (const auto& e : dftu_utils_test::walk_dir(dir.dir.path())) {
        if (e.kind != dstd::fs::FileKind::File) continue;
        const dstd::String junk(ok(dstd::fs::file_size(e.path)), '\xff');
        ok(dstd::fs::write_file(dstd::PathView(e.path), junk));
        ++spoiled;
    }
    REQUIRE(spoiled == 1);
    dftu_utils_test::expect_error(op->finish_next(), common::ErrorCode::Io,
                                  "group_by spill: corrupt part file");
}

TEST_CASE("a group-by that goes to disk hundreds of times keeps all groups") {
    constexpr std::int64_t ROWS = 1000;
    constexpr std::int64_t SPILLS = 300;
    const DataFrame in = make_frame(ROWS * SPILLS, 2 * ROWS);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s"),
                                      agg(Agg::Count, "", "n"),
                                      agg(Agg::First, "t", "f")};
    const DataFrame want = by_key(eager(in, aggs));
    const SpillDir dir;
    // The second budget makes each part split again.
    for (const std::uint64_t budget : {std::uint64_t{0}, std::uint64_t{1}}) {
        CAPTURE(budget);
        auto op = group_op(in, aggs, budget);
        for (std::int64_t i = 0; i < SPILLS; ++i) {
            sink_rows(*op, in, i * ROWS, ROWS);
            REQUIRE(ok(op->spill()));
        }
        dstd::Vector<DataFrame> parts;
        while (auto part = ok(op->finish_next()))
            parts.push_back(std::move(*part));
        check_parts(parts, want);
    }
}

TEST_CASE("the largest part of a group-by on disk is merged last") {
    const DataFrame in = hot_frame(1, 50'000, 5'000);
    const SpillDir dir;
    auto op = group_op(in, median_aggs(), 0);
    sink_rows(*op, in, 0, in.num_rows());
    REQUIRE(ok(op->spill()));
    dstd::Vector<DataFrame> parts;
    while (auto part = ok(op->finish_next(1)))
        parts.push_back(std::move(*part));
    REQUIRE(parts.size() > 1);
    const auto keys = cell_texts(parts.back().columns[0]);
    CHECK(std::find(keys.begin(), keys.end(), "0") != keys.end());
}

TEST_CASE("a slice is cut to the room a hard cap leaves") {
    constexpr std::int64_t ROWS = 2 * MIB / sizeof(double);
    const DataFrame in = hot_frame(1, ROWS, 0);
    const DataFrame want = eager(in, median_aggs());
    const SpillDir dir;
    const CapGuard guard(heap_base() + 128 * MIB);
    if (!cap_holds()) return;
    auto op = group_op(in, median_aggs(), 0, {}, 0);
    sink_rows(*op, in, 0, ROWS);
    const Counts before;
    {
        const auto taken = leave_only(MIB / 2);
        CHECK(ok(op->spill()));
    }
    CHECK(before.since().sliced == 1);
    // The room of 512 KiB takes twice a slice of 256 KiB, not of 512 KiB.
    CHECK(before.since().slices >= 8);
    check_same(*ok(op->finish_next()), want);
    CHECK(!ok(op->finish_next()).has_value());
}

TEST_CASE("a group-by counts what its states hold") {
    const auto reg = make_udaf<KeepRows>();
    REQUIRE(reg.has_value());
    const DataFrame in = make_frame(200'000, 5'000);
    // The first call makes a list that lives as long as the process.
    by_k();
    ops::GroupByProbe& probe = ops::group_by_probe();
    const GroupAgg kinds[] = {agg(Agg::Sum, "x", "s"),
                              agg(Agg::First, "t", "f"),
                              agg(Agg::Quantile, "x", "q", 0.5),
                              agg(Agg::SetUnion, "t", "u"),
                              agg(Agg::ListSorted, "t", "l", 200'000.0, "i"),
                              udaf_of(KeepRows::NAME)};
    for (const std::size_t threads : thread_counts()) {
        const Threads backend(threads);
        for (const GroupAgg& kind : kinds) {
            CAPTURE(threads);
            CAPTURE(doctest::String(kind.out.c_str()));
            const memory::PoolHandle pool =
                memory::detail::current_pool().child("group_op_count");
            const memory::detail::Scope scope(*pool);
            auto op = group_op(in, dstd::Vector<GroupAgg>{kind},
                               memory::NO_SPILL_BUDGET);
            probe.most_held = 0;
            const Morsel half[] = {
                lazy_internal::morsel_of(in.slice(0, 100'000)),
                lazy_internal::morsel_of(in.slice(100'000, 100'000))};
            const std::int64_t base[] = {0, 100'000};
            const std::size_t rows = pool->live();
            ok(fold_rows(*op, half, base));
            const std::size_t made = pool->live() - rows;
            const std::uint64_t held = probe.most_held;
            CHECK(held + MIB / 16 >= made);
            CHECK(held <= made + MIB / 16);
            if (kind.op == Agg::Udaf)
                CHECK(held >= 200'000 * sizeof(std::int64_t));
        }
    }
}

TEST_CASE("the states of a group-by are gone when it ends") {
    const auto keep = make_udaf<KeepRows>();
    const auto late = make_udaf<FailLate>();
    REQUIRE(keep.has_value());
    REQUIRE(late.has_value());
    const DataFrame in = make_frame(50'000, 10'000);
    dstd::Vector<GroupAgg> aggs = exact_aggs();
    aggs.push_back(agg(Agg::Quantile, "x", "q", 0.5));
    aggs.push_back(udaf_of(KeepRows::NAME));
    const SpillDir dir;
    ops::GroupByProbe& probe = ops::group_by_probe();
    const Counts before;
    const dstd::Vector<GroupAgg> late_aggs{agg(Agg::Quantile, "x", "q", 0.5),
                                           udaf_of(FailLate::NAME)};
    std::uint64_t left = probe.left_bytes;
    for (const std::size_t threads : thread_counts()) {
        CAPTURE(threads);
        const Threads backend(threads);
        for (const std::size_t budget : {std::size_t{0}, MIB}) {
            CAPTURE(budget);
            const LazyFrame plan =
                scan(in, {8192}).group_by(by_k(), aggs).memory_budget(budget);
            CHECK(ok(collected(plan, 8192)).num_rows() == 10'000);
            CHECK(probe.left_bytes.load() == left);
            CHECK(ok(StartRoom::run(first_piece(plan.stream()))).num_rows() >
                  0);
            CHECK(probe.left_bytes.load() == left);
        }
        g_late_calls = 0;
        const auto failed =
            collected(scan(in, {8192}).group_by(by_k(), late_aggs), 8192);
        REQUIRE_FALSE(failed.has_value());
        // The text of the error is made in a fold.
        CHECK(probe.left_bytes.load() - left < 256);
        left = probe.left_bytes;
    }
    CHECK(before.since().runs >= 5);
}

TEST_CASE("a median leaves memory before it holds twice its budget") {
    constexpr std::int64_t ROWS = 4'000'000;
    ops::GroupByProbe& probe = ops::group_by_probe();
    const SpillDir dir;
    probe.most_held = 0;
    const Counts before;
    check_one_key(ok(collected(LazyFrame::scan(dstd::make_shared<OneKey>(ROWS))
                                   .group_by(by_k(), median_aggs())
                                   .memory_budget(8 * MIB),
                               8192)),
                  ROWS);
    CHECK(before.since().written > 1);
    CHECK(probe.most_held.load() > 2 * MIB);
    CHECK(probe.most_held.load() < 16 * MIB);
}

TEST_CASE("one large text asks no room for the write of the small groups") {
    constexpr std::int64_t GROUPS = 20'000;
    dstd::Vector<std::int64_t> k;
    dstd::Vector<dstd::String> t;
    for (std::int64_t r = 0; r < GROUPS; ++r) {
        k.push_back(r);
        t.push_back(dstd::fmt<"a text that is long enough of row {}">(r));
    }
    t[7].resize(2 * MIB, 'x');
    const DataFrame in =
        test_types::frame({"k", "t"}, Series::flat_i64(k.data(), GROUPS),
                          Series::strings(dstd::Span<const dstd::String>(t)));
    const SpillDir dir;
    // The first and the last text of a group are both kept, and each is in a
    // piece and in its blob.
    for (const auto& [op, room] : {dstd::make_pair(Agg::First, 10 * MIB),
                                   dstd::make_pair(Agg::SetUnion, 6 * MIB)}) {
        CAPTURE(static_cast<int>(op));
        const dstd::Vector<GroupAgg> aggs{agg(op, "t", "f")};
        const DataFrame want = by_key(eager(in, aggs));
        const CapGuard guard(heap_base() + 256 * MIB);
        if (!cap_holds()) return;
        auto op_on_disk = group_op(in, aggs, 0);
        sink_rows(*op_on_disk, in, 0, GROUPS);
        {
            const auto taken = leave_only(room);
            const auto wrote = op_on_disk->spill();
            const dstd::String why =
                wrote.has_value() ? dstd::String() : wrote.error().format();
            INFO("error: " << doctest::String(why.data()));
            CHECK(wrote.has_value());
        }
        dstd::Vector<DataFrame> parts;
        while (auto part = ok(op_on_disk->finish_next()))
            parts.push_back(std::move(*part));
        check_parts(parts, want);
    }
}

TEST_CASE("a write calls a UDAF that is not parallel safe on one thread") {
    const auto reg = make_udaf<KeepRows>();
    REQUIRE(reg.has_value());
    const DataFrame in = make_frame(50'000, 20'000);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "i", "s"),
                                      udaf_of(KeepRows::NAME)};
    const DataFrame want = by_key(eager(in, aggs));
    const SpillDir dir;
    const Threads backend(8);
    auto op = group_op(in, aggs, 64 * MIB);
    sink_rows(*op, in, 0, in.num_rows());
    g_most_in_rows = 0;
    REQUIRE(ok(op->spill()));
    CHECK(g_most_in_rows.load() == 1);
    dstd::Vector<DataFrame> parts;
    while (auto part = ok(op->finish_next())) parts.push_back(std::move(*part));
    check_parts(parts, want);
}

TEST_CASE("pieces of one group made at once have room for each empty state") {
    constexpr std::int64_t GROUPS = 100;
    const DataFrame in = make_frame(1000, GROUPS);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "x", "s")};
    const DataFrame want = by_key(eager(in, aggs));
    const SpillDir dir;
    const CapGuard guard(heap_base() + 256 * MIB);
    if (!cap_holds()) return;
    ops::GroupByProbe& probe = ops::group_by_probe();
    auto op = group_op(in, aggs, 64 * MIB);
    sink_rows(*op, in, 0, in.num_rows());
    const std::uint64_t batches = probe.piece_batches;
    REQUIRE(ok(op->spill()));
    CHECK(probe.piece_batches.load() > batches);
    // Each piece is a state of its own, and its blob can be as large.
    const AggSpec sum{AggOp::Sum, 0, "s"};
    const std::size_t empty =
        agg_empty_bytes(dstd::Span<const AggSpec>(&sum, 1));
    CHECK(probe.batch_room.load() >= 2 * empty * GROUPS);
    dstd::Vector<DataFrame> parts;
    while (auto part = ok(op->finish_next())) parts.push_back(std::move(*part));
    check_parts(parts, want);
}

TEST_CASE("a fold asks for what its state can grow by") {
    constexpr std::int64_t GROUPS = dftu_utils_test::grown_room(400'000);
    const DataFrame in = hot_frame(GROUPS, 1, 0);
    const CapGuard guard(heap_base() + 1024 * MIB);
    if (!cap_holds()) return;
    auto op = group_op(in, {agg(Agg::Sum, "y", "s")}, 0);
    ops::group_by_probe().most_held = 0;
    sink_rows(*op, in, 0, GROUPS);
    const std::size_t held = ops::group_by_probe().most_held;
    const Morsel few = lazy_internal::morsel_of(in.slice(0, 16));
    const std::size_t asked = op->need({&few, 1});
    CHECK(asked >= held / 2);
    CHECK(asked <= 5 * held / 2);
    // Groups in key order are taken out and copied after the fold, with no
    // spare room.
    const Morsel all = lazy_internal::morsel_of(in.slice(0, GROUPS));
    const auto fold = group_op(in, {agg(Agg::Sum, "y", "s")}, 0);
    const auto ranged = group_op(in, {agg(Agg::Sum, "y", "s")}, 0, {1, 2});
    CHECK(ranged->need({&all, 1}) <= 2 * fold->need({&all, 1}));
}

TEST_CASE("rows of groups that are there ask no room for new ones") {
    constexpr std::int64_t GROUPS = dftu_utils_test::grown_room(400'000);
    constexpr std::int64_t ROWS = 1 << 16;
    const DataFrame in = hot_frame(GROUPS + ROWS, 1, 0);
    const SpillDir dir;
    auto op = group_op(in, {agg(Agg::Sum, "y", "s")}, 1024 * MIB);
    ops::group_by_probe().most_held = 0;
    sink_rows(*op, in, 0, GROUPS);
    const std::size_t held = ops::group_by_probe().most_held;
    const Morsel known = lazy_internal::morsel_of(in.slice(0, ROWS));
    const Morsel fresh = lazy_internal::morsel_of(in.slice(GROUPS, ROWS));
    CHECK(op->need({&known, 1}) <= held / 8);
    CHECK(op->need({&fresh, 1}) >= held / 2);
}

TEST_CASE("a hard cap meets the states of a group-by one time") {
    constexpr std::int64_t GROUPS = 500'000;
    const DataFrame in = hot_frame(GROUPS, 1, 0);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Sum, "y", "s")};
    const DataFrame want = by_key(eager(in, aggs));
    const SpillDir dir;
    const CapGuard guard(heap_base() + 1024 * MIB);
    if (!cap_holds()) return;
    auto op = group_op(in, aggs, 0);
    ops::group_by_probe().most_held = 0;
    sink_rows(*op, in, 0, GROUPS);
    const std::size_t held = ops::group_by_probe().most_held;
    {
        const auto taken = leave_only(held + held / 2);
        const Counts before;
        sink_rows(*op, in, 0, 1);
        CHECK(before.since().written == 0);
        CHECK(memory::detail::current_pool().try_reserve(held + held / 4));
    }
    // A merge asks four times the state beside it.
    heap_base();
    const auto taken = leave_only(11 * held / 2);
    const Counts before;
    check_same(
        by_key(ok(collected(scan(in, {4096}).group_by(by_k(), aggs), 4096))),
        want);
    CHECK(before.since().written == 0);
}

TEST_CASE("a batch of no morsel folds nothing") {
    const DataFrame in = make_frame(1000, 10);
    auto op = group_op(in, exact_aggs(), memory::NO_SPILL_BUDGET);
    CHECK(ok(op->advance(false)));
    sink_rows(*op, in, 0, in.num_rows());
    CHECK(ok(op->advance(false)));
    check_same(by_key(*ok(op->finish_next())), by_key(eager(in, exact_aggs())));
}

TEST_CASE("a group with a long text cuts its values to the room") {
    constexpr std::int64_t ROWS = 32'768;
    DataFrame in = hot_frame(1, ROWS, 0);
    dstd::Vector<dstd::String> t(static_cast<std::size_t>(ROWS), "a");
    t.back().resize(MIB, 'x');
    dstd::Vector<std::int64_t> r(t.size());
    std::iota(r.begin(), r.end(), std::int64_t{0});
    in.names.push_back(dstd::SharedString{dstd::String("t")});
    in.columns.push_back(Series::strings(dstd::Span<const dstd::String>(t)));
    in.names.push_back(dstd::SharedString{dstd::String("r")});
    in.columns.push_back(Series::flat_i64(r.data(), ROWS));
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Quantile, "y", "q", 0.5),
                                      agg(Agg::ArgMax, "t", "t", 0.0, "r")};
    const DataFrame want = eager(in, aggs);
    const SpillDir dir;
    const CapGuard guard(heap_base() + 128 * MIB);
    if (!cap_holds()) return;
    auto op = group_op(in, aggs, 64 * MIB);
    sink_rows(*op, in, 0, ROWS);
    {
        // The text and all of the values take 2.5 MiB with their blob, and the
        // first cuts of the limit make that no smaller.
        const auto taken = leave_only(47 * MIB / 20);
        CHECK(ok(op->spill()));
    }
    check_same(*ok(op->finish_next()), want);
}

TEST_CASE("long texts that change their group keep a write under the cap") {
    constexpr std::int64_t GROUPS = 1'000'000;
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(GROUPS));
    std::iota(k.begin(), k.end(), std::int64_t{0});
    dstd::Vector<dstd::String> first(k.size(), "a"), then(100, "a");
    for (std::size_t g = 0; g < then.size(); ++g)
        first[g].resize(100 << 10, 'x');
    then[0].resize(8 * MIB, 'y');
    const auto frame = [&](std::int64_t batch,
                           dstd::Span<const dstd::String> t) {
        const auto rows = static_cast<std::int64_t>(t.size());
        const dstd::Vector<std::int64_t> r(t.size(), batch);
        return test_types::frame(
            {"k", "r", "t"}, Series::flat_i64(k.data(), rows),
            Series::flat_i64(r.data(), rows), Series::strings(t));
    };
    const DataFrame many = frame(0, first), few = frame(1, then);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::ArgMax, "t", "t", 0.0, "r")};
    const SpillDir dir;
    const CapGuard guard(heap_base() + 1024 * MIB);
    if (!cap_holds()) return;
    auto op = group_op(many, aggs, 0, {}, 0);
    sink_rows(*op, many, 0, GROUPS);
    sink_rows(*op, few, 0, few.num_rows());
    // The order of the groups takes 9 MiB, and the text 8 MiB two times.
    for (const std::size_t room : {20 * MIB, 28 * MIB}) {
        CAPTURE(room);
        heap_base();
        const auto taken = leave_only(room);
        const std::size_t before = dftu_utils_test::live();
        dftu_utils_test::PeakSampler peak;
        const auto wrote = op->spill();
        CHECK(peak.stop() < before + room);
        CHECK(wrote.has_value() == (room == 28 * MIB));
    }
}

TEST_CASE("the order of a million groups counts beside a long blob") {
    const auto reg = make_udaf<LongBlob>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t GROUPS = 1'000'000;
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(GROUPS)), i(k.size());
    std::iota(k.begin(), k.end(), std::int64_t{0});
    i[77] = 5;
    const DataFrame in =
        test_types::frame({"k", "i"}, Series::flat_i64(k.data(), GROUPS),
                          Series::flat_i64(i.data(), GROUPS));
    const SpillDir dir;
    const CapGuard guard(heap_base() + 1024 * MIB);
    if (!cap_holds()) return;
    auto op =
        group_op(in, dstd::Vector<GroupAgg>{udaf_of(LongBlob::NAME)}, 0, {}, 0);
    sink_rows(*op, in, 0, GROUPS);
    constexpr std::size_t ENOUGH =
        (dftu_utils_test::VECTORS_DOUBLE ? 32 : 36) * MIB;
    for (const std::size_t room : {15 * MIB, ENOUGH}) {
        CAPTURE(room);
        heap_base();
        const auto taken = leave_only(room);
        const std::size_t before = dftu_utils_test::live();
        dftu_utils_test::PeakSampler peak;
        const auto wrote = op->spill();
        CHECK(peak.stop() < before + room);
        CHECK(wrote.has_value() == (room == ENOUGH));
    }
}

TEST_CASE("a split of UDAF states asks for each state one time") {
    const auto reg = make_udaf<KeepRows>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t ROWS = 4 * MIB / sizeof(std::int64_t);
    constexpr int SPILLS = 8;
    const SpillDir dir;
    // Two keys of one part, so that it can split.
    DataFrame in = hot_frame(2, ROWS / 2, 0);
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(ROWS), 0);
    k.back() = key_beside_zero();
    in.columns[0] = Series::flat_i64(k.data(), ROWS);
    const dstd::Vector<std::uint8_t> half(static_cast<std::size_t>(ROWS / 8),
                                          0x55);
    in.names.push_back(dstd::SharedString{dstd::String("h")});
    in.columns.push_back(
        Series::flat_f64(in.columns[3].data<double>(), ROWS, half.data()));
    // A state holds 6 MiB of values and 4 MiB of the UDAF.
    const dstd::Vector<GroupAgg> aggs{udaf_of(KeepRows::NAME),
                                      agg(Agg::Quantile, "y", "q", 0.5),
                                      agg(Agg::Quantile, "h", "h", 0.5)};
    const Threads backend(1);
    const Forced forced;
    ops::group_by_probe().max_depth = 1;
    const CapGuard guard(heap_base() + 1024 * MIB);
    if (!cap_holds()) return;
    auto op = group_op(in, aggs, 640 * MIB);
    for (int n = 0; n < SPILLS; ++n) {
        sink_rows(*op, in, 0, ROWS);
        REQUIRE(ok(op->spill()));
    }
    // It has the room to merge two states and no more.
    const Counts before;
    const Merged got = merge_with(*op, 262 * MIB);
    REQUIRE(got.parts.size() == 1);
    const DataFrame groups = by_key(got.parts[0]);
    const DataFrame want = by_key(eager(in, aggs));
    REQUIRE(groups.num_rows() == 2);
    for (const std::size_t g : {0, 1})
        CHECK(groups.columns[1].data<std::int64_t>()[g] ==
              SPILLS * want.columns[1].data<std::int64_t>()[g]);
    CHECK(before.since().written == SPILLS / 2);
    // Three copies of the UDAF bytes, and a slice of the values.
    CHECK(ops::group_by_probe().split_room.load() < (3 * 8 + 6) * MIB);
}

TEST_CASE("a UDAF state writes in the room of its copies") {
    const auto reg = make_udaf<KeepRows>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t ROWS = 32 * MIB / sizeof(std::int64_t);
    const DataFrame in = hot_frame(1, ROWS, 0);
    const SpillDir dir;
    const CapGuard guard(heap_base() + 512 * MIB);
    if (!cap_holds()) return;
    auto op = group_op(in, dstd::Vector<GroupAgg>{udaf_of(KeepRows::NAME)}, 0);
    sink_rows(*op, in, 0, ROWS);
    // A copy of the state, the bytes that the adapter makes and the blob.
    constexpr auto ROOM =
        static_cast<std::size_t>(dftu_utils_test::grown_room(ROWS)) *
        sizeof(std::int64_t) * 7 / 2;
    const auto taken = leave_only(ROOM);
    const std::size_t before = dftu_utils_test::live();
    dftu_utils_test::PeakSampler peak;
    CHECK(ok(op->spill()));
    CHECK(peak.stop() < before + ROOM);
}

TEST_CASE("an output with no room says the bytes that it asked") {
    const auto reg = make_udaf<KeepRows>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t ROWS = 16 * MIB / sizeof(std::int64_t);
    DataFrame in = hot_frame(1, ROWS, 0);
    dstd::Vector<std::uint8_t> few(static_cast<std::size_t>(ROWS / 8));
    few.front() = 1;
    in.names.push_back(dstd::SharedString{dstd::String("h")});
    in.columns.push_back(
        Series::flat_f64(in.columns[3].data<double>(), ROWS, few.data()));
    const Forced forced;
    const SpillDir dir;
    const CapGuard guard(heap_base() + 512 * MIB);
    if (!cap_holds()) return;
    for (const bool sorts : {false, true}) {
        CAPTURE(sorts);
        dstd::Vector<GroupAgg> aggs{udaf_of(KeepRows::NAME)};
        if (sorts) aggs.push_back(agg(Agg::Quantile, "h", "q", 0.5));
        ops::group_by_probe().max_depth = 0;
        auto op = group_op(in, aggs, 0);
        for (int n = 0; n < 2; ++n) {
            sink_rows(*op, in, 0, ROWS);
            REQUIRE(ok(op->spill()));
        }
        // The two states merge into 32 MiB, of which two copies have no room.
        // The sort takes the room of its share before that.
        const Merged got = merge_with(*op, (sorts ? 84 : 80) * MIB);
        REQUIRE(got.failed.has_value());
        CHECK(got.failed->is(dstd::Condition::OutOfMemory));
        const dstd::String text = got.failed->format();
        INFO("error: " << text.c_str());
        const std::size_t end = text.find(" bytes");
        REQUIRE(end != dstd::String::npos);
        const std::size_t at = text.find_last_not_of("0123456789", end - 1) + 1;
        CHECK(std::strtoull(text.c_str() + at, nullptr, 10) >= 64 * MIB);
    }
}

TEST_CASE("a UDAF state with no room for its write is an error") {
    const auto reg = make_udaf<KeepRows>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t ROWS = 32 * MIB / sizeof(std::int64_t);
    const dstd::Vector<std::int64_t> k(static_cast<std::size_t>(ROWS), 0);
    dstd::Vector<std::int64_t> i(k.size());
    std::iota(i.begin(), i.end(), std::int64_t{0});
    const DataFrame in =
        test_types::frame({"k", "i"}, Series::flat_i64(k.data(), ROWS),
                          Series::flat_i64(i.data(), ROWS));
    const SpillDir dir;
    const CapGuard guard(heap_base() + 512 * MIB);
    if (!cap_holds()) return;
    auto op =
        group_op(in, dstd::Vector<GroupAgg>{udaf_of(KeepRows::NAME)}, 0, {}, 0);
    sink_rows(*op, in, 0, ROWS);
    {
        const auto taken = leave_only(8 * MIB);
        const std::size_t before = dftu_utils_test::live();
        dftu_utils_test::PeakSampler peak;
        const auto wrote = op->spill();
        // It is refused before the state is copied.
        CHECK(peak.stop() < before + 8 * MIB);
        REQUIRE_FALSE(wrote.has_value());
        CHECK(wrote.error().condition() == dstd::Condition::OutOfMemory);
    }
    CHECK(ok(op->spill()));
    CHECK(ok(op->finish_next()).has_value());
}

TEST_CASE("a write asks for the texts and lists of one piece at a time") {
    constexpr std::int64_t ROWS = 200'000;
    constexpr std::int64_t GROUPS = 40'000;
    const DataFrame in = make_frame(ROWS, GROUPS);
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Quantile, "x", "q", 0.5),
                                      agg(Agg::First, "t", "f")};
    const DataFrame want = by_key(eager(in, aggs));
    const SpillDir dir;
    const CapGuard guard(heap_base() + 256 * MIB);
    if (!cap_holds()) return;
    auto op = group_op(in, aggs, 0);
    sink_rows(*op, in, 0, ROWS);
    {
        // The lists alone hold 40 bytes a group, and a write takes them twice.
        const auto taken = leave_only(2 * MIB);
        CHECK(ok(op->spill()));
    }
    dstd::Vector<DataFrame> parts;
    while (auto part = ok(op->finish_next())) parts.push_back(std::move(*part));
    check_parts(parts, want);
}

TEST_CASE("the groups of many small parts leave in few pieces") {
    const DataFrame in = make_frame(60'000, 30'000);
    const SpillDir dir;
    const auto spilled = [&] {
        auto op = group_op(in, exact_aggs(), 16 << 10);
        sink_rows(*op, in, 0, in.num_rows());
        CHECK(ok(op->spill()));
        return op;
    };
    // A pull of one group reads one part.
    std::size_t singles = 0;
    const auto one = spilled();
    while (ok(one->finish_next(1))) ++singles;
    const Merged got = merge_with(*spilled(), 64 * MIB);
    REQUIRE(!got.failed);
    dstd::Vector<const DataFrame*> parts;
    for (const DataFrame& part : got.parts) parts.push_back(&part);
    CHECK(4 * parts.size() < singles);
    check_same(by_key(ok(concat(parts, ConcatHow::Vertical))),
               by_key(eager(in, exact_aggs())));
}

TEST_CASE("a merge keeps to the room a hard cap leaves") {
    struct Shape {
        std::uint64_t budget, sort_bytes;
        int depth;
        std::size_t room;
        bool fits;
    };
    for (const Shape& s : {
             Shape{4 * MIB, MIB, 0, 2 * MIB, false},
             Shape{16 * MIB, MIB / 4, 0, 4 * MIB, true},
             Shape{16 * MIB, MIB / 4, 3, 4 * MIB, true},
         }) {
        CAPTURE(s.budget);
        CAPTURE(s.depth);
        const Threads pool(1);
        const Forced forced;
        ops::group_by_probe().max_depth = s.depth;
        ops::group_by_probe().sort_bytes = s.sort_bytes;
        const DataFrame in = hot_frame(1, MIB, 0);
        const DataFrame want = eager(in, median_aggs());
        const SpillDir dir;
        const CapGuard guard(heap_base() + 256 * MIB);
        if (!cap_holds()) return;
        auto op = group_op(in, median_aggs(), s.budget);
        sink_rows(*op, in, 0, in.num_rows());
        CHECK(ok(op->spill()));
        const Counts before;
        const Merged got = merge_with(*op, s.room);
        CHECK(got.failed.has_value() == !s.fits);
        // A split also uses what the cap keeps back.
        if (s.depth == 0) CHECK(got.held <= s.room);
        if (got.failed) {
            CHECK(got.failed->is(dstd::Condition::OutOfMemory));
            continue;
        }
        CHECK(before.since().sorted == 1);
        REQUIRE(got.parts.size() == 1);
        check_same(got.parts[0], want);
    }
}

TEST_CASE("the memory of a sort counts, held or still to come") {
    auto reg = make_udaf<RoomTaker>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t PIECE = 64 << 10;
    constexpr std::uint64_t SHARE = 2 * MIB;
    dstd::Vector<GroupAgg> aggs = median_aggs();
    aggs.push_back(agg(Agg::Udaf, "i", "n"));
    aggs.back().fn = RoomTaker::NAME;
    const Threads pool(1);
    const Forced forced;
    ops::group_by_probe().max_depth = 0;
    ops::group_by_probe().sort_bytes = SHARE;
    const DataFrame in = hot_frame(1, 12 * PIECE, 0);
    const DataFrame want = by_key(eager(in, aggs));
    const SpillDir dir;
    auto op = group_op(in, aggs, MIB);
    for (std::int64_t at = 0; at < in.num_rows(); at += PIECE) {
        sink_rows(*op, in, at, PIECE);
        static_cast<void>(ok(op->spill()));
    }
    const Counts before;
    int seen = 0;
    std::uint64_t least = std::numeric_limits<std::uint64_t>::max();
    g_on_combine = [&] {
        if (before.since().sorted == 0) return;
        ++seen;
        least = std::min(least, op->held_bytes() + op->write_work());
    };
    dstd::Vector<DataFrame> parts;
    while (auto part = ok(op->finish_next())) parts.push_back(std::move(*part));
    g_on_combine = {};
    CHECK(before.since().sorted == 1);
    CHECK(seen > 4);
    // Its buffer, and its readers after that.
    CHECK(least >= 2 * SHARE);
    check_parts(parts, want);
}

TEST_CASE("a merge whose room goes to others sorts the values on disk") {
    auto reg = make_udaf<RoomTaker>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t K = 1 << 10;
    dstd::Vector<GroupAgg> aggs = median_aggs();
    aggs.push_back(agg(Agg::Udaf, "i", "n"));
    aggs.back().fn = RoomTaker::NAME;
    struct Shape {
        std::int64_t keys, each;
        // The rows before the first of the two spills, and the rows of one
        // group with which the room goes: with no pass, it goes as the output
        // asks for it.
        std::int64_t first, at_rows;
        int passes;
        std::uint64_t sort_bytes;
        std::size_t room;
    };
    for (const Shape& s : {
             // The next blob cannot be read.
             Shape{1, 80 * K, 32 * K, 32 * K + 1, 1, 9 * MIB / 32,
                   29 * MIB / 16},
             // The same, and the part splits.
             Shape{2 * K, 2 * K, 1792 * K, 897, 1, MIB, 64 * MIB},
             // The merged group cannot be made into the output.
             Shape{1, 64 * K, 40 * K, -1, 0, MIB / 4, 8 * MIB},
             // The sort has its share by then.
             Shape{1, 96 * K, 64 * K, 96 * K, 1, MIB / 2, 5 * MIB / 2},
         }) {
        CAPTURE(s.first);
        const bool split = s.keys > 1;
        const Threads pool(1);
        const Forced forced;
        ops::group_by_probe().max_depth = split ? 1 : 0;
        ops::group_by_probe().sort_bytes = s.sort_bytes;
        const DataFrame in = hot_frame(s.keys, s.each, 0);
        const DataFrame want = by_key(eager(in, aggs));
        const SpillDir dir;
        const CapGuard guard(heap_base() + 256 * MIB);
        if (!cap_holds()) return;
        // The folds of a few groups do not write, so that each spill has its
        // rows. A split needs blobs that are read after a merge.
        auto op = group_op(in, aggs, split ? MIB / 8 : 4 * MIB, {},
                           memory::NO_SPILL_BUDGET);
        const auto feed = [&](std::int64_t at, std::int64_t end) {
            for (; at < end; at += 64 * K)
                sink_rows(*op, in, at, std::min(64 * K, end - at));
            CHECK(ok(op->spill()));
        };
        feed(0, s.first);
        feed(s.first, in.num_rows());
        g_at_rows = s.at_rows;
        g_passes = s.passes;
        ops::group_by_probe().refused_outputs = s.passes == 0 ? 1 : 0;
        const Counts before;
        const Merged got = merge_with(*op, s.room);
        g_taken.clear();
        CHECK(g_passes <= 0);
        REQUIRE_FALSE(got.failed.has_value());
        CHECK(before.since().sorted == (split ? 0 : 1));
        CHECK((before.since().written > 0) == split);
        check_parts(got.parts, want);
    }
}

TEST_CASE("large and small groups of one part give the answers in memory") {
    auto reg = make_udaf<OneThreadSum>();
    REQUIRE(reg.has_value());
    const DataFrame in = hot_frame(2, 200'000, 2000);
    const DataFrame want = by_key(eager(in, hot_aggs()));
    const SpillDir dir;
    for (const std::size_t threads : {std::size_t{1}, thread_counts().back()})
        for (const int depth : {0, 1, 3}) {
            CAPTURE(threads);
            CAPTURE(depth);
            const Threads pool(threads);
            const Forced forced;
            ops::group_by_probe().max_depth = depth;
            ops::group_by_probe().sort_bytes = 256 << 10;
            const Counts before;
            check_same(collected_in(in, hot_aggs(), MIB), want);
            const Counts did = before.since();
            // The state leaves before a group is longer than a piece, so only
            // the split of a part meets such a group.
            if (depth > 0) CHECK(did.sliced > 2);
            CHECK(did.sorted == 2);
            CHECK(did.sort_runs > 2);
            CHECK(dir.empty());
        }
}

TEST_CASE("NaN and null keys that meet JSON are one group on disk too") {
    constexpr std::int64_t N = 4096;
    // NaN and null, which are both null in JSON.
    dstd::Vector<double> k, x;
    const dstd::Vector<std::uint8_t> even(2 * N / 8, 0x55);
    dstd::Vector<std::int64_t> pairs, each;
    for (std::int64_t i = 0; i < 2 * N; ++i) {
        k.push_back(std::numeric_limits<double>::quiet_NaN());
        pairs.push_back(i / 2);
        each.push_back(i);
        x.push_back(static_cast<double>(i));
    }
    const dstd::Vector<dstd::String> names{"k", "k2", "x"};
    const DataFrame reals =
        test_types::frame(names, Series::flat_f64(k.data(), 2 * N, even.data()),
                          Series::flat_i64(pairs.data(), 2 * N),
                          Series::flat_f64(x.data(), 2 * N));
    const dstd::Vector<dstd::StringView> cells(N, "[1]");
    const DataFrame texts = test_types::frame(
        names, Series::strings(cells).as_json(),
        Series::flat_i64(each.data(), N), Series::flat_f64(x.data(), N));
    const Threads pool(1);
    const Forced forced;
    ops::group_by_probe().max_depth = 0;
    ops::group_by_probe().sort_bytes = 4096;
    const SpillDir dir;
    const auto rows_of = [&](bool spills) {
        ops::GroupBySpec spec;
        spec.columns = names;
        spec.keys = {"k", "k2"};
        spec.aggs = {agg(Agg::Quantile, "x", "q", 0.5)};
        auto op = ok(ops::GroupByOp::bind(std::move(spec), 1));
        sink_rows(*op, reals, 0, 2 * N);
        if (spills) CHECK(ok(op->spill()));
        sink_rows(*op, texts, 0, N);
        if (spills) CHECK(ok(op->spill()));
        dstd::Vector<dstd::String> rows;
        while (const auto part = ok(op->finish_next())) {
            const Series& key = part->column("k");
            for (std::int64_t i = 0; i < part->num_rows(); ++i)
                rows.push_back(dstd::fmt<"{} {} {}">(
                    key.is_null(i) ? dstd::StringView("null")
                                   : key.string_at(i),
                    part->column("k2").data<std::int64_t>()[i],
                    part->column("q").data<double>()[i]));
        }
        std::sort(rows.begin(), rows.end());
        return rows;
    };
    const dstd::Vector<dstd::String> want = rows_of(false);
    CHECK(want.size() == 2 * N);
    CHECK(rows_of(true) == want);
}

TEST_CASE("groups that fit and groups with no exact quantile are not sorted") {
    const DataFrame small = make_frame(60'000, 300);
    const DataFrame large = hot_frame(1, 300'000, 100);
    const dstd::Vector<GroupAgg> medians{agg(Agg::Quantile, "x", "q", 0.5)};
    const dstd::Vector<GroupAgg> sums{agg(Agg::Sum, "y", "s"),
                                      agg(Agg::Pct, "y", "q", 0.5)};
    for (const bool fits : {true, false}) {
        CAPTURE(fits);
        const DataFrame& in = fits ? small : large;
        const dstd::Vector<GroupAgg>& aggs = fits ? medians : sums;
        const Forced forced;
        ops::group_by_probe().spill_at = GroupByProbe::EVERY;
        const Counts before;
        check_same(collected_in(in, aggs, 2 * MIB), by_key(eager(in, aggs)));
        const Counts did = before.since();
        CHECK(did.written > 0);
        CHECK(did.sliced == 0);
        CHECK(did.sorted == 0);
    }
}

TEST_CASE("too many sorted runs are an out-of-memory error") {
    const DataFrame in = hot_frame(1, 200'000, 10);
    const SpillDir dir;
    const Forced forced;
    ops::group_by_probe().max_depth = 0;
    ops::group_by_probe().sort_bytes = 4096;
    const auto got = collected(
        scan(in, {4096}).group_by(by_k(), median_aggs()).memory_budget(MIB),
        4096);
    dftu_utils_test::expect_condition(got, dstd::Condition::OutOfMemory);
    CHECK(dstd::StringView(got.error().c_str()).find("sorted runs") !=
          dstd::StringView::npos);
    CHECK(dir.empty());
}

TEST_CASE("a large group whose disk fails is an error and leaves no file") {
    const dftu_utils_test::KeptSpillNames names;
    constexpr std::int64_t ROWS = 200'000;
    const DataFrame in = hot_frame(1, ROWS, 0);
    const LazyFrame plan =
        scan(in, {4096}).group_by(by_k(), median_aggs()).memory_budget(MIB);
    const DataFrame want = by_key(eager(in, median_aggs()));
    const SpillDir dir;
    const Forced forced;
    ops::group_by_probe().max_depth = 0;
    ops::group_by_probe().sort_bytes = 64 << 10;
    const auto expect_failed = [&](const dstd::Result<DataFrame>& got,
                                   common::ErrorCode code) {
        dftu_utils_test::expect_error(got, code);
        CHECK(dstd::StringView(got.error().c_str())
                  .find("cannot write a file in") != dstd::StringView::npos);
        CHECK(dir.empty());
    };
    const auto limited = [&](std::int64_t bytes) {
        const dftu_utils_test::SmallFiles guard(
            static_cast<std::uint64_t>(bytes));
        return collected(plan, 4096);
    };
    {
        // A piece does not fit the limit, and the first write that fails ends
        // the run.
        const Counts before;
        expect_failed(limited(4096), dftu_utils_test::PAST_LIMIT_CODE);
        const Counts did = before.since();
        CHECK(did.written == 1);
        CHECK(did.sorted == 0);
    }
#ifndef _WIN32  // no limit of the size of a file there
    {
        // The file of the parts fits, and the sorted runs, of 16 bytes for each
        // value, go to more than one file.
        const Counts before;
        const DataFrame got = ok(limited(12 * ROWS));
        CHECK(before.since().sorted == 1);
        check_same(by_key(got), want);
        CHECK(dir.empty());
    }
#endif
    {
        dftu_utils_test::SpillFolders folders;
        folders.first.room = 12 * ROWS;
        folders.first.error = EIO;
        const Counts before;
        expect_failed(collected(plan, 4096), common::ErrorCode::Io);
        CHECK(before.since().sorted == 1);
        CHECK(folders.first.refused == 1);
        CHECK(folders.second.writes == 0);
        CHECK(dftu_utils_test::list_dir(folders.first.path).empty());
    }
    // The small groups fill pieces, so the first one leaves large groups on
    // disk.
    const DataFrame many = hot_frame(2, ROWS, 40'000);
    const LazyFrame pieces =
        scan(many, {4096}).group_by(by_k(), median_aggs()).memory_budget(MIB);
    for (const bool cut : {false, true}) {
        CAPTURE(cut);
        const Counts before;
        auto opened = ok(pieces.open_cursor());
        const MorselResult first =
            default_runtime().submit(opened->next(4096)).get();
        REQUIRE(first.has_value());
        REQUIRE(first->has_value());
        CHECK(!dir.empty());
        CHECK(before.since().sorted == 0);
        if (cut) {
            // The end is missed after the values pass the budget.
            truncate_files(dir, 15);
            dstd::Optional<dstd::Error> failed;
            for (bool more = true; more;) {
                MorselResult next =
                    default_runtime().submit(opened->next(4096)).get();
                if (!next) failed = next.error();
                more = next.has_value() && next->has_value();
            }
            REQUIRE(failed.has_value());
            CHECK(common::errorcode_of(*failed) == common::ErrorCode::Io);
        }
        opened.reset();
        CHECK(dir.empty());
    }
    check_same(by_key(ok(collected(plan, 4096))), want);
}

namespace {

// `num_rows` texts of `value_count` values: short and long ones, an empty one
// and nulls.
test_types::Cells make_text_cells(std::int64_t num_rows,
                                  std::int64_t value_count) {
    test_types::Cells out;
    for (std::int64_t r = 0; r < num_rows; ++r) {
        const std::int64_t v = (r * 7919 + r / 5) % value_count;
        if (v % 23 == 3)
            out.emplace_back(dstd::nullopt);
        else if (v == 4)
            out.emplace_back("");
        else
            out.emplace_back(v % 2 ? dstd::fmt<"t{}">(v)
                                   : dstd::fmt<"a text past 12 bytes {}">(v));
    }
    return out;
}

// The cells of each column as text, so that layouts and widths compare. Both
// frames have each key once.
void check_cells(const DataFrame& got, const DataFrame& want) {
    REQUIRE(got.num_rows() == want.num_rows());
    REQUIRE(got.columns.size() == want.columns.size());
    const auto keys = cell_texts(got.columns[0]);
    const auto want_keys = cell_texts(want.columns[0]);
    dstd::Vector<std::size_t> at, want_at;
    for (std::size_t r = 0; r < keys.size(); ++r) {
        at.push_back(r);
        want_at.push_back(r);
    }
    std::sort(at.begin(), at.end(),
              [&](std::size_t a, std::size_t b) { return keys[a] < keys[b]; });
    std::sort(want_at.begin(), want_at.end(),
              [&](std::size_t a, std::size_t b) {
                  return want_keys[a] < want_keys[b];
              });
    for (std::size_t c = 0; c < want.columns.size(); ++c) {
        const auto a = cell_texts(got.columns[c]);
        const auto b = cell_texts(want.columns[c]);
        std::int64_t wrong_count = 0;
        for (std::size_t r = 0; r < at.size(); ++r)
            wrong_count += a[at[r]] != b[want_at[r]];
        CAPTURE(want.names[c]);
        CHECK(wrong_count == 0);
    }
}

}  // namespace

TEST_CASE("text of each layout spills to the groups of its plain rows") {
    constexpr std::int64_t NUM_ROWS = 1200;
    constexpr std::int64_t MORSEL_ROW_COUNT = 200;
    DataFrame plain = make_frame(NUM_ROWS, 150);
    plain.columns[0] = test_types::make_string(make_text_cells(NUM_ROWS, 150));
    plain.columns[4] = test_types::make_string(make_text_cells(NUM_ROWS, 400));
    dstd::Vector<GroupAgg> aggs = exact_aggs();
    aggs.push_back(agg(Agg::ArgMin, "t", "argmin", 0.0, "i"));
    aggs.push_back(agg(Agg::CountValid, "t", "texts"));
    aggs.push_back(agg(Agg::Distinct, "t", "distinct"));
    const DataFrame want = eager(plain, aggs);
    const SpillDir dir;
    for (const test_types::TextLayout& layout : test_types::TEXT_LAYOUTS)
        for (const dstd::Vector<dstd::StringView>& columns :
             {dstd::Vector<dstd::StringView>{"k"},
              dstd::Vector<dstd::StringView>{"t"},
              dstd::Vector<dstd::StringView>{"k", "t"}}) {
            INFO("layout ", dstd::String(layout.name));
            CAPTURE(columns.back());
            CAPTURE(columns[0]);
            const DataFrame in =
                test_types::make_frame_with_texts(plain, columns, layout.make);
            check_cells(eager(in, aggs), want);
            const LazyFrame plan =
                scan(in, {MORSEL_ROW_COUNT}).group_by(by_k(), aggs);
            {
                const Counts before;
                check_cells(ok(collected(plan.memory_budget(16 << 10),
                                         MORSEL_ROW_COUNT)),
                            want);
                CHECK(before.since().written > 0);
            }
            const std::size_t cap = cap_with(1024 * MIB);
            const Forced forced;
            ops::group_by_probe().spill_at = GroupByProbe::EVERY;
            ops::group_by_probe().refuse_at = 0;
            ops::group_by_probe().refusals = 1;
            const CapGuard guard(cap);
            const Counts before;
            check_cells(ok(collected(plan, MORSEL_ROW_COUNT)), want);
            CHECK(before.since().written > 0);
            // The refused fold went on with a part of a morsel.
            if (cap_holds()) CHECK(before.since().splits > 0);
            CHECK(dir.empty());
        }
}

TEST_CASE("a large group with text of each layout is sorted on disk") {
    constexpr std::int64_t HOT_ROW_COUNT = 200'000;
    DataFrame plain = hot_frame(1, HOT_ROW_COUNT, 40);
    test_types::Cells keys;
    for (const std::int64_t k : test_types::ints(plain.columns[0]))
        keys.push_back(k == 7  ? test_types::S{}
                       : k % 2 ? dstd::fmt<"k{}">(k)
                               : dstd::fmt<"a key past 12 bytes {}">(k));
    plain.columns[0] = test_types::make_string(keys);
    plain.columns[1] =
        test_types::make_string(make_text_cells(plain.num_rows(), 97));
    dstd::Vector<GroupAgg> aggs = median_aggs();
    aggs.push_back(agg(Agg::First, "i", "first"));
    aggs.push_back(agg(Agg::Last, "i", "last"));
    aggs.push_back(agg(Agg::ArgMax, "i", "argmax", 0.0, "y"));
    aggs.push_back(agg(Agg::Distinct, "i", "distinct"));
    const DataFrame want = eager(plain, aggs);
    const SpillDir dir;
    const auto check = [&](const LazyFrame& plan) {
        const Counts before;
        check_cells(ok(collected(plan, 4096)), want);
        const Counts did = before.since();
        CHECK(did.sorted == 1);
        CHECK(did.sort_runs > 1);
        CHECK(did.sliced > 0);
        CHECK(dir.empty());
    };
    for (const test_types::TextLayout& layout : test_types::TEXT_LAYOUTS) {
        INFO("layout ", dstd::String(layout.name));
        const Forced forced;
        // The split of the part writes the group in slices.
        ops::group_by_probe().max_depth = 1;
        ops::group_by_probe().sort_bytes = 64 << 10;
        const dstd::StringView columns[] = {"k", "i"};
        const LazyFrame plan =
            scan(test_types::make_frame_with_texts(plain, columns, layout.make),
                 {4096})
                .group_by(by_k(), aggs);
        check(plan.memory_budget(MIB));
        const CapGuard guard(cap_with(1024 * MIB));
        check(plan.memory_budget(MIB));
    }
}

TEST_CASE("a one-byte group-by leaves no empty files between pulls") {
    const dftu_utils_test::KeptSpillNames names;
    const std::int64_t keys[] = {0, 1, 2, 3};
    const DataFrame in = keys_only(keys, 1.0);
    const dstd::Vector<GroupAgg> sums{agg(Agg::Sum, "v", "s")};
    const SpillDir dir;
    auto op = group_op(in, sums, 1);
    sink_rows(*op, in, 0, in.num_rows());
    REQUIRE(ok(op->spill()));
    dstd::Vector<DataFrame> parts;
    while (auto part = ok(op->finish_next(1))) {
        parts.push_back(std::move(*part));
        std::size_t empty_count = 0;
        for (const auto& e : dftu_utils_test::walk_dir(dir.dir.path()))
            if (e.kind == dstd::fs::FileKind::File && e.size == 0)
                ++empty_count;
        CHECK(empty_count == 0);
    }
    REQUIRE(parts.size() > 1);
    check_parts(parts, eager(in, sums));
    op.reset();
    CHECK(dir.empty());
}

TEST_CASE(
    "integer means return an error when the budget cannot hold the output") {
    constexpr std::int64_t GROUPS = 100'000;
    dstd::Vector<std::int64_t> rows(2 * GROUPS);
    for (std::int64_t i = 0; i < 2 * GROUPS; ++i)
        rows[static_cast<std::size_t>(i)] = i % GROUPS;
    const Series key = Series::flat_i64(rows.data(), 2 * GROUPS);
    const Series* values[] = {&key};
    const auto run = [&] {
        return group_agg(key, values, {AggSpec{AggOp::Mean, 0, "m"}}, "k");
    };
    const CapGuard guard(cap_with(256 * MIB));
    Threads pool(1);
    REQUIRE(ok(run()).num_rows() == GROUPS);
    // The input has twice as many rows. A pass over the groups sees a
    // budget one byte short of the keys and their means.
    const auto bytes = GROUPS * (sizeof(std::int64_t) + sizeof(double));
    pool.on_pass = [&](std::int64_t n) {
        if (n == GROUPS)
            memory::configure(
                CapGuard::with(memory::explicit_hard_cap(), bytes - 1));
    };
    const auto got = run();
    REQUIRE(memory::config().budget == bytes - 1);
    dftu_utils_test::expect_condition(got, dstd::Condition::OutOfMemory);
}

TEST_CASE("group-by needs room for the median copy and histogram bins") {
    constexpr std::int64_t GROUPS = 1024;
    constexpr std::int64_t ROWS = 192 * GROUPS;
    dstd::Vector<std::int64_t> keys(ROWS);
    dstd::Vector<double> data(ROWS);
    for (std::size_t i = 0; i < data.size(); ++i) {
        keys[i] = i % GROUPS;
        data[i] = 16 + static_cast<double>((i / GROUPS) % 32);
    }
    const Series value = Series::flat_f64(data.data(), ROWS);
    const Series* values[] = {&value};
    const CapGuard guard(cap_with(512 * MIB));
    Threads pool(1);
    for (const auto op : {AggOp::Quantile, AggOp::Hist}) {
        CAPTURE(op);
        const bool is_hist = op == AggOp::Hist;
        const dstd::Vector<std::uint8_t> bits(ROWS / 8, 0);
        const Series key = is_hist
                               ? Series::flat_i64(keys.data(), ROWS)
                               : Series::flat(TypeId::Bool, bits.data(), ROWS);
        const auto run = [&] {
            return group_agg(key, values, {AggSpec{op, 0, "v", 0.5}}, "k");
        };
        const auto out = ok(run());
        REQUIRE(out.num_rows() == (is_hist ? GROUPS : 1));
        if (is_hist)
            REQUIRE(out.columns[1].child(0).length() == GROUPS * 32);
        else
            REQUIRE(out.columns[1].data<double>()[0] == 31.5);
        const auto before = agg_lane_starts();
        const auto config = memory::config();
        const std::size_t budget = MIB;
        pool.on_pass = [&](std::int64_t) {
            if (agg_lane_starts() > before)
                memory::configure(CapGuard::with(config.hard_cap, budget));
        };
        const auto got = run();
        pool.on_pass = nullptr;
        REQUIRE(memory::config().budget == budget);
        memory::configure(config);
        CHECK_FALSE(got.has_value());
        if (!got) CHECK(got.error().is(dstd::Condition::OutOfMemory));
    }
}

TEST_CASE("the median of a large group needs room for one copy of it") {
    constexpr std::int64_t ROWS = std::int64_t{1} << 20;
    dstd::Vector<double> data(ROWS);
    std::iota(data.begin(), data.end(), 0.0);
    const dstd::Vector<std::uint8_t> bits(ROWS / 8, 0);
    const Series key = Series::flat(TypeId::Bool, bits.data(), ROWS);
    const Series value = Series::flat_f64(data.data(), ROWS);
    const Series* values[] = {&value};
    const CapGuard guard(cap_with(512 * MIB));
    Threads pool(1);
    const auto before = agg_lane_starts();
    const std::size_t budget = 20 * MIB;
    pool.on_pass = [&](std::int64_t) {
        if (agg_lane_starts() > before)
            memory::configure(
                CapGuard::with(memory::explicit_hard_cap(), budget));
    };
    const auto got = ok(
        group_agg(key, values, {AggSpec{AggOp::Quantile, 0, "v", 0.5}}, "k"));
    REQUIRE(memory::config().budget == budget);
    REQUIRE(got.num_rows() == 1);
    CHECK(got.columns[1].data<double>()[0] == 524287.5);
}

TEST_CASE("a LargeString group key fits with one copy of its text") {
    constexpr std::int64_t GROUPS = 80'000;
    dstd::Vector<dstd::String> rows;
    for (std::int64_t i = 0; i < 2 * GROUPS; ++i) {
        rows.push_back(dstd::fmt<"{}">(i % GROUPS));
        rows.back().resize(192, 'x');
    }
    const Series key = Series::strings(rows).cast(TypeId::LargeString);
    const CapGuard guard(cap_with(512 * MIB));
    Threads pool(1);
    pool.on_pass = [&](std::int64_t n) {
        if (n == GROUPS)
            memory::configure(
                CapGuard::with(memory::explicit_hard_cap(), 20 * MIB));
    };
    const auto got = group_agg(key, {}, {AggSpec{AggOp::Count, -1, "n"}}, "k");
    REQUIRE(memory::config().budget == 20 * MIB);
    REQUIRE(got.has_value());
    REQUIRE(got->num_rows() == GROUPS);
    CHECK(got->columns[0].type() == TypeId::LargeString);
    CHECK(got->columns[0].string_at(GROUPS - 1) == rows.back());
    CHECK(got->columns[1].data<std::int64_t>()[GROUPS - 1] == 2);
}

namespace {
struct WideSum : OneThreadSum {
    static constexpr const char* NAME = "group_op_wide_sum";
    static constexpr UdafFlag FLAGS = UdafFlag::ParallelSafe;
    static dstd::Result<dstd::UniquePtr<WideSum>> bind(UdfBind& bind) {
        bind.result(TypeId::String);
        return dstd::make_unique<WideSum>();
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        dstd::Vector<std::int32_t> offsets{0};
        dstd::String text;
        for (std::uint64_t i = 0; i < states.size(); ++i) {
            text.append(96, 'x');
            dstd::fmt_append<"{}">(text, states[i]->total);
            offsets.push_back(static_cast<std::int32_t>(text.size()));
        }
        return Column::from_strings(std::move(offsets), std::move(text));
    }
};
}  // namespace

TEST_CASE("partitioned group-by admits the work to finish its columns") {
    constexpr std::int64_t GROUPS = 288'000;
    constexpr std::int64_t ROWS = 300'000;
    dstd::Vector<std::int64_t> rows(ROWS);
    for (std::size_t i = 0; i < rows.size(); ++i) rows[i] = i % GROUPS;
    const Series key = Series::flat_i64(rows.data(), ROWS);
    const Series* values[] = {&key, &key};
    const CapGuard guard(cap_with(512 * MIB));
    Threads pool(1);
    auto reg = make_udaf<WideSum>();
    REQUIRE(reg.has_value());
    dstd::Optional<dftu_utils_test::ScopedEnv> stitch;
    dstd::Vector<AggSpec> specs;
    std::size_t budget = 0;
    SUBCASE("first rows and the parallel sort") {
        stitch.emplace("DFTRACER_UTILS_GROUPBY_STITCH", "1");
        specs.push_back({AggOp::Count, -1, "n"});
        budget = 20 * MIB;
    }
    SUBCASE("a UDAF that returns text") {
        specs.push_back({AggOp::Udaf, 0, "s"});
        specs.back().fn = WideSum::NAME;
        // Two copies of the states and the sort of the groups ask 56 MiB, the
        // other cells 9 MiB more.
        budget = 60 * MIB;
    }
    SUBCASE("the value copy in the second batch") {
        specs = {{AggOp::Skew, 0, "s"}, {AggOp::Mean, 1, "m"}};
        budget = 5 * MIB;
    }
    const auto run = [&] { return group_agg(key, values, specs, "k"); };
    const auto out = ok(run());
    REQUIRE(out.num_rows() == GROUPS);
    if (specs[0].op == AggOp::Udaf)
        REQUIRE(out.columns[1].string_at(0).size() == 97);
    const auto before = agg_in_place_finalizes();
    pool.on_pass = [&](std::int64_t n) {
        // The five input chunks fold together. The second batch sorts the
        // groups again.
        if (specs.size() == 1
                ? n == 5
                : n == GROUPS && agg_in_place_finalizes() > before)
            memory::configure(
                CapGuard::with(memory::explicit_hard_cap(), budget));
    };
    const auto got = run();
    REQUIRE(memory::config().budget == budget);
    dftu_utils_test::expect_condition(got, dstd::Condition::OutOfMemory);
}

TEST_CASE("small positive sketches stay in memory under a hard cap") {
    const dstd::Vector<GroupAgg> aggs{agg(Agg::Pct, "x", "q", 0.5)};
    for (std::int64_t groups : {2000, 10000}) {
        CAPTURE(groups);
        const auto rows = 3 * groups;
        dstd::Vector<std::int64_t> k(rows);
        dstd::Vector<double> x(rows);
        for (std::int64_t i = 0; i < rows; ++i) {
            k[i] = i % groups;
            x[i] = static_cast<double>(1 + i / groups);
        }
        const DataFrame in =
            test_types::frame({"k", "x"}, Series::flat_i64(k.data(), rows),
                              Series::flat_f64(x.data(), rows));
        {
            const CapGuard guard(heap_base() +
                                 (groups == 2000 ? 64 : 256) * MIB);
            const Counts before;
            const auto out =
                collected(scan(in, {groups}).group_by(by_k(), aggs), groups);
            REQUIRE(out);
            CHECK(out->num_rows() == groups);
            CHECK(before.since().written == 0);
        }
        {
            const CapGuard guard(heap_base() +
                                 (groups == 2000 ? 64 : 256) * MIB);
            const Counts before;
            const auto plan = scan(in, {256, rows}).group_by(by_k(), aggs);
            const auto out = default_runtime().submit(plan.collect()).get();
            REQUIRE(out);
            CHECK(out->num_rows() == groups);
            CHECK(before.since().written == 0);
        }
        const CapGuard guard(cap_with(24 * MIB));
        const bool old = ops::group_by_probe().no_disk.exchange(true);
        const auto out = in.group_by(by_k(), aggs);
        ops::group_by_probe().no_disk = old;
        INFO((out ? dstd::String() : out.error().format()));
        CHECK(out.has_value());
        if (out) CHECK(out->num_rows() == groups);
    }
}
