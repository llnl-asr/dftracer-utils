// SPDX-License-Identifier: MIT
// A streamed collect past its memory budget keeps the later parts in a mapped,
// unlinked spill file, and every spill file goes to DFTRACER_UTILS_SPILL_DIR.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/builders_types.h>
#include <dataframe/frame_values.h>
#include <dataframe/heap_room.h>
#include <dataframe/ints_series.h>
#include <dataframe/nested_cells.h>
#include <dataframe/selection_over.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <scoped_env.h>
#include <stdlib.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <cstdint>
#include <utility>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;

namespace {

constexpr std::int64_t N = 3000;
constexpr std::int64_t MORSEL = 100;
constexpr const char* DIR_VAR = "DFTRACER_UTILS_SPILL_DIR";

DataFrame run(dftracer::utils::coro::CoroTask<dstd::Result<DataFrame>> t) {
    return dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(std::move(t)).get());
}

struct SpillDirVar {
    dstd::Path dir;
    dstd::Optional<dftu_utils_test::ScopedEnv> var;
    explicit SpillDirVar(dstd::StringView name) {
        dir =
            dstd::fs::temp_directory() / (dstd::fmt<"{}_{}">(name, ::getpid()));
        REQUIRE(dstd::fs::remove_all(dir).has_value());
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        var.emplace(DIR_VAR, dir);
    }
    ~SpillDirVar() { dstd::fs::remove_all(dir).discard(); }
    std::size_t entries() const {
        std::size_t n = 0;
        for (const auto& e : dftu_utils_test::list_dir(dir)) {
            (void)e;
            ++n;
        }
        return n;
    }
};

DataFrame make_frame() {
    dstd::Vector<std::int64_t> i64;
    dstd::Vector<double> f64;
    dstd::Vector<std::uint8_t> bits((N + 7) / 8, 0);
    dstd::Vector<std::uint8_t> valid((N + 7) / 8, 0);
    dstd::Vector<std::uint8_t> sv((N + 7) / 8, 0);
    dstd::Vector<dstd::String> text, json;
    dstd::Vector<std::int32_t> offs{0};
    dstd::Vector<std::int64_t> inner;
    for (std::int64_t i = 0; i < N; ++i) {
        i64.push_back(i * 37 - 100);
        f64.push_back(static_cast<double>(i) * 1.5);
        if (i % 3 != 1)
            bits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        if (i % 5 != 2)
            valid[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        if (i % 7 != 3) sv[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        text.push_back(i % 7 == 3 ? "" : dstd::fmt<"name-{}">(i % 11));
        json.push_back(dstd::fmt<"{\"k\":{}}">(i));
        inner.push_back(i);
        offs.push_back(static_cast<std::int32_t>(inner.size()));
    }
    dstd::Vector<dstd::StringView> tv(text.begin(), text.end());
    DataFrame df = test_types::frame(
        {"i", "f", "b", "s", "j", "l"},
        Series::flat_i64(i64.data(), N, valid.data()),
        Series::flat_f64(f64.data(), N),
        Series::flat(TypeId::Bool, bits.data(), N, valid.data()),
        Series::strings(tv, sv.data()), Series::strings(json).as_json(),
        Series::list(offs, Series::flat_i64(inner.data(), N)));
    return df;
}

// Two items a row, every seventh row null, over each type of column below it.
DataFrame make_nested_frame() {
    constexpr std::int64_t ITEMS = 2 * N;
    dstd::Vector<std::int32_t> off;
    dstd::Vector<std::int64_t> wide;
    dstd::Vector<std::int32_t> one;
    for (std::int64_t i = 0; i <= N; ++i) {
        off.push_back(static_cast<std::int32_t>(2 * i));
        wide.push_back(2 * i);
    }
    for (std::int64_t i = 0; i <= ITEMS; ++i)
        one.push_back(static_cast<std::int32_t>(i));
    dstd::Vector<std::int64_t> ints(static_cast<std::size_t>(ITEMS));
    dstd::Vector<dstd::String> text, few;
    dstd::Vector<std::uint8_t> valid(static_cast<std::size_t>(ITEMS / 8 + 1));
    for (std::int64_t i = 0; i < ITEMS; ++i) {
        ints[static_cast<std::size_t>(i)] = i;
        text.push_back(dstd::fmt<"item {} of a longer text">(i));
        few.push_back(dstd::fmt<"kind {}">(i % 5));
        if (i % 7 != 3)
            valid[static_cast<std::size_t>(i >> 3)] |=
                static_cast<std::uint8_t>(1u << (i & 7));
    }
    const auto nulls = [&](Series s) {
        return test_types::with_valid(std::move(s), valid);
    };
    const Series numbers = Series::flat_i64(ints.data(), ITEMS, valid.data());
    const Series bits =
        Series::flat(TypeId::Bool, valid.data(), ITEMS, valid.data());
    const Series texts = nulls(Series::strings(text));
    Series fixed = Series::list(off, numbers.share());
    fixed.handle()->type = TypeId::FixedSizeList;
    fixed.handle()->set_fixed_size(2);
    fixed.handle()->offsets = {};
    dstd::Vector<Series> fields;
    fields.push_back(numbers.slice(0, N));
    fields.push_back(bits.slice(0, N));
    fields.push_back(Series::list(off, texts.share()));
    return test_types::frame(
        {"ints", "bits", "texts", "deep", "kinds", "wide", "map", "fixed",
         "row"},
        nulls(Series::list(off, numbers.share())),
        nulls(Series::list(off, bits.share())),
        nulls(Series::list(off, texts.share())),
        nulls(Series::list(off, Series::list(one, texts.share()))),
        nulls(Series::list(off, Series::strings(few).dictionary_encode())),
        nulls(test_types::make_large_list(wide, texts.share())),
        nulls(test_types::map_of(off, numbers.share())),
        nulls(std::move(fixed)),
        nulls(Series::structs({"i", "b", "l"}, std::move(fields))));
}

void same_nested(const DataFrame& got, const DataFrame& want) {
    REQUIRE(got.names == want.names);
    for (std::size_t c = 0; c < want.columns.size(); ++c) {
        CAPTURE(want.names[c]);
        CHECK(got.columns[c].data_type() == want.columns[c].data_type());
        CHECK(got.columns[c].null_count() == want.columns[c].null_count());
        CHECK(test_types::nested_texts(got.columns[c]) ==
              test_types::nested_texts(want.columns[c]));
    }
}

LazyFrame lazy_of(const DataFrame& df, std::uint64_t budget) {
    DataFrame copy;
    copy.names = df.names;
    for (const Series& c : df.columns) copy.columns.push_back(c.share());
    return LazyFrame::scan(dstd::make_shared<InMemorySource>(std::move(copy)))
        .memory_budget(budget);
}

dstd::String cell(const Series& s, std::int64_t i) {
    if (s.is_null(i)) return "<null>";
    switch (s.type()) {
        case TypeId::Int64:
            return dstd::to_string(s.data<std::int64_t>()[i]);
        case TypeId::Float64:
            return dstd::to_string(s.data<double>()[i]);
        case TypeId::Bool:
            return ((s.data<std::uint8_t>()[i >> 3] >> (i & 7)) & 1) ? "T"
                                                                     : "F";
        default:
            return dstd::String(s.string_at(i));
    }
}

void same_columns(const DataFrame& got, const DataFrame& want,
                  std::size_t ncols) {
    REQUIRE(got.names == want.names);
    for (std::size_t c = 0; c < ncols; ++c) {
        CAPTURE(want.names[c]);
        const Series& g = got.columns[c];
        const Series& w = want.columns[c];
        REQUIRE(g.length() == w.length());
        CHECK(g.type() == w.type());
        CHECK(g.null_count() == w.null_count());
        CHECK(g.is_json() == w.is_json());
        const Series gm = g.materialize();
        const Series wm = w.materialize();
        for (std::int64_t i = 0; i < w.length(); ++i) {
            const bool text = g.type() == TypeId::String;
            if (cell(wm, i) != cell(gm, i) || g.is_null(i) != w.is_null(i) ||
                (text && g.string_at(i) != w.string_at(i))) {
                FAIL_CHECK("row " << i << ": " << cell(gm, i) << " vs "
                                  << cell(wm, i));
                break;
            }
        }
    }
}

}  // namespace

TEST_SUITE("collect spill") {
    TEST_CASE("a budget below the result gives the unbudgeted columns") {
        SpillDirVar var("dftu_cs_equal");
        const DataFrame df = make_frame();
        const DataFrame want =
            run(lazy_of(df, dftracer::utils::memory::NO_SPILL_BUDGET)
                    .collect(MORSEL));
        const DataFrame got = run(lazy_of(df, 1).collect(MORSEL));
        same_columns(got, want, 5);
        const Series& list = got.columns[5];
        CHECK(list.type() == TypeId::List);
        CHECK(list.length() == N);
        CHECK(var.entries() == 0);
    }

    TEST_CASE("spilled columns outlive the frame they came from") {
        SpillDirVar var("dftu_cs_outlive");
        const DataFrame df = make_frame();
        const DataFrame want =
            run(lazy_of(df, dftracer::utils::memory::NO_SPILL_BUDGET)
                    .collect(MORSEL));
        Series kept_i, kept_s;
        {
            DataFrame got = run(lazy_of(df, 1).collect(MORSEL));
            kept_i = got.columns[0].share();
            kept_s = got.columns[3].share();
        }
        const Series want_i = want.columns[0].materialize();
        const Series kept_flat = kept_i.materialize();
        for (std::int64_t i = 0; i < N; ++i) {
            REQUIRE(cell(kept_flat, i) == cell(want_i, i));
            REQUIRE(kept_s.string_at(i) == want.columns[3].string_at(i));
        }
        CHECK(var.entries() == 0);
    }

    TEST_CASE("nested columns past the budget are in the file") {
        SpillDirVar var("dftu_cs_nested");
        const DataFrame df = make_nested_frame();
        const DataFrame got = run(lazy_of(df, 1).collect(MORSEL));
        same_nested(got, df);
        for (std::size_t c = 0; c < got.columns.size(); ++c) {
            CAPTURE(got.names[c]);
            CHECK(test_types::is_in_file(*got.columns[c].handle()));
        }
        CHECK(var.entries() == 0);
    }

    TEST_CASE(
        "the last part of a collect keeps no items that it does not show") {
        // The last morsel is one empty list after a morsel with all items.
        constexpr std::int64_t ROWS = MORSEL + 1;
        constexpr std::int64_t ITEMS = MORSEL * 100;
        constexpr std::size_t SMALL = 16 << 10;
        dstd::Vector<std::int32_t> off;
        for (std::int64_t i = 0; i < ROWS; ++i)
            off.push_back(static_cast<std::int32_t>(i * 100));
        off.push_back(off.back());
        const dstd::Vector<std::int64_t> ints(static_cast<std::size_t>(ITEMS));
        const Series items = Series::flat_i64(ints.data(), ITEMS);
        dstd::Vector<std::int32_t> each(static_cast<std::size_t>(ITEMS) + 1);
        for (std::size_t i = 0; i < each.size(); ++i)
            each[i] = static_cast<std::int32_t>(i);
        DataFrame df = test_types::frame(
            {"flat", "deep"}, Series::list(off, items.share()),
            Series::list(off, Series::list(each, items.share())));
        const DataFrame got = run(lazy_of(df, 1).collect(MORSEL));
        same_nested(got, df);
        for (std::size_t c = 0; c < got.columns.size(); ++c) {
            CAPTURE(got.names[c]);
            CHECK(test_types::kept_block_bytes(*df.columns[c].handle()) >
                  4 * SMALL);
            CHECK(test_types::kept_block_bytes(*got.columns[c].handle()) <
                  SMALL);
        }
    }

    TEST_CASE("a second collect writes no nested values again") {
        const DataFrame df = make_nested_frame();
        const auto written = [] { return common::spill_bytes().written; };
        const std::uint64_t start = written();
        const DataFrame first = run(lazy_of(df, 1).collect(MORSEL));
        const std::uint64_t once = written() - start;
        REQUIRE(once > 0);
        const DataFrame second = run(lazy_of(first, 1).collect(MORSEL));
        // The morsels are the parts of the first result, as they are.
        CHECK(written() - start == once);
        same_nested(second, df);
        // Other morsels cut those parts, which takes new offsets and bitmaps.
        const DataFrame third = run(lazy_of(first, 1).collect(MORSEL / 2));
        CHECK(written() - start - once < once / 2);
        same_nested(third, df);
        for (const Series& c : third.columns)
            CHECK(test_types::is_in_file(*c.handle()));
    }

    TEST_CASE("the items of a list keep their file after the list is gone") {
        const DataFrame df = make_nested_frame();
        const auto live = [] { return common::spill_bytes().live; };
        const std::uint64_t before = live();
        {
            Series items;
            {
                const DataFrame got = run(lazy_of(df, 1).collect(MORSEL));
                items = got.columns[2].child(0);
            }
            REQUIRE(items.length() == 2 * N);
            CHECK(live() > before);
            CHECK(test_types::nested_texts(items) ==
                  test_types::nested_texts(df.columns[2].child(0)));
        }
        CHECK(live() == before);
    }

    TEST_CASE("memory::NO_SPILL_BUDGET never creates a spill file") {
        SpillDirVar var("dftu_cs_never");
        ::setenv(DIR_VAR, (var.dir / "missing" / "x").c_str(), 1);
        const DataFrame df = make_frame();
        const DataFrame got =
            run(lazy_of(df, dftracer::utils::memory::NO_SPILL_BUDGET)
                    .collect(MORSEL));
        CHECK(got.num_rows() == N);
        CHECK(!dstd::fs::exists(var.dir / "missing").value());
    }

    TEST_CASE("a small pivot with no budget needs no spill file") {
        SpillDirVar var("dftu_cs_pivot");
        const dstd::Path blocker = var.dir / "file";
        REQUIRE(dstd::fs::write_file(blocker, "x").has_value());
        const dstd::Path bad_path = blocker / "sub";
        const dftu_utils_test::ScopedEnv bad(DIR_VAR, bad_path);
        DataFrame df;
        for (const char* n : {"i", "o", "v"}) df.names.emplace_back(n);
        df.columns.push_back(::ints({0, 1}));
        df.columns.push_back(::ints({5, 5}));
        df.columns.push_back(::ints({7, 8}));
        const DataFrame got =
            run(lazy_of(df, dftracer::utils::memory::NO_SPILL_BUDGET)
                    .pivot("i", "o", "v")
                    .collect(MORSEL));
        CHECK(got.num_rows() == 2);
    }

    TEST_CASE("a spill file goes to the directory the variable names") {
        SpillDirVar var("dftu_cs_dir");
        {
            const auto writer = dftu_utils_test::ok(
                dftracer::utils::dataframe::spill::Writer::create());
            const dstd::Path run_path = writer.file()->place(0).part->path;
            CHECK(run_path.str().rfind(var.dir.str(), 0) == 0);
            CHECK(var.entries() == 1);
        }
        CHECK(var.entries() == 0);
    }

    TEST_CASE("an unusable directory fails naming it and the variable") {
        SpillDirVar var("dftu_cs_bad");
        const dstd::Path blocker = var.dir / "file";
        dstd::fs::write_file(dstd::PathView(blocker), "x").discard();
        const dstd::Path bad = blocker / "sub";
        ::setenv(DIR_VAR, bad.c_str(), 1);
        const DataFrame df = make_frame();
        const auto collected = dftracer::utils::default_runtime()
                                   .submit(lazy_of(df, 1).collect(MORSEL))
                                   .get();
        dftu_utils_test::expect_error(collected,
                                      dftracer::utils::common::ErrorCode::Io);
        const dstd::String collect_msg(collected.error().c_str());
        CHECK(collect_msg.find(bad.str()) != dstd::String::npos);
        CHECK(collect_msg.find(DIR_VAR) != dstd::String::npos);
        const auto made = dftracer::utils::dataframe::spill::Writer::create();
        dftu_utils_test::expect_error(made,
                                      dftracer::utils::common::ErrorCode::Io);
        const dstd::String dir_msg(made.error().c_str());
        CHECK(dir_msg.find(bad.str()) != dstd::String::npos);
        CHECK(dir_msg.find(DIR_VAR) != dstd::String::npos);
    }
}

TEST_CASE("a single oversized part and an eager sort need a spill file") {
    SpillDirVar var("dftu_cs_one");
    const dstd::Path blocker = var.dir / "file";
    REQUIRE(dstd::fs::write_file(blocker, "x").has_value());
    const dstd::Path bad_path = blocker / "sub";
    const dftu_utils_test::ScopedEnv bad(DIR_VAR, bad_path);
    const DataFrame df = make_frame();
    SUBCASE("one part") {
        const auto collected =
            default_runtime().submit(lazy_of(df, 1).collect(N)).get();
        dftu_utils_test::expect_error(collected, common::ErrorCode::Io);
    }
    SUBCASE("eager sort") {
        REQUIRE(df.sort_by("i"));
        const ConfigGuard limit(CapGuard::with(0, 64 * 1024));
        SUBCASE("one key") {
            dftu_utils_test::expect_error(df.sort_by("i"),
                                          common::ErrorCode::Io);
        }
        SUBCASE("several keys") {
            const dstd::String keys[] = {"i", "f"};
            dftu_utils_test::expect_error(df.sort_by_multi(keys),
                                          common::ErrorCode::Io);
        }
    }
}

TEST_CASE("a few rows over many shared values sort with no spill file") {
    SpillDirVar var("dftu_cs_few");
    const dstd::Path blocker = var.dir / "file";
    REQUIRE(dstd::fs::write_file(blocker, "x").has_value());
    const dftu_utils_test::ScopedEnv bad(DIR_VAR, blocker / "sub");
    default_runtime();
    constexpr std::int64_t ROWS = 4096;
    dstd::Vector<dstd::StringView> entries(1 << 20, "an entry with no row");
    entries[0] = "z of the even rows";
    entries[1] = "a of the odd rows";
    const Series values = Series::strings(entries);
    dstd::Vector<std::int64_t> at(ROWS);
    for (std::int64_t i = 0; i < ROWS; ++i) at[i] = i % 2;
    const Series dictionary =
        dictionary_from_codes(dstd::Vector<std::int32_t>(at.begin(), at.end()),
                              values.share(), nullptr);
    Series text;
    SUBCASE("dictionary") { text = dictionary.share(); }
    SUBCASE("chunks over one dictionary") {
        dstd::Vector<Series> chunks;
        chunks.push_back(dictionary.slice(0, ROWS / 2));
        chunks.push_back(dictionary.slice(ROWS / 2, ROWS / 2));
        text = dftu_utils_test::ok(chunked_column(std::move(chunks)));
    }
    SUBCASE("selection") { text = selection_over(values, at); }
    SUBCASE("views") {
        const Series* twice[] = {&values, &values};
        text = dftu_utils_test::ok(concat_columns(twice)).take(at);
        REQUIRE(text.encoding() == Encoding::View);
    }
    const DataFrame df = test_types::frame({"text"}, std::move(text));
    const ConfigGuard limit(CapGuard::with(0, 8 << 20));
    const DataFrame got = dftu_utils_test::ok(df.sort_by("text"));
    REQUIRE(got.num_rows() == ROWS);
    for (std::int64_t i = 0; i < ROWS; ++i)
        REQUIRE(got.columns[0].string_at(i) == entries[i < ROWS / 2]);
}

TEST_CASE("a lazy sort admits its run once") {
    SpillDirVar var("dftu_cs_run");
    const auto blocker = var.dir / "file";
    REQUIRE(dstd::fs::write_file(blocker, "x").has_value());
    const dftu_utils_test::ScopedEnv bad(DIR_VAR, blocker / "sub");
    default_runtime();
    // The rows and the work of their sort fit once, but not twice.
    constexpr std::size_t BUDGET = 16 << 20;
    constexpr std::size_t ROWS = 230000;
    dstd::Vector<std::int64_t> keys(ROWS);
    keys[0] = 1;
    const auto one = test_types::frame({"a"}, ints(std::move(keys)));
    std::uint64_t budget = BUDGET;
    std::size_t cap = 0, soft = BUDGET;
    SUBCASE("bounded") {}
    SUBCASE("no spill") { budget = memory::NO_SPILL_BUDGET; }
    SUBCASE("hard cap") {
        cap = cap_with(96 << 20);
        SUBCASE("refused run") {
            // The rows are more than the budget holds, so they go to disk.
            const ConfigGuard limit(CapGuard::with(cap, soft / 4));
            const auto result =
                default_runtime()
                    .submit(lazy_of(one, budget).sort_by("a").collect(ROWS))
                    .get();
            dftu_utils_test::expect_error(result, common::ErrorCode::Io);
            CHECK(one.columns[0].data<std::int64_t>()[0] == 1);
            return;
        }
        SUBCASE("admitted run") { soft = 64 << 20; }
    }
    const ConfigGuard limit(CapGuard::with(cap, soft));
    const auto got = run(lazy_of(one, budget).sort_by("a").collect(ROWS));
    REQUIRE(got.num_rows() == ROWS);
    CHECK(got.columns[0].materialize().data<std::int64_t>()[ROWS - 1] == 1);
}
