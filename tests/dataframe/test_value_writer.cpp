// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/nested_cells.h>
#include <dataframe/peak_sampler.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/dataframe/exec/parts.h>
#include <dftracer/utils/dataframe/internal/value_writer.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/memory/pool.h>
#include <doctest/doctest.h>
#include <small_files.h>
#include <task_result.h>
#include <testing_utilities.h>
#if DFTRACER_UTILS_TEST_PROBES
#include <spill_folders.h>
#endif

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <numeric>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftu_utils_test::ok;
using test_types::Cells;
using test_types::nested_texts;

namespace {

using Sizes = dstd::Vector<std::int64_t>;
using Texts = dstd::Vector<dstd::String>;

// Empty rows at each place, and a row longer than all buffers together.
const Sizes ROWS{0, 0, 3, 1, 0, 9000, 0, 13, 250, 0};

std::int64_t sum(const Sizes& sizes) {
    return std::accumulate(sizes.begin(), sizes.end(), std::int64_t{0});
}

std::uint64_t live_files() { return common::spill_bytes().live; }

Series texts(std::int64_t n, TypeId type = TypeId::String) {
    Cells cells;
    for (std::int64_t i = 0; i < n; ++i)
        cells.emplace_back(i % 5 == 0 ? dstd::String()
                                      : dstd::fmt<"text {}">(i * 37));
    return test_types::make_varwidth(type, cells);
}

Series ints(std::int64_t n) {
    dstd::Vector<std::int64_t> values(static_cast<std::size_t>(n));
    std::iota(values.begin(), values.end(), std::int64_t{-5});
    return test_types::make_fixed<std::int64_t>(TypeId::Int64, values);
}

Series bools(std::int64_t n) {
    dstd::Vector<std::uint8_t> flags(static_cast<std::size_t>(n));
    for (std::size_t i = 0; i < flags.size(); ++i)
        flags[i] = i % 3 == 0 || i % 7 == 2;
    const auto bits = bitmap_of(flags);
    return flat_over(TypeId::Bool, copy_buffer(bits.data(), bits.size()), n);
}

struct Kind {
    const char* name;
    Series (*make)(std::int64_t n);
};

const Kind KINDS[] = {
    {"string", [](std::int64_t n) { return texts(n); }},
    {"large_string",
     [](std::int64_t n) { return texts(n, TypeId::LargeString); }},
    {"binary", [](std::int64_t n) { return texts(n, TypeId::Binary); }},
    {"int64", &ints},
    {"int8", [](std::int64_t n) { return ints(n).cast(TypeId::Int8); }},
    {"float64", [](std::int64_t n) { return ints(n).cast(TypeId::Float64); }},
    {"bool", &bools},
    {"timestamp",
     [](std::int64_t n) {
         dstd::Vector<std::int64_t> values(static_cast<std::size_t>(n), 77);
         return test_types::make_timestamp(values, TimeUnit::Nano,
                                           "Asia/Tokyo");
     }},
    {"decimal128",
     [](std::int64_t n) {
         dstd::Vector<std::int64_t> values(static_cast<std::size_t>(n));
         std::iota(values.begin(), values.end(), std::int64_t{-9});
         return test_types::make_decimal128(values, 20, 3);
     }},
    {"fixed_size_binary",
     [](std::int64_t n) {
         Texts values;
         for (std::int64_t i = 0; i < n; ++i)
             values.push_back(dstd::fmt<"{}">(100 + i % 900));
         return test_types::make_fixed_size_binary(values, 3);
     }},
};

// Each item from `from` on that 11 divides is null.
Series with_nulls_from(Series items, std::int64_t from) {
    dstd::Vector<std::uint8_t> valid(static_cast<std::size_t>(items.length()));
    for (std::size_t i = 0; i < valid.size(); ++i)
        valid[i] = static_cast<std::int64_t>(i) < from ||
                   (static_cast<std::int64_t>(i) - from) % 11 != 0;
    return test_types::with_valid(std::move(items), bitmap_of(valid));
}

Series list_of(const Sizes& sizes, const Series& items) {
    dstd::Vector<std::int32_t> offsets{0};
    for (const std::int64_t n : sizes)
        offsets.push_back(offsets.back() + static_cast<std::int32_t>(n));
    return Series::list(offsets, items.share());
}

// The least memory for a column of `rows` rows, or `more` bytes beyond it.
memory::Reservation promise_for(const DataType& type, std::size_t rows,
                                std::uint64_t more = 0) {
    auto promise = memory::root_pool().try_reserve(
        ValueWriter::least_bytes(type) + (rows + 1) * ValueWriter::ROW_BYTES +
        more);
    REQUIRE(promise);
    return promise;
}

// Writes the rows, at most `block` items at once.
dstd::Result<void> fill(ValueWriter& out, const Sizes& sizes,
                        const Series& items, std::int64_t block = 97) {
    std::int64_t at = 0;
    for (const std::int64_t n : sizes) {
        for (std::int64_t done = 0; done < n;) {
            const std::int64_t some = std::min(block, n - done);
            DFTRACER_UTILS_TRY_VOID(out.add(items.slice(at, some)));
            done += some;
            at += some;
        }
        DFTRACER_UTILS_TRY_VOID(out.end_row());
    }
    return {};
}

dstd::Result<dstd::Vector<Series>> written(const Sizes& sizes,
                                           const Series& items,
                                           ValueWriter::StopCheck stop = {}) {
    const DataType type = list_of({}, items.slice(0, 0)).data_type();
    const auto promise = promise_for(type, sizes.size());
    DFTRACER_UTILS_TRY(
        ValueWriter out,
        ValueWriter::try_make(dstd::SharedString("c"), type,
                              static_cast<std::int64_t>(sizes.size()),
                              promise.bytes(), std::move(stop)));
    DFTRACER_UTILS_TRY_VOID(fill(out, sizes, items));
    return out.finish();
}

Texts all_rows(dstd::Span<const Series> batches) {
    Texts out;
    for (const Series& batch : batches)
        for (dstd::String& row : nested_texts(batch))
            out.push_back(std::move(row));
    return out;
}

const dftu_series& items_of(const Series& list) {
    return *list.handle()->child();
}

// Whether the texts of a list are in a file. Few validity bits stay in memory.
bool are_texts_in_file(const Series& list) {
    return spill::is_in_part_file(items_of(list).data) &&
           spill::is_in_part_file(items_of(list).offsets);
}

}  // namespace

TEST_CASE("a column written in blocks equals the one made in memory") {
    const std::uint64_t before = live_files();
    for (const Kind& kind : KINDS)
        for (const std::int64_t null_from : {-1, 0, 4321}) {
            CAPTURE(kind.name);
            CAPTURE(null_from);
            Series items = kind.make(sum(ROWS));
            if (null_from >= 0)
                items = with_nulls_from(std::move(items), null_from);
            const Series want = list_of(ROWS, items);
            const auto got = ok(written(ROWS, items));
            REQUIRE(got.size() == 1);
            CHECK(got[0].data_type() == want.data_type());
            CHECK(items_of(got[0]).null_count == items.null_count());
            CHECK(nested_texts(got[0]) == nested_texts(want));
            if (dstd::StringView(kind.name) != "bool")
                CHECK(spill::is_in_part_file(items_of(got[0]).data));
        }
    CHECK(live_files() == before);
}

TEST_CASE("items of a list written as texts one by one") {
    const Series items = with_nulls_from(texts(sum(ROWS)), 300);
    const DataType type = list_of({}, items.slice(0, 0)).data_type();
    const auto promise = promise_for(type, ROWS.size());
    auto out = ok(ValueWriter::try_make(dstd::SharedString("c"), type,
                                        static_cast<std::int64_t>(ROWS.size()),
                                        promise.bytes()));
    std::int64_t at = 0;
    for (const std::int64_t n : ROWS) {
        for (const std::int64_t end = at + n; at < end; ++at)
            if (items.is_null(at))
                ok(out.add(items.slice(at, 1)));
            else
                ok(out.add_text(items.string_at(at)));
        ok(out.end_row());
    }
    const auto got = ok(out.finish());
    REQUIRE(got.size() == 1);
    CHECK(nested_texts(got[0]) == nested_texts(list_of(ROWS, items)));
}

TEST_CASE("a short column makes no file") {
    const std::uint64_t before = common::spill_bytes().written;
    const Series none = ints(0);
    for (const Sizes& sizes : {Sizes{}, Sizes{0}, Sizes{0, 0, 0}}) {
        const auto got = ok(written(sizes, none));
        REQUIRE(got.size() == 1);
        CHECK(got[0].length() == static_cast<std::int64_t>(sizes.size()));
        CHECK(got[0].data_type() == list_of(sizes, none).data_type());
        CHECK(nested_texts(got[0]) == nested_texts(list_of(sizes, none)));
    }
    const Series empty = test_types::make_string(Cells(9, dstd::String()));
    const auto got = ok(written({4, 0, 5}, empty));
    CHECK(nested_texts(got[0]) == nested_texts(list_of({4, 0, 5}, empty)));
    CHECK(test_types::kept_block_bytes(*got[0].handle()) < 512);
    CHECK(common::spill_bytes().written == before);
}

TEST_CASE("many calls make the bytes of one row of a text column") {
    Texts want;
    for (std::int64_t i = 0; i < 40; ++i) {
        dstd::String row;
        for (std::int64_t k = 0; k < i * i; ++k)
            dstd::fmt_append<"{},">(row, k);
        want.push_back(std::move(row));
    }
    want.emplace_back();
    const DataType type = scalar(TypeId::String);
    const auto promise = promise_for(type, 0);
    auto out = ok(ValueWriter::try_make(dstd::SharedString("t"), type,
                                        static_cast<std::int64_t>(want.size()),
                                        promise.bytes()));
    for (const dstd::String& row : want) {
        for (std::size_t at = 0; at < row.size(); at += 5)
            ok(out.add_text(dstd::StringView(row).substr(at, 5)));
        ok(out.end_row());
    }
    const auto got = ok(out.finish());
    REQUIRE(got.size() == 1);
    REQUIRE(got[0].type() == TypeId::String);
    REQUIRE(got[0].length() == static_cast<std::int64_t>(want.size()));
    for (std::size_t i = 0; i < want.size(); ++i)
        CHECK(got[0].string_at(static_cast<std::int64_t>(i)) == want[i]);
    CHECK(spill::is_in_part_file(got[0].handle()->data));
}

TEST_CASE("a finished column is mapped and outlives its writer") {
    const std::uint64_t before = live_files();
    const Sizes sizes{0, 7, 40000, 0, 13};
    const Series items = with_nulls_from(texts(sum(sizes)), 1);
    Series whole;
    Series part;
    {
        auto got = ok(written(sizes, items));
        whole = std::move(got[0]);
        CHECK(test_types::is_in_file(items_of(whole)));
        const std::uint64_t held = live_files();
        CHECK(held > before);
        part = whole.slice(2, 2);
        CHECK(items_of(part).data.data() == items_of(whole).data.data());
        CHECK(are_texts_in_file(part));
        CHECK(live_files() == held);
    }
    // A result file does not take its bytes again.
    auto file = ok(spill::PartFile::create());
    const std::uint64_t wrote = common::spill_bytes().written;
    const auto kept = ok(file->append({&whole, 1}));
    CHECK(common::spill_bytes().written - wrote < 256);
    CHECK(items_of(kept[0]).data.data() == items_of(whole).data.data());
    whole = Series{};
    CHECK(live_files() > before);
    CHECK(nested_texts(part) ==
          nested_texts(list_of(sizes, items).slice(2, 2)));
}

TEST_CASE("a wrong call is an error that stays") {
    const DataType type = list_of({}, ints(0)).data_type();
    const auto promise = promise_for(type, 1);
    const auto make = [&] {
        return ok(ValueWriter::try_make(dstd::SharedString("c"), type, 1,
                                        promise.bytes()));
    };
    using common::ErrorCode;
    auto other = make();
    dftu_utils_test::expect_error(other.add(texts(1)),
                                  ErrorCode::InvalidArgument);
    dftu_utils_test::expect_error(other.add(ints(1)),
                                  ErrorCode::InvalidArgument);
    dftu_utils_test::expect_error(make().add_text("a"),
                                  ErrorCode::InvalidArgument);
    dftu_utils_test::expect_error(make().finish(), ErrorCode::InvalidArgument);
    auto open = make();
    ok(open.end_row());
    ok(open.add(ints(2)));
    dftu_utils_test::expect_error(open.finish(), ErrorCode::InvalidArgument);
    auto full = make();
    ok(full.end_row());
    dftu_utils_test::expect_error(full.end_row(), ErrorCode::InvalidArgument);
    auto done = make();
    ok(done.end_row());
    ok(done.finish());
    dftu_utils_test::expect_error(done.finish(), ErrorCode::InvalidArgument);
    dftu_utils_test::expect_error(
        ValueWriter::try_make(dstd::SharedString("c"), type, -1,
                              promise.bytes()),
        ErrorCode::InvalidArgument);
    dftu_utils_test::expect_error(
        ValueWriter::try_make(dstd::SharedString("c"), scalar(TypeId::Int64), 1,
                              promise.bytes()),
        ErrorCode::InvalidArgument);
}

// Stops `work`, which takes a stop check, at each of its blocks.
template <class Work>
static void stop_at_each_block(int least, const Work& work) {
    const std::uint64_t before = live_files();
    int blocks = 0;
    ok(work([&]() -> dstd::Result<void> {
        ++blocks;
        return {};
    }));
    REQUIRE(blocks > least);
    for (int last = 0; last < blocks; ++last) {
        int asked = 0;
        const auto got = work([&]() -> dstd::Result<void> {
            if (asked++ < last) return {};
            return dstd::Error(dstd::Condition::Cancelled, "stopped");
        });
        dftu_utils_test::expect_condition(got, dstd::Condition::Cancelled);
        CHECK(asked == last + 1);
        CHECK(live_files() == before);
    }
}

TEST_CASE("a stop ends the work and leaves no file") {
    const Series items = with_nulls_from(texts(sum(ROWS)), 300);
    stop_at_each_block(10, [&](exec::PartJoin::StopCheck stop) {
        return written(ROWS, items, std::move(stop));
    });
}

TEST_CASE("a writer holds its least bytes and one block") {
    const Series items = with_nulls_from(texts(60000), 300);
    const Sizes sizes{60000};
    const DataType type = list_of({}, items.slice(0, 0)).data_type();
    ok(written(sizes, items));
    const auto promise = promise_for(type, sizes.size());
    const auto peak = [&] {
        const std::size_t before = dftu_utils_test::live();
        std::size_t most = before;
        auto out = ok(ValueWriter::try_make(
            dstd::SharedString("c"), type, 1, promise.bytes(),
            [&]() -> dstd::Result<void> {
                most = std::max(most, dftu_utils_test::live());
                return {};
            }));
        ok(out.add(items));
        ok(out.end_row());
        const auto got = ok(out.finish());
        return std::max(most, dftu_utils_test::live()) - before;
    };
    // A thread of the runtime that starts late can add to one of them.
    const std::size_t most = std::min({peak(), peak(), peak()});
    CHECK(most >= ValueWriter::least_bytes(type));
    CHECK(most <= promise.bytes() + (64 << 10));
}

TEST_CASE("a file size limit is an error at once") {
    const std::uint64_t before = live_files();
    const Series items = ints(20000);
    const dftu_utils_test::SmallFiles small(30000);
    const auto got = written({20000}, items);
    dftu_utils_test::expect_error(got, common::ErrorCode::Io);
    CHECK(got.error().message().find("ulimit -f") != dstd::StringView::npos);
    CHECK(live_files() == before);
}

namespace {

dstd::Vector<DataFrame> held_parts(dstd::Span<const Series> pieces,
                                   std::uint64_t budget) {
    exec::PartHolder holder(budget);
    for (const Series& piece : pieces) {
        DataFrame df;
        df.names.emplace_back("c");
        df.columns.push_back(piece.share());
        ok(holder.add(std::move(df)));
    }
    return holder.take();
}

const std::uint8_t* text_of(const Series& c) {
    const dftu_series* level = c.handle();
    while (is_nested(level->type)) level = level->nested.back().series.get();
    return level->data.data();
}

}  // namespace

TEST_CASE("pieces with both widths of text offsets keep their text in place") {
    constexpr std::int64_t N = 20000;
    const Series narrow = with_nulls_from(texts(N), 7);
    const Series wide = texts(N, TypeId::LargeString);
    const Sizes lists{N - 3, 0, 3};
    const auto both = [](const Series& a, const Series& b) {
        dstd::Vector<Series> pieces;
        // The offsets of a slice do not start at 0.
        pieces.push_back(a.share());
        pieces.push_back(b.share());
        pieces.push_back(a.slice(0, 0));
        pieces.push_back(a.slice(1, a.length() - 1));
        return pieces;
    };
    const auto in_struct = [](const Series& field) {
        return test_types::one_field("f", field.share());
    };
    for (const auto& pieces :
         {both(narrow, wide), both(wide, narrow),
          both(list_of(lists, narrow), list_of(lists, wide)),
          both(in_struct(narrow), in_struct(wide))}) {
        CAPTURE(type_name(pieces[0].type()));
        const bool is_first_wide = pieces[0].type() == TypeId::LargeString;
        CAPTURE(is_first_wide);
        Texts want;
        for (const Series& piece : pieces)
            for (dstd::String& row : nested_texts(piece))
                want.push_back(std::move(row));
        auto parts = held_parts(pieces, 64 << 10);
        dstd::Vector<const std::uint8_t*> at;
        for (const DataFrame& part : parts)
            if (part.num_rows() > 0) at.push_back(text_of(part.columns[0]));
        const std::uint64_t wrote = common::spill_bytes().written;
        const DataFrame got = ok(exec::join_parts_now(std::move(parts)));
        const Series& c = got.columns[0];
        const std::uint64_t more = common::spill_bytes().written - wrote;
        CHECK(more >= N * sizeof(std::int64_t));
        CHECK(more <= 3 * (N + 1) * sizeof(std::int64_t));
        REQUIRE(c.handle()->is_chunked());
        CHECK(test_types::is_in_file(*c.handle()));
        dstd::Vector<const std::uint8_t*> now;
        for (const dftu_nested& chunk : c.handle()->nested) {
            const Series one{dftu_series_share(chunk.series.get())};
            if (one.length() > 0) now.push_back(text_of(one));
            CHECK(one.data_type() == c.data_type());
        }
        CHECK(now == at);
        CHECK(nested_texts(c) == want);
    }
}

TEST_CASE("a stop ends the offsets that are written again") {
    constexpr std::int64_t N = 20000;
    const Series pieces[] = {texts(N), texts(N, TypeId::LargeString)};
    stop_at_each_block(1, [&](exec::PartJoin::StopCheck stop) {
        return exec::join_parts_now(held_parts(pieces, 64 << 10),
                                    std::move(stop));
    });
}

TEST_CASE("texts that are all empty stay in their file") {
    constexpr std::int64_t N = 20000;
    const Series empty = Series::strings(
        dstd::Vector<dstd::String>(static_cast<std::size_t>(N)));
    const Series both[] = {empty.share(), empty.cast(TypeId::LargeString)};
    auto parts = held_parts(both, 64 << 10);
    REQUIRE(spill::is_in_part_file(parts[0].columns[0].handle()->offsets));
    const DataFrame got = ok(exec::join_parts_now(std::move(parts)));
    CHECK(got.columns[0].handle()->is_chunked());
    CHECK(got.columns[0].type() == TypeId::LargeString);
    CHECK(got.num_rows() == 2 * N);
    CHECK(got.columns[0].string_at(2 * N - 1).empty());
}

TEST_CASE("offsets go on after bytes that leave no room for one") {
    auto out = ok(spill::BufferWriter::try_make(64));
    dstd::Vector<std::uint8_t> block(64);
    const common::SpillFile::StopCheck never{};
    const spill::BufferWriter::Move move{{block.data(), block.size()}, never};
    const std::uint8_t head[61] = {7};
    const std::int32_t offsets[] = {0, 5, 9};
    ok(out.put({head, sizeof(head)}, move));
    ok(out.put_offsets<std::int64_t>(offsets, 3, std::int64_t{100}, move));
    const auto got = ok(out.finish(move));
    REQUIRE(got.size() == sizeof(head) + 3 * sizeof(std::int64_t));
    CHECK(got.data()[0] == 7);
    std::int64_t last = 0;
    std::memcpy(&last, got.data() + got.size() - sizeof(last), sizeof(last));
    CHECK(last == 109);
}

TEST_CASE("pieces of one width, or in memory, take no file") {
    const Series narrow = texts(20000);
    const Series wide = texts(20000, TypeId::LargeString);
    const Series same[] = {narrow.share(), narrow.share()};
    auto in_file = held_parts(same, 64 << 10);
    auto in_memory = held_parts({{narrow.share(), wide.share()}}, 64 << 20);
    const std::uint64_t wrote = common::spill_bytes().written;
    const DataFrame one = ok(exec::join_parts_now(std::move(in_file)));
    CHECK(one.columns[0].type() == TypeId::String);
    const DataFrame met = ok(exec::join_parts_now(std::move(in_memory)));
    CHECK(met.columns[0].type() == TypeId::LargeString);
    CHECK(met.columns[0].string_at(20001) == wide.string_at(1));
    CHECK(common::spill_bytes().written == wrote);
}

#if DFTRACER_UTILS_TEST_PROBES
namespace {

// Sets a probe until the end of the scope.
template <class T>
struct Probe {
    std::atomic<T>& probe;
    Probe(std::atomic<T>& at, T value) : probe(at) { probe = value; }
    ~Probe() { probe = T{}; }
    Probe(const Probe&) = delete;
    Probe& operator=(const Probe&) = delete;
};

std::size_t files_in(const dftu_utils_test::SpillFolders::Folder& folder) {
    std::size_t files = 0;
    if (!dstd::fs::exists(folder.path).value_or(false)) return 0;
    for (const auto& entry : dftu_utils_test::walk_dir(folder.path))
        files += !dstd::fs::is_directory(entry.path).value();
    return files;
}

}  // namespace

TEST_CASE("a batch ends before the row that passes the item limit") {
    const Probe<std::int64_t> limit(g_value_items, 1000);
    const Sizes sizes{0, 400, 600, 0, 1, 999, 1000, 0, 0, 333, 700, 3, 0};
    for (const Kind& kind : KINDS)
        for (const bool has_nulls : {false, true}) {
            CAPTURE(kind.name);
            CAPTURE(has_nulls);
            Series items = kind.make(sum(sizes));
            if (has_nulls) items = with_nulls_from(std::move(items), 3);
            const Series want = list_of(sizes, items);
            const auto got = ok(written(sizes, items));
            Sizes rows;
            std::int64_t nulls = 0;
            for (const Series& batch : got) {
                rows.push_back(batch.length());
                nulls += items_of(batch).null_count;
                CHECK(batch.data_type() == want.data_type());
                CHECK(items_of(batch).length <= 1000);
                CHECK(dftu_series_offsets(batch.handle())[0] == 0);
            }
            CHECK(rows == Sizes{4, 2, 3, 1, 3});
            CHECK(nulls == items.null_count());
            CHECK(all_rows(got) == nested_texts(want));
        }
}

TEST_CASE("the batches of a column share its file") {
    const Probe<std::int64_t> limit(g_value_items, 5000);
    const Series items = texts(12000);
    const auto got = ok(written({4000, 4000, 4000}, items));
    REQUIRE(got.size() == 3);
    for (const Series& batch : got) {
        CHECK(items_of(batch).data.data() == items_of(got[0]).data.data());
        CHECK(test_types::is_in_file(items_of(batch)));
    }
}

TEST_CASE("one list past the item limit is an error that names the column") {
    const Probe<std::int64_t> limit(g_value_items, 1000);
    const std::uint64_t before = live_files();
    const auto got = written({5, 1001}, ints(1006));
    dftu_utils_test::expect_error(got, common::ErrorCode::InvalidArgument);
    CHECK(got.error().message().find("'c'") != dstd::StringView::npos);
    CHECK(got.error().message().find("1000 values") != dstd::StringView::npos);
    CHECK(live_files() == before);
    CHECK(ok(written({5, 1000}, ints(1005))).size() == 2);
}

TEST_CASE("text past the limit of 32-bit offsets gets 64-bit ones") {
    const std::uint64_t before = live_files();
    // The offsets are in a file, or still in the write buffer, at the limit.
    for (const std::uint64_t most : {10000, 60}) {
        CAPTURE(most);
        const Probe<std::uint64_t> limit(g_value_text_bytes, most);
        const Series items = with_nulls_from(texts(sum(ROWS)), 300);
        const auto got = ok(written(ROWS, items));
        REQUIRE(got.size() == 1);
        CHECK(items_of(got[0]).type == TypeId::LargeString);
        CHECK(are_texts_in_file(got[0]));
        CHECK(nested_texts(got[0]) == nested_texts(list_of(ROWS, items)));
    }
    const Probe<std::uint64_t> limit(g_value_text_bytes, 10000);
    const DataType type = scalar(TypeId::Binary);
    const auto promise = promise_for(type, 0);
    auto out = ok(ValueWriter::try_make(dstd::SharedString("t"), type, 2,
                                        promise.bytes()));
    ok(out.add_text(dstd::String(10000, 'a')));
    ok(out.end_row());
    ok(out.add_text("b"));
    ok(out.end_row());
    const auto got = ok(out.finish());
    CHECK(got[0].type() == TypeId::LargeBinary);
    CHECK(got[0].string_at(0) == dstd::String(10000, 'a'));
    CHECK(got[0].string_at(1) == "b");
    CHECK(live_files() > before);
}

TEST_CASE("a folder that fills at any block sends its buffers to the next") {
    const Probe<std::uint64_t> limit(g_value_text_bytes, 50000);
    const Series items = with_nulls_from(texts(sum(ROWS)), 300);
    const Texts want = nested_texts(list_of(ROWS, items));
    int blocks = 1;
    std::size_t moved = 0;
    for (int last = 0; last < blocks; ++last) {
        CAPTURE(last);
        dftu_utils_test::SpillFolders folders;
        int asked = 0;
        {
            const auto got =
                ok(written(ROWS, items, [&]() -> dstd::Result<void> {
                    if (asked++ == last) folders.first.room = 0;
                    return {};
                }));
            // The text and its offsets, each once.
            CHECK(folders.first.refused >= 1);
            CHECK(folders.first.refused <= 2);
            CHECK(folders.second.writes > 0);
            moved += folders.second.writes > folders.first.writes;
            CHECK(are_texts_in_file(got[0]));
            CHECK(nested_texts(got[0]) == want);
        }
        if (last == 0) blocks = asked;
        CHECK(live_files() == 0);
        CHECK(files_in(folders.first) == 0);
        CHECK(files_in(folders.second) == 0);
    }
    CHECK(blocks > 10);
    CHECK(moved > 0);
}

TEST_CASE("a copy never returns to a folder that was full") {
    dftu_utils_test::SpillFolders folders;
    folders.first.room = 8 << 10;
    folders.second.room = 20 << 10;
    int writes = -1;
    const Series items = ints(5000);
    const auto got = written({5000}, items, [&]() -> dstd::Result<void> {
        if (folders.first.refused == 1 && writes < 0) {
            folders.first.room = -1;
            writes = folders.first.writes;
        }
        return {};
    });
    dftu_utils_test::expect_condition(got, dstd::Condition::NoSpace);
    const dstd::String text(got.error().message());
    CHECK(text.find(folders.first.path.str()) != dstd::String::npos);
    CHECK(text.find(folders.second.path.str()) != dstd::String::npos);
    CHECK(writes > 0);
    CHECK(folders.first.writes == writes);
    CHECK(folders.second.refused == 1);
    CHECK(files_in(folders.first) == 0);
    CHECK(files_in(folders.second) == 0);
}

TEST_CASE("the next folder can fill in the middle of a copy") {
    dftu_utils_test::SpillFolders folders;
    folders.first.room = 20 << 10;
    folders.second.room = 8 << 10;
    const auto got = written({5000}, ints(5000));
    dftu_utils_test::expect_condition(got, dstd::Condition::NoSpace);
    CHECK(folders.second.refused == 1);
    CHECK(live_files() == 0);
    CHECK(files_in(folders.first) == 0);
    CHECK(files_in(folders.second) == 0);
}

TEST_CASE("a stop in a move to another folder leaves no file") {
    dftu_utils_test::SpillFolders folders;
    folders.first.room = 20 << 10;
    int copied = 0;
    const auto got = written({5000}, ints(5000), [&]() -> dstd::Result<void> {
        if (folders.first.refused == 0 || ++copied < 3) return {};
        return dstd::Error(dstd::Condition::Cancelled, "stopped");
    });
    dftu_utils_test::expect_condition(got, dstd::Condition::Cancelled);
    // Two blocks of the copy, and no block of the column.
    CHECK(folders.second.writes == 2);
    CHECK(live_files() == 0);
    CHECK(files_in(folders.first) == 0);
    CHECK(files_in(folders.second) == 0);
}

TEST_CASE("a close, a map or a write that fails gives no column") {
    const Series items = with_nulls_from(texts(sum(ROWS)), 300);
    using Folder = dftu_utils_test::SpillFolders::Folder;
    for (std::atomic<int> Folder::* const step :
         {&Folder::close_error, &Folder::map_error, &Folder::create_error}) {
        dftu_utils_test::SpillFolders folders;
        folders.first.*step = EIO;
        folders.second.*step = EIO;
        dftu_utils_test::expect_error(written(ROWS, items),
                                      common::ErrorCode::Io);
        CHECK(live_files() == 0);
        CHECK(files_in(folders.first) == 0);
        CHECK(files_in(folders.second) == 0);
    }
    // The blocks that a folder took may be lost when the file does not close.
    dftu_utils_test::SpillFolders folders;
    folders.first.room = 20 << 10;
    folders.first.close_error = ENOSPC;
    dftu_utils_test::expect_condition(written({5000}, ints(5000)),
                                      dstd::Condition::NoSpace);
    CHECK(folders.second.writes == 0);
}

TEST_CASE("a file that something cut gives no column") {
    dftu_utils_test::SpillFolders folders;
    // Whole blocks, so finish() writes nothing.
    const Series items = ints(5120);
    const DataType type = list_of({}, ints(0)).data_type();
    const auto promise = promise_for(type, 1);
    auto out = ok(ValueWriter::try_make(dstd::SharedString("c"), type, 1,
                                        promise.bytes()));
    ok(fill(out, {5120}, items));
    REQUIRE(files_in(folders.first) == 1);
    for (const auto& entry : dftu_utils_test::walk_dir(folders.first.path))
        if (!dstd::fs::is_directory(entry.path).value())
            ok(dstd::fs::resize_file(entry.path, 100));
    const auto got = out.finish();
    dftu_utils_test::expect_error(got, common::ErrorCode::Io);
    CHECK(files_in(folders.first) == 0);
}

TEST_CASE("a column of many buffers closes each file after a write") {
    const Series items = texts(5000);
    const auto closes = [&] {
        dftu_utils_test::SpillFolders folders;
        const auto got = ok(written({5000}, items));
        CHECK(nested_texts(got[0]) == nested_texts(list_of({5000}, items)));
        return folders.first.closes.load();
    };
    CHECK(closes() == 2);
    const Probe<std::size_t> few(g_value_open_files, 1);
    CHECK(closes() > 10);
}
#endif
