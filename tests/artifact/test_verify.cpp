// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <artifact/partitions.h>
#include <budget_guard.h>
#include <dataframe/cap_guard.h>
#include <dataframe/heap_room.h>
#include <dftracer/utils/artifact/value_filter.h>
#include <dftracer/utils/artifact/verify.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/stop_token.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash/value_hash.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/store/crc.h>

#include <atomic>
#include <bit>
#include <limits>

using namespace dftracer::utils;
using namespace dftracer::utils::artifact::test_files;
using artifact::File;
using artifact::Problem;
using artifact::Report;
using artifact::Writer;
using artifact::detail::StatisticForm;
using dstd::Condition;

namespace {

const DataType INT32_TYPE = dataframe::scalar(TypeId::Int32);
const DataType INT64_TYPE = dataframe::scalar(TypeId::Int64);
const DataType TEXT = dataframe::scalar(TypeId::String);

Report report_of(dstd::PathView path) {
    auto got = artifact::verify(path);
    require_ok(got, "verify");
    return std::move(*got);
}

dstd::String text_of(const Report& report) {
    dstd::String out;
    for (const Problem& p : report.problems)
        dstd::fmt_append<"[{}] {}\n">(out, p.item, p.text);
    return out;
}

void check_good(dstd::PathView path) {
    const Report report = report_of(path);
    INFO(text_of(report));
    CHECK(report.is_ok());
    CHECK(report.problems.empty());
}

/// Whether every problem in the file at @p path is of @p item, and one of them
/// says each of @p texts.
void check_bad(dstd::PathView path, dstd::StringView item,
               std::initializer_list<dstd::StringView> texts) {
    const Report report = report_of(path);
    INFO(text_of(report));
    CHECK(!report.is_ok());
    for (const Problem& p : report.problems) CHECK(p.item == item);
    for (const dstd::StringView text : texts) {
        CAPTURE(text);
        CHECK(std::any_of(report.problems.begin(), report.problems.end(),
                          [&](const Problem& p) {
                              return p.text.find(text) != dstd::String::npos;
                          }));
    }
}

/// The rows of a table with two parts.
constexpr std::int64_t TWO_PARTS = 16'500;

/// Texts and numbers with no order, so that the texts have filters.
DataFrame ids(std::int64_t rows) {
    dstd::Vector<dstd::String> texts;
    dstd::Vector<std::int64_t> numbers;
    for (std::int64_t i = 0; i < rows; ++i) {
        const std::uint64_t hash = dstd::hash::value_hash_int64(i);
        texts.push_back(dstd::fmt<"{}">(hash));
        numbers.push_back(static_cast<std::int64_t>(hash));
    }
    DataFrame out;
    out.names = {dstd::SharedString("id"), dstd::SharedString("number")};
    out.columns.push_back(texts_column(std::move(texts)));
    out.columns.push_back(numbers_column(std::move(numbers)));
    return out;
}

artifact::detail::Directory directory_of(
    const Bytes& all, std::uint64_t base, std::uint64_t size,
    const artifact::detail::Extent& extent) {
    auto bytes = artifact::detail::room_for(extent.decoded, "");
    require_ok(bytes, "room_for");
    const auto decoded = static_cast<std::size_t>(extent.decoded);
    require_ok(artifact::detail::unpack(
                   extent, {all.data() + base + extent.offset, extent.stored},
                   {dataframe::writable(*bytes), decoded}, "directory"),
               "unpack");
    auto out =
        artifact::detail::Directory::parse(std::move(*bytes), decoded, size);
    require_ok(out, "parse");
    return std::move(*out);
}

/// Some bytes of a file that a reader uses.
struct Region {
    std::size_t first = 0;
    std::size_t size = 0;
    dstd::String item;
    dstd::StringView what;
};

void add_table_regions(const Bytes& all, dstd::StringView item,
                       std::uint64_t base, std::uint64_t size,
                       const artifact::detail::Extent& extent,
                       dstd::Vector<Region>& out) {
    const auto add = [&](std::uint64_t offset, std::uint64_t bytes,
                         dstd::StringView what) {
        out.push_back({static_cast<std::size_t>(base + offset),
                       static_cast<std::size_t>(bytes), dstd::String(item),
                       what});
    };
    const auto directory = directory_of(all, base, size, extent);
    add(extent.offset, extent.stored, "the directory");
    for (std::uint32_t b = 0; b < directory.block_count(); ++b)
        add(directory.block(b).offset, directory.block(b).stored, "a block");
    const auto groups = directory.filter_groups();
    require_ok(groups, "filter_groups");
    for (const auto& g : *groups)
        add(g.offset, g.row_bytes() * g.block_count, "a filter");
}

/// Everything in the file at @p path that a reader uses, without the part
/// files.
dstd::Vector<Region> regions_of(const dstd::Path& path) {
    const auto state = state_of(path);
    const Bytes all = read_bytes(path);
    dstd::Vector<Region> out{{artifact::detail::PAGE_A,
                              artifact::detail::PAGE_BYTES, "", "start page"},
                             {artifact::detail::PAGE_B,
                              artifact::detail::PAGE_BYTES, "", "start page"},
                             {static_cast<std::size_t>(state.page.list.offset),
                              static_cast<std::size_t>(state.page.list.stored),
                              "", "the list of items"}};
    for (const auto& e : state.list.entries) {
        if (e.table) {
            for (const auto& p : e.table->partitions)
                if (p.file.empty())
                    add_table_regions(all, e.item.name, p.offset, p.size,
                                      p.directory, out);
        } else if (e.item.kind == artifact::Kind::Table) {
            add_table_regions(all, e.item.name, e.offset, e.item.size,
                              *e.content, out);
        } else {
            out.push_back(
                {static_cast<std::size_t>(e.offset + e.content->offset),
                 static_cast<std::size_t>(e.content->stored), e.item.name, ""});
        }
    }
    return out;
}

/// Changes one bit of the byte at @p at, in place. A second call puts it back.
void flip(const dstd::Path& path, std::size_t at) {
    const auto file =
        dstd::File::open(path, {.access = dstd::Access::ReadWrite});
    require_ok(file, "open");
    std::uint8_t byte[1];
    require_ok(file->read_exact_at(at, byte), "read");
    byte[0] ^= 0x10;
    require_ok(file->write_all_at(at, dstd::ByteView(byte, 1)), "write");
}

/// Writes the list of @p path again with what @p change does to it, and with
/// right checksums.
template <class Change>
void change_list(const dstd::Path& path, Change change) {
    auto state = state_of(path);
    change(state.list);
    const dstd::String text = artifact::detail::item_list_text(state.list);
    Bytes all = read_bytes(path);
    all.resize(static_cast<std::size_t>(state.page.end));
    artifact::detail::StartPage page = state.page;
    page.list = artifact::detail::extent_of(
        {dstd::ByteView(text), artifact::detail::Codec::None}, all.size(),
        text.size());
    put(all, all.size(), Bytes(text.begin(), text.end()));
    page.end = all.size();
    std::uint8_t bytes[artifact::detail::PAGE_BYTES];
    artifact::detail::encode_start_page(page, bytes);
    put(all, static_cast<std::size_t>(state.page_offset),
        Bytes(bytes, bytes + sizeof bytes));
    write_bytes(path, std::move(all));
}

template <class T>
Bytes bytes_of(dstd::Span<const T> values) {
    Bytes out(values.size() * sizeof(T));
    if (!out.empty()) std::memcpy(out.data(), values.data(), out.size());
    return out;
}

/// A table of the one column `c` with one part, which holds @p values.
template <class T>
RawTable one_part(const DataType& type, std::initializer_list<T> values) {
    RawTable raw;
    raw.directory.add_node(Field{"c", type, true}, false);
    raw.directory.parts.push_back(values.size());
    raw.piece(values.size(), 0, 1,
              bytes_of(dstd::Span<const T>(values.begin(), values.size())));
    return raw;
}

template <class T>
std::uint64_t bits_of(T value) {
    if constexpr (std::is_floating_point_v<T>)
        return std::bit_cast<std::uint64_t>(static_cast<double>(value));
    else
        return static_cast<std::uint64_t>(value);
}

/// Adds the bounds @p low and @p high of the piece @p piece to @p raw.
template <class T>
void add_bounds(RawTable& raw, StatisticForm form, T low, T high,
                std::uint64_t piece = 0) {
    raw.directory.statistics.push_back(
        {piece, form, bits_of(low), bits_of(high)});
}

/// Adds a filter of one block for the part 0 and the node 0 that has the values
/// of @p hashes.
void add_filter(RawTable& raw, dstd::Vector<std::uint64_t> hashes,
                std::uint32_t version = dstd::hash::VALUE_HASH_VERSION) {
    Bytes row = artifact::detail::make_filter(hashes);
    REQUIRE(row.size() == artifact::detail::FILTER_BLOCK_BYTES);
    artifact::detail::FilterGroup group;
    group.hash_version = version;
    group.block_count = 1;
    group.part_count = 1;
    group.offset = raw.item.size();
    raw.directory.groups.push_back(group);
    raw.directory.group_parts = {0};
    dstd::append_u32_le(row, store::engine::crc32(0, row.data(), row.size()));
    put(raw.item, raw.item.size(), row);
}

/// The rows of the table `t` with the value @p value in its first column.
std::int64_t rows_with(const dstd::Path& path, const dataframe::Scalar& value,
                       bool is_trusted) {
    const auto plan = plan_of(path, "t", is_trusted);
    require_ok(plan, "table");
    const auto got = collect(plan->filter(dataframe::expr_cmp(
        dataframe::CmpOp::Eq, dataframe::expr_col(0), value)));
    require_ok(got, "collect");
    return got->num_rows();
}

/// Every item of the file at @p path as it is read, or the first error.
dstd::Result<dstd::Vector<DataFrame>> frames_of(const dstd::Path& path,
                                                dstd::Vector<Bytes>& contents) {
    DFTRACER_UTILS_TRY(const File file, File::open(path, {.is_trusted = true}));
    dstd::Vector<DataFrame> out;
    for (const artifact::Item& item : file.items()) {
        if (item.kind == artifact::Kind::Table) {
            DFTRACER_UTILS_TRY(const auto plan, file.table(item.name));
            DFTRACER_UTILS_TRY(DataFrame frame, collect(plan));
            out.push_back(std::move(frame));
        } else {
            DFTRACER_UTILS_TRY(Bytes bytes, file.bytes(item.name));
            contents.push_back(std::move(bytes));
        }
    }
    return out;
}

/// A file with an item of each kind: two tables, one with partitions, a note
/// and a blob.
void save_all_kinds(const dstd::Path& path, const DataFrame& frame,
                    std::int64_t part_rows) {
    Writer writer = open_writer(path);
    require_ok(writer.add_table("t", frame), "add_table");
    require_ok(writer.add_note("note", "some text"), "add_note");
    const Bytes blob{1, 2, 3, 4, 5};
    require_ok(writer.add_blob("blob", blob, "image/png"), "add_blob");
    for (const std::uint64_t number : {0, 1})
        require_ok(writer.add_table("p", ids(part_rows), {.partition = number}),
                   "add_table");
    require_ok(writer.commit(), "commit");
}

}  // namespace

TEST_CASE("a good file has no problem") {
    ScopedTestDir dir("artifact_verify_good");
    const dstd::Path path = dir.file("a.dfa");
    Random random(1);
    dstd::Vector<DataType> types = flat_types();
    for (int i = 0; i < 6; ++i) types.push_back(random_type(random, 3));
    dstd::Vector<dstd::String> names;
    const auto check = [&] {
        const Report report = report_of(path);
        INFO(text_of(report));
        CHECK(report.is_ok());
        CHECK(report.items == names_in(path));
    };
    {
        Writer writer = open_writer(path);
        int n = 0;
        for (const Shape shape :
             {Shape::Mixed, Shape::Few, Shape::Constant, Shape::Rising})
            for (const unsigned nulls : {0U, 20U, 100U})
                require_ok(writer.add_table(
                               dstd::fmt<"t{}">(n++),
                               make_frame(random, types, 300, nulls, shape)),
                           "add_table");
        require_ok(writer.add_table(
                       "none", make_frame(random, types, 0, 0, Shape::Mixed)),
                   "add_table");
        require_ok(writer.add_table("ids", ids(TWO_PARTS)), "add_table");
        require_ok(writer.add_note("note", "a note"), "add_note");
        require_ok(writer.add_note("not text", "\xff\xfe"), "add_note");
        require_ok(writer.add_note("empty", ""), "add_note");
        const Bytes blob(5000, 7);
        require_ok(writer.add_blob("blob", blob, "image/png"), "add_blob");
        require_ok(writer.commit(), "commit");
    }
    check();
    require_ok(save_part(path, rows_of(3, LARGE), 3), "save_part");
    require_ok(save_part(path, rows_of(1), 1), "save_part");
    require_ok(save_part(path, one("c", nulls_of(INT64_TYPE, 5)), 0,
                         dstd::nullopt, "mixed"),
               "save_part");
    require_ok(save_part(path, one("c", texts_column({"x", "y"})), 1,
                         dstd::nullopt, "mixed"),
               "save_part");
    CHECK(part_files(dir).size() == 1);
    check();
    require_ok(artifact::compact(path), "compact");
    CHECK(File::open(path)->items().size() == 20);
    check();
}

TEST_CASE("the files of the first version have no problem") {
    for (const dstd::StringView name :
         {"v1.dfa", "partitions.dfa", "trial.dfa"}) {
        CAPTURE(name);
        check_good(dstd::Path(ARTIFACT_TEST_DATA) / name);
    }
}

TEST_CASE("a file with no item, and one with no rows, have no problem") {
    ScopedTestDir dir("artifact_verify_empty");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "n", "1");
    Writer writer = open_writer(path);
    require_ok(writer.remove("n"), "remove");
    require_ok(writer.commit(), "commit");
    const Report report = report_of(path);
    CHECK(report.is_ok());
    CHECK(report.items.empty());
}

TEST_CASE("a changed byte in each region is found at the right item") {
    ScopedTestDir dir("artifact_verify_regions");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "first", "so that both start pages are there");
    save_all_kinds(path, ids(TWO_PARTS), 200);
    check_good(path);
    const auto regions = regions_of(path);
    std::size_t filters = 0;
    std::size_t blocks = 0;
    for (const Region& r : regions) {
        if (r.what == "a filter") ++filters;
        if (r.what == "a block" && ++blocks % 3 != 0) continue;
        CAPTURE(r.item);
        CAPTURE(r.what);
        for (const std::size_t at :
             {r.first, r.first + r.size / 2, r.first + r.size - 1}) {
            flip(path, at);
            check_bad(path, r.item, {r.what});
            flip(path, at);
        }
    }
    check_good(path);
    CHECK(filters >= 2);
    CHECK(blocks > 5);
}

TEST_CASE("a changed byte in a part file is found at its partition") {
    ScopedTestDir dir("artifact_verify_part_file");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "note", "1");
    require_ok(save_part(path, rows_of(1, LARGE), 7), "save_part");
    require_ok(save_part(path, rows_of(1), 8), "save_part");
    const auto files = part_files(dir);
    REQUIRE(files.size() == 1);
    const dstd::Path part = dir.file("a.dfa.parts") / files[0];
    check_good(path);
    const auto regions = regions_of(part);
    CHECK(regions.size() > 20);
    for (std::size_t i = 0; i < regions.size(); i += i < 4 ? 1 : 7) {
        const Region& r = regions[i];
        CAPTURE(r.what);
        flip(part, r.first + r.size / 2);
        check_bad(path, "t", {"the partition 7"});
        flip(part, r.first + r.size / 2);
    }
    check_good(path);
    if (::geteuid() != 0) {
        require_ok(dstd::fs::set_permissions(part, 0000), "chmod");
        CHECK(!artifact::verify(path).has_value());
        require_ok(dstd::fs::set_permissions(part, 0600), "chmod");
    }
    {
        const auto file =
            dstd::File::open(part, {.access = dstd::Access::ReadWrite});
        require_ok(file, "open");
        require_ok(file->resize(*file->size() - 1), "resize");
    }
    check_bad(path, "t", {"the partition 7", "another size"});
    require_ok(dstd::fs::remove(part), "remove");
    check_bad(path, "t", {"the partition 7", "is gone"});
}

TEST_CASE("a damaged start page beside a good one is a problem") {
    ScopedTestDir dir("artifact_verify_pages");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "first", "1");
    // The page B was never written.
    check_good(path);
    add_note(path, "second", "2");
    const Bytes good = read_bytes(path);
    for (const std::uint64_t page :
         {artifact::detail::PAGE_A, artifact::detail::PAGE_B}) {
        CAPTURE(page);
        write_bytes(path, good);
        flip(path, static_cast<std::size_t>(page) + 20);
        check_bad(path, "", {"start page", "can be older"});
        // The items of the state that a reader sees are looked at.
        CHECK(report_of(path).items == names_in(path));
    }
    flip(path, 20);
    const Report report = report_of(path);
    REQUIRE(report.problems.size() == 1);
    CHECK(report.problems[0].text.find("no valid start page") !=
          dstd::String::npos);
    CHECK(report.items.empty());
}

TEST_CASE("a start page that a commit writes meanwhile is no problem") {
    ScopedTestDir dir("artifact_verify_torn_page");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "first", "1");
    add_note(path, "second", "2");
    const Bytes good = read_bytes(path);
    flip(path, 20);
    // The bytes of the page come one read after the first look at it.
    int reads = 0;
    dstd::Function<void()> hook;
    hook = [&] {
        if (++reads == 4)
            write_bytes(path, good);
        else
            artifact::detail::call_before_read(&hook);
    };
    artifact::detail::call_before_read(&hook);
    const Report report = report_of(path);
    artifact::detail::call_before_read(nullptr);
    INFO(text_of(report));
    CHECK(reads == 4);
    CHECK(report.is_ok());
}

TEST_CASE("a file that is cut short or no artifact is a problem") {
    ScopedTestDir dir("artifact_verify_cut");
    const dstd::Path path = dir.file("a.dfa");
    save_all_kinds(path, ids(1000), 100);
    const Bytes good = read_bytes(path);
    for (const std::size_t size :
         {std::size_t{0}, std::size_t{100}, std::size_t{16'384},
          std::size_t{32'768}, good.size() / 2, good.size() - 1}) {
        CAPTURE(size);
        write_bytes(path, Bytes(good.begin(), good.begin() + size));
        const Report report = report_of(path);
        CHECK(report.problems.size() == 1);
        CHECK(report.items.empty());
        check_bad(path, "", {});
    }
    write_bytes(path, Bytes(100'000, 'x'));
    check_bad(path, "", {"no artifact file"});
}

TEST_CASE("what keeps verify from looking is an error") {
    ScopedTestDir dir("artifact_verify_errors");
    const dstd::Path path = dir.file("a.dfa");
    CHECK(artifact::verify(path).error().is(Condition::NotFound));
    add_note(path, "note", "1");
    const Bytes good = read_bytes(path);
    change_page(path, [](artifact::detail::StartPage& p) { p.major = 2; });
    CHECK(artifact::verify(path).error().is(Condition::Unsupported));
    write_bytes(path, file_of({}, R"({"requires":["later"],"items":[]})"));
    CHECK(artifact::verify(path).error().is(Condition::Unsupported));
    if (::geteuid() != 0) {
        write_bytes(path, good);
        require_ok(dstd::fs::set_permissions(path, 0000), "chmod");
        const auto got = artifact::verify(path);
        REQUIRE(!got.has_value());
        CHECK(!got.error().is(Condition::Parse));
        require_ok(dstd::fs::set_permissions(path, 0600), "chmod");
    }
}

TEST_CASE("an item of a later version is left out or checked by its bytes") {
    ScopedTestDir dir("artifact_verify_later");
    const dstd::Path path = dir.file("a.dfa");
    write_bytes(path,
                file_of(Bytes(8, 1),
                        list_of(R"("name":"x","kind":"new","kind_version":1)"
                                R"(,"offset":32768,"size":8)")));
    const Report report = report_of(path);
    CHECK(report.is_ok());
    CHECK(report.items.empty());
    // The kind is not known, but its bytes are stored as those of a note.
    write_bytes(path,
                file_of(Bytes(8, 1),
                        list_of(R"("name":"x","kind":"trace","kind_version":1)"
                                R"(,"offset":32768,"size":8,"codec":0)"
                                R"(,"decoded":8,"crc":1)")));
    check_bad(path, "x", {"the checksum does not match"});
}

TEST_CASE("two part files that changed places are found") {
    ScopedTestDir dir("artifact_verify_swapped");
    const dstd::Path path = dir.file("a.dfa");
    require_ok(save_part(path, rows_of(1, LARGE), 0), "save_part");
    require_ok(save_part(path, rows_of(2, LARGE), 1), "save_part");
    require_ok(save_part(path, rows_of(3), 2), "save_part");
    require_ok(save_part(path, rows_of(3), 0, dstd::nullopt, "good"),
               "save_part");
    add_note(path, "note", "1");
    const auto files = part_files(dir);
    REQUIRE(files.size() == 2);
    const dstd::Path folder = dir.file("a.dfa.parts");
    const auto rename = [&](dstd::StringView from, dstd::StringView to) {
        require_ok(dstd::fs::rename(folder / from, folder / to), "rename");
    };
    rename(files[0], "away");
    rename(files[1], files[0]);
    rename("away", files[1]);
    check_bad(path, "t", {"the partition 0", "the partition 1"});
    const Report report = report_of(path);
    CHECK(report.problems.size() == 2);
    CHECK(report.items == names_in(path));
}

TEST_CASE("bounds that hide a row are found") {
    ScopedTestDir dir("artifact_verify_bounds");
    const dstd::Path path = dir.file("a.dfa");
    constexpr double NAN_VALUE = std::numeric_limits<double>::quiet_NaN();
    const auto check = [&](const RawTable& raw, const dataframe::Scalar& hidden,
                           dstd::StringView text) {
        write_bytes(path, raw.file());
        CHECK(rows_with(path, hidden, false) == 1);
        CHECK(rows_with(path, hidden, true) == 0);
        check_bad(path, "t", {text});
    };
    constexpr dstd::StringView OUTSIDE =
        "the part 0: the column 'c' has a value outside its bounds";
    SUBCASE("a signed minimum") {
        RawTable raw = one_part<std::int32_t>(INT32_TYPE, {-2, 3, 4});
        add_bounds(raw, StatisticForm::Int64, -1, 4);
        check(raw, dataframe::i64(-2), OUTSIDE);
    }
    SUBCASE("a signed maximum") {
        RawTable raw = one_part<std::int32_t>(INT32_TYPE, {-2, 3, 4});
        add_bounds(raw, StatisticForm::Int64, -2, 3);
        check(raw, dataframe::i64(4), OUTSIDE);
    }
    SUBCASE("an unsigned maximum past int64") {
        constexpr std::uint64_t TOP = std::numeric_limits<std::uint64_t>::max();
        RawTable raw = one_part<std::uint64_t>(
            dataframe::scalar(TypeId::Uint64), {1, TOP});
        add_bounds(raw, StatisticForm::Uint64, std::uint64_t{1}, TOP - 1);
        check(raw, dataframe::u64(TOP), OUTSIDE);
    }
    SUBCASE("a float maximum") {
        RawTable raw =
            one_part<double>(dataframe::scalar(TypeId::Float64), {0.5, 7.5});
        add_bounds(raw, StatisticForm::Float64, 0.5, 7.25);
        check(raw, dataframe::f64(7.5), OUTSIDE);
    }
    SUBCASE("a narrow float minimum") {
        RawTable raw =
            one_part<float>(dataframe::scalar(TypeId::Float32), {0.5F, 7.5F});
        add_bounds(raw, StatisticForm::Float64, 0.75, 7.5);
        check(raw, dataframe::f64(0.5), OUTSIDE);
    }
    SUBCASE("bounds beside a NaN") {
        RawTable raw = one_part<double>(dataframe::scalar(TypeId::Float64),
                                        {0.5, NAN_VALUE});
        add_bounds(raw, StatisticForm::Float64, 0.5, 0.5);
        write_bytes(path, raw.file());
        check_bad(path, "t", {OUTSIDE});
    }
    SUBCASE("bounds of a time") {
        RawTable raw = one_part<std::int64_t>(
            dataframe::scalar(TypeId::Timestamp).set_time_unit(TimeUnit::Nano),
            {5, 6});
        add_bounds(raw, StatisticForm::Int64, 5, 5);
        write_bytes(path, raw.file());
        check_bad(path, "t", {OUTSIDE});
    }
    SUBCASE("bounds of a type that has none") {
        RawTable raw;
        raw.directory.add_node(
            Field{"c", dataframe::scalar(TypeId::Bool), true}, false);
        raw.directory.parts.push_back(2);
        raw.piece(2, 0, 1, {1});
        add_bounds(raw, StatisticForm::Int64, 0, 1);
        write_bytes(path, raw.file());
        check_bad(path, "t", {"bounds, which its type cannot have"});
    }
    SUBCASE("only in the last part and beside nulls") {
        RawTable raw = one_part<std::int32_t>(INT32_TYPE, {1, 2, 3});
        raw.directory.parts.push_back(3);
        Bytes piece{0b101};
        put(piece, 1, bytes_of(dstd::Span<const std::int32_t>({4, 6})));
        raw.piece(3, 1, 1, piece);
        add_bounds(raw, StatisticForm::Int64, 1, 3);
        add_bounds(raw, StatisticForm::Int64, 5, 6, 1);
        write_bytes(path, raw.file());
        CHECK(rows_with(path, dataframe::i64(4), false) == 1);
        CHECK(rows_with(path, dataframe::i64(4), true) == 0);
        check_bad(path, "t",
                  {"the part 1: the column 'c' has a value outside"});
        CHECK(report_of(path).problems.size() == 1);
    }
    SUBCASE("a number of a piece twice") {
        RawTable raw = one_part<std::int32_t>(INT32_TYPE, {1, 2, 3});
        add_bounds(raw, StatisticForm::Int64, 1, 3);
        add_bounds(raw, StatisticForm::Int64, 1, 3);
        write_bytes(path, raw.file());
        check_bad(path, "t", {"has its statistics twice"});
    }
}

TEST_CASE("filters that hide a row are found") {
    ScopedTestDir dir("artifact_verify_filters");
    const dstd::Path path = dir.file("a.dfa");
    constexpr dstd::StringView MISSING =
        "the part 0: the column 'c' has a value that its filter does not have";
    SUBCASE("a number") {
        RawTable raw = one_part<std::int32_t>(INT32_TYPE, {1, -2, 3});
        add_filter(raw, {dstd::hash::value_hash_int64(1),
                         dstd::hash::value_hash_int64(3)});
        write_bytes(path, raw.file());
        CHECK(rows_with(path, dataframe::i64(-2), false) == 1);
        CHECK(rows_with(path, dataframe::i64(-2), true) == 0);
        check_bad(path, "t", {MISSING});
    }
    SUBCASE("a text") {
        RawTable raw;
        raw.directory.add_node(Field{"c", TEXT, true}, false);
        raw.directory.parts.push_back(2);
        // A constant of two rows.
        raw.piece(2, 0, 2, {'a', 'b'});
        add_filter(raw, {dstd::hash::value_hash_string("ba")});
        write_bytes(path, raw.file());
        CHECK(rows_with(path, dataframe::str("ab"), false) == 2);
        CHECK(rows_with(path, dataframe::str("ab"), true) == 0);
        check_bad(path, "t", {MISSING});
    }
    SUBCASE("a row of filters with a bad checksum") {
        RawTable raw = one_part<std::int32_t>(INT32_TYPE, {1, -2, 3});
        add_filter(raw, {dstd::hash::value_hash_int64(1)},
                   dstd::hash::VALUE_HASH_VERSION + 1);
        raw.item.back() ^= 1;
        write_bytes(path, raw.file());
        check_bad(path, "t", {"a filter: the checksum does not match"});
    }
    SUBCASE("a group with a bad place, and the rows are still checked") {
        RawTable raw = one_part<std::int32_t>(INT32_TYPE, {1, -2, 3});
        add_filter(raw, {dstd::hash::value_hash_int64(1)});
        raw.directory.groups[0].block_count = 1000;
        add_bounds(raw, StatisticForm::Int64, 1, 3);
        write_bytes(path, raw.file());
        check_bad(path, "t",
                  {"the filter group 0 has a bad place", "outside its bounds"});
    }
}

TEST_CASE("a value that is not in the last row of large filters is found") {
    ScopedTestDir dir("artifact_verify_filter_rows");
    const dstd::Path path = dir.file("a.dfa");
    // Two full parts, so that one group has the filters of both.
    save(path, "t", one("c", ids(32'768).columns[0].share()));
    check_good(path);
    const auto entry = std::move(state_of(path).list.entries[0]);
    Bytes all = read_bytes(path);
    const auto groups =
        directory_of(all, entry.offset, entry.item.size, *entry.content)
            .filter_groups();
    require_ok(groups, "filter_groups");
    REQUIRE(groups->size() == 1);
    const auto& g = groups->front();
    REQUIRE(g.part_count == 2);
    // The last block of the second part is empty.
    constexpr std::size_t BLOCK = artifact::detail::FILTER_BLOCK_BYTES;
    std::uint8_t* row = all.data() + entry.offset + g.offset +
                        (g.block_count - 1) * g.row_bytes();
    std::memset(row + BLOCK, 0, BLOCK);
    dstd::write_u32_le(row + 2 * BLOCK,
                       store::engine::crc32(0, row, 2 * BLOCK));
    write_bytes(path, std::move(all));
    const auto check = [&] {
        check_bad(path, "t",
                  {"the part 1: the column 'c' has a value that its filter "
                   "does not have"});
        CHECK(report_of(path).problems.size() == 1);
    };
    check();
    REQUIRE(g.block_count * g.row_bytes() > std::uint64_t{16} << 10);
    // So that the group comes in slices.
    const dftu_utils_test::BudgetGuard small(std::size_t{64} << 10);
    check();
}

TEST_CASE("facts that are true or that no query believes are no problem") {
    ScopedTestDir dir("artifact_verify_wide");
    const dstd::Path path = dir.file("a.dfa");
    RawTable raw = one_part<std::int32_t>(INT32_TYPE, {1, -2, 3});
    SUBCASE("wide bounds") { add_bounds(raw, StatisticForm::Int64, -9, 9); }
    SUBCASE("bounds of another form") {
        add_bounds(raw, StatisticForm::Uint64, 9, 9);
    }
    SUBCASE("a filter with more values") {
        add_filter(
            raw,
            {dstd::hash::value_hash_int64(1), dstd::hash::value_hash_int64(-2),
             dstd::hash::value_hash_int64(3), dstd::hash::value_hash_int64(4)});
    }
    SUBCASE("a filter of another hash") {
        add_filter(raw, {}, dstd::hash::VALUE_HASH_VERSION + 1);
    }
    SUBCASE("bounds and a filter of nulls alone") {
        raw = RawTable();
        raw.directory.add_node(Field{"c", INT32_TYPE, true}, false);
        raw.directory.parts.push_back(3);
        raw.piece(3, 3, 0, {});
        add_bounds(raw, StatisticForm::Int64, 5, 5);
        add_filter(raw, {});
    }
    write_bytes(path, raw.file());
    check_good(path);
}

TEST_CASE("a false null count is found") {
    ScopedTestDir dir("artifact_verify_nulls");
    const dstd::Path path = dir.file("a.dfa");
    RawTable raw;
    raw.directory.add_node(Field{"c", INT32_TYPE, true}, false);
    raw.directory.parts.push_back(3);
    // The bitmap has two nulls.
    Bytes piece{0b001};
    put(piece, 1, bytes_of(dstd::Span<const std::int32_t>({4, 6})));
    raw.piece(3, 1, 1, piece);
    write_bytes(path, raw.file());
    check_bad(path, "t", {"the part 0", "another number of nulls"});
}

TEST_CASE("a column that a later version wrote is a problem of its item") {
    ScopedTestDir dir("artifact_verify_encoding");
    const dstd::Path path = dir.file("a.dfa");
    RawTable raw = one_part<std::int32_t>(INT32_TYPE, {1, 2});
    raw.directory.pieces[0].encoding = 9;
    write_bytes(path, raw.file());
    check_bad(path, "t", {"the part 0: the column 'c' has an encoding that"});
}

TEST_CASE("a read that fails is an error and no problem") {
    ScopedTestDir dir("artifact_verify_read");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "note", "some text");
    int reads = 0;
    dstd::Function<void()> hook;
    hook = [&] {
        if (++reads < 3) return artifact::detail::call_before_read(&hook);
        const auto file =
            dstd::File::open(path, {.access = dstd::Access::ReadWrite});
        require_ok(file, "open");
        require_ok(file->resize(artifact::detail::FIRST_SESSION), "resize");
    };
    artifact::detail::call_before_read(&hook);
    const auto got = artifact::verify(path);
    artifact::detail::call_before_read(nullptr);
    REQUIRE(!got.has_value());
    CHECK(got.error().is(Condition::Io));
}

TEST_CASE("what the list says about a table is checked") {
    ScopedTestDir dir("artifact_verify_list");
    const dstd::Path path = dir.file("a.dfa");
    using artifact::detail::ItemList;
    SUBCASE("the rows of a whole table") {
        save(path, "t", rows_of(1));
        change_list(path, [](ItemList& l) { l.entries[0].item.rows = 99; });
        check_bad(path, "t", {"has not the rows and columns of the list"});
    }
    SUBCASE("the columns of a whole table") {
        save(path, "t", rows_of(1));
        change_list(path, [](ItemList& l) { l.entries[0].item.columns = 3; });
        check_bad(path, "t", {"has not the rows and columns of the list"});
    }
    const auto save_two = [&] {
        DataFrame frame = rows_of(1);
        frame.columns[1] = numbers_column(dstd::Vector<std::int64_t>(SMALL, 1));
        dstd::Vector<Series> fields;
        fields.push_back(nulls_of(INT64_TYPE, SMALL));
        frame.names.emplace_back("s");
        const dstd::String names[] = {dstd::String("f")};
        frame.columns.push_back(Series::structs(
            dstd::Span<const dstd::String>(names), std::move(fields)));
        frame.names.emplace_back("n");
        frame.columns.push_back(nulls_of(INT64_TYPE, SMALL));
        require_ok(save_part(path, frame, 0), "save_part");
        require_ok(save_part(path, frame, 2), "save_part");
        check_good(path);
    };
    // The nodes are part, v, s, s.f and n.
    const auto schema_of = [](ItemList& l) -> auto& {
        return l.entries[0].table->schema;
    };
    SUBCASE("the rows of a partition") {
        save_two();
        change_list(path, [](ItemList& l) {
            l.entries[0].table->partitions[1].rows = 99;
            l.entries[0].item.rows = 199;
        });
        check_bad(path, "t",
                  {"the partition 2 of the table 't' has not the rows"});
    }
    SUBCASE("the name of a column") {
        save_two();
        change_list(path, [&](ItemList& l) { schema_of(l)[1].name = "w"; });
        check_bad(path, "t",
                  {"the partition 0 of the table 't' has not the column 'w' of "
                   "the list",
                   "the partition 2"});
    }
    SUBCASE("the type of a column") {
        save_two();
        change_list(path, [&](ItemList& l) { schema_of(l)[1].type = 9; });
        check_bad(path, "t",
                  {"the partition 0 of the table 't' has not the column 'v'"});
    }
    SUBCASE("a type that this build does not know") {
        save_two();
        change_list(path, [&](ItemList& l) { schema_of(l)[4].type = 31; });
        check_bad(path, "t",
                  {"the column 'n' has a type that this build does not know"});
    }
    SUBCASE("a column too many") {
        save_two();
        change_list(path, [&](ItemList& l) {
            schema_of(l).push_back(schema_of(l)[1]);
        });
        check_bad(path, "t", {"has not the rows and columns of the list"});
    }
    SUBCASE("a column that is never null") {
        save_two();
        change_list(path, [&](ItemList& l) {
            schema_of(l)[4].flags |= artifact::detail::NODE_NEVER_NULL;
        });
        check_bad(path, "t",
                  {"the partition 0: the column 'n' has nulls, and the list "
                   "says that it has none"});
    }
    SUBCASE("a field that is never null") {
        save_two();
        change_list(path, [&](ItemList& l) {
            schema_of(l)[3].flags |= artifact::detail::NODE_NEVER_NULL;
        });
        check_bad(path, "t", {"the partition 2: the column 's' has nulls"});
    }
    SUBCASE("a column of another type that is never null") {
        require_ok(save_part(path, one("c", nulls_of(INT64_TYPE, 5)), 0),
                   "save");
        require_ok(save_part(path, one("c", texts_column({"x"})), 1), "save");
        change_list(path, [&](ItemList& l) {
            schema_of(l)[0].flags |= artifact::detail::NODE_NEVER_NULL;
        });
        check_bad(path, "t", {"the partition 0: the column 'c' has nulls"});
    }
    SUBCASE("a column with no values") {
        save_two();
        change_list(path,
                    [&](ItemList& l) { schema_of(l)[1].is_empty = true; });
        check_bad(path, "t",
                  {"the partition 0: the column 'v' has values, and the list "
                   "says that it has none"});
    }
    SUBCASE("a partition that is missing") {
        save_two();
        change_list(path,
                    [](ItemList& l) { l.entries[0].item.num_partitions = 4; });
        check_bad(path, "t", {"misses 2 of its 4 partitions: 1, 3"});
    }
    SUBCASE("two partitions inside that changed places") {
        require_ok(save_part(path, rows_of(1), 0), "save_part");
        require_ok(save_part(path, rows_of(2, 2 * SMALL), 1), "save_part");
        change_list(path, [](ItemList& l) {
            auto& p = l.entries[0].table->partitions;
            std::swap(p[0].offset, p[1].offset);
            std::swap(p[0].size, p[1].size);
            std::swap(p[0].directory, p[1].directory);
        });
        check_bad(path, "t", {"the partition 0", "the partition 1"});
    }
}

TEST_CASE("each damaged item has its problems, and a good one has none") {
    ScopedTestDir dir("artifact_verify_two");
    const dstd::Path path = dir.file("a.dfa");
    save_all_kinds(path, ids(1000), 100);
    dstd::Vector<dstd::StringView> done;
    for (const Region& r : regions_of(path)) {
        const bool is_wanted = r.item == "blob" || r.item == "p";
        if (!is_wanted ||
            std::find(done.begin(), done.end(), r.item) != done.end())
            continue;
        flip(path, r.first);
        done.push_back(r.item == "p" ? "p" : "blob");
    }
    REQUIRE(done.size() == 2);
    const Report report = report_of(path);
    INFO(text_of(report));
    REQUIRE(report.problems.size() == 2);
    CHECK(report.problems[0].item == "blob");
    CHECK(report.problems[1].item == "p");
    CHECK(report.items == names_in(path));
}

TEST_CASE("the problems of an item stop at 20 with a count") {
    ScopedTestDir dir("artifact_verify_many");
    const dstd::Path path = dir.file("a.dfa");
    for (const std::size_t bad : {std::size_t{20}, std::size_t{33}}) {
        CAPTURE(bad);
        RawTable raw;
        raw.directory.add_node(Field{"c", INT32_TYPE, true}, false);
        for (std::size_t p = 0; p < 40; ++p) {
            raw.directory.parts.push_back(1);
            raw.piece(1, 0, 1, bytes_of(dstd::Span<const std::int32_t>({7})));
            add_bounds(raw, StatisticForm::Int64, 7, 7 + (p < bad ? -1 : 0), p);
        }
        write_bytes(path, raw.file());
        const Report report = report_of(path);
        INFO(text_of(report));
        REQUIRE(report.problems.size() == (bad == 20 ? 20 : 21));
        for (std::size_t p = 0; p < 20; ++p)
            CHECK(report.problems[p].text.starts_with(
                dstd::fmt<"the part {}: ">(p)));
        if (bad > 20) CHECK(report.problems[20].text == "and 13 more");
        CHECK(report.problems.back().item == "t");
    }
}

TEST_CASE("a table that no reader can open is a problem") {
    ScopedTestDir dir("artifact_verify_unreadable");
    const dstd::Path path = dir.file("a.dfa");
    RawTable raw;
    std::uint64_t columns = 1;
    SUBCASE("a type that this build does not know, and no rows") {
        raw.directory.add_node(
            Field{"c", dataframe::scalar(TypeId::Unknown), true}, false);
    }
    SUBCASE("a number of columns that makes the size of a part zero") {
        raw.directory.add_node(Field{"c", INT32_TYPE, true}, false);
        columns = 1383505805528216371;
    }
    write_bytes(path, raw.file(columns));
    CHECK(!load(path, "t").has_value());
    const auto report = artifact::verify(path);
    CHECK((!report.has_value() || !report->is_ok()));
}

TEST_CASE("changes meanwhile are no problem") {
    ScopedTestDir dir("artifact_verify_changes");
    const dstd::Path path = dir.file("a.dfa");
    save_all_kinds(path, ids(1000), 100);
    const auto save_one = [&](const DataFrame& frame, std::uint64_t number) {
        return save_part(path, frame, number, dstd::nullopt, "changed");
    };
    require_ok(save_one(rows_of(1, LARGE), 0), "save_part");
    SUBCASE("a compact between the list and the items") {
        int reads = 0;
        dstd::Function<void()> hook = [&] {
            // The first two reads are the start pages and the list.
            if (++reads < 3) return artifact::detail::call_before_read(&hook);
            require_ok(save_one(rows_of(2, LARGE), 0), "save_part");
            require_ok(artifact::compact(path), "compact");
        };
        const auto before = names_in(path);
        artifact::detail::call_before_read(&hook);
        const Report report = report_of(path);
        INFO(text_of(report));
        CHECK(reads == 3);
        CHECK(report.is_ok());
        CHECK(report.items == before);
        CHECK(names_in(path) == before);
    }
    SUBCASE("many commits") {
        std::atomic<bool> is_done{false};
        std::atomic<int> runs{0};
        int failed = 0;
        dstd::Thread changes([&] {
            for (std::uint64_t n = 0; n < 30 || runs < 6; ++n) {
                const auto done = n % 5 == 4 ? artifact::compact(path)
                                             : save_one(rows_of(n), n % 3 + 1);
                if (!done) ++failed;
            }
            is_done = true;
        });
        dstd::String problems;
        for (; !is_done; ++runs) {
            const auto report = artifact::verify(path);
            problems += report ? text_of(*report)
                               : dstd::String(report.error().message());
        }
        changes.join();
        CHECK(problems == "");
        CHECK(failed == 0);
    }
}

TEST_CASE("one changed byte anywhere is found when a reader uses it") {
    ScopedTestDir dir("artifact_verify_random");
    struct Base {
        dstd::Path path;
        dstd::Vector<Region> regions;
        dstd::Vector<Bytes> contents;
        dstd::Vector<DataFrame> frames;
        std::size_t size = 0;
    };
    Random random(77);
    dstd::Vector<Base> bases;
    for (int n = 0; n < 6; ++n) {
        Base base;
        base.path = dir.file(dstd::fmt<"{}.dfa">(n));
        dstd::Vector<DataType> types{TEXT, INT64_TYPE};
        for (int i = 0; i < 4; ++i) types.push_back(random_type(random, 2));
        // Then both start pages are there, and bytes that no item uses.
        if (n % 2 == 0) add_note(base.path, "note", "old");
        save_all_kinds(base.path,
                       make_frame(random, types, n * 15, 20,
                                  n % 3 == 0 ? Shape::Few : Shape::Mixed),
                       n * 8);
        base.regions = regions_of(base.path);
        auto frames = frames_of(base.path, base.contents);
        require_ok(frames, "read");
        base.frames = std::move(*frames);
        base.size = read_bytes(base.path).size();
        check_good(base.path);
        bases.push_back(std::move(base));
    }
    int found = 0;
    int unused = 0;
    for (int n = 0; n < 300; ++n) {
        const Base& base = bases[below(random, bases.size())];
        // Most of a small file is the space between the start pages.
        const Region& region = base.regions[below(random, base.regions.size())];
        const std::size_t at = n % 4 != 0 && region.size != 0
                                   ? region.first + below(random, region.size)
                                   : below(random, base.size);
        const bool is_used = std::any_of(
            base.regions.begin(), base.regions.end(), [&](const Region& r) {
                return at >= r.first && at < r.first + r.size;
            });
        CAPTURE(base.path.view());
        CAPTURE(at);
        flip(base.path, at);
        const Report report = report_of(base.path);
        INFO(text_of(report));
        CHECK(report.is_ok() == !is_used);
        ++(report.is_ok() ? unused : found);
        if (report.is_ok()) {
            dstd::Vector<Bytes> contents;
            const auto frames = frames_of(base.path, contents);
            CHECK(frames.has_value());
            CHECK(contents == base.contents);
            for (std::size_t i = 0; frames && i < frames->size(); ++i)
                CHECK(same_frame((*frames)[i], base.frames[i]));
        }
        flip(base.path, at);
    }
    MESSAGE(found, " found, ", unused, " in no used place");
    CHECK(found > 150);
    CHECK(unused > 10);
}

TEST_CASE("a small budget and a stop") {
    ScopedTestDir dir("artifact_verify_budget");
    const dstd::Path path = dir.file("a.dfa");
    {
        Writer writer = open_writer(path);
        require_ok(writer.add_table("t", ids(TWO_PARTS)), "add_table");
        for (int i = 0; i < 50; ++i)
            require_ok(writer.add_table(dstd::fmt<"small{}">(i), ids(10)),
                       "add_table");
        for (std::uint64_t n = 0; n < 50; ++n)
            require_ok(writer.add_table("p", rows_of(n, 10), {.partition = n}),
                       "add_table");
        require_ok(writer.commit(), "commit");
    }
    {
        // The filters come in slices of a few rows then.
        const dftu_utils_test::BudgetGuard small(std::size_t{64} << 10);
        check_good(path);
        for (const Region& r : regions_of(path)) {
            if (r.what != "a filter") continue;
            for (const std::size_t at : {r.first, r.first + r.size - 1}) {
                flip(path, at);
                check_bad(path, "t", {"the column", "a filter"});
                flip(path, at);
            }
        }
    }
    coro::StopSource stop;
    int reads = 0;
    dstd::Function<void()> hook;
    hook = [&] {
        if (++reads == 5)
            stop.request_stop();
        else
            artifact::detail::call_before_read(&hook);
    };
    artifact::detail::call_before_read(&hook);
    const auto before = artifact::detail::io_counters().reads;
    const auto got = default_runtime().block_on(coro::with_stop_token(
        artifact::detail::verify_task(path), stop.token()));
    artifact::detail::call_before_read(nullptr);
    REQUIRE(!got.has_value());
    CHECK(got.error().is(Condition::Cancelled));
    CHECK(artifact::detail::io_counters().reads - before < 60);
}

// The last two start the threads of the runtime.
TEST_CASE("a table larger than memory is checked") {
    ScopedTestDir dir("artifact_verify_large");
    const dstd::Path path = dir.file("a.dfa");
    // One value takes no room in the file.
    constexpr std::int64_t ROWS = 8'000'000;
    save(path, "t",
         one("c", numbers_column(dstd::Vector<std::int64_t>(ROWS, 7))));
    constexpr std::size_t ROOM = std::size_t{32} << 20;
    REQUIRE(ROWS * sizeof(std::int64_t) > ROOM);
    const CapGuard small(cap_with(ROOM));
    CHECK(load(path, "t").error().is(Condition::OutOfMemory));
    // The threads of the pool can still hold what the failed load took.
    heap_base();
    check_good(path);
}

TEST_CASE("the memory that the process holds is not free") {
    ScopedTestDir dir("artifact_verify_held");
    const dstd::Path path = dir.file("a.dfa");
    const std::size_t threads =
        std::max<std::size_t>(default_runtime().threads(), 4);
    // A part for each thread, of 16384 rows that take almost 4 MiB.
    constexpr std::size_t FIELDS = 30;
    const Series numbers =
        numbers_column(dstd::Vector<std::int64_t>(threads * 16384, 7));
    dstd::Vector<dstd::String> names;
    dstd::Vector<Series> fields;
    for (std::size_t f = 0; f < FIELDS; ++f) {
        names.push_back(dstd::fmt<"f{}">(f));
        fields.push_back(numbers.share());
    }
    save(path, "t", one("c", Series::structs(names, std::move(fields))));
    const std::size_t room = threads * (std::size_t{2} << 20);
    const dstd::Vector<std::uint8_t> held(4 * room, 1);
    const CapGuard small(cap_with(room));
    check_good(path);
}
