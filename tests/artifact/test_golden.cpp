// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <artifact/files.h>
#include <dftracer/utils/artifact/change.h>
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/list_change.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dstd/file.h>

// Files that an earlier version or another program wrote. Every later version
// must read them.
using namespace dftracer::utils;
using namespace dftracer::utils::artifact::test_files;
using artifact::File;
using artifact::Kind;
using artifact::Writer;
using artifact::detail::PieceEncoding;

namespace {

const dstd::Path GOLDEN(dstd::StringView(ARTIFACT_TEST_DATA "/v1.dfa"));
const dstd::Path PARTS(dstd::StringView(ARTIFACT_TEST_DATA "/partitions.dfa"));
const dstd::Path TRIAL(dstd::StringView(ARTIFACT_TEST_DATA "/trial.dfa"));

/// The rows of a table of v1.dfa. A change here breaks the comparison with the
/// file, never the other way round.
DataFrame golden_rows(Shape shape) {
    Random random(100 + static_cast<std::uint64_t>(shape));
    dstd::Vector<DataType> types = flat_types();
    const DataType& text = types[12];
    const DataType& number = types[4];
    types.push_back(dataframe::list_of(number, "element"));
    types.push_back(dataframe::list_of(dataframe::list_of(text, ""), "item"));
    DataType large;
    large.id = TypeId::LargeList;
    large.fields.push_back(Field{"item", text, true});
    types.push_back(large);
    DataType fixed;
    fixed.id = TypeId::FixedSizeList;
    fixed.set_fixed_size(3);
    fixed.fields.push_back(Field{"item", number, true});
    types.push_back(fixed);
    DataType pair;
    pair.id = TypeId::Struct;
    pair.fields.push_back(Field{"key", text, true});
    pair.fields.push_back(Field{"value", number, true});
    types.push_back(pair);
    DataType map;
    map.id = TypeId::Map;
    map.fields.push_back(Field{"entries", pair, true});
    types.push_back(map);
    return make_frame(random, types, 60, 25, shape);
}

DataFrame indexed_rows() {
    const dstd::Vector<dstd::StringView> index{"c4", "c12"};
    auto out = golden_rows(Shape::Rising).with_index(index);
    require_ok(out, "with_index");
    return std::move(*out);
}

Bytes blob() { return {0, 1, 2, 255}; }

constexpr dstd::StringView PART_FOLDER = "partitions.dfa.parts";

/// Puts the partition @p number of the table `t` of partitions.dfa in the part
/// file @p own. A Writer makes such a file only for more than 1 MiB.
void put_part_file(std::uint64_t number, std::uint64_t own) {
    auto target = artifact::detail::open_target(PARTS, true);
    require_ok(target, "open_target");
    artifact::detail::FileState& state = (*target)->state;
    artifact::detail::ListChange change;
    artifact::detail::Partition& part = change.partition;
    part.number = number;
    part.file = dstd::fmt<"{}/{}">(
        PART_FOLDER, artifact::detail::PartName{*state.list.id, own}.text());
    const dstd::Path beside(PARTS.view().parent());
    require_ok(artifact::detail::make_folder(beside / PART_FOLDER),
               "make_folder");
    save(beside / part.file, "t", numbers(static_cast<std::int64_t>(own), 50));
    const auto made = state_of(beside / part.file);
    part.rows = made.list.entries[0].item.rows;
    part.size = made.page.end;
    part.list_crc = made.page.list.crc;
    part.directory_size = made.list.entries[0].content->decoded;
    change.act = artifact::detail::ListChange::Act::PutPartition;
    change.entry.item = made.list.entries[0].item;
    change.schema = state.list.find("t")->table->schema;
    require_ok(artifact::detail::play(state.list, {&change, 1}, 0), "play");
    for (auto& dropped : state.list.dropped) dropped.dropped_us = 1;
    artifact::detail::Output out((*target)->file, state.page.end);
    require_ok(out.align_to(artifact::detail::SESSION_ALIGN), "align_to");
    const auto page = artifact::detail::write_list(out, state.list, state.page);
    require_ok(page, "write_list");
    require_ok(artifact::detail::write_page(
                   (*target)->file, *page,
                   state.page_offset == artifact::detail::PAGE_A
                       ? artifact::detail::PAGE_B
                       : artifact::detail::PAGE_A),
               "write_page");
}

}  // namespace

// tests/artifact/data/v1.dfa was made once, by the first version of the format:
//   build/build-tests/tests/artifact/test_golden --no-skip -tc="writes v1.dfa"
// Never make it again to get a passing test.
TEST_CASE("writes v1.dfa" * doctest::skip()) {
    REQUIRE(!*dstd::fs::exists(GOLDEN));
    save(GOLDEN, "random", golden_rows(Shape::Mixed));
    save(GOLDEN, "gone", golden_rows(Shape::Constant));
    auto writer = Writer::open(GOLDEN);
    require_ok(writer, "open");
    require_ok(writer->remove("gone"), "remove");
    require_ok(writer->add_table("few", golden_rows(Shape::Few),
                                 {.meta = R"({"by":"test_golden"})"}),
               "add_table");
    require_ok(writer->add_table("constant", golden_rows(Shape::Constant)),
               "add_table");
    require_ok(writer->add_table("indexed", indexed_rows()), "add_table");
    require_ok(writer->add_note("note", "a note"), "add_note");
    require_ok(writer->add_blob("blob", blob(), "application/x-test"),
               "add_blob");
    require_ok(writer->commit(), "commit");
}

TEST_CASE("the file of version 1 reads as it was written") {
    const auto file = File::open(GOLDEN);
    REQUIRE(file.has_value());
    dstd::Vector<dstd::String> names;
    for (const artifact::Item& item : file->items()) names.push_back(item.name);
    CHECK(names == dstd::Vector<dstd::String>{"random", "few", "constant",
                                              "indexed", "note", "blob"});
    CHECK(file->items()[1].meta == R"({"by":"test_golden"})");
    CHECK(file->items()[5].kind == Kind::Blob);
    CHECK(file->items()[5].meta == R"({"media_type":"application/x-test"})");
    CHECK(*file->bytes("blob") == blob());
    CHECK(*file->bytes("note") == Bytes{'a', ' ', 'n', 'o', 't', 'e'});
    for (const bool is_trusted : {false, true}) {
        CHECK(same_frame(*load(GOLDEN, "random", is_trusted),
                         golden_rows(Shape::Mixed)));
        CHECK(same_frame(*load(GOLDEN, "few", is_trusted),
                         golden_rows(Shape::Few)));
        CHECK(same_frame(*load(GOLDEN, "constant", is_trusted),
                         golden_rows(Shape::Constant)));
        CHECK(same_frame(*load(GOLDEN, "indexed", is_trusted), indexed_rows()));
    }
}

// tests/artifact/data/partitions.dfa and its folder were made once, as v1.dfa.
TEST_CASE("writes partitions.dfa" * doctest::skip()) {
    REQUIRE(!*dstd::fs::exists(PARTS));
    Writer writer = open_writer(PARTS);
    require_ok(writer.add_note("note", "a note"), "add_note");
    require_ok(writer.add_table("t", numbers(0, 50),
                                {.meta = R"({"by":"test_golden"})",
                                 .partition = 0,
                                 .num_partitions = 3}),
               "add_table");
    require_ok(writer.commit(), "commit");
    put_part_file(2, 1000);
    put_part_file(1, 2000);
    put_part_file(2, 3000);
    require_ok(dstd::fs::remove(PARTS.view().parent() /
                                state_of(PARTS).list.dropped[0].file),
               "remove");
}

TEST_CASE("the file with partitions reads as it was written") {
    const auto file = File::open(PARTS);
    REQUIRE(file.has_value());
    REQUIRE(file->items().size() == 2);
    CHECK(text_of(*file, "note") == "a note");
    const artifact::Item& item = file->items()[1];
    CHECK(item.name == "t");
    CHECK(item.meta == R"({"by":"test_golden"})");
    CHECK(item.rows == 150);
    CHECK(item.partition_count == 3);
    CHECK(item.num_partitions == 3);
    const auto state = state_of(PARTS);
    REQUIRE(state.list.dropped.size() == 1);
    CHECK(state.list.dropped[0].file.starts_with(PART_FOLDER));
    for (const bool is_trusted : {false, true}) {
        const auto got = load(PARTS, "t", is_trusted);
        REQUIRE(got.has_value());
        REQUIRE(got->num_rows() == 150);
        const DataFrame want[] = {numbers(0, 50), numbers(2000, 50),
                                  numbers(3000, 50)};
        for (std::size_t c = 0; c < 2; ++c) {
            const Series column = got->columns[c].materialize();
            for (std::int64_t i = 0; i < 150; ++i) {
                const DataFrame& part = want[i / 50];
                CHECK(same_cell(*column.handle(), i, *part.columns[c].handle(),
                                i % 50));
            }
        }
    }
}

TEST_CASE("the file of version 1 has every type and encoding") {
    const auto file = dstd::File::open(GOLDEN, {});
    REQUIRE(file.has_value());
    const auto state = artifact::detail::read_file_state(*file);
    REQUIRE(state.has_value());
    dstd::Vector<bool> types(31);
    dstd::Vector<bool> encodings(7);
    const Bytes all = read_bytes(GOLDEN);
    for (const artifact::detail::Entry& entry : state->list.entries) {
        if (entry.item.kind != Kind::Table) continue;
        auto bytes = artifact::detail::room_for(entry.content->decoded, "");
        REQUIRE(bytes.has_value());
        const auto size = static_cast<std::size_t>(entry.content->decoded);
        REQUIRE(artifact::detail::unpack(
                    *entry.content,
                    {all.data() + entry.offset + entry.content->offset,
                     entry.content->stored},
                    {dataframe::writable(*bytes), size}, "directory")
                    .has_value());
        const auto directory = artifact::detail::Directory::parse(
            std::move(*bytes), size, entry.item.size);
        REQUIRE(directory.has_value());
        for (std::uint32_t n = 0; n < directory->nodes().size(); ++n) {
            types[directory->nodes()[n].type_number] = true;
            encodings[directory->piece(0, n).encoding] = true;
        }
    }
    for (std::size_t t = 1; t < types.size(); ++t) {
        CAPTURE(t);
        CHECK(types[t]);
    }
    for (std::size_t e = 0; e < encodings.size(); ++e) {
        CAPTURE(e);
        CHECK(encodings[e]);
    }
}

// tests/artifact/data/trial.dfa was made by the trial of the format in Python
// (zlib, zstandard and xxhash, none of our code), written from the text of the
// format alone. 500 rows in parts of 100, filters on `id` and `unique`, and a
// second change of the file that replaces the note `old`.
TEST_CASE("a file that another program wrote reads right") {
    const auto file = File::open(TRIAL);
    REQUIRE(file.has_value());
    REQUIRE(file->items().size() == 2);
    CHECK(file->items()[0].name == "rows");
    CHECK(file->items()[0].rows == 500);
    CHECK(file->items()[0].engine == "python trial");
    CHECK(file->items()[0].meta == R"({"by": "trial"})");
    dstd::String note;
    for (int i = 0; i < 50; ++i)
        note +=
            "gr\xc3\xbc\xc3\x9f"
            "e";
    CHECK(*file->bytes("old") == Bytes(note.begin(), note.end()));

    dstd::Vector<std::int64_t> ids;
    dstd::Vector<dstd::String> names;
    dstd::Vector<dstd::String> uniques;
    for (std::int64_t i = 0; i < 500; ++i) {
        ids.push_back(i * 3 - 10);
        names.push_back(dstd::fmt<"name {}">(i % 10));
        uniques.push_back(dstd::fmt<"{}">(i * 7919 % 10007));
    }
    const auto got = load(TRIAL, "rows");
    REQUIRE(got.has_value());
    REQUIRE(got->num_rows() == 500);
    CHECK(got->names[5] == "pair");
    const auto same = [&](std::size_t column, const Series& want) {
        for (std::int64_t i = 0; i < 500; ++i)
            if (!same_cell(*got->columns[column].materialize().handle(), i,
                           *want.handle(), i))
                return false;
        return true;
    };
    CHECK(same(0, Series::flat_i64(ids.data(), 500)));
    CHECK(same(2, Series::strings(names)));
    CHECK(same(3, Series::strings(uniques)));
    const Series half = got->columns[1].materialize();
    const Series list = got->columns[4].materialize();
    const Series pair = got->columns[5].materialize();
    CHECK(half.null_count() == 72);
    CHECK(list.null_count() == 46);
    CHECK(pair.null_count() == 39);
    CHECK(half.data<double>()[15] == 7.5);
    const dftu_series& lists = *list.handle();
    REQUIRE(offset_at(lists, 51) - offset_at(lists, 50) == 2);
    const std::int64_t at = offset_at(lists, 50);
    CHECK(list.child(0).materialize().data<std::int64_t>()[at] == 50);
    CHECK(list.child(0).materialize().data<std::int64_t>()[at + 1] == 51);
    CHECK(pair.child(0).materialize().data<std::int64_t>()[499] == 499);
    CHECK(pair.child(1).materialize().string_at(499) == "xxx");

    // The filters of the other program answer our hash.
    const auto plan = plan_of(TRIAL, "rows", true);
    REQUIRE(plan.has_value());
    for (const std::int64_t row : {0, 99, 100, 250, 499}) {
        CAPTURE(row);
        const auto r = static_cast<std::size_t>(row);
        const auto text = collect(
            plan->filter(expr_cmp(dataframe::CmpOp::Eq, dataframe::expr_col(3),
                                  dataframe::str(uniques[r]))));
        const auto id = collect(
            plan->filter(expr_cmp(dataframe::CmpOp::Eq, dataframe::expr_col(0),
                                  dataframe::i64(ids[r]))));
        REQUIRE((text.has_value() && id.has_value()));
        const dstd::Vector<std::int64_t> one{row};
        CHECK(same_frame(*text, got->take(one)));
        CHECK(same_frame(*id, got->take(one)));
    }
    const std::uint64_t before = artifact::detail::io_counters().reads;
    const auto none = collect(
        plan->filter(expr_cmp(dataframe::CmpOp::Eq, dataframe::expr_col(3),
                              dataframe::str("not there"))));
    CHECK(none->num_rows() == 0);
    // The rows of the filters alone, which one read holds.
    CHECK(artifact::detail::io_counters().reads - before == 1);
}
