// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <artifact/files.h>
#include <dataframe/cap_guard.h>
#include <dataframe/heap_room.h>
#include <dftracer/utils/artifact/directory.h>
#include <dftracer/utils/artifact/item_reader.h>
#include <dftracer/utils/artifact/piece_encoder.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/store/crc.h>

using namespace dftracer::utils;
using namespace dftracer::utils::artifact::test_files;
using artifact::File;
using artifact::Writer;

namespace {

using dstd::Condition;

Bytes le32(std::initializer_list<std::uint32_t> words) {
    Bytes out;
    for (const std::uint32_t w : words) dstd::append_u32_le(out, w);
    return out;
}

Bytes join(Bytes a, Bytes b) {
    Bytes out = std::move(a);
    out.insert(out.end(), b.begin(), b.end());
    return out;
}

/// A table of one column @p type with one part of @p rows rows.
RawTable raw_table(const DataType& type, std::uint64_t rows) {
    RawTable raw;
    raw.directory.add_node(Field{"c", type, true}, false);
    raw.directory.parts.push_back(rows);
    return raw;
}

class Damage {
   public:
    dstd::Path path() const { return dir_.file("x.dfa"); }

    /// The condition that a read of the table `t` in @p bytes fails with.
    dstd::Condition refusal(Bytes bytes) const {
        write_bytes(path(), bytes);
        const auto got = load(path(), "t");
        REQUIRE(!got.has_value());
        INFO(dstd::String(got.error().message()));
        return got.error().condition();
    }

    std::int64_t rows(Bytes bytes) const {
        write_bytes(path(), bytes);
        const auto got = load(path(), "t");
        INFO((got ? dstd::String() : dstd::String(got.error().message())));
        REQUIRE(got.has_value());
        return got->num_rows();
    }

   private:
    ScopedTestDir dir_{"artifact_damage"};
};

const DataType INT32_TYPE = dataframe::scalar(TypeId::Int32);
const DataType INT64_TYPE = dataframe::scalar(TypeId::Int64);
const DataType TEXT = dataframe::scalar(TypeId::String);

dstd::Result<artifact::detail::Directory> parse_directory(
    const Bytes& bytes, std::uint64_t item_size = 0) {
    DFTRACER_UTILS_TRY(memory::BufferView view,
                       artifact::detail::room_for(bytes.size(), "a test"));
    std::memcpy(dataframe::writable(view), bytes.data(), bytes.size());
    return artifact::detail::Directory::parse(std::move(view), bytes.size(),
                                              item_size);
}

/// A directory of @p count columns that share one name of @p size bytes.
Bytes shared_name(std::size_t count, std::size_t size) {
    artifact::detail::DirectoryBuilder directory;
    directory.add_node({dstd::String(size, 'n'), INT64_TYPE, true}, false);
    const Bytes node = directory.nodes;
    for (std::size_t i = 1; i < count; ++i)
        directory.nodes.insert(directory.nodes.end(), node.begin(), node.end());
    return directory.encode();
}

/// A directory of @p count empty sections that no build knows.
Bytes unknown_sections(std::uint32_t count) {
    Bytes out = le32({count, 0});
    for (std::uint32_t i = 0; i < count; ++i)
        for (const std::uint32_t word : {1000 + i, 0U, 0U, 0U, 0U, 0U, 0U, 0U})
            dstd::append_u32_le(out, word);
    return out;
}

/// A file with many kinds of columns and its table.
DataFrame rich_frame(std::int64_t rows = 300) {
    Random random(9);
    dstd::Vector<DataType> types = flat_types();
    for (int i = 0; i < 6; ++i) types.push_back(random_type(random, 3));
    return make_frame(random, types, rows, 20, Shape::Few);
}

}  // namespace

// First, because a child of a process with the threads of a runtime can hang.
TEST_CASE("a directory that takes much memory is an error at the hard limit") {
    Bytes bytes;
    SUBCASE("many nodes with one long name") {
        bytes = shared_name(1000, std::size_t{128} << 10);
    }
    SUBCASE("many sections") { bytes = unknown_sections(1'000'000); }
    CHECK(dftu_utils_test::status_in_child([&] {
              const CapGuard small(
                  cap_with(bytes.size() + (std::size_t{4} << 20)));
              const auto got = parse_directory(bytes);
              return !got && got.error().is(Condition::OutOfMemory) ? 0 : 1;
          }) == 0);
}

TEST_CASE("a directory counts a name for each node that uses it") {
    constexpr std::size_t COUNT = 64;
    constexpr std::size_t SIZE = std::size_t{64} << 10;
    const auto got = parse_directory(shared_name(COUNT, SIZE));
    require_ok(got, "parse");
    CHECK(got->nodes().size() == COUNT);
    CHECK(got->bytes() >= COUNT * SIZE);
}

TEST_CASE("a changed byte gives an error or the right answer") {
    ScopedTestDir dir("artifact_flip");
    const dstd::Path path = dir.file("a.dfa");
    const DataFrame first = rich_frame(100);
    const DataFrame frame = rich_frame();
    save(path, "t", first);
    save(path, "t", frame);
    const Bytes good = read_bytes(path);
    Random random(10);
    int refused = 0;
    int right = 0;
    for (int n = 0; n < 1500; ++n) {
        Bytes bytes = good;
        for (std::uint64_t k = below(random, 3) + 1; k > 0; --k) {
            const std::size_t at =
                below(random, 10) < 7
                    ? below(random, bytes.size())
                    : below(random, 64) + (below(random, 2) != 0 ? 16384 : 0);
            bytes[at] = static_cast<std::uint8_t>(random());
        }
        if (below(random, 10) == 0) bytes.resize(below(random, bytes.size()));
        write_bytes(path, bytes);
        CAPTURE(n);
        const auto got = load(path, "t", true);
        if (!got) {
            ++refused;
        } else {
            ++right;
            // Damage to the newer start page can show the state before.
            const bool is_first = got->num_rows() == first.num_rows();
            REQUIRE(same_frame(*got, is_first ? first : frame));
        }
    }
    MESSAGE(refused, " refused, ", right, " right");
    CHECK(refused > 100);
    CHECK(right > 10);
}

TEST_CASE("each prefix of a file is refused") {
    ScopedTestDir dir("artifact_cut");
    const dstd::Path path = dir.file("a.dfa");
    Random random(11);
    save(path, "t", make_frame(random, {INT64_TYPE}, 50, 0, Shape::Mixed));
    const Bytes good = read_bytes(path);
    for (std::size_t size = 0; size < good.size();
         size += size < 32'000 ? 977 : 13) {
        CAPTURE(size);
        write_bytes(path,
                    Bytes(good.begin(),
                          good.begin() + static_cast<std::ptrdiff_t>(size)));
        const auto file = File::open(path);
        REQUIRE(!file.has_value());
        CHECK(file.error().is(Condition::Parse));
    }
}

// The checksums find an accident. These bytes have right checksums, as those of
// somebody who means harm.
TEST_CASE("a directory with changed bytes and a right checksum is safe") {
    ScopedTestDir dir("artifact_fuzz_directory");
    const dstd::Path path = dir.file("a.dfa");
    save(path, "t", rich_frame());
    const auto file = dstd::File::open(path, {});
    const auto state = artifact::detail::read_file_state(*file);
    REQUIRE(state.has_value());
    const artifact::detail::Entry& entry = state->list.entries[0];
    const Bytes whole = read_bytes(path);
    RawTable raw;
    raw.item.assign(whole.begin() + static_cast<std::ptrdiff_t>(entry.offset),
                    whole.begin() + static_cast<std::ptrdiff_t>(
                                        entry.offset + entry.content->offset));
    raw.directory.parts.push_back(300);
    Bytes good(entry.content->decoded);
    REQUIRE(artifact::detail::unpack(
                *entry.content,
                {whole.data() + entry.offset + entry.content->offset,
                 entry.content->stored},
                good, "directory")
                .has_value());
    const std::uint64_t columns = entry.item.columns;
    write_bytes(path, raw.file_with(good, columns));
    REQUIRE(same_frame(*load(path, "t"), rich_frame()));
    Random random(12);
    int refused = 0;
    for (int n = 0; n < 3000; ++n) {
        Bytes bytes = good;
        for (std::uint64_t k = below(random, 2) + 1; k > 0; --k)
            bytes[below(random, bytes.size())] = static_cast<std::uint8_t>(
                below(random, 2) != 0 ? random() : 0xff);
        if (below(random, 20) == 0) bytes.resize(below(random, bytes.size()));
        write_bytes(path, raw.file_with(bytes, columns));
        refused += load(path, "t", below(random, 2) != 0) ? 0 : 1;
    }
    CHECK(refused > 1000);
}

TEST_CASE("pieces with changed bytes and right checksums are safe") {
    ScopedTestDir dir("artifact_fuzz_pieces");
    const dstd::Path path = dir.file("a.dfa");
    Random random(13);
    int refused = 0;
    for (int n = 0; n < 2500; ++n) {
        const DataType type = random_type(random, 3);
        const Series column =
            make_column(random, type, 40, below(random, 2) != 0 ? 30 : 0,
                        static_cast<Shape>(below(random, 4)));
        const Field field{"c", column.data_type(), true};
        const auto encoded = artifact::detail::encode_column(field, column);
        REQUIRE(encoded.has_value());
        RawTable raw;
        raw.directory.add_node(field, false);
        raw.directory.parts.push_back(40);
        const std::uint64_t bad = below(random, encoded->pieces.size());
        for (std::size_t i = 0; i < encoded->pieces.size(); ++i) {
            const auto& piece = encoded->pieces[i];
            Bytes bytes = piece.small;
            int encoding = static_cast<int>(piece.encoding);
            if (i == bad) {
                if (!bytes.empty() && below(random, 4) != 0)
                    bytes[below(random, bytes.size())] =
                        static_cast<std::uint8_t>(random());
                else if (below(random, 2) != 0)
                    bytes.resize(below(random, bytes.size() + 9));
                else
                    encoding = static_cast<int>(below(random, 8));
            }
            raw.piece(piece.values, piece.nulls, encoding, bytes);
        }
        write_bytes(path, raw.file());
        refused += load(path, "t") ? 0 : 1;
    }
    CHECK(refused > 500);
}

TEST_CASE_FIXTURE(Damage, "sizes that a file only claims take no memory") {
    constexpr std::uint64_t HUGE_ROWS = std::uint64_t{1} << 45;
    SUBCASE("a constant with many values") {
        RawTable raw = raw_table(INT64_TYPE, HUGE_ROWS);
        raw.piece(HUGE_ROWS, 0, 2, Bytes(8, 1));
        CHECK(refusal(raw.file()) == Condition::OutOfMemory);
    }
    SUBCASE("a constant text with many values") {
        RawTable raw = raw_table(TEXT, HUGE_ROWS);
        raw.piece(HUGE_ROWS, 0, 2, Bytes(8, 'x'));
        CHECK(refusal(raw.file()) == Condition::OutOfMemory);
    }
    SUBCASE("a constant text whose copies pass the offsets of the type") {
        RawTable raw = raw_table(TEXT, 100'000);
        raw.piece(100'000, 0, 2, Bytes(100'000, 'x'));
        CHECK(refusal(raw.file()) == Condition::Parse);
    }
    SUBCASE("many nulls") {
        RawTable raw = raw_table(INT64_TYPE, INT64_MAX);
        raw.piece(INT64_MAX, INT64_MAX, 0, {});
        CHECK(refusal(raw.file()) == Condition::OutOfMemory);
    }
    SUBCASE("more rows than a table can have") {
        RawTable raw = raw_table(INT64_TYPE, UINT64_MAX);
        raw.piece(UINT64_MAX, 0, 2, Bytes(8, 1));
        CHECK(refusal(raw.file()) == Condition::Parse);
    }
    SUBCASE("a list that is wider than any memory") {
        DataType list;
        list.id = TypeId::FixedSizeList;
        list.set_fixed_size(INT32_MAX);
        list.fields.push_back(Field{"", INT64_TYPE, true});
        RawTable raw = raw_table(list, HUGE_ROWS);
        raw.piece(HUGE_ROWS, 0, 0, {});
        raw.piece(HUGE_ROWS * INT32_MAX, 0, 2, Bytes(8, 1));
        CHECK(refusal(raw.file()) == Condition::Parse);
    }
    SUBCASE("a zstd frame that is larger than its record says") {
        RawTable raw = raw_table(INT64_TYPE, 2);
        raw.piece(2, 0, 1, Bytes(std::size_t{32} << 20, 0));
        raw.directory.blocks[0].decoded = 16;
        raw.directory.pieces[0].size = 16;
        CHECK(refusal(raw.file()) == Condition::Parse);
    }
    SUBCASE("a block over the limit") {
        RawTable raw = raw_table(INT64_TYPE, 2);
        raw.piece(2, 0, 1, Bytes(16, 0));
        raw.directory.blocks[0].decoded = (64U << 20) + 1;
        CHECK(refusal(raw.file()) == Condition::Parse);
    }
    SUBCASE("a directory that claims more than its limit") {
        const Bytes item(8, 0);
        CHECK(
            refusal(file_of(
                item,
                list_of(
                    R"("name":"t","kind":"table","kind_version":1,"offset":32768,"size":8,"directory":{"offset":0,"stored":8,"decoded":1099511627776,"codec":1,"crc":0},"rows":0,"columns":0)"))) !=
            Condition::OutOfMemory);
    }
}

// Each piece names every block, so a check that adds up the blocks piece by
// piece takes 10^12 steps.
TEST_CASE_FIXTURE(Damage, "pieces of very many blocks are refused at once") {
    constexpr std::uint32_t MANY = 1'000'000;
    RawTable raw;
    raw.directory.add_node(Field{"c", INT64_TYPE, true}, false);
    raw.directory.parts.assign(MANY, 1);
    SUBCASE("of no bytes") {
        raw.directory.blocks.resize(MANY);
        raw.directory.blocks[0] = {0, 8, 8, 0, 0};
        raw.item.resize(8);
    }
    SUBCASE("of one byte") {
        raw.directory.blocks.assign(MANY, {0, 1, 1, 0, 0});
        raw.item.resize(8);
    }
    artifact::detail::PieceRecord piece;
    piece.values = 1;
    piece.encoding = 1;
    piece.block_count = MANY;
    piece.size = 8;
    raw.directory.pieces.assign(MANY, piece);
    CHECK(refusal(raw.file()) == Condition::Parse);
}

TEST_CASE("columns that share a million blocks count them once") {
    constexpr std::uint32_t MANY = 1'000'000;
    constexpr std::size_t COLUMNS = 16;
    artifact::detail::DirectoryBuilder directory;
    directory.parts = {MANY / 8};
    directory.blocks.assign(MANY, {0, 1, 1, 0, 0});
    artifact::detail::PieceRecord piece;
    piece.values = MANY / 8;
    piece.encoding = 1;
    piece.block_count = MANY;
    piece.size = MANY;
    for (std::size_t c = 0; c < COLUMNS; ++c) {
        directory.add_node(Field{dstd::fmt<"c{}">(c), INT64_TYPE, true}, false);
        directory.pieces.push_back(piece);
    }
    const auto parsed = parse_directory(directory.encode(), 8);
    require_ok(parsed, "parse");
    const auto blocks =
        artifact::detail::blocks_of(*parsed, 0, parsed->roots());
    REQUIRE(blocks.size() == MANY);
    CHECK(blocks.front() == 0);
    CHECK(blocks.back() == MANY - 1);
    CHECK(blocks.capacity() <= 2 * std::size_t{MANY});
}

TEST_CASE_FIXTURE(Damage, "pieces that do not fit are refused") {
    const Bytes four = le32({1, 2, 3, 4});
    SUBCASE("too few and too many values") {
        for (const std::uint64_t rows : {3, 5}) {
            RawTable raw = raw_table(INT32_TYPE, rows);
            raw.piece(rows, 0, 1, four);
            CHECK(refusal(raw.file()) == Condition::Parse);
        }
    }
    SUBCASE("a bitmap with another number of nulls, or bits after the end") {
        for (const int bits : {0b0001, 0b1111, 0b10011}) {
            RawTable raw = raw_table(INT32_TYPE, 4);
            raw.piece(4, 2, 1,
                      join({static_cast<std::uint8_t>(bits)}, le32({1, 2})));
            CHECK(refusal(raw.file()) == Condition::Parse);
        }
        RawTable raw = raw_table(INT32_TYPE, 4);
        raw.piece(4, 2, 1, join({0b0101}, le32({1, 2})));
        CHECK(rows(raw.file()) == 4);
    }
    SUBCASE("a code that is not in the dictionary") {
        // Two entries of one byte, then a code for each of four rows.
        const Bytes head =
            join(le32({2, 1}), {1, 1, 0, 0, 0, 0, 0, 0, 'a', 'b'});
        RawTable good = raw_table(TEXT, 4);
        good.piece(4, 0, 6, join(head, {0, 1, 1, 0}));
        CHECK(rows(good.file()) == 4);
        RawTable raw = raw_table(TEXT, 4);
        raw.piece(4, 0, 6, join(head, {0, 1, 2, 0}));
        CHECK(refusal(raw.file()) == Condition::Parse);
        RawTable empty = raw_table(TEXT, 4);
        empty.piece(4, 0, 6, join(le32({0, 1}), {0, 0, 0, 0}));
        CHECK(refusal(empty.file()) == Condition::Parse);
    }
    SUBCASE("lengths that do not add up") {
        for (const int length : {0, 2, 255}) {
            RawTable raw = raw_table(TEXT, 1);
            raw.piece(1, 0, 5,
                      {static_cast<std::uint8_t>(length), 0, 0, 0, 'a'});
            CHECK(refusal(raw.file()) == Condition::Parse);
        }
    }
    SUBCASE("a list whose values have another number") {
        RawTable raw = raw_table(dataframe::list_of(INT32_TYPE, ""), 1);
        raw.piece(1, 0, 5, {3, 0, 0, 0});
        raw.piece(4, 0, 1, four);
        CHECK(refusal(raw.file()) == Condition::Parse);
    }
    SUBCASE("an encoding that the type does not have") {
        for (const int encoding : {0, 5, 6}) {
            RawTable raw = raw_table(INT32_TYPE, 4);
            raw.piece(4, 0, encoding, four);
            CHECK(refusal(raw.file()) == Condition::Parse);
        }
        RawTable raw = raw_table(dataframe::scalar(TypeId::Float32), 4);
        raw.piece(4, 0, 4, four);
        CHECK(refusal(raw.file()) == Condition::Parse);
    }
    SUBCASE("a null in a column that has none") {
        RawTable raw = raw_table(INT32_TYPE, 4);
        raw.directory.mark(0, artifact::detail::NODE_NEVER_NULL);
        raw.piece(4, 4, 0, {});
        CHECK(refusal(raw.file()) == Condition::Parse);
    }
}

TEST_CASE_FIXTURE(Damage, "a zone has at most 255 bytes") {
    for (const std::size_t size : {255, 256}) {
        RawTable raw = raw_table(dataframe::scalar(TypeId::Timestamp)
                                     .set_time_unit(TimeUnit::Milli)
                                     .set_timezone(dstd::String(size, 'z')),
                                 2);
        raw.piece(2, 0, 2, Bytes(8, 1));
        if (size == 255)
            CHECK(rows(raw.file()) == 2);
        else
            CHECK(refusal(raw.file()) == Condition::Parse);
    }
}

TEST_CASE_FIXTURE(Damage, "what a later version adds fails only where it is") {
    RawTable raw;
    for (const char* name : {"known", "later"})
        raw.directory.add_node(Field{name, INT32_TYPE, true}, false);
    raw.directory.parts.push_back(2);
    raw.piece(2, 0, 1, le32({1, 2}));
    raw.piece(2, 0, 1, le32({3, 4}));
    const auto check_known = [&](Bytes bytes) {
        write_bytes(path(), bytes);
        auto plan = plan_of(path(), "t");
        REQUIRE(plan.has_value());
        CHECK(collect(plan->select({"known"})).has_value());
        const auto later = collect(plan->select({"later"}));
        REQUIRE(!later.has_value());
        CHECK(later.error().is(Condition::Unsupported));
    };
    SUBCASE("an encoding") {
        raw.directory.pieces[1].encoding = 99;
        check_known(raw.file(2));
    }
    SUBCASE("a type") {
        dstd::write_u16_le(raw.directory.nodes.data() + 40, 99);
        check_known(raw.file(2));
    }
    SUBCASE("a codec") {
        raw.directory.blocks[1].codec = 7;
        check_known(raw.file(2));
    }
    // A section head: tag, flags, record size, zeros, count, bytes.
    const auto with_section = [&](std::uint32_t flags) {
        Bytes bytes = raw.directory.encode();
        dstd::write_u32_le(bytes.data(), dstd::read_u32_le(bytes.data()) + 1);
        bytes = join(bytes, le32({55, flags, 8, 0, 1, 0, 8, 0, 1, 2}));
        return raw.file_with(bytes, 2);
    };
    SUBCASE("a section that can be skipped") {
        CHECK(rows(with_section(0)) == 2);
    }
    SUBCASE("a section that is required") {
        CHECK(refusal(with_section(1)) == Condition::Unsupported);
    }
    SUBCASE("longer records") {
        // The parts have 16 bytes for each record in place of 8.
        const Bytes good = raw.directory.encode();
        std::size_t at = 8;
        while (dstd::read_u32_le(good.data() + at) != 3)
            at += 32 + (dstd::read_u64_le(good.data() + at + 24) + 7) / 8 * 8;
        Bytes bytes = good;
        dstd::write_u32_le(bytes.data() + at + 8, 16);
        dstd::write_u64_le(bytes.data() + at + 24, 16);
        bytes.insert(bytes.begin() + static_cast<std::ptrdiff_t>(at + 40), 8,
                     0x77);
        CHECK(rows(raw.file_with(bytes, 2)) == 2);
    }
}

TEST_CASE("a file of a later version, and start pages that disagree") {
    ScopedTestDir dir("artifact_pages");
    const dstd::Path path = dir.file("a.dfa");
    Random random(14);
    const DataFrame frame =
        make_frame(random, {INT64_TYPE}, 5, 0, Shape::Mixed);
    save(path, "t", frame);
    const Bytes good = read_bytes(path);
    const auto changed = [&](std::size_t at, std::uint8_t value) {
        Bytes bytes = good;
        bytes[at] = value;
        const std::uint32_t crc = store::engine::crc32(0, bytes.data(), 4092);
        dstd::write_u32_le(bytes.data() + 4092, crc);
        write_bytes(path, bytes);
        return bytes;
    };
    changed(8, 2);
    CHECK(File::open(path).error().is(Condition::Unsupported));
    // A higher minor version can be read.
    changed(10, 9);
    CHECK(same_frame(*load(path, "t"), frame));
    // Generation 0 is no page.
    changed(16, 0);
    CHECK(File::open(path).error().is(Condition::Parse));
    // Page B is a copy of page A.
    Bytes twice = good;
    put(twice, 16384, Bytes(good.begin(), good.begin() + 4096));
    write_bytes(path, twice);
    CHECK(File::open(path).error().is(Condition::Parse));
    // A newer page that fails is no reason to show the older state.
    Bytes newer = good;
    Bytes page(good.begin(), good.begin() + 4096);
    page[16] = 2;
    page[60] ^= 0xff;
    dstd::write_u32_le(page.data() + 4092,
                       store::engine::crc32(0, page.data(), 4092));
    put(newer, 16384, page);
    write_bytes(path, newer);
    CHECK(File::open(path).error().is(Condition::Parse));
}

TEST_CASE("a list with a bad shape is refused") {
    ScopedTestDir dir("artifact_lists");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::StringView good =
        R"("name":"n","kind":"note","kind_version":1,"offset":32768,"size":2,"decoded":2,"codec":0,"crc":0)";
    const auto condition_of = [&](dstd::StringView list) {
        write_bytes(path, file_of({'h', 'i'}, list));
        const auto file = File::open(path);
        return file ? dstd::Optional<Condition>()
                    : dstd::Optional<Condition>(file.error().condition());
    };
    CHECK(!condition_of(list_of(good)).has_value());
    CHECK(condition_of(R"({"requires":["wings"],"items":[]})") ==
          Condition::Unsupported);
    for (const char* list :
         {"", "[]", "{}", R"({"requires":[]})", R"({"items":[]})",
          R"({"requires":[],"items":[],"items":[]})",
          R"({"requires":[],"items":[1]})", R"({"requires":[],"items":[{}]})",
          R"({"requires":[],"items":[]} x)"}) {
        CAPTURE(list);
        CHECK(condition_of(list) == Condition::Parse);
    }
    // One member with another value, or gone.
    for (const auto& [from, to] :
         std::initializer_list<dstd::Pair<dstd::StringView, dstd::StringView>>{
             {R"("name":"n")", R"("name":"")"},
             {R"("name":"n")", R"("name":"a\u0001")"},
             {R"("name":"n")", R"("name":7)"},
             {R"("offset":32768)", R"("offset":0)"},
             {R"("offset":32768)", R"("offset":-1)"},
             {R"("offset":32768)", R"("offset":18446744073709551615)"},
             {R"("size":2)", R"("size":200000)"},
             {R"("size":2)", R"("size":2.5)"},
             {R"("size":2)", R"("size":2,"size":2)"},
             {R"("crc":0)", R"("crc":"x")"},
             {R"("kind":"note",)", ""}}) {
        dstd::String entry(good);
        const std::size_t at = entry.find(from);
        REQUIRE(at != dstd::String::npos);
        entry.replace(at, from.size(), to);
        CAPTURE(entry);
        CHECK(condition_of(list_of(entry)) == Condition::Parse);
    }
    // Two items of one name.
    CHECK(condition_of(dstd::fmt<R"({"requires":[],"items":[{}{}{},{}{}{}]})">(
              "{", good, "}", "{", good, "}")) == Condition::Parse);
    const dstd::String deep = dstd::fmt<R"("name":"n","x":{}{})">(
        dstd::String(100, '['), dstd::String(100, ']'));
    CHECK(condition_of(list_of(deep)) == Condition::Parse);
}
