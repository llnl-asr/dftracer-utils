// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/cap_guard.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/key_table.h>
#include <dftracer/utils/dataframe/internal/text_writer.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <instrumentation.h>
#include <memory/fallible_full.h>

#include <cstddef>
#include <cstdint>
#include <limits>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

constexpr std::size_t BIG = std::size_t{8} << 20;

// The idle pages of earlier cases would hold a block that must be refused.
void drop_idle_pages() { memory::detail::trim(memory::detail::Mode::All); }

bool is_out_of_memory(const dstd::Error& error) {
    return error.condition() == dstd::Condition::OutOfMemory;
}

// Every hash is the same, so every lookup walks the keys before it.
struct SameHash {
    std::size_t operator()(std::uint64_t) const noexcept { return 7; }
};

}  // namespace

TEST_CASE("a table gives each key the id it was added with") {
    KeyTable<std::uint64_t> table;
    CHECK(table.find(5) == table.NEW);
    for (std::int32_t i = 0; i < 5000; ++i)
        REQUIRE(table.try_find_or_add(static_cast<std::uint64_t>(i) * 3, i) ==
                table.NEW);
    CHECK(table.size() == 5000);
    for (std::int32_t i = 0; i < 5000; ++i) {
        REQUIRE(table.find(static_cast<std::uint64_t>(i) * 3) == i);
        REQUIRE(table.try_find_or_add(static_cast<std::uint64_t>(i) * 3, -9) ==
                i);
    }
    CHECK(table.find(1) == table.NEW);
    CHECK(table.size() == 5000);

    table.clear();
    CHECK(table.size() == 0);
    CHECK(table.find(3) == table.NEW);
    CHECK(table.try_find_or_add(3, 0) == table.NEW);
    CHECK(table.find(3) == 0);
}

TEST_CASE("text keys with one hash and one prefix stay apart") {
    dstd::Vector<dstd::String> texts;
    for (int i = 0; i < 3000; ++i)
        texts.push_back(dstd::fmt<"a prefix that all share {}">(i));
    KeyTable<dstd::StringView> table;
    for (std::int32_t i = 0; i < 3000; ++i)
        REQUIRE(table.try_find_or_add(texts[static_cast<std::size_t>(i)], i) ==
                table.NEW);
    for (std::int32_t i = 0; i < 3000; ++i) {
        const dstd::String copy = texts[static_cast<std::size_t>(i)];
        REQUIRE(table.find(copy) == i);
    }
    CHECK(table.find("a prefix that all share") == table.NEW);

    KeyTable<std::uint64_t, SameHash> clash;
    for (std::int32_t i = 0; i < 200; ++i)
        REQUIRE(clash.try_find_or_add(static_cast<std::uint64_t>(i), i) ==
                clash.NEW);
    for (std::int32_t i = 0; i < 200; ++i)
        REQUIRE(clash.find(static_cast<std::uint64_t>(i)) == i);
}

TEST_CASE("a refused growth leaves the table as it was") {
    KeyTable<std::uint64_t> table;
    // Half full: the next new key needs a larger block.
    constexpr std::int32_t KEYS = 1 << 18;
    for (std::int32_t i = 0; i < KEYS; ++i)
        REQUIRE(table.try_find_or_add(static_cast<std::uint64_t>(i), i) ==
                table.NEW);
    drop_idle_pages();
    {
        const FallibleFull full;
        CHECK(table.try_find_or_add(std::uint64_t{1} << 40, KEYS) ==
              table.REFUSED);
        CHECK(is_out_of_memory(table.refusal()));
        const auto reserved = table.try_reserve(std::size_t{4} * KEYS);
        REQUIRE_FALSE(reserved.has_value());
        CHECK(is_out_of_memory(reserved.error()));
        CHECK(table.size() == static_cast<std::size_t>(KEYS));
        // A key that is there needs no room.
        CHECK(table.try_find_or_add(17, KEYS) == 17);
        CHECK(table.find(std::uint64_t{1} << 40) == table.NEW);
    }
    CHECK(table.try_find_or_add(std::uint64_t{1} << 40, KEYS) == table.NEW);
    CHECK(table.find(std::uint64_t{1} << 40) == KEYS);
    for (std::int32_t i = 0; i < KEYS; ++i)
        REQUIRE(table.find(static_cast<std::uint64_t>(i)) == i);
}

TEST_CASE("a refused buffer, scratch or text column gives the error") {
    drop_idle_pages();
    {
        const FallibleFull full;
        const auto buffer = try_make_buffer(BIG);
        REQUIRE_FALSE(buffer.has_value());
        CHECK(is_out_of_memory(buffer.error()));
        const auto scratch = Scratch<std::int64_t>::try_make(BIG / 8);
        REQUIRE_FALSE(scratch.has_value());
        CHECK(is_out_of_memory(scratch.error()));
        // The offsets are refused, then the text.
        struct Size {
            std::size_t rows;
            std::size_t bytes;
        };
        for (const Size& s : {Size{BIG / 4, 0}, Size{1, BIG}}) {
            const auto text =
                TextWriter::try_make(TypeId::String, s.rows, s.bytes);
            REQUIRE_FALSE(text.has_value());
            CHECK(is_out_of_memory(text.error()));
        }
    }
    CHECK(try_make_buffer(BIG).has_value());
    auto scratch = Scratch<std::int64_t>::try_make(3);
    REQUIRE(scratch.has_value());
    CHECK(scratch->size() == 3);
    auto text = TextWriter::try_make(TypeId::String, 2, 5);
    REQUIRE(text.has_value());
    text->append("ab");
    text->end_row();
    text->append("cde");
    text->end_row();
    const Series column = std::move(*text).finish();
    REQUIRE(column.length() == 2);
    CHECK(column.type() == TypeId::String);
    CHECK(column.data<char>()[4] == 'e');
}

TEST_CASE("a size that overflows is refused and not an end of the process") {
    constexpr std::size_t MOST = std::numeric_limits<std::size_t>::max();
    // The allocator of a sanitizer ends the process for such a size, so there
    // a cap refuses it first.
    dstd::Optional<CapGuard> cap;
    if (instrumentation::active()) cap.emplace(std::size_t{1} << 60);
    for (const std::size_t n : {MOST, MOST / 8, MOST / 8 + 1}) {
        const auto scratch = Scratch<std::int64_t>::try_make(n);
        REQUIRE_FALSE(scratch.has_value());
        CHECK(is_out_of_memory(scratch.error()));
        CHECK_FALSE(try_make_buffer(MOST - n / 16).has_value());
        KeyTable<std::uint64_t> table;
        CHECK_FALSE(table.try_reserve(n).has_value());
        CHECK(table.try_find_or_add(1, 0) == table.NEW);
    }
}
