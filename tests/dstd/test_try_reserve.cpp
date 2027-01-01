// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/try_reserve.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>

#include <cstddef>
#include <cstdint>
#include <limits>

using namespace dftracer::utils;

namespace {

template <class Table>
concept Reserves = requires(Table& table) {
    dstd::try_reserve(table, 1);
    dstd::try_reserve_next(table);
};
static_assert(Reserves<dstd::HashMap<int, int>>);
static_assert(Reserves<dstd::HashSet<dstd::String>>);
// Its blocks come from its pool, which the heap's answer says nothing about.
static_assert(!Reserves<dstd::PoolHashMap<int, int>>);
static_assert(!Reserves<dstd::PoolHashSet<int>>);

#if DFTRACER_UTILS_TEST_PROBES
/// The requests of try_reserve(table, count), which are all refused when
/// `is_full`.
struct Asked {
    template <class Table>
    Asked(Table& table, std::size_t count, bool is_full = false) {
        g_fallible = g_plain = 0;
        g_is_full = is_full;
        memory::detail::set_request_probe(
            [](std::size_t, bool is_fallible) noexcept {
                ++(is_fallible ? g_fallible : g_plain);
                return !g_is_full;
            });
        is_done = dstd::try_reserve(table, count).has_value();
        memory::detail::set_request_probe(nullptr);
        fallible = g_fallible;
        plain = g_plain;
    }

    bool is_done;
    int fallible;
    /// These end the process when the heap refuses them.
    int plain;

   private:
    static inline int g_fallible = 0;
    static inline int g_plain = 0;
    static inline bool g_is_full = false;
};
#endif

}  // namespace

TEST_CASE("try_reserve grows a vector and a string") {
    dstd::Vector<std::uint64_t> values;
    REQUIRE(dstd::try_reserve(values, 1000).has_value());
    CHECK(values.capacity() >= 1000);

    dstd::String text;
    REQUIRE(dstd::try_reserve(text, 500).has_value());
    CHECK(text.capacity() >= 500);
}

TEST_CASE("try_reserve reports OutOfMemory and leaves the vector alone") {
    dstd::Vector<std::uint64_t> values{1, 2, 3};
    const std::size_t capacity = values.capacity();
    const auto result =
        dstd::try_reserve(values, std::numeric_limits<std::size_t>::max() / 16);
    REQUIRE_FALSE(result.has_value());
    CHECK(result.error().condition() == dstd::Condition::OutOfMemory);
    CHECK_FALSE(result.error().message().empty());
    CHECK(values.capacity() == capacity);
    CHECK(values.size() == 3);

    const auto overflow =
        dstd::try_reserve(values, std::numeric_limits<std::size_t>::max());
    REQUIRE_FALSE(overflow.has_value());
    CHECK(overflow.error().condition() == dstd::Condition::OutOfMemory);
}

TEST_CASE("a string with a block takes the room it asks for") {
    constexpr std::size_t FIRST = 100'000;
    dstd::String text(FIRST, 'a');
    REQUIRE(dstd::try_reserve(text, FIRST + FIRST / 4).has_value());
    CHECK(text.capacity() >= FIRST + FIRST / 4);
    CHECK(text.capacity() < FIRST + FIRST / 2);
    CHECK(text == dstd::String(FIRST, 'a'));
}

TEST_CASE("try_reserve reports OutOfMemory for a string") {
    dstd::String text = "abc";
    const auto result =
        dstd::try_reserve(text, std::numeric_limits<std::size_t>::max() / 4);
    REQUIRE_FALSE(result.has_value());
    CHECK(result.error().condition() == dstd::Condition::OutOfMemory);
    CHECK(text == "abc");
}

TEST_CASE("try_reserve gives a table the room for its entries") {
    dstd::HashMap<std::uint64_t, std::uint64_t> table;
    REQUIRE(dstd::try_reserve(table, 1000).has_value());
    const std::size_t entries = table.values().capacity();
    const std::size_t buckets = table.bucket_count();
    CHECK(entries >= 1000);
    for (std::uint64_t i = 0; i < 1000; ++i) table[i] = i;
    CHECK(table.values().capacity() == entries);
    CHECK(table.bucket_count() == buckets);

    for (const std::size_t count :
         {std::numeric_limits<std::size_t>::max() / 64,
          std::numeric_limits<std::size_t>::max()}) {
        const auto refused = dstd::try_reserve(table, count);
        REQUIRE_FALSE(refused.has_value());
        CHECK(refused.error().condition() == dstd::Condition::OutOfMemory);
        CHECK(table.size() == 1000);
        CHECK(table.values().capacity() == entries);
        CHECK(table.bucket_count() == buckets);
    }
}

TEST_CASE("the next entry of a table has its room before it is added") {
    dstd::HashMap<std::uint64_t, std::uint64_t> table, plain;
    for (std::uint64_t i = 0; i < 5000; ++i) {
        REQUIRE(dstd::try_reserve_next(table).has_value());
        const std::size_t entries = table.values().capacity();
        const std::size_t buckets = table.bucket_count();
        table[i] = i;
        plain[i] = i;
        CHECK(table.values().capacity() == entries);
        CHECK(table.bucket_count() == buckets);
        // No more buckets than the table takes by itself.
        CHECK(buckets == plain.bucket_count());
    }
    CHECK(table.size() == 5000);
    CHECK(table.at(4999) == 4999);
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("try_reserve asks for each block that the table then takes") {
    using Table = dstd::HashMap<std::uint64_t, std::uint64_t>;
    SUBCASE("no entry, no block") {
        Table table;
        const Asked none(table, 0, true);
        CHECK(none.is_done);
        CHECK(none.fallible == 0);
        CHECK(none.plain == 0);
    }
    SUBCASE("entries whose buckets are there") {
        Table table;
        table.reserve(1000);
        table.rehash(3000);
        const Asked more(table, 2000);
        CHECK(more.is_done);
        CHECK(more.fallible == 1);
        CHECK(more.plain == 0);
    }
    SUBCASE("more entries than it can ever hold") {
        Table table;
        const Asked most(table, Table::max_size() + 1);
        CHECK_FALSE(most.is_done);
        CHECK(most.fallible == 0);
    }
    SUBCASE("buckets for the entries it has, not for the ones asked") {
        Table table;
        for (std::uint64_t i = 0; i < 1000; ++i) table[i] = i;
        table.max_load_factor(0.25F);
        const std::size_t buckets = table.bucket_count();
        const Asked refused(table, 10, true);
        CHECK_FALSE(refused.is_done);
        CHECK(table.bucket_count() == buckets);
        const Asked fewer(table, 10);
        CHECK(fewer.is_done);
        CHECK(fewer.plain == 0);
        CHECK(table.bucket_count() / 4 >= table.size());
        CHECK(table.at(999) == 999);
    }
}
#endif
