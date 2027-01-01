// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/cap_guard.h>
#include <dftracer/utils/domains/server/viz_result_cache.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/pool.h>
#include <doctest/doctest.h>

#include <cstddef>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr std::size_t BODY = 2 * MIB;
constexpr int BODIES = 32;

}  // namespace

TEST_CASE("a request that the hard cap refuses takes the oldest bodies") {
    VizResultCache cache(256 * MIB, nullptr);
    for (int i = 0; i < BODIES; ++i)
        cache.put(dstd::to_string(i),
                  dstd::String(BODY, static_cast<char>('a' + i % 26)));
    // The first body is now the newest one.
    REQUIRE(cache.get("0").has_value());
    {
        memory::detail::trim(memory::detail::Mode::All);
        const ConfigGuard cap{
            CapGuard::with(cap_for(memory::detail::backed_total() + 8 * MIB),
                           std::size_t{1} << 40)};
        CHECK(
            memory::detail::PoolAccess::reserve(memory::root_pool(), 24 * MIB));
    }
    CHECK(cache.get("0").has_value());
    int first_kept = 1;
    while (first_kept < BODIES &&
           !cache.get(dstd::to_string(first_kept)).has_value())
        ++first_kept;
    CHECK(first_kept > 1);
    CHECK(first_kept <= BODIES / 2);
    for (int i = first_kept; i < BODIES; ++i) {
        const auto body = cache.get(dstd::to_string(i));
        REQUIRE(body.has_value());
        CHECK(body->size() == BODY);
        CHECK(body->back() == static_cast<char>('a' + i % 26));
    }
    cache.put("1", "again");
    CHECK(cache.get("1") == dstd::String("again"));
}

TEST_CASE("a copy of a body that gets no memory is left out") {
    VizResultCache cache(256 * MIB, nullptr);
    const dstd::String body(16 * MIB, 'b');
    const auto cap_now = [] {
        memory::detail::trim(memory::detail::Mode::All);
        return cap_for(memory::detail::backed_total() + 4 * MIB);
    };
    {
        const CapGuard cap(cap_now());
        cache.put("body", body);
        CHECK_FALSE(cache.get("body").has_value());
    }
    cache.put("body", body);
    {
        const CapGuard cap(cap_now());
        CHECK_FALSE(cache.get("body").has_value());
    }
    cache.put("body", body);
    CHECK(cache.get("body") == body);
}
