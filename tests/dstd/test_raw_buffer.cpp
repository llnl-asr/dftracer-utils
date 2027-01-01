// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <memory/fallible_full.h>
#include <memory/fresh_process.h>

#include <cstddef>
#include <cstdint>
#include <new>
#include <type_traits>
#include <utility>

using namespace dftracer::utils;

namespace {

memory::Pool& root() { return memory::detail::Manager::get().root(); }

bool aligned(const void* p) {
    return reinterpret_cast<std::uintptr_t>(p) % 64 == 0;
}

}  // namespace

static_assert(sizeof(dstd::RawBuffer<char>) == 3 * sizeof(void*));
static_assert(!std::is_copy_constructible_v<dstd::RawBuffer<char>>);
static_assert(std::is_nothrow_move_constructible_v<dstd::RawBuffer<char>>);

TEST_CASE("growth doubles from 64 bytes and keeps the contents") {
    dstd::RawBuffer<std::uint32_t> buf;
    CHECK(buf.data() == nullptr);
    buf.push_back(0);
    CHECK(buf.capacity() == 16);
    std::size_t capacity = buf.capacity();
    for (std::uint32_t i = 1; i < 100000; ++i) {
        buf.push_back(i);
        if (buf.capacity() != capacity) {
            CHECK(buf.capacity() == 2 * capacity);
            capacity = buf.capacity();
            CHECK(aligned(buf.data()));
        }
    }
    CHECK(buf.size() == 100000);
    bool intact = true;
    for (std::uint32_t i = 0; i < 100000; ++i) intact &= buf[i] == i;
    CHECK(intact);
    buf.resize(10 * capacity);
    CHECK(buf.capacity() == 10 * capacity);
    intact = true;
    for (std::uint32_t i = 0; i < 100000; ++i) intact &= buf[i] == i;
    CHECK(intact);
}

TEST_CASE("storage is 64-byte aligned at every size") {
    for (std::size_t n : {1, 7, 64, 1000, 40000, 1 << 21}) {
        CAPTURE(n);
        dstd::RawBuffer<char> buf(n);
        CHECK(buf.size() == n);
        CHECK(aligned(buf.data()));
        buf.reserve(n * 3);
        CHECK(buf.capacity() >= n * 3);
        CHECK(aligned(buf.data()));
    }
}

TEST_CASE("resize leaves new elements unwritten") {
    dstd::RawBuffer<unsigned char> buf;
    buf.reserve(256);
    buf.resize(256);
    for (std::size_t i = 0; i < 256; ++i) {
        buf[i] = static_cast<unsigned char>(i);
    }
    buf.resize(10);
    CHECK(buf.size() == 10);
    buf.resize(256);
    bool kept = true;
    for (std::size_t i = 0; i < 256; ++i) {
        kept &= buf[i] == static_cast<unsigned char>(i);
    }
    CHECK(kept);
    CHECK(buf.capacity() == 256);
}

TEST_CASE("allocations are charged to the scope pool and freed") {
    memory::PoolHandle pool = root().child("raw");
    memory::detail::Scope s{*pool};
    {
        dstd::RawBuffer<char> buf;
        CHECK(pool->live() == 0);
        buf.resize(5000);
        CHECK(pool->blocks() == 1);
        CHECK(pool->live() >= 5000);
        buf.clear();
        CHECK(buf.empty());
        CHECK(buf.capacity() >= 5000);
        CHECK(pool->blocks() == 1);
        buf.release();
        CHECK(buf.capacity() == 0);
        CHECK(pool->live() == 0);
        buf.push_back('x');
        CHECK(pool->blocks() == 1);
    }
    CHECK(pool->live() == 0);
    CHECK(pool->blocks() == 0);
}

TEST_CASE("move leaves the source empty and frees once") {
    memory::PoolHandle pool = root().child("moved");
    memory::detail::Scope s{*pool};
    {
        dstd::RawBuffer<int> a(100);
        a[99] = 7;
        const int* data = a.data();
        dstd::RawBuffer<int> b = std::move(a);
        CHECK(a.data() == nullptr);
        CHECK(a.size() == 0);
        CHECK(a.capacity() == 0);
        CHECK(b.data() == data);
        CHECK(b[99] == 7);
        dstd::RawBuffer<int> c(10);
        c = std::move(b);
        CHECK(c.data() == data);
        CHECK(pool->blocks() == 1);
    }
    CHECK(pool->live() == 0);
    CHECK(pool->blocks() == 0);
}

namespace {

struct Three {
    char bytes[3];
};

struct TwentyFour {
    std::uint64_t words[3];
};

}  // namespace

TEST_CASE("the first growth covers at least 64 bytes") {
    dstd::RawBuffer<Three> three;
    three.push_back({});
    CHECK(three.capacity() * sizeof(Three) >= 64);
    CHECK(three.capacity() == 22);
    dstd::RawBuffer<TwentyFour> wide;
    wide.push_back({});
    CHECK(wide.capacity() == 3);
}

TEST_CASE("a growth past the size limit ends the process" * doctest::skip()) {
    fresh_process::announce_abort();
    dstd::RawBuffer<std::uint64_t> buf(10);
    buf.reserve(SIZE_MAX / 4);
}

TEST_CASE("a growth past the size limit aborts with the overflow message") {
    auto result =
        fresh_process::run("a growth past the size limit ends the process");
    CHECK(result.aborted_with("allocation size overflows"));
}

TEST_CASE("a try_ form grows as the plain form does") {
    dstd::RawBuffer<std::uint32_t> plain;
    dstd::RawBuffer<std::uint32_t> fallible;
    bool same = true;
    for (std::uint32_t i = 0; i < 100000; ++i) {
        plain.push_back(i);
        same &= fallible.try_push_back(i).has_value();
        same &= fallible.capacity() == plain.capacity() && fallible[i] == i;
    }
    CHECK(same);
    REQUIRE(fallible.try_resize(300000).has_value());
    plain.resize(300000);
    CHECK(fallible.size() == 300000);
    CHECK(fallible.capacity() == plain.capacity());
    REQUIRE(fallible.try_reserve(1000003).has_value());
    CHECK(fallible.capacity() == 1000003);
    CHECK(fallible.size() == 300000);
    CHECK(fallible[99999] == 99999);
}

TEST_CASE("an element of the buffer can be pushed while it grows") {
    dstd::RawBuffer<std::uint64_t> buf(8);
    buf[0] = 41;
    REQUIRE(buf.size() == buf.capacity());
    REQUIRE(buf.try_push_back(buf[0]).has_value());
    CHECK(buf[8] == 41);
}

TEST_CASE("a refused growth leaves the buffer as it was") {
    constexpr std::size_t COUNT = std::size_t{1} << 20;
    dstd::RawBuffer<std::uint64_t> buf(COUNT);
    for (std::size_t i = 0; i < COUNT; ++i) buf[i] = i * 3;
    const std::uint64_t* const data = buf.data();
    const auto check_refused = [&](const dstd::Result<void>& got) {
        REQUIRE_FALSE(got.has_value());
        CHECK(got.error().is(dstd::Condition::OutOfMemory));
        CHECK(got.error().message() == "no memory for 16777216 bytes");
        CHECK(buf.data() == data);
        CHECK(buf.size() == COUNT);
        CHECK(buf.capacity() == COUNT);
    };
    memory::detail::trim(memory::detail::Mode::All);
    {
        const FallibleFull full;
        check_refused(buf.try_push_back(1));
        check_refused(buf.try_resize(COUNT + 1));
        check_refused(buf.try_reserve(2 * COUNT));
    }
    bool intact = true;
    for (std::size_t i = 0; i < COUNT; ++i) intact &= buf[i] == i * 3;
    CHECK(intact);
    REQUIRE(buf.try_push_back(1).has_value());
    CHECK(buf[COUNT] == 1);
    CHECK(buf[COUNT - 1] == (COUNT - 1) * 3);
}

TEST_CASE("a size that overflows is refused and not an end of the process") {
    dstd::RawBuffer<std::uint64_t> buf(4);
    buf[3] = 5;
    for (const std::size_t n : {SIZE_MAX / 8 + 1, SIZE_MAX / 2, SIZE_MAX}) {
        CAPTURE(n);
        for (const auto& got : {buf.try_reserve(n), buf.try_resize(n)}) {
            REQUIRE_FALSE(got.has_value());
            CHECK(got.error().is(dstd::Condition::OutOfMemory));
        }
        CHECK(buf.size() == 4);
        CHECK(buf[3] == 5);
    }
}
