// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <checkpoint_indexer_helpers.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/detail/coro.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/coro/yield.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/reader/internal/gzip_reader.h>
#include <dftracer/utils/trace/reader/internal/member_decode_cache.h>
#include <dftracer/utils/trace/reader/internal/stream_config.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/gzip_member_helpers.h>

#include <atomic>
#include <cstdint>

using namespace dftracer::utils;
using Bytes = trace::reader::internal::MemberDecodeCache::Bytes;

namespace {

// Producer that counts invocations and yields a few times so concurrent
// callers pile up on the in-flight entry before it completes.
trace::reader::internal::MemberDecodeCache::Producer counting_producer(
    std::atomic<int>& calls, std::uint8_t fill, std::size_t size) {
    return [&calls, fill, size]() -> coro::CoroTask<dstd::Result<Bytes>> {
        calls.fetch_add(1, std::memory_order_relaxed);
        for (int i = 0; i < 4; ++i) co_await coro::yield();
        auto m = dstd::make_shared<
            dftracer::utils::trace::reader::internal::DecodedMember>();
        m->data.assign(size, fill);
        m->compressed_size = size / 2;
        co_return Bytes(m);
    };
}

trace::reader::internal::MemberDecodeCache::Producer failing_once() {
    return []() -> coro::CoroTask<dstd::Result<Bytes>> {
        for (int i = 0; i < 4; ++i) co_await coro::yield();
        co_return common::make_error(common::ErrorCode::Compression,
                                     "gzip member decode failed");
    };
}

}  // namespace

TEST_SUITE("MemberDecodeCache") {
    TEST_CASE("concurrent requests for one member decode once") {
        trace::reader::internal::MemberDecodeCache cache(64 * 1024 * 1024);
        std::atomic<int> calls{0};
        const int n = 32;

        dstd::Vector<Bytes> results(n);
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            dstd::Vector<coro::CoroTask<dstd::Result<Bytes>>> tasks;
            tasks.reserve(n);
            for (int i = 0; i < n; ++i) {
                tasks.push_back(cache.get_or_decode(
                    /*file_token=*/1, /*member_idx=*/7,
                    counting_producer(calls, 0xAB, 1024)));
            }
            auto out = co_await coro::when_all(std::move(tasks));
            for (int i = 0; i < n; ++i) results[i] = *out[i];
            co_return;
        });

        // N concurrent requests, exactly one decode (before: N; after: 1).
        CHECK(calls.load() == 1);
        auto s = cache.stats();
        CHECK(s.requests == static_cast<std::uint64_t>(n));
        CHECK(s.decodes == 1);
        // Every caller got the same shared buffer with the right contents.
        REQUIRE(results[0] != nullptr);
        for (int i = 1; i < n; ++i) CHECK(results[i] == results[0]);
        CHECK(results[0]->data.size() == 1024);
        CHECK(results[0]->data[0] == 0xAB);
    }

    TEST_CASE("distinct members each decode once") {
        trace::reader::internal::MemberDecodeCache cache(64 * 1024 * 1024);
        std::atomic<int> calls{0};
        const int n = 8;

        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            dstd::Vector<coro::CoroTask<dstd::Result<Bytes>>> tasks;
            for (int i = 0; i < n; ++i) {
                tasks.push_back(cache.get_or_decode(
                    1, static_cast<std::uint64_t>(i),
                    counting_producer(calls, static_cast<std::uint8_t>(i),
                                      256)));
            }
            co_await coro::when_all(std::move(tasks));
            co_return;
        });

        CHECK(calls.load() == n);
        CHECK(cache.stats().decodes == static_cast<std::uint64_t>(n));
    }

    TEST_CASE("repeat request hits the cache (no re-decode)") {
        trace::reader::internal::MemberDecodeCache cache(64 * 1024 * 1024);
        std::atomic<int> calls{0};

        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            auto a = co_await cache.get_or_decode(
                2, 3, counting_producer(calls, 0x11, 512));
            auto b = co_await cache.get_or_decode(
                2, 3, counting_producer(calls, 0x11, 512));
            REQUIRE(a.has_value());
            REQUIRE(b.has_value());
            CHECK(*a == *b);
            co_return;
        });

        CHECK(calls.load() == 1);
        CHECK(cache.stats().hits >= 1);
    }

    TEST_CASE("a failed decode is returned and not cached") {
        trace::reader::internal::MemberDecodeCache cache(64 * 1024 * 1024);
        std::atomic<int> calls{0};

        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            trace::reader::internal::MemberDecodeCache::Producer failing =
                [&calls]() -> coro::CoroTask<dstd::Result<Bytes>> {
                calls.fetch_add(1, std::memory_order_relaxed);
                co_return common::make_error(common::ErrorCode::Compression,
                                             "gzip member decode failed");
            };
            auto failed =
                co_await cache.get_or_decode(4, 1, std::move(failing));
            dftu_utils_test::expect_error(failed,
                                          common::ErrorCode::Compression,
                                          "gzip member decode failed");

            auto again = co_await cache.get_or_decode(
                4, 1, counting_producer(calls, 0x33, 64));
            REQUIRE(again.has_value());
            CHECK((*again)->data.size() == 64);
            co_return;
        });

        CHECK(calls.load() == 2);
        CHECK(cache.stats().decodes == 1);
    }

    TEST_CASE("a failed decode leaves the cache idle") {
        trace::reader::internal::MemberDecodeCache cache(64 * 1024 * 1024);
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            auto failed = co_await cache.get_or_decode(4, 1, failing_once());
            CHECK_FALSE(failed.has_value());
        });
        CHECK(cache.is_idle_in_child());
    }

    TEST_CASE("a request that waited on a failed decode keeps the cache good") {
        std::atomic<int> calls{0};
        constexpr std::size_t SIZE = 1024;
        trace::reader::internal::MemberDecodeCache cache(3 * SIZE);
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            dstd::Vector<coro::CoroTask<dstd::Result<Bytes>>> tasks;
            tasks.push_back(cache.get_or_decode(4, 1, failing_once()));
            for (int i = 0; i < 3; ++i)
                tasks.push_back(cache.get_or_decode(
                    4, 1, counting_producer(calls, 0x33, SIZE)));
            auto out = co_await coro::when_all(std::move(tasks));
            int failed = 0;
            for (const auto& result : out) failed += !result.has_value();
            CHECK(failed == 1);
        });
        CHECK(cache.is_idle_in_child());

        // Two members have room, so the second round decodes nothing again
        // unless the bytes of a member outside the map are counted.
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            for (const std::uint64_t member : {1, 2, 1, 2}) {
                auto got = co_await cache.get_or_decode(
                    4, member, counting_producer(calls, 0x33, SIZE));
                CHECK(got.has_value());
            }
        });
        CHECK(cache.stats().evictions == 0);
        CHECK(cache.stats().hits >= 2);
    }

    TEST_CASE("a request during an insert keeps the count of bytes good") {
        using trace::reader::internal::DecodedMember;
        // Runs `on_drop` when the cache lets go of it, in the middle of the
        // insert that evicts it.
        struct Hooked : DecodedMember {
            dstd::Function<void()> on_drop;
            ~Hooked() {
                if (on_drop) on_drop();
            }
        };
        constexpr std::size_t SIZE = 1024;
        trace::reader::internal::MemberDecodeCache cache(SIZE);
        std::atomic<int> calls{0};
        constexpr std::uint64_t VICTIM = 1;
        // The drop runs under the lock of the victim's shard, so the request
        // that it makes needs another one.
        const auto shard_of = [](std::uint64_t member) {
            const trace::reader::internal::MemberKey key{3, member};
            return (dstd::Hash<trace::reader::internal::MemberKey>{}(key) >>
                    32) %
                   trace::reader::internal::MemberDecodeCache::NSHARDS;
        };
        std::uint64_t added = VICTIM + 1;
        while (shard_of(added) == shard_of(VICTIM)) ++added;
        dstd::Optional<coro::CoroTask<dstd::Result<Bytes>>> during;
        const auto hooked = [&]() -> coro::CoroTask<dstd::Result<Bytes>> {
            auto member = dstd::make_shared<Hooked>();
            member->data.assign(SIZE, 1);
            member->on_drop = [&] {
                during.emplace(cache.get_or_decode(
                    3, added, counting_producer(calls, 0x44, SIZE)));
                during->handle().resume();
            };
            co_return Bytes(std::move(member));
        };
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            auto first = co_await cache.get_or_decode(3, VICTIM, hooked);
            CHECK(first.has_value());
            first = Bytes();
            auto second = co_await cache.get_or_decode(
                3, added, counting_producer(calls, 0x44, SIZE));
            CHECK(second.has_value());
        });
        REQUIRE(during.has_value());
        CHECK(during->handle().done());
        CHECK(cache.stats().evictions == 1);
        // The member was not charged and placed yet, so it was no hit.
        CHECK(cache.stats().hits == 0);
    }

    TEST_CASE("a member is charged for the buffer it holds") {
        constexpr std::size_t BUFFER = 1u << 20;
        trace::reader::internal::MemberDecodeCache cache(BUFFER * 3 / 2);
        const auto small_in_big = []() -> coro::CoroTask<dstd::Result<Bytes>> {
            auto member =
                dstd::make_shared<trace::reader::internal::DecodedMember>();
            member->data.reserve(BUFFER);
            member->data.push_back(1);
            co_return Bytes(member);
        };
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            for (std::uint64_t member = 0; member < 4; ++member) {
                auto got =
                    co_await cache.get_or_decode(7, member, small_in_big);
                CHECK(got.has_value());
            }
        });
        CHECK(cache.stats().evictions == 3);
    }

    TEST_CASE("a member with no text is not kept") {
        trace::reader::internal::MemberDecodeCache cache(64 * 1024 * 1024);
        std::atomic<int> calls{0};
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            for (int i = 0; i < 2; ++i) {
                auto got = co_await cache.get_or_decode(
                    7, 1, counting_producer(calls, 0, 0));
                CHECK(got.has_value());
            }
        });
        CHECK(calls.load() == 2);
    }

    TEST_CASE("members stay while the whole cache has room") {
        // 20 members over 16 shards put two in some shard: 120 bytes, over a
        // per-shard split of 1600 bytes (100) though the total (1200) fits.
        trace::reader::internal::MemberDecodeCache cache(
            /*capacity_bytes=*/1600);
        std::atomic<int> calls{0};
        auto pass = [&](std::uint64_t first, std::uint64_t last) {
            dftu_utils_test::run_coro(
                [&](coro::Scope&) -> coro::CoroTask<void> {
                    for (std::uint64_t m = first; m < last; ++m)
                        (void)co_await cache.get_or_decode(
                            5, m, counting_producer(calls, 0x22, 60));
                    co_return;
                });
        };
        pass(0, 20);
        pass(0, 20);
        CHECK(calls.load() == 20);
        CHECK(cache.stats().evictions == 0);

        // 40 members (2400 bytes) keep at most 1600 bytes.
        pass(20, 40);
        CHECK(cache.stats().evictions >= 14);
    }

    TEST_CASE("a small budget evicts under many members") {
        // Total budget far below the working set; spread across shards, some
        // shard fills and evicts. Each member is decoded once here (distinct
        // keys, sequential), so decodes == members and evictions > 0.
        trace::reader::internal::MemberDecodeCache cache(
            /*capacity_bytes=*/4096);
        std::atomic<int> calls{0};
        const int members = 400;

        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            for (int m = 0; m < members; ++m) {
                (void)co_await cache.get_or_decode(
                    9, static_cast<std::uint64_t>(m),
                    counting_producer(calls, static_cast<std::uint8_t>(m),
                                      256));
            }
            co_return;
        });

        auto s = cache.stats();
        CHECK(calls.load() == members);
        CHECK(s.decodes == static_cast<std::uint64_t>(members));
        CHECK(s.evictions > 0);
    }

    TEST_CASE("a stream that opens inside a line decodes its member once") {
        using namespace trace::reader::internal;
        const auto text = gzip_member_helpers::hex_lines(1u << 20, 3);
        const std::size_t cut = text.find('\n', text.size() / 2) + 10;
        REQUIRE(text[cut - 1] != '\n');
        auto bytes = gzip_member_helpers::gzip_member(
            dstd::StringView(text).substr(0, cut));
        const auto last = gzip_member_helpers::gzip_member(
            dstd::StringView(text).substr(cut));
        bytes.insert(bytes.end(), last.begin(), last.end());
        gzip_member_helpers::TempFile file(bytes);
        const auto dir = dftu_utils_test::make_temp_dir("dftu_open_member_");
        auto indexer = dstd::make_shared<trace::index::gzip::GzipIndexer>(
            dstd::Path(file.path), dir.path() / "idx", text.size(), true);
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            co_await dftu_utils_test::build_indexer_async(*indexer);
        });
        REQUIRE(indexer->members().back().opens_mid_line);

        configure_global_member_decode_cache(4 * text.size());
        const auto* cache = global_member_decode_cache();
        const auto before = cache->stats().requests;
        GzipReader reader(indexer);
        auto stream = dftu_utils_test::ok(
            reader.stream(StreamConfig()
                              .stream_type(StreamType::MultiLinesBytes)
                              .range_type(RangeType::ByteRange)
                              .extend_to_line_boundary(true)
                              .from(cut)
                              .to(text.size())));
        dstd::String got;
        while (!stream->done()) {
            const auto part = dftu_utils_test::ok(stream->read_async().get());
            if (part.empty()) break;
            got.append(part.data(), part.size());
        }
        CHECK(got == text.substr(text.find('\n', cut) + 1));
        CHECK(cache->stats().requests - before == 1);
    }
}
