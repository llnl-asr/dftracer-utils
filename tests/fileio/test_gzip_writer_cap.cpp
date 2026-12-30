// SPDX-License-Identifier: MIT
// Writes of gzip lines under a memory hard cap end with the right file or with
// an OutOfMemory error, and never end the process.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <cap_sweep.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/buffer_room.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/gzip_member_reader.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/fileio/gzip_line_writer.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <fileio/gunzip.h>
#include <memory/fresh_process.h>
#include <task_result.h>
#include <testing_runtime.h>

#include <atomic>
#include <barrier>
#include <cstring>

using namespace dftracer::utils;
using namespace dftracer::utils::fileio;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr std::size_t ROOMS[] = {1 * MIB,  2 * MIB,  4 * MIB,  6 * MIB,
                                 8 * MIB,  10 * MIB, 12 * MIB, 16 * MIB,
                                 20 * MIB, 24 * MIB, 32 * MIB, 40 * MIB,
                                 48 * MIB, 64 * MIB, 96 * MIB, 256 * MIB};

// Lines that deflate does not make much smaller.
dstd::String mixed_lines(std::size_t bytes) {
    dstd::String text;
    text.reserve(bytes + 128);
    std::uint64_t state = 88172645463325252ULL;
    while (text.size() < bytes) {
        for (int i = 0; i < 6; ++i) {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            dstd::fmt_append<"{}">(text, state);
        }
        text += '\n';
    }
    return text;
}

// Lines of ten bytes, `bytes` in all but for the rest of a line.
dstd::String lines_of(std::size_t bytes) {
    dstd::String text;
    text.reserve(bytes);
    while (text.size() + 10 <= bytes) text += "123456789\n";
    return text;
}

GzipWriterOptions options(bool ordered, bool compress) {
    GzipWriterOptions o;
    o.member_size = 2 * MIB;
    o.level = 1;
    o.workers = 4;
    o.ordered = ordered;
    o.compress = compress;
    return o;
}

enum class Way { Append, AppendWith, Tail };

dstd::Result<void> write_lines(dstd::PathView folder, dstd::StringView text,
                               Way way, bool ordered, bool compress) {
    auto opened = GzipLineWriterBlocking::open(
        folder / (compress ? "t.pfw.gz" : "t.pfw"), options(ordered, compress));
    if (!opened) return opened.error();
    if (way == Way::Tail) {
        auto closed = opened->close(text);
        if (!closed) return closed.error();
        return {};
    }
    const std::size_t half = text.find('\n', text.size() / 2) + 1;
    for (const dstd::StringView piece :
         {text.substr(0, half), text.substr(half)}) {
        auto wrote =
            way == Way::Append
                ? opened->append(piece)
                : opened->append_with(piece.size(), [&](char* to, std::size_t) {
                      std::memcpy(to, piece.data(), piece.size());
                      return piece.size();
                  });
        if (!wrote) return wrote.error();
    }
    auto closed = opened->close();
    if (!closed) return closed.error();
    return {};
}

}  // namespace

TEST_CASE("gzip lines under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    const dstd::String text = mixed_lines(20 * MIB);
    for (const bool compress : {true, false}) {
        for (const bool ordered : {true, false}) {
            for (const Way way : {Way::Append, Way::AppendWith, Way::Tail}) {
                // A budget smaller than the cap refuses no write by itself.
                const std::size_t budget_share = ordered ? 1 : 16;
                CAPTURE(compress);
                CAPTURE(ordered);
                CAPTURE(static_cast<int>(way));
                const auto outcome = cap_sweep::run(
                    ROOMS,
                    [&](dstd::PathView folder) {
                        return write_lines(folder, text, way, ordered,
                                           compress);
                    },
                    [&](dstd::PathView folder) {
                        const dstd::Path path =
                            folder / (compress ? "t.pfw.gz" : "t.pfw");
                        auto bytes = dstd::fs::read_file(path);
                        REQUIRE(bytes.has_value());
                        const std::size_t size =
                            compress ? dftu_fileio_test::gunzip_all(
                                           dstd::String(path.str()))
                                           .size()
                                     : bytes->size();
                        CHECK(size == text.size());
                    },
                    budget_share);
                CHECK(outcome.written > 0);
                CHECK(outcome.refused > 0);
            }
        }
    }
}

TEST_CASE("a compressor says that the memory was refused") {
    const dstd::String text = mixed_lines(8 * MIB);
    compress::GzipMemberCompressor compressor(1);
    REQUIRE(compressor.valid());
    dstd::Vector<std::uint8_t> out;
    {
        CapGuard cap(cap_for(memory::detail::backed_total() + MIB));
        auto packed =
            compressor.compress_member_into(out, text.data(), text.size());
        dftu_utils_test::expect_condition(packed, dstd::Condition::OutOfMemory);
    }
    CHECK(compressor.compress_member_into(out, text.data(), text.size())
              .has_value());
}

TEST_CASE("a gzip lines write under a hard cap ends with an error") {
    CHECK(fresh_process::run("gzip lines under a hard cap", 600000).ok());
}

// The first producer holds 1000 of the 1024 KiB that producers share, the
// second one waits for 100 KiB, and then the first one is refused memory.
TEST_CASE("a refused producer beside a waiting one" * doctest::skip()) {
    fresh_process::announce();
    auto temp = dftu_utils_test::make_temp_dir("producers");
    const dstd::Path path = temp.path() / "t.pfw.gz";
    const dstd::String held = lines_of(1000 * 1024 - 64);
    const dstd::String more = lines_of(100 * 1024);
    Runtime rt(1);
    GzipWriterOptions o;
    o.member_size = MIB;
    o.level = 1;
    o.workers = 1;
    o.ordered = false;
    o.memory_budget = MIB;
    auto writer = dftu_utils_test::ok(
        rt.submit(GzipLineWriter::open(path, std::move(o))).get());
    {
        auto first = dftu_utils_test::ok(writer.producer());
        auto second = dftu_utils_test::ok(writer.producer());
        dftu_utils_test::ok(rt.submit(first.append(held)).get());
        auto waiting = rt.submit(second.append(more));
        dftu_utils_test::settle(rt);
        CHECK_FALSE(waiting.done());
        dstd::Result<void> refused;
        {
            // Room is left for what cannot be refused only.
            const CapGuard cap(cap_for(memory::detail::backed_total() / 2));
            const auto nothing = [](char*, std::size_t) {
                return std::size_t{0};
            };
            refused = rt.submit(first.append_with(64, nothing)).get();
        }
        const auto woken = waiting.get();
        dftu_utils_test::expect_condition(refused,
                                          dstd::Condition::OutOfMemory);
        REQUIRE_FALSE(woken.has_value());
        CHECK(woken.error().message() == refused.error().message());
    }
    CHECK_FALSE(rt.submit(writer.close()).get().has_value());
    rt.shutdown();
}

TEST_CASE("a refused producer lets a waiting one end") {
    CHECK(fresh_process::run("a refused producer beside a waiting one", 30000)
              .ok());
}

// More than the budget and, together, more than the hard limit.
TEST_CASE("threads that ask for more than fits" * doctest::skip()) {
    fresh_process::announce();
    constexpr int THREADS = 8;
    constexpr std::size_t PIECE = 24 * MIB;
    std::atomic<int> let_in{0};
    {
        const std::size_t cap =
            cap_for(memory::detail::backed_total() + 64 * MIB);
        const ConfigGuard guard(CapGuard::with(cap, 8 * MIB));
        std::barrier all(THREADS);
        dstd::Vector<dstd::Thread> threads;
        for (int t = 0; t < THREADS; ++t)
            threads.emplace_back([&] {
                memory::Reservation room;
                const bool is_in = dstd::admit(room, PIECE, "test").has_value();
                all.arrive_and_wait();
                dstd::UniquePtr<char[]> bytes;
                if (is_in) {
                    ++let_in;
                    bytes = dstd::make_unique_for_overwrite<char[]>(PIECE);
                    std::memset(bytes.get(), 1, PIECE);
                }
                all.arrive_and_wait();
            });
        for (auto& thread : threads) thread.join();
    }
    CHECK(let_in >= 1);
    CHECK(let_in <= 2);
}

TEST_CASE("room past the budget is given to one thread only") {
    CHECK(
        fresh_process::run("threads that ask for more than fits", 60000).ok());
}

TEST_CASE("a buffer near the limit" * doctest::skip()) {
    fresh_process::announce();
    dstd::Vector<char> bytes(8 * MIB);
    const CapGuard cap(cap_for(memory::detail::backed_total() + 12 * MIB));
    int moves = 0;
    while (moves < 100) {
        const std::size_t capacity = bytes.capacity();
        if (!dstd::grow(bytes, 1, "test")) break;
        moves += bytes.capacity() != capacity;
        bytes.push_back(0);
    }
    CHECK(moves >= 1);
    CHECK(moves < 10);
}

TEST_CASE("a buffer near the limit does not move for each item") {
    CHECK(fresh_process::run("a buffer near the limit", 60000).ok());
}

TEST_CASE("a stored member under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    const dstd::String text(200 * MIB, 'x');
    const CapGuard cap(cap_for(memory::detail::backed_total() + MIB));
    dftu_utils_test::expect_condition(gzip_stored_member(text),
                                      dstd::Condition::OutOfMemory);
}

TEST_CASE("a large stored member says that the memory was refused") {
    CHECK(fresh_process::run("a stored member under a hard cap", 60000).ok());
}

TEST_CASE("a large gzip member read under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    const dstd::String text = mixed_lines(24 * MIB);
    auto temp = dftu_utils_test::make_temp_dir("member-read");
    const dstd::Path path = temp.path() / "t.gz";
    {
        compress::GzipMemberCompressor compressor(1);
        const auto member =
            compressor.compress_member(text.data(), text.size());
        REQUIRE(member.has_value());
        REQUIRE(dstd::fs::write_file(
            path,
            dstd::StringView(reinterpret_cast<const char*>(member->data()),
                             member->size())));
    }
    const auto read = [&](dstd::PathView) -> dstd::Result<void> {
        auto file = dstd::File::open(path, {});
        if (!file) return file.error();
        const std::uint64_t size = dftu_utils_test::ok(file->stat()).size;
        dstd::Result<void> result;
        std::size_t bytes = 0;
        auto reading = [&]() -> coro::CoroTask<void> {
            auto members =
                compress::decode_gzip_members(file->native_handle(), size);
            while (true) {
                const auto item = co_await members.next();
                if (!item) break;
                if (*item)
                    bytes += (**item).size();
                else
                    result = item->error();
            }
        };
        dftu_utils_test::ok(default_runtime().block_on(reading()));
        if (result) CHECK(bytes == text.size());
        return result;
    };
    const auto outcome = cap_sweep::run(ROOMS, read, [](dstd::PathView) {});
    CHECK(outcome.written > 0);
    CHECK(outcome.refused > 0);
}

TEST_CASE("a read of a large gzip member under a hard cap ends with an error") {
    CHECK(fresh_process::run("a large gzip member read under a hard cap", 60000)
              .ok());
}

TEST_CASE("a large part header under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    auto temp = dftu_utils_test::make_temp_dir("part-header");
    dstd::String header(64 * MIB, 'h');
    header.back() = '\n';
    const auto write = [&](dstd::StringView name, bool compress) {
        GzipWriterOptions o;
        o.level = 1;
        o.workers = 1;
        o.compress = compress;
        o.part_header_stored = compress;
        o.part_header = header;
        const dstd::Path path = temp.path() / name;
        const CapGuard cap(cap_for(memory::detail::backed_total() + 16 * MIB));
        auto writer = GzipLineWriterBlocking::open(path, std::move(o));
        if (!writer) return dstd::Result<void>(writer.error());
        writer->append("{}\n").discard();
        auto done = writer->close();
        return done ? dstd::Result<void>() : dstd::Result<void>(done.error());
    };
    CHECK(write("t.pfw", false).has_value());
    dftu_utils_test::expect_condition(write("t.pfw.gz", true),
                                      dstd::Condition::OutOfMemory);
}

TEST_CASE("a large part header is not copied to write it") {
    CHECK(
        fresh_process::run("a large part header under a hard cap", 60000).ok());
}
