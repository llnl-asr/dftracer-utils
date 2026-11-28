// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/gzip_member_reader.h>
#include <dftracer/utils/fileio/compress/gzip_rechunker.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <fileio/file_utility.h>
#include <sys/stat.h>
#include <task_result.h>
#include <testing_utilities.h>

using namespace dftracer::utils;

namespace {

// Multi-line, mildly compressible NDJSON-ish payload.
dstd::String make_lines(std::size_t n) {
    dstd::String s;
    s.reserve(n * 48);
    for (std::size_t i = 0; i < n; ++i) {
        s += dstd::fmt<
            "{\"id\":{},\"name\":\"read\",\"cat\":\"POSIX\",\"dur\":42}\n">(i);
    }
    return s;
}

dstd::String write_single_member_gz(dstd::PathView path,
                                    dstd::StringView payload) {
    fileio::compress::GzipMemberCompressor comp;
    auto member = comp.compress_member(payload.data(), payload.size());
    REQUIRE(member.has_value());
    dstd::String ofs;
    ofs.append(reinterpret_cast<const char*>(member->data()), member->size());
    dstd::fs::write_file(dstd::PathView(path), ofs).discard();
    return dstd::String(path);
}

// Decode every member; returns (concatenated bytes, per-member last byte).
dstd::Pair<dstd::String, dstd::Vector<char>> decode_members(
    dstd::PathView path) {
    auto fd_file = dstd::File::open(path, {});
    REQUIRE(fd_file);
    const int fd = fd_file->native_handle();
    struct stat st;
    REQUIRE(::fstat(fd, &st) == 0);
    const auto size = static_cast<std::uint64_t>(st.st_size);

    dstd::String out;
    dstd::Vector<char> last_bytes;
    dftu_utils_test::ok([&]() -> dftracer::utils::coro::CoroTask<void> {
        auto gen = fileio::compress::decode_gzip_members(fd, size);
        while (true) {
            auto chunk = co_await gen.next();
            if (!chunk) break;
            REQUIRE(*chunk);
            const dstd::StringView bytes = **chunk;
            last_bytes.push_back(bytes.empty() ? '\0' : bytes.back());
            out.append(bytes.data(), bytes.size());
        }
    }()
                                     .get());
    return {out, last_bytes};
}

dstd::Pair<dstd::String, int> decode_all(dstd::PathView path) {
    auto [bytes, lasts] = decode_members(path);
    return {bytes, static_cast<int>(lasts.size())};
}

bool needs_rechunk(dstd::PathView path, std::size_t cap) {
    auto fd_file = dstd::File::open(path, {});
    REQUIRE(fd_file);
    const int fd = fd_file->native_handle();
    struct stat st;
    REQUIRE(::fstat(fd, &st) == 0);
    return dftu_utils_test::ok(
               fileio::compress::gzip_first_member(
                   fd, static_cast<std::uint64_t>(st.st_size), cap)
                   .get())
        .exceeds_cap;
}

}  // namespace

TEST_SUITE("gzip_rechunker") {
    TEST_CASE("needs_rechunk flags a member over the cap only") {
        const fileio_test::ScratchDir dir("rechunk_probe");
        const dstd::Path gz = dir.file("one.pfw.gz");
        const auto payload = make_lines(2000);  // ~90 KB uncompressed
        write_single_member_gz(gz, payload);

        CHECK(needs_rechunk(gz, 1024));         // member > 1 KB -> yes
        CHECK_FALSE(needs_rechunk(gz, 10 * 1024 * 1024));  // under cap -> no
    }

    TEST_CASE("first_member samples past a tiny first member") {
        const fileio_test::ScratchDir dir("rechunk_sample");
        const dstd::Path gz = dir.file("wrapped.pfw.gz");
        const auto payload = make_lines(5000);
        {
            fileio::compress::GzipMemberCompressor comp;
            auto head = comp.compress_member("[\n", 2);
            auto body = comp.compress_member(payload.data(), payload.size());
            REQUIRE(head.has_value());
            REQUIRE(body.has_value());
            dstd::String ofs;
            ofs.append(reinterpret_cast<const char*>(head->data()),
                       head->size());
            ofs.append(reinterpret_cast<const char*>(body->data()),
                       body->size());
            dstd::fs::write_file(dstd::PathView(gz), ofs).discard();
        }

        auto fd_file = dstd::File::open(gz, {});
        REQUIRE(fd_file);
        const int fd = fd_file->native_handle();
        struct stat st;
        REQUIRE(::fstat(fd, &st) == 0);
        const auto size = static_cast<std::uint64_t>(st.st_size);
        constexpr std::size_t CAP = 10 * 1024 * 1024;

        // Without a sample only the "[" member is read.
        auto first = dftu_utils_test::ok(
            fileio::compress::gzip_first_member(fd, size, CAP).get());
        CHECK(first.uncompressed == 2);
        CHECK_FALSE(first.exceeds_cap);

        // With one, the next member counts too, and the cap still applies to
        // the first member only.
        auto sampled = dftu_utils_test::ok(
            fileio::compress::gzip_first_member(fd, size, 16, 1 << 20).get());
        CHECK(sampled.uncompressed == 2 + payload.size());
        CHECK(sampled.compressed == size);
        CHECK_FALSE(sampled.exceeds_cap);
    }

    TEST_CASE("rechunk preserves bytes and produces multiple members") {
        const fileio_test::ScratchDir dir("rechunk_split");
        const dstd::Path in = dir.file("big.pfw.gz");
        const dstd::Path out = dir.file("out.pfw.gz");
        const auto payload = make_lines(5000);
        write_single_member_gz(in, payload);

        // One member in, small member size out.
        CHECK(decode_all(in).second == 1);
        dftu_utils_test::ok(
            fileio::compress::gzip_rechunk_to_members(dstd::Path(in), out,
                                                      /*member_size=*/8 * 1024,
                                                      /*level=*/6)
                .get());

        auto [content, last_bytes] = decode_members(out);
        CHECK(content == payload);     // exact byte preservation
        CHECK(last_bytes.size() > 1);  // now multi-member
        // Every member but the last ends at a line end.
        for (std::size_t i = 0; i + 1 < last_bytes.size(); ++i) {
            CHECK(last_bytes[i] == '\n');
        }
    }

    TEST_CASE("rechunk of a missing input is an Io error") {
        const fileio_test::ScratchDir dir("rechunk_missing");
        const dstd::Path in = dir.file("absent.pfw.gz");
        const dstd::Path out = dir.file("out.pfw.gz");

        dftu_utils_test::expect_error(fileio::compress::gzip_rechunk_to_members(
                                          dstd::Path(in), out, 4 * 1024, 6)
                                          .get(),
                                      common::ErrorCode::Io);
    }

    TEST_CASE("rechunk handles a payload with no trailing newline") {
        const fileio_test::ScratchDir dir("rechunk_nonl");
        const dstd::Path in = dir.file("in.pfw.gz");
        const dstd::Path out = dir.file("out.pfw.gz");
        dstd::String payload = make_lines(1000);
        payload += "{\"id\":99999,\"trailing\":true}";  // no final '\n'
        write_single_member_gz(in, payload);

        dftu_utils_test::ok(fileio::compress::gzip_rechunk_to_members(
                                dstd::Path(in), out, 4 * 1024, 6)
                                .get());
        CHECK(decode_all(out).first == payload);
    }
}
