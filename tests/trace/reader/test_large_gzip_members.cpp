// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/gzip_member_reader.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/reader/internal/inflater.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <testing_runtime.h>
#include <trace/gzip_member_helpers.h>
#include <unistd.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <random>

using namespace dftracer::utils;
using gzip_member_helpers::gzip_member;
using gzip_member_helpers::hex_lines;
using gzip_member_helpers::TempFile;

namespace {

// The readers read 1 MiB of compressed bytes at a time.
constexpr std::size_t READ_BYTES = 1u << 20;

dstd::String read_all(dstd::PathView path) {
    auto fd_file = dstd::File::open(path, {});
    REQUIRE(fd_file);
    const dstd::NativeHandle fd = fd_file->native_handle();
    dstd::String out;
    bool ok = false;
    dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
        trace::reader::internal::ReaderInflater inf;
        auto append = [&out](const unsigned char* data, std::size_t n) {
            out.append(reinterpret_cast<const char*>(data), n);
        };
        auto task = gzip_member_helpers::inflate_into(inf, fd, append);
        ok = co_await task;
    });
    REQUIRE(ok);
    return out;
}

dstd::String read_members(dstd::PathView path) {
    auto fd_file = dstd::File::open(path, {});
    REQUIRE(fd_file);
    const dstd::NativeHandle fd = fd_file->native_handle();
    const auto size = static_cast<std::uint64_t>(::lseek(fd, 0, SEEK_END));
    dstd::String out;
    dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
        auto gen = fileio::compress::decode_gzip_members(fd, size);
        while (true) {
            auto part = co_await gen.next();
            if (!part) break;
            REQUIRE(*part);
            out.append(**part);
        }
    });
    return out;
}

// A member of `text` cut to `percent` of its bytes, still larger than a read.
dstd::Vector<std::uint8_t> cut_member(dstd::StringView text, int percent) {
    auto comp = gzip_member(text);
    comp.resize(comp.size() * static_cast<std::size_t>(percent) / 100);
    REQUIRE(comp.size() > READ_BYTES);
    return comp;
}

// The text a cut file gave ends on a line and is a prefix of `text`.
void check_complete_lines(dstd::StringView got, dstd::StringView text) {
    REQUIRE(!got.empty());
    CHECK(got.back() == '\n');
    CHECK(got == text.substr(0, got.size()));
}

}  // namespace

TEST_SUITE("ReaderInflater") {
    TEST_CASE("one member larger than one read decodes whole") {
        const auto text = hex_lines(3u << 20, 1);
        const auto comp = gzip_member(text);
        REQUIRE(comp.size() > READ_BYTES);
        TempFile f(comp);
        CHECK(read_all(f.path) == text);
    }

    TEST_CASE("members of different sizes decode in order") {
        const auto a = hex_lines(5u << 20, 2);
        const auto b = hex_lines(1000, 3);
        const auto c = hex_lines(1u << 20, 4);
        dstd::Vector<std::uint8_t> comp;
        for (const auto* t : {&a, &b, &c}) {
            const auto m = gzip_member(*t);
            comp.insert(comp.end(), m.begin(), m.end());
        }
        REQUIRE(gzip_member(a).size() > READ_BYTES);
        TempFile f(comp);
        CHECK(read_all(f.path) == a + b + c);
    }

    TEST_CASE("a large cut member keeps the complete lines") {
        const auto text = hex_lines(5u << 20, 5);
        TempFile f(cut_member(text, 70));
        const auto got = read_all(f.path);
        CHECK(got.size() > text.size() / 2);
        check_complete_lines(got, text);
    }

    TEST_CASE("the member line reader decodes one large member") {
        const auto text = hex_lines(3u << 20, 6);
        TempFile f(gzip_member(text));
        CHECK(read_members(f.path) == text);
    }

    // The decoder sizes its buffer from the last member's trailer: a small
    // last member makes it grow for a large one before it, a large last
    // member covers every smaller one.
    TEST_CASE(
        "the member line reader decodes members larger and smaller "
        "than the last") {
        const auto big = hex_lines(3u << 20, 8);
        const auto small = hex_lines(4000, 9);
        for (const bool big_first : {true, false}) {
            CAPTURE(big_first);
            const auto& first = big_first ? big : small;
            const auto& last = big_first ? small : big;
            dstd::Vector<std::uint8_t> comp;
            for (const auto* t : {&first, &small, &last}) {
                const auto m = gzip_member(*t);
                comp.insert(comp.end(), m.begin(), m.end());
            }
            TempFile f(comp);
            CHECK(read_members(f.path) == first + small + last);
        }
    }

    TEST_CASE("the member line reader keeps the lines of a cut file") {
        const auto text = hex_lines(5u << 20, 10);
        TempFile f(cut_member(text, 60));
        check_complete_lines(read_members(f.path), text);
    }

    TEST_CASE("the index build counts one large member") {
        const auto text = hex_lines(3u << 20, 7);
        TempFile f(gzip_member(text));
        dstd::Optional<trace::index::gzip::GzipBuildArtifacts> arts;
        dftu_utils_test::run_coro(
            [&](coro::Scope& scope) -> coro::CoroTask<void> {
                trace::index::gzip::CheckpointIndexer::VisitorList none;
                auto built =
                    co_await trace::index::gzip::build_gzip_index_artifacts(
                        f.path, 32u << 20, none, &scope);
                if (built) arts = std::move(*built);
            });
        REQUIRE(arts.has_value());
        CHECK(arts->total_uc_size == text.size());
        CHECK(arts->total_lines == static_cast<std::uint64_t>(std::count(
                                       text.begin(), text.end(), '\n')));
        CHECK(arts->members.size() == 1);
    }

    TEST_CASE("a skip past the end is the end of the data and no error") {
        const auto text = hex_lines(1u << 20, 8);
        TempFile f(gzip_member(text));
        auto file = dstd::File::open(f.path, {});
        REQUIRE(file);
        const dstd::NativeHandle fd = file->native_handle();
        trace::reader::internal::ReaderInflater inf;
        std::uint64_t offset = 0;
        dftu_utils_test::ok(inf.initialize(fd, offset).get());
        dftu_utils_test::ok(inf.skip_bytes(fd, offset, text.size() + 1).get());
        unsigned char byte = 0;
        std::size_t got = 1;
        dftu_utils_test::ok(inf.read(fd, offset, &byte, 1, got).get());
        CHECK(got == 0);
    }

    TEST_CASE("bytes given back are read again, but only of the text held") {
        const auto a = hex_lines(1000, 9);
        const auto b = hex_lines(1000, 10);
        auto comp = gzip_member(a);
        const auto second = gzip_member(b);
        comp.insert(comp.end(), second.begin(), second.end());
        TempFile f(comp);
        auto file = dstd::File::open(f.path, {});
        REQUIRE(file);
        const dstd::NativeHandle fd = file->native_handle();
        trace::reader::internal::ReaderInflater inf;
        std::uint64_t offset = 0;
        dftu_utils_test::ok(inf.initialize(fd, offset).get());
        const auto read = [&](std::size_t n) {
            dstd::String out(n, '\0');
            std::size_t got = 0;
            dftu_utils_test::ok(
                inf.read(fd, offset,
                         reinterpret_cast<unsigned char*>(out.data()), n, got)
                    .get());
            out.resize(got);
            return out;
        };
        const dstd::String text = a + b;
        CHECK(read(100) == text.substr(0, 100));
        CHECK(inf.unread(30));
        CHECK(read(a.size() - 70 + 5) == text.substr(70, a.size() - 70 + 5));
        // The first member is gone, so its last byte cannot come back.
        CHECK(!inf.unread(6));
        CHECK(inf.unread(5));
        CHECK(read(text.size()) == b);
    }
}
