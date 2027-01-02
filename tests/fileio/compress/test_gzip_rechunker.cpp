// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <cap_sweep.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/gzip_member_reader.h>
#include <dftracer/utils/fileio/compress/gzip_rechunker.h>
#include <dftracer/utils/fileio/compress/gzip_stream_inflater.h>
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
    const dstd::NativeHandle fd = fd_file->native_handle();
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

// How many bytes the whole lines in `cut`, the start of one gzip member, have.
std::size_t whole_lines_size(dstd::StringView cut, std::size_t payload_size) {
    dstd::String all(payload_size, '\0');
    fileio::compress::GzipStreamInflater gz;
    REQUIRE(gz.init(15 + 16));
    gz.set_input(reinterpret_cast<const unsigned char*>(cut.data()),
                 cut.size());
    gz.set_output(reinterpret_cast<unsigned char*>(all.data()), all.size());
    static_cast<void>(gz.inflate());
    all.resize(all.size() - gz.avail_out());
    return all.rfind('\n') + 1;
}

bool needs_rechunk(dstd::PathView path, std::size_t cap) {
    auto fd_file = dstd::File::open(path, {});
    REQUIRE(fd_file);
    const dstd::NativeHandle fd = fd_file->native_handle();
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

    TEST_CASE("a cut member over the stream bound yields its whole lines") {
        const fileio_test::ScratchDir dir("rechunk_cut");
        const dstd::Path gz = dir.file("cut.pfw.gz");
        const auto payload = make_lines(60000);
        write_single_member_gz(gz, payload);
        const auto whole = dstd::fs::stat(gz.view()).value().size;
        REQUIRE(dstd::fs::resize_file(gz.view(), whole / 2).has_value());

        auto file = dstd::File::open(gz, {});
        REQUIRE(file);
        const dstd::NativeHandle fd = file->native_handle();
        dstd::String out;
        dftu_utils_test::ok([&]() -> coro::CoroTask<void> {
            auto gen =
                fileio::compress::decode_gzip_members(fd, whole / 2, 1u << 20);
            while (true) {
                auto chunk = co_await gen.next();
                if (!chunk) break;
                REQUIRE(*chunk);
                out.append((*chunk)->data(), (*chunk)->size());
            }
        }()
                                         .get());
        REQUIRE_FALSE(out.empty());
        CHECK(out.back() == '\n');
        CHECK(payload.starts_with(out));
    }

    TEST_CASE("first_member samples past a tiny first member") {
        const fileio_test::ScratchDir dir("rechunk_sample");
        const dstd::Path gz = dir.file("wrapped.pfw.gz");
        const auto payload = make_lines(5000);
        std::size_t padding = 0;
        SUBCASE("no padding") {}
        SUBCASE("zero bytes between the members") { padding = 100; }
        SUBCASE("zero bytes over two reads") { padding = (1 << 20) + 100; }
        {
            fileio::compress::GzipMemberCompressor comp;
            auto head = comp.compress_member("[\n", 2);
            auto body = comp.compress_member(payload.data(), payload.size());
            REQUIRE(head.has_value());
            REQUIRE(body.has_value());
            dstd::String ofs;
            ofs.append(reinterpret_cast<const char*>(head->data()),
                       head->size());
            ofs.append(padding, '\0');
            ofs.append(reinterpret_cast<const char*>(body->data()),
                       body->size());
            dstd::fs::write_file(dstd::PathView(gz), ofs).discard();
        }

        auto fd_file = dstd::File::open(gz, {});
        REQUIRE(fd_file);
        const dstd::NativeHandle fd = fd_file->native_handle();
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
        CHECK(sampled.compressed == size - padding);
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

    TEST_CASE("rechunk keeps the whole lines of a cut trace") {
        const fileio_test::ScratchDir dir("rechunk_cut");
        const dstd::Path in = dir.file("in.pfw.gz");
        const dstd::Path out = dir.file("out.pfw.gz");
        dstd::String payload;
        SUBCASE("many lines") { payload = make_lines(200000); }
        SUBCASE("one line again and again") {
            for (int i = 0; i < 400000; ++i) payload += "{\"id\":1}\n";
        }
        write_single_member_gz(in, payload);
        const dstd::String whole = dftu_utils_test::ok(dstd::fs::read_file(in));
        dstd::Vector<std::size_t> cuts{whole.size() - 1, whole.size() - 8,
                                       whole.size() / 2, 5};
        // Cuts around the byte that fills the first output buffer.
        std::size_t low = 0;
        std::size_t high = whole.size();
        while (low + 1 < high) {
            const std::size_t middle = (low + high) / 2;
            const dstd::StringView cut =
                dstd::StringView(whole).substr(0, middle);
            (whole_lines_size(cut, payload.size()) < (std::size_t{1} << 20)
                 ? low
                 : high) = middle;
        }
        for (std::size_t size = low - 3; size < high + 3; ++size)
            cuts.push_back(size);
        for (const std::size_t size : cuts) {
            CAPTURE(size);
            dftu_utils_test::ok(dstd::fs::write_file(
                in, dstd::StringView(whole).substr(0, size)));
            dftu_utils_test::ok(
                fileio::compress::gzip_rechunk_to_members(in, out, 1 << 20, 6)
                    .get());
            const dstd::String got = decode_all(out).first;
            CHECK(payload.starts_with(got));
            CHECK(got.size() ==
                  whole_lines_size(dstd::StringView(whole).substr(0, size),
                                   payload.size()));
        }
    }

    TEST_CASE("rechunk reads a member that ends or starts at a read border") {
        const fileio_test::ScratchDir dir("rechunk_border");
        const dstd::Path in = dir.file("in.pfw.gz");
        const dstd::Path out = dir.file("out.pfw.gz");
        const dstd::String payload = make_lines(1000);
        write_single_member_gz(in, payload);
        const dstd::String member =
            dftu_utils_test::ok(dstd::fs::read_file(in));
        constexpr std::size_t READ_BYTES = std::size_t{1} << 20;
        constexpr std::size_t HEADER_BYTES = 10;
        const auto rechunked = [&](std::size_t second_at, std::size_t cut) {
            dstd::String bytes = member;
            bytes.resize(second_at, '\0');
            bytes += member;
            bytes.resize(bytes.size() - cut);
            dftu_utils_test::ok(dstd::fs::write_file(in, bytes));
            dftu_utils_test::ok(
                fileio::compress::gzip_rechunk_to_members(in, out, 4 * 1024, 6)
                    .get());
            return decode_all(out).first;
        };
        for (std::size_t header = 0; header <= HEADER_BYTES; ++header) {
            CAPTURE(header);
            CHECK(rechunked(READ_BYTES - header, 0) == payload + payload);
        }
        // The first read ends inside the trailer and the file ends in it too.
        CHECK(rechunked(READ_BYTES - member.size() + 6, 3) ==
              payload + payload);
    }

    TEST_CASE("rechunk joins a line that two members share") {
        const fileio_test::ScratchDir dir("rechunk_shared_line");
        const dstd::Path in = dir.file("in.pfw.gz");
        const dstd::Path out = dir.file("out.pfw.gz");
        const dstd::String payload = make_lines(100);
        dstd::String bytes;
        const dstd::StringView parts[] = {
            dstd::StringView(payload).substr(0, 150), "",
            dstd::StringView(payload).substr(150)};
        for (const dstd::StringView part : parts) {
            write_single_member_gz(in, part);
            bytes += dftu_utils_test::ok(dstd::fs::read_file(in));
            bytes.append(9, '\0');
        }
        dftu_utils_test::ok(dstd::fs::write_file(in, bytes));
        dftu_utils_test::ok(
            fileio::compress::gzip_rechunk_to_members(in, out, 4 * 1024, 6)
                .get());
        CHECK(decode_all(out).first == payload);
    }

    TEST_CASE("rechunk skips zero bytes after a member, not other bytes") {
        const fileio_test::ScratchDir dir("rechunk_padding");
        const dstd::Path in = dir.file("in.pfw.gz");
        const dstd::Path out = dir.file("out.pfw.gz");
        const dstd::String payload = make_lines(1000);
        write_single_member_gz(in, payload);
        const dstd::String member =
            dftu_utils_test::ok(dstd::fs::read_file(in));
        // Longer than one read of the input.
        const dstd::String zeros((std::size_t{1} << 20) + 7, '\0');

        dftu_utils_test::ok(
            dstd::fs::write_file(in, member + zeros + member + zeros));
        dftu_utils_test::ok(
            fileio::compress::gzip_rechunk_to_members(in, out, 4 * 1024, 6)
                .get());
        CHECK(decode_all(out).first == payload + payload);

        dftu_utils_test::ok(dstd::fs::write_file(in, member + "junk"));
        const dstd::Path folder = dir.file("failed");
        dftu_utils_test::ok(dstd::fs::create_directories(folder.view()));
        dftu_utils_test::expect_error(
            fileio::compress::gzip_rechunk_to_members(in, folder / "out.pfw.gz",
                                                      4 * 1024, 6)
                .get(),
            common::ErrorCode::Compression);
        // Its files are gone when the call returns, not some time later.
        CHECK(cap_sweep::entry_count(folder) == 0);
    }

    TEST_CASE("rechunk of an input that does not read is an Io error") {
        const fileio_test::ScratchDir dir("rechunk_unreadable");
        const dstd::Path in = dir.file("folder");
        dftu_utils_test::ok(dstd::fs::create_directories(in.view()));
        for (int i = 0; i < 64; ++i)
            dftu_utils_test::ok(
                dstd::fs::write_file(in / dstd::fmt<"{}">(i), "x"));
        dftu_utils_test::expect_error(
            fileio::compress::gzip_rechunk_to_members(
                in, dir.file("out.pfw.gz"), 4 * 1024, 6)
                .get(),
            common::ErrorCode::Io);
    }
}
