// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_GZIP_MEMBER_HELPERS_H
#define DFTRACER_UTILS_TESTS_TRACE_GZIP_MEMBER_HELPERS_H
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/reader/internal/gzip_reader.h>
#include <dftracer/utils/trace/reader/internal/inflater.h>
#include <dftracer/utils/trace/reader/internal/stream_config.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <random>

namespace gzip_member_helpers {

// Random hex lines; they compress about 2:1.
inline dftracer::utils::dstd::String hex_lines(std::size_t bytes,
                                               std::uint32_t seed) {
    std::mt19937 rng(seed);
    static const char HEX[] = "0123456789abcdef";
    dftracer::utils::dstd::String s;
    s.reserve(bytes + 128);
    while (s.size() < bytes) {
        s += "{\"id\":\"";
        for (int i = 0; i < 64; ++i) s += HEX[rng() & 15];
        s += "\"}\n";
    }
    return s;
}

// `content` as one gzip member in the file at `path`.
inline void write_single_member(dftracer::utils::dstd::PathView path,
                                dftracer::utils::dstd::StringView content) {
    dftracer::utils::fileio::compress::GzipMemberCompressor comp;
    auto member = comp.compress_member(content.data(), content.size());
    REQUIRE(member.has_value());
    dftracer::utils::dstd::String ofs;
    ofs.append(reinterpret_cast<const char*>(member->data()), member->size());
    dftracer::utils::dstd::fs::write_file(path, ofs).discard();
}

// A fresh directory for a rechunk case: `src` holds the content as one member,
// `gz` and `index_dir` name the rechunked trace and its index.
struct RechunkCase {
    dftracer::utils::dstd::Path dir;
    dftracer::utils::dstd::Path src;
    dftracer::utils::dstd::Path gz;
    dftracer::utils::dstd::Path index_dir = {};
};

inline RechunkCase make_rechunk_case(
    dftracer::utils::dstd::StringView tag,
    dftracer::utils::dstd::StringView src_name,
    dftracer::utils::dstd::StringView content) {
    RechunkCase out;
    out.dir = dftu_utils_test::make_unique_test_path(tag);
    REQUIRE(dftracer::utils::dstd::fs::create_directories(out.dir).has_value());
    out.src = out.dir / src_name;
    out.gz = out.dir / "trace.pfw.gz";
    out.index_dir = out.dir / "idx";
    write_single_member(out.src, content);
    return out;
}

// `text` as one gzip member.
inline dftracer::utils::dstd::Vector<std::uint8_t> gzip_member(
    dftracer::utils::dstd::StringView text) {
    dftracer::utils::fileio::compress::GzipMemberCompressor c;
    dftracer::utils::dstd::Vector<std::uint8_t> out(c.bound(text.size()));
    auto n = c.compress(text.data(), text.size(), out.data(), out.size());
    REQUIRE(n.has_value());
    out.resize(*n);
    return out;
}

// A temp file holding `bytes`, removed on destruction.
struct TempFile {
    dftracer::utils::dstd::String path;
    explicit TempFile(dftracer::utils::dstd::Span<const std::uint8_t> bytes) {
        char tmpl[] = "/tmp/dftu_gzip_members_XXXXXX";
        const int fd = ::mkstemp(tmpl);
        REQUIRE(fd >= 0);
        path = tmpl;
        REQUIRE(::write(fd, bytes.data(), bytes.size()) ==
                static_cast<ssize_t>(bytes.size()));
        ::close(fd);
    }
    ~TempFile() { std::remove(path.c_str()); }
};

// Lines `first` to `last` of the file `indexer` covers.
inline dftracer::utils::dstd::String read_lines_of(
    const dftracer::utils::dstd::SharedPtr<
        dftracer::utils::trace::index::gzip::GzipIndexer>& indexer,
    std::size_t first, std::size_t last) {
    dftracer::utils::trace::reader::internal::GzipReader reader(indexer);
    dftracer::utils::dstd::String out;
    dftu_utils_test::run_coro([&](dftracer::utils::coro::Scope&)
                                  -> dftracer::utils::coro::CoroTask<void> {
        out =
            dftu_utils_test::ok(co_await reader.read_lines_async(first, last));
    });
    return out;
}

// The bytes of the file `indexer` covers from byte `from` on, read as a
// stream of `type`.
inline dftracer::utils::dstd::String read_stream_from(
    const dftracer::utils::dstd::SharedPtr<
        dftracer::utils::trace::index::gzip::GzipIndexer>& indexer,
    dftracer::utils::trace::reader::internal::StreamType type,
    std::size_t from) {
    dftracer::utils::trace::reader::internal::GzipReader reader(indexer);
    auto stream = dftu_utils_test::ok(reader.stream(
        dftracer::utils::trace::reader::internal::StreamConfig()
            .stream_type(type)
            .range_type(
                dftracer::utils::trace::reader::internal::RangeType::ByteRange)
            .from(from)
            .to(reader.max_bytes())));
    dftracer::utils::dstd::String out;
    dftu_utils_test::run_coro([&](dftracer::utils::coro::Scope&)
                                  -> dftracer::utils::coro::CoroTask<void> {
        dftracer::utils::dstd::Vector<char> buf(1u << 20);
        while (true) {
            const auto n = dftu_utils_test::ok(
                co_await stream->read_async(buf.data(), buf.size()));
            if (n == 0) break;
            out.append(buf.data(), n);
        }
    });
    return out;
}

// Reads the file at `fd` through `inf` and hands each decoded piece to
// `sink`; false when the inflater fails.
template <class Sink>
dftracer::utils::coro::CoroTask<bool> inflate_into(
    dftracer::utils::trace::reader::internal::ReaderInflater& inf,
    dftracer::utils::dstd::NativeHandle fd, Sink& sink) {
    std::uint64_t offset = 0;
    auto initialize_result = co_await inf.initialize(fd, offset);
    if (!initialize_result.has_value()) co_return false;
    dftracer::utils::dstd::Vector<unsigned char> buf(1 << 20);
    while (true) {
        std::size_t n = 0;
        auto read_result =
            co_await inf.read(fd, offset, buf.data(), buf.size(), n);
        if (!read_result.has_value()) co_return false;
        if (n == 0) break;
        sink(buf.data(), n);
    }
    co_return true;
}

inline void check_same_artifacts(
    const dftracer::utils::trace::index::gzip::GzipBuildArtifacts& x,
    const dftracer::utils::trace::index::gzip::GzipBuildArtifacts& y) {
    CHECK(x.total_lines == y.total_lines);
    CHECK(x.total_uc_size == y.total_uc_size);
    CHECK(x.truncated == y.truncated);
    CHECK(x.recovered_bytes == y.recovered_bytes);
    CHECK(x.has_open_line == y.has_open_line);
    CHECK(x.checkpoint_size == y.checkpoint_size);
    CHECK(x.has_mid_line_chunk == y.has_mid_line_chunk);
    CHECK(x.table_rows_complete == y.table_rows_complete);
    CHECK(x.restart_windows == y.restart_windows);
    REQUIRE(x.members.size() == y.members.size());
    for (std::size_t i = 0; i < x.members.size(); ++i) {
        CAPTURE(i);
        const auto& p = x.members[i];
        const auto& q = y.members[i];
        CHECK(p.member_idx == q.member_idx);
        CHECK(p.c_offset == q.c_offset);
        CHECK(p.c_size == q.c_size);
        CHECK(p.uc_offset == q.uc_offset);
        CHECK(p.uc_size == q.uc_size);
        CHECK(p.first_line_num == q.first_line_num);
        CHECK(p.last_line_num == q.last_line_num);
        CHECK(p.kind == q.kind);
        CHECK(p.bits == q.bits);
        CHECK(p.opens_mid_line == q.opens_mid_line);
    }
}

}  // namespace gzip_member_helpers

#endif
