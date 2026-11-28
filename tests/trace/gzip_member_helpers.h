// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_GZIP_MEMBER_HELPERS_H
#define DFTRACER_UTILS_TESTS_TRACE_GZIP_MEMBER_HELPERS_H
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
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
    dftracer::utils::dstd::String src;
    dftracer::utils::dstd::String gz;
    dftracer::utils::dstd::String index_dir;
};

inline RechunkCase make_rechunk_case(
    dftracer::utils::dstd::StringView tag,
    dftracer::utils::dstd::StringView src_name,
    dftracer::utils::dstd::StringView content) {
    using dftracer::utils::dstd::String;
    RechunkCase out;
    out.dir = dftu_utils_test::make_unique_test_path(tag);
    REQUIRE(dftracer::utils::dstd::fs::create_directories(out.dir).has_value());
    out.src = String((out.dir / src_name).str());
    out.gz = String((out.dir / "trace.pfw.gz").str());
    out.index_dir = String((out.dir / "idx").str());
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
    dftracer::utils::trace::reader::internal::ReaderInflater& inf, int fd,
    Sink& sink) {
    off_t offset = 0;
    auto initialize_result = co_await inf.initialize(fd, offset);
    if (!initialize_result) co_return false;
    dftracer::utils::dstd::Vector<unsigned char> buf(1 << 20);
    while (true) {
        std::size_t n = 0;
        auto read_result =
            co_await inf.read(fd, offset, buf.data(), buf.size(), n);
        if (!read_result) co_return false;
        if (n == 0) break;
        sink(buf.data(), n);
    }
    co_return true;
}

}  // namespace gzip_member_helpers

#endif
