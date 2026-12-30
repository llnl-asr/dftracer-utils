// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/zero_run.h>
#include <dftracer/utils/fileio/compress/zng_stream.h>
#include <dftracer/utils/trace/internal/head_lines.h>

#include <algorithm>
#include <cstdint>
#include <limits>

namespace dftracer::utils::trace::internal {

namespace {

constexpr std::size_t CHUNK = 64 * 1024;
// A longer line ends the read; no record is this large.
constexpr std::size_t MAX_RECORD = 256u * 1024 * 1024;

}  // namespace

dstd::Result<void> for_each_head_line(
    const dstd::File& file, dstd::StringView path,
    dstd::FunctionRef<bool(dstd::StringView)> emit, std::size_t max_text) {
    dstd::Vector<char> comp(CHUNK);
    std::uint64_t offset = 0;
    dstd::Result<void> read_status;
    // Returns the byte count, 0 at the end or on the error in read_status.
    auto read_chunk = [&](std::size_t n) -> std::size_t {
        const auto got = file.read_at(
            offset, dstd::Span<std::uint8_t>(
                        reinterpret_cast<std::uint8_t*>(comp.data()), n));
        if (!got) {
            read_status = got.error();
            return 0;
        }
        offset += *got;
        return *got;
    };
    const auto opens_gzip = [&] {
        return read_chunk(2) == 2 &&
               static_cast<unsigned char>(comp[0]) == 0x1f &&
               static_cast<unsigned char>(comp[1]) == 0x8b;
    };
    std::uint64_t start = 0;
    bool gz = opens_gzip();
    if (!read_status) return read_status;
    if (!gz && comp[0] == 0) {
        DFTRACER_UTILS_TRY(
            start, fileio::compress::skip_zeros(
                       file, 0, std::numeric_limits<std::uint64_t>::max()));
        offset = start;
        gz = opens_gzip();
        if (!read_status) return read_status;
    }
    offset = gz ? start : 0;
    dstd::String text;
    std::size_t consumed = 0;
    bool done = false;
    auto feed = [&](dstd::StringView data) {
        // The text held from before has no newline.
        const std::size_t from = text.size();
        text.append(data);
        std::size_t pos = 0;
        for (;;) {
            const auto nl = text.find('\n', std::max(pos, from));
            if (nl == dstd::String::npos) break;
            consumed += nl + 1 - pos;
            if (!emit(dstd::StringView(text).substr(pos, nl - pos)) ||
                consumed >= max_text) {
                done = true;
                return;
            }
            pos = nl + 1;
        }
        text.erase(0, pos);
        if (text.size() > MAX_RECORD) done = true;
    };
    if (!gz) {
        for (std::size_t got; !done && (got = read_chunk(CHUNK)) > 0;)
            feed(dstd::StringView(comp.data(), got));
    } else {
        zng_stream zs{};
        // Concatenated members decode as one stream (inflateReset at each
        // member end).
        const auto no_memory = [&] {
            return common::make_error<"no memory to inflate trace: {}">(
                dstd::Condition::OutOfMemory, path);
        };
        if (fileio::compress::open_inflate_stream(zs, 16 + MAX_WBITS) != Z_OK)
            return no_memory();
        dstd::Vector<char> out(CHUNK);
        bool eof = false;
        bool is_between_members = false;
        while (!done) {
            if (zs.avail_in == 0 && !eof) {
                const std::size_t got = read_chunk(CHUNK);
                eof = got == 0;
                zs.next_in = reinterpret_cast<const std::uint8_t*>(comp.data());
                zs.avail_in = static_cast<std::uint32_t>(got);
            }
            if (is_between_members) {
                const std::size_t zeros = fileio::compress::leading_zeros(
                    dstd::Span<const std::uint8_t>(zs.next_in, zs.avail_in));
                zs.next_in += zeros;
                zs.avail_in -= static_cast<std::uint32_t>(zeros);
                if (zs.avail_in == 0 && !eof) continue;
                is_between_members = false;
            }
            zs.next_out = reinterpret_cast<std::uint8_t*>(out.data());
            zs.avail_out = static_cast<std::uint32_t>(out.size());
            const int rc = fileio::compress::run_inflate_stream(zs, Z_NO_FLUSH);
            const std::size_t got = out.size() - zs.avail_out;
            feed(dstd::StringView(out.data(), got));
            if (rc == Z_STREAM_END) {
                if ((eof && zs.avail_in == 0) ||
                    fileio::compress::reset_inflate_stream(zs) != Z_OK)
                    break;
                is_between_members = true;
            } else if ((rc != Z_OK && rc != Z_BUF_ERROR) ||
                       (eof && zs.avail_in == 0 && got == 0)) {
                if (rc == Z_MEM_ERROR) read_status = no_memory();
                break;
            }
        }
        fileio::compress::close_inflate_stream(zs);
    }
    if (!read_status) return read_status;
    if (!done && !text.empty()) emit(dstd::StringView(text));
    return {};
}

}  // namespace dftracer::utils::trace::internal
