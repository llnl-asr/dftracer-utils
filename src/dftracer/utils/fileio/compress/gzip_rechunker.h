// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_COMPRESS_GZIP_RECHUNKER_H
#define DFTRACER_UTILS_FILEIO_COMPRESS_GZIP_RECHUNKER_H

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/gzip_stream_inflater.h>
#include <dftracer/utils/fileio/gzip_line_writer.h>
#include <dftracer/utils/runtime/io/io.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::fileio::compress {

/// A member larger than this is worth rewriting as smaller members, since a
/// multi-member file reads faster and in parallel.
inline constexpr std::size_t RECHUNK_MEMBER_CAP = std::size_t{1} << 31;

/// What decoding the start of a file shows. `compressed` and `uncompressed`
/// count the bytes read and produced up to the point where the decode stopped.
struct FirstMember {
    bool exceeds_cap = false;
    std::uint64_t compressed = 0;
    std::uint64_t uncompressed = 0;
};

/// Whether the inflater only waits for more bytes. It says so as an error when
/// a read ends exactly behind a header or inside a trailer.
inline bool needs_input(InflateStatus rc, const GzipStreamInflater& gz) {
    return rc == InflateStatus::BufError && gz.avail_in() == 0;
}

/// Skips the zero bytes before the next member in the input, which ends at
/// `in_end`. False when no other byte is left.
inline bool skip_padding(GzipStreamInflater& gz, const unsigned char* in_end) {
    const unsigned char* const next = std::find_if(
        in_end - gz.avail_in(), in_end, [](unsigned char c) { return c != 0; });
    gz.set_input(next, static_cast<std::size_t>(in_end - next));
    return next != in_end;
}

/// Decodes the first gzip member, discarding the output, and stops once the
/// output passes `cap`, so memory stays bounded. With `sample_bytes` it goes on
/// through the next members until it has read that many compressed bytes.
/// `exceeds_cap` covers the first member only.
inline coro::CoroTask<FirstMember> gzip_first_member(
    dstd::NativeHandle fd, std::uint64_t file_size, std::size_t cap,
    std::uint64_t sample_bytes = 0) {
    FirstMember member;
    if (file_size == 0) co_return member;

    GzipStreamInflater gz;
    if (!gz.init(15 + 16)) co_return member;

    constexpr std::size_t BUFFER_BYTES = std::size_t{1} << 20;
    const std::size_t in_bytes = static_cast<std::size_t>(
        std::min<std::uint64_t>(BUFFER_BYTES, file_size));
    auto in = dstd::make_unique_for_overwrite<unsigned char[]>(in_bytes);
    auto out = dstd::make_unique_for_overwrite<unsigned char[]>(BUFFER_BYTES);
    std::uint64_t off = 0;
    std::uint64_t produced = 0;
    std::uint64_t member_produced = 0;
    std::uint64_t finished = 0;  // compressed bytes of the members that ended
    bool in_first = true;
    bool in_member = true;
    const unsigned char* in_end = in.get();
    bool counted = false;

    while (true) {
        if (gz.avail_in() == 0) {
            if (off >= file_size) break;
            const std::size_t want = static_cast<std::size_t>(
                std::min<std::uint64_t>(in_bytes, file_size - off));
            const std::int64_t n =
                co_await runtime::io::pread(fd, in.get(), want, off);
            if (n <= 0) break;
            off += static_cast<std::uint64_t>(n);
            gz.set_input(in.get(), static_cast<std::size_t>(n));
            in_end = in.get() + n;
        }
        if (!in_member) {
            if (!skip_padding(gz, in_end)) continue;
            in_member = true;
        }

        gz.set_output(out.get(), BUFFER_BYTES);
        const InflateStatus rc = gz.inflate();
        const std::uint64_t got = BUFFER_BYTES - gz.avail_out();
        produced += got;
        member_produced += got;

        if (in_first && member_produced > cap) {  // rechunk
            member.exceeds_cap = true;
            break;
        }
        if (rc == InflateStatus::StreamEnd) {
            finished += gz.total_in();
            in_first = false;
            in_member = false;
            const bool more = gz.avail_in() > 0 || off < file_size;
            if (finished >= sample_bytes || !more || !gz.reset()) {
                counted = true;
                break;
            }
            member_produced = 0;
            continue;
        }
        // Corrupt or truncated data is left for the normal path to report.
        if (rc != InflateStatus::Ok && !needs_input(rc, gz)) break;
    }

    member.compressed = counted ? finished : finished + gz.total_in();
    member.uncompressed = produced;
    co_return member;
}

/// Decodes `in_path` (single huge member or otherwise; plain text is read as
/// is) with zlib in bounded memory and writes an equivalent multi-member gzip
/// to `out_path`: identical uncompressed bytes, re-framed by @ref
/// GzipLineWriter into members of about `member_size` uncompressed bytes that
/// end at newlines. As in every reader, zero bytes after a member are skipped
/// and a last member that was cut short keeps its whole lines.
///
/// Fails with @ref common::ErrorCode::Io when the input cannot be opened,
/// statted or read, @ref common::ErrorCode::Compression when it cannot be
/// decoded, and with the writer's error when the output cannot be written.
inline coro::CoroTask<dstd::Result<void>> gzip_rechunk_to_members(
    dstd::Path in_path, dstd::Path out_path, std::size_t member_size,
    int level) {
    if (member_size == 0)
        member_size = common::constants::indexer::DEFAULT_CHECKPOINT_SIZE;
    if (level < 0) level = 6;

    auto opened = co_await runtime::io::open_file(in_path, {});
    if (!opened) {
        co_return common::make_error<"Cannot open file: {}">(
            common::ErrorCode::Io, in_path.str())
            .error();
    }
    const dstd::File in_file = std::move(*opened);
    const dstd::NativeHandle in_fd = in_file.native_handle();

    dstd::fs::FileStat st;
    const std::int64_t stat_result = co_await runtime::io::fstat(in_fd, &st);
    if (stat_result != 0) {
        co_return common::make_error<"Cannot stat file: {}">(
            common::ErrorCode::Io, in_path.str())
            .error();
    }
    const std::uint64_t file_size = st.size;
    unsigned char magic[2] = {0, 0};
    const auto read_error = [&] {
        return common::make_error<"Cannot read file: {}">(common::ErrorCode::Io,
                                                          in_path.str())
            .error();
    };
    const std::int64_t head = co_await runtime::io::pread(in_fd, magic, 2, 0);
    if (head < 0) co_return read_error();
    const bool plain = head != 2 || magic[0] != 0x1f || magic[1] != 0x8b;

    GzipStreamInflater gz;
    if (!plain && !gz.init(15 + 16)) {
        co_return common::make_error<"cannot open a gzip stream for {}">(
            common::ErrorCode::Compression, in_path.str())
            .error();
    }

    GzipWriterOptions opts;
    opts.member_size = member_size;
    opts.level = level;
    auto opened_writer =
        co_await GzipLineWriter::open(out_path, std::move(opts));
    if (!opened_writer) co_return opened_writer.error();
    auto writer = std::move(*opened_writer);

    dstd::Vector<unsigned char> in(1u << 20);
    dstd::Vector<unsigned char> out(1u << 20);
    dstd::String carry;
    const unsigned char* in_end = in.data();
    bool in_member = false;
    bool out_full = false;  // the inflater may hold more output
    std::uint64_t off = 0;

    // Appends the whole lines of `text` and keeps the rest in `carry`.
    auto feed =
        [&](dstd::StringView text) -> coro::CoroTask<dstd::Result<void>> {
        const auto nl = text.rfind('\n');
        if (nl == dstd::StringView::npos) {
            carry.append(text);
            co_return dstd::Result<void>();
        }
        carry.append(text.substr(0, nl + 1));
        auto appended = co_await writer.append(carry);
        if (!appended) co_return appended.error();
        carry.assign(text.substr(nl + 1));
        co_return dstd::Result<void>();
    };

    bool ok = true;
    while (ok) {
        if (plain || (gz.avail_in() == 0 && !out_full)) {
            if (off >= file_size) break;
            const std::size_t want = static_cast<std::size_t>(
                std::min<std::uint64_t>(in.size(), file_size - off));
            const std::int64_t n =
                co_await runtime::io::pread(in_fd, in.data(), want, off);
            if (n < 0) {
                auto aborting = writer.abort(read_error());
                co_return co_await std::move(aborting);
            }
            if (n == 0) break;
            off += static_cast<std::uint64_t>(n);
            if (plain) {
                auto fed = co_await feed(
                    dstd::StringView(reinterpret_cast<const char*>(in.data()),
                                     static_cast<std::size_t>(n)));
                if (!fed) co_return fed.error();
                continue;
            }
            gz.set_input(in.data(), static_cast<std::size_t>(n));
            in_end = in.data() + n;
        }
        if (!in_member) {
            if (!skip_padding(gz, in_end)) continue;
            in_member = true;
        }

        gz.set_output(out.data(), out.size());
        const InflateStatus rc = gz.inflate();
        auto fed = co_await feed(
            dstd::StringView(reinterpret_cast<const char*>(out.data()),
                             out.size() - gz.avail_out()));
        if (!fed) co_return fed.error();
        out_full = rc == InflateStatus::Ok && gz.avail_out() == 0;

        if (rc == InflateStatus::StreamEnd) {
            in_member = false;
            ok = gz.reset();
        } else if (rc != InflateStatus::Ok && !needs_input(rc, gz)) {
            ok = false;
        }
    }

    if (!ok) {
        auto aborting =
            writer.abort(common::make_error<"decompression failed for {}">(
                             common::ErrorCode::Compression, in_path.str())
                             .error());
        co_return co_await std::move(aborting);
    }
    if (in_member) carry.clear();
    auto closed = co_await writer.close(carry);
    if (!closed) co_return closed.error();
    co_return dstd::Result<void>();
}

}  // namespace dftracer::utils::fileio::compress

#endif  // DFTRACER_UTILS_FILEIO_COMPRESS_GZIP_RECHUNKER_H
