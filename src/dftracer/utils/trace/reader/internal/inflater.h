// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_READER_INTERNAL_INFLATER_H
#define DFTRACER_UTILS_TRACE_READER_INTERNAL_INFLATER_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/gzip_member_reader.h>
#include <dftracer/utils/fileio/compress/gzip_stream_inflater.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/fileio/compress/zero_run.h>
#include <dftracer/utils/runtime/io/io.h>
#include <dftracer/utils/trace/index/gzip/gzip_member_record.h>
#include <dftracer/utils/trace/reader/internal/member_decode_cache.h>

#include <algorithm>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <utility>

namespace dftracer::utils::trace::reader::internal {

/**
 * Random-access gzip reader backed by libdeflate.
 *
 * A gzip member is a self-contained stream, so each is decoded whole with a
 * single libdeflate call and served from memory. Reads walk members forward
 * from the seek point using libdeflate's consumed-byte count for boundaries,
 * so no header scan or streaming state machine is needed. Peak memory is one
 * decoded member (plus its compressed bytes) rather than a small streaming
 * window.
 *
 * When a MemberDecodeCache is attached, each member is fetched through it
 * keyed by (file_token, compressed offset), so concurrent readers of the same
 * member share one decode. Without a cache the member is decoded into a reused
 * local buffer.
 *
 * A HEAD or RESTART piece of a member split at restart points is read with a
 * zlib stream instead, which can start inside a deflate stream; at the end of
 * the stream the reader goes back to whole-member decoding.
 *
 * A member larger than the bound is never held whole but streamed in steps of
 * whole lines. One the index (set_index_hint) does not call big is tried in a
 * buffer that stops at the bound, so the work lost is at most one bound per
 * big member.
 *
 * A read that the system refuses fails with the system's cause, and damaged
 * data with common::ErrorCode::Compression. The end of the file is no error,
 * also inside a member, which then gives its whole lines.
 */
class ReaderInflater {
   public:
    ReaderInflater() = default;
    ReaderInflater(const ReaderInflater&) = delete;
    ReaderInflater& operator=(const ReaderInflater&) = delete;
    ~ReaderInflater() { end_stream(); }

    /// Route member decodes through `cache`, keyed by `file_token`. Pass
    /// nullptr to decode locally. Set once before reads.
    void set_cache(MemberDecodeCache* cache, std::uint64_t file_token) {
        has_global_cache_ = cache && cache == global_member_decode_cache();
        cache_ = has_global_cache_ ? nullptr : cache;
        file_token_ = file_token;
    }

    /// Members larger than `bytes` (at least 1 MiB) are streamed. Set once
    /// before reads.
    void set_member_bound(std::size_t bytes) {
        bound_ = std::max<std::size_t>(bytes, INIT_OUT);
    }

    /// The reader sees no bytes past `end`. 0 means the whole file.
    void set_file_end(std::uint64_t end) { file_end_ = end; }

    /// The compressed offsets where the index puts the HEAD of a member too
    /// big to hold whole (empty when it has none). Such a member is streamed
    /// without a libdeflate attempt.
    /// `heads` is ascending and stays valid while this inflater reads.
    void set_index_hint(dstd::Span<const std::uint64_t> heads) {
        big_heads_ = heads;
        hinted_ = true;
    }

    /// Start reading from `file_offset` (0 = start of file). `expected_out`
    /// (0 = default) pre-sizes the decode buffer to a known uncompressed span.
    coro::CoroTask<dstd::Result<void>> initialize(
        dstd::NativeHandle fd, std::uint64_t& offset,
        std::uint64_t file_offset = 0, int /*window_bits*/ = 0,
        std::size_t expected_out = 0) {
        reset();
        co_return co_await begin_at(fd, offset, file_offset, expected_out);
    }

    /// Seek to a member or piece for random access. A member header is a
    /// member boundary, so a MEMBER restarts the forward walk at
    /// member.c_offset. A HEAD or RESTART piece starts a zlib stream there;
    /// `window` is the 32 KiB window of a RESTART piece.
    coro::CoroTask<dstd::Result<void>> seek_to_member(
        dstd::NativeHandle fd, std::uint64_t& offset,
        const dftracer::utils::trace::index::gzip::GzipMemberRecord& member,
        dstd::StringView window, std::size_t expected_out = 0) {
        DFTRACER_UTILS_LOG_DEBUG(
            "Seeking to member {}: c_offset={}, uc_offset={}",
            member.member_idx, member.c_offset, member.uc_offset);
        using dftracer::utils::trace::index::gzip::GzipRecordKind;
        const bool whole = member.kind == GzipRecordKind::Member;
        reset();
        auto begun =
            co_await begin_at(fd, offset, member.c_offset, expected_out,
                              whole ? member.uc_size : 0);
        if (!begun.has_value()) co_return begun.error();
        if (whole) {
            if (member.uc_size > bound_) {
                stream_end_ = member.c_offset + member.c_size;
                stream_left_ = member.uc_size;
                co_return start_stream(31);
            }
            first_read_ = std::min<std::uint64_t>(member.c_size, bound_);
            co_return dstd::Result<void>{};
        }
        if (member.kind == GzipRecordKind::Head) {
            co_return start_stream(31);
        }
        // Resuming mid-stream with a window and a bit prime follows Mark
        // Adler's zran.c (zlib license).
        if (window.empty() || member.bits > 7) co_return damaged();
        unsigned char prime = 0;
        if (member.bits > 0) {
            const auto prime_read =
                co_await dftracer::utils::runtime::io::pread(
                    fd, &prime, 1, member.c_offset - 1);
            if (prime_read != 1)
                co_return fileio::compress::read_failure(prime_read);
        }
        auto started = start_stream(-15);
        if (!started.has_value()) co_return started.error();
        if (member.bits > 0 &&
            !zs_.prime(member.bits, prime >> (8 - member.bits))) {
            end_stream();
            co_return damaged();
        }
        if (!zs_.set_dictionary(
                reinterpret_cast<const unsigned char*>(window.data()),
                window.size())) {
            end_stream();
            co_return damaged();
        }
        co_return dstd::Result<void>{};
    }

    /// Fill up to `len` uncompressed bytes into `buf`. `bytes_out` is the
    /// amount produced; 0 means end of stream.
    coro::CoroTask<dstd::Result<void>> read(dstd::NativeHandle fd,
                                            std::uint64_t& offset,
                                            unsigned char* buf, std::size_t len,
                                            std::size_t& bytes_out) {
        bytes_out = 0;
        while (bytes_out < len) {
            if (member_pos_ >= member_size_) {
                auto more = co_await next_text(fd, offset);
                if (!more.has_value()) co_return more.error();
                if (!*more) break;
            }
            const std::size_t avail = member_size_ - member_pos_;
            const std::size_t take = std::min(len - bytes_out, avail);
            std::memcpy(buf + bytes_out, member_data_ + member_pos_, take);
            member_pos_ += take;
            bytes_out += take;
        }
        co_return dstd::Result<void>{};
    }

    /// Discard `bytes_to_skip` uncompressed bytes. A skip past the end stops
    /// there, and the next @ref read gives no bytes.
    coro::CoroTask<dstd::Result<void>> skip_bytes(dstd::NativeHandle fd,
                                                  std::uint64_t& offset,
                                                  std::size_t bytes_to_skip) {
        while (bytes_to_skip > 0) {
            if (member_pos_ >= member_size_) {
                auto more = co_await next_text(fd, offset);
                if (!more.has_value()) co_return more.error();
                if (!*more) break;
            }
            const std::size_t avail = member_size_ - member_pos_;
            const std::size_t take = std::min(bytes_to_skip, avail);
            member_pos_ += take;
            bytes_to_skip -= take;
        }
        co_return dstd::Result<void>{};
    }

    /// Take back the last `bytes` that @ref read gave, for the next one to give
    /// again. False, with nothing taken back, when the text held does not reach
    /// back that far.
    bool unread(std::size_t bytes) {
        if (bytes > member_pos_) return false;
        member_pos_ -= bytes;
        return true;
    }

    void reset() {
        end_stream();
        tail_.clear();
        comp_.clear();
        member_shared_.reset();
        member_data_ = nullptr;
        member_size_ = 0;
        member_pos_ = 0;
        comp_off_ = 0;
        next_read_ = 0;
        zeros_end_ = 0;
        first_read_ = 0;
        file_size_ = 0;
        exhausted_ = false;
        failed_ = false;
    }

    bool is_at_end() const { return exhausted_ && member_pos_ >= member_size_; }

   private:
    std::uint64_t file_end_ = 0;
    static constexpr std::size_t READ_CHUNK = 1u << 20;
    static constexpr std::size_t INIT_OUT = 1u << 20;
    static constexpr std::size_t MIN_OUT = 4096;
    static constexpr std::size_t BOUND_DEFAULT = std::size_t{32} << 20;

    static dstd::Error damaged() {
        return dstd::Error(common::ErrorCode::Compression,
                           "gzip decode failed");
    }

    coro::CoroTask<dstd::Result<void>> begin_at(dstd::NativeHandle fd,
                                                std::uint64_t& offset,
                                                std::uint64_t file_offset,
                                                std::size_t expected_out = 0,
                                                std::uint64_t first_out = 0) {
        const auto st = dstd::File::stat_of(fd);
        if (!st) co_return st.error();
        file_size_ = st->size;
        if (file_end_ > 0) file_size_ = std::min(file_size_, file_end_);
        comp_off_ = file_offset;
        next_read_ = file_offset;
        offset = file_offset;
        // Pre-size so the first member does not grow the buffer by doubling:
        // to the size of that member when the index gave it, else to the known
        // span. A span past the member has more members, of unknown sizes.
        if (!cache_ && !has_global_cache_) {
            const std::size_t room =
                first_out == 0
                    ? std::max<std::size_t>(INIT_OUT, expected_out)
                    : std::max({MIN_OUT, static_cast<std::size_t>(first_out),
                                std::min(INIT_OUT, expected_out)});
            const std::size_t want = std::min(room, bound_);
            if (member_owned_.size() < want) member_owned_.resize(want);
        }
        co_return dstd::Result<void>{};
    }

    /// Decode until a member gives text. False at the end of the file.
    coro::CoroTask<dstd::Result<bool>> next_text(dstd::NativeHandle fd,
                                                 std::uint64_t& offset) {
        while (!exhausted_) {
            auto decoded = co_await decode_next_member(fd, offset);
            if (!decoded.has_value()) co_return decoded.error();
            if (member_size_ != 0) co_return true;
            // An empty member and a run of zeros give no text.
            exhausted_ = comp_off_ >= file_size_;
        }
        co_return false;
    }

    dstd::Result<void> start_stream(int window_bits) {
        if (!zs_.init(window_bits)) return damaged();
        stream_open_ = true;
        stream_base_ = comp_off_;
        stream_raw_ = window_bits < 0;
        return {};
    }

    void end_stream() {
        zs_.end();
        stream_open_ = false;
        stream_end_ = 0;
        stream_left_ = 0;
    }

    /// Inflate the next run of whole lines of the open zlib stream into
    /// member_owned_. Bytes after the last newline are held back until more
    /// output or the end of the stream arrives, so a cut file yields only
    /// complete lines.
    coro::CoroTask<dstd::Result<void>> decode_next_stream(
        dstd::NativeHandle fd, std::uint64_t& offset) {
        member_size_ = 0;
        member_pos_ = 0;
        member_data_ = nullptr;
        member_shared_.reset();

        std::size_t filled = tail_.size();
        if (member_owned_.size() < INIT_OUT) member_owned_.resize(INIT_OUT);
        if (filled != 0)
            std::memcpy(member_owned_.data(), tail_.data(), filled);
        tail_.clear();

        const std::uint64_t end =
            stream_end_ != 0 ? std::min(stream_end_, file_size_) : file_size_;
        bool ended = false;
        bool cut = false;
        bool broken = false;
        while (true) {
            if (zs_.avail_in() == 0 && next_read_ < end) {
                const std::size_t want = static_cast<std::size_t>(
                    std::min<std::uint64_t>(READ_CHUNK, end - next_read_));
                if (comp_.size() < want) comp_.resize(want);
                const std::int64_t n =
                    co_await dftracer::utils::runtime::io::pread(
                        fd, comp_.data(), want, next_read_);
                if (n <= 0) {
                    // The next call goes on from the text held so far.
                    tail_.assign(member_owned_.begin(),
                                 member_owned_.begin() + filled);
                    co_return fileio::compress::read_failure(n);
                }
                zs_.set_input(comp_.data(), static_cast<std::size_t>(n));
                next_read_ += static_cast<std::uint64_t>(n);
            }
            // Past the indexed text come the trailer, or the partial line the
            // index left out of a member cut at the end of the file.
            const bool is_past_text = stream_end_ != 0 && stream_left_ == 0;
            std::size_t space = MIN_OUT;
            if (is_past_text) {
                tail_.resize(space);
                zs_.set_output(tail_.data(), space);
            } else {
                // Only a line longer than the window needs more space.
                if (member_owned_.size() == filled) {
                    member_owned_.resize(filled + INIT_OUT);
                }
                space = member_owned_.size() - filled;
                if (stream_end_ != 0)
                    space = std::min<std::uint64_t>(space, stream_left_);
                zs_.set_output(member_owned_.data() + filled, space);
            }
            const fileio::compress::InflateStatus rc = zs_.inflate();
            if (!is_past_text) {
                const std::size_t produced = space - zs_.avail_out();
                filled += produced;
                if (stream_end_ != 0) stream_left_ -= produced;
            }
            if (rc == fileio::compress::InflateStatus::StreamEnd) {
                ended = true;
                break;
            }
            if (rc != fileio::compress::InflateStatus::Ok &&
                rc != fileio::compress::InflateStatus::BufError) {
                // What was inflated before the damage is served whole, as
                // the index recorded it, and the failure comes with the next
                // call, so a read that ends before it is not refused.
                broken = true;
                break;
            }
            if (zs_.avail_in() == 0 && next_read_ >= end &&
                zs_.avail_out() != 0) {
                cut = true;
                break;
            }
            if (stream_end_ != 0 && stream_left_ == 0) continue;
            if (filled >= INIT_OUT) {
                std::size_t keep = filled;
                while (keep > 0 && member_owned_[keep - 1] != '\n') --keep;
                if (keep > 0) {
                    tail_.assign(member_owned_.begin() + keep,
                                 member_owned_.begin() + filled);
                    filled = keep;
                    break;
                }
            }
        }

        if (stream_end_ != 0) {
            const bool is_complete = stream_left_ == 0;
            if (is_complete) tail_.clear();
            if (is_complete ? broken || (cut && end < file_size_)
                            : ended || cut)
                co_return damaged();
        }
        if (broken) {
            if (filled == 0) co_return damaged();
            failed_ = true;
            end_stream();
            comp_.clear();
        } else if (ended) {
            comp_off_ = stream_base_ + zs_.total_in() + (stream_raw_ ? 8 : 0);
        } else if (cut) {
            while (filled > 0 && member_owned_[filled - 1] != '\n') --filled;
            comp_off_ = file_size_;
        }
        if (ended || cut) {
            end_stream();
            comp_.clear();
            next_read_ = comp_off_;
        }
        offset = comp_off_;
        member_data_ = member_owned_.data();
        member_size_ = filled;
        if (filled == 0 && ended && comp_off_ < file_size_) {
            co_return co_await decode_next_member(fd, offset);
        }
        co_return dstd::Result<void>{};
    }

    coro::CoroTask<dstd::Result<void>> decode_next_member(
        dstd::NativeHandle fd, std::uint64_t& offset) {
        if (failed_) co_return damaged();
        if (stream_open_) co_return co_await decode_next_stream(fd, offset);
        if (hinted_ && std::binary_search(big_heads_.begin(), big_heads_.end(),
                                          comp_off_)) {
            auto started = begin_member_stream();
            if (!started.has_value()) co_return started.error();
            co_return co_await decode_next_stream(fd, offset);
        }
        if (cache_ || has_global_cache_)
            co_return co_await decode_next_member_cached(fd, offset);
        co_return co_await decode_next_member_local(fd, offset);
    }

    /// Stream the member at comp_off_ from its header, over the input already
    /// read for it.
    dstd::Result<void> begin_member_stream() {
        // Cached decodes advance comp_off_ and leave no input behind, so the
        // stream reads from the member's offset. A local decode leaves in comp_
        // the input that starts at comp_off_, which the stream consumes first.
        if (cache_ || has_global_cache_) {
            comp_.clear();
            next_read_ = comp_off_;
        }
        auto started = start_stream(31);
        if (started.has_value() && !comp_.empty())
            zs_.set_input(comp_.data(), comp_.size());
        return started;
    }

    /// Fetch the member at comp_off_ through the cache (one decode shared
    /// across concurrent readers) and point the read window at it.
    coro::CoroTask<dstd::Result<void>> decode_next_member_cached(
        dstd::NativeHandle fd, std::uint64_t& offset) {
        member_size_ = 0;
        member_pos_ = 0;
        member_data_ = nullptr;
        member_shared_.reset();
        if (comp_off_ >= file_size_)
            co_return dstd::Result<void>{};  // clean EOF

        const std::uint64_t off = comp_off_;
        const std::uint64_t fsize = file_size_;
        const std::size_t bound = bound_;
        MemberDecodeCache::Producer produce = [fd, off, fsize, bound]()
            -> coro::CoroTask<dstd::Result<MemberDecodeCache::Bytes>> {
            auto decoded = co_await decode_member_at(fd, off, fsize, bound);
            if (!decoded.has_value()) co_return decoded.error();
            if (!*decoded) co_return MemberDecodeCache::Bytes{};
            co_return MemberDecodeCache::Bytes(
                dstd::make_shared<const DecodedMember>(std::move(**decoded)));
        };

        // A child can finish the read even when the parent cache was busy.
        auto* cache = has_global_cache_ ? global_member_decode_cache() : cache_;
        auto request =
            cache ? cache->get_or_decode(file_token_, off, std::move(produce))
                  : produce();
        auto fetched = co_await request;
        if (!fetched.has_value()) co_return fetched.error();
        member_shared_ = std::move(*fetched);
        if (!member_shared_) {
            auto started = begin_member_stream();
            if (!started.has_value()) co_return started.error();
            co_return co_await decode_next_stream(fd, offset);
        }

        member_data_ = member_shared_->data.data();
        member_size_ = member_shared_->data.size();
        comp_off_ += member_shared_->compressed_size;
        offset = comp_off_;
        if (!member_shared_->is_hole) co_return dstd::Result<void>{};
        co_return note_zeros(member_shared_->compressed_size);
    }

    /// Decode the member at comp_off_ into the reused local buffer, or leave
    /// member_size_ == 0 at a clean end of file.
    coro::CoroTask<dstd::Result<void>> decode_next_member_local(
        dstd::NativeHandle fd, std::uint64_t& offset) {
        member_size_ = 0;
        member_pos_ = 0;
        member_data_ = nullptr;
        if (comp_off_ >= file_size_)
            co_return dstd::Result<void>{};  // clean EOF

        fileio::compress::DecompressResult res{};
        while (true) {
            if (const std::size_t zeros = fileio::compress::leading_zeros(
                    dstd::Span<const std::uint8_t>(comp_.data(), comp_.size()));
                zeros > 0) {
                take_input(offset, zeros);
                co_return note_zeros(zeros);
            }
            const auto status =
                decode_buffered(dec_, comp_, member_owned_, res);
            if (status == fileio::compress::GzipDecode::Ok) break;
            if (status == fileio::compress::GzipDecode::InsufficientSpace) {
                if (member_owned_.size() >= bound_) {
                    auto started = begin_member_stream();
                    if (!started.has_value()) co_return started.error();
                    co_return co_await decode_next_stream(fd, offset);
                }
                member_owned_.resize(
                    std::min(member_owned_.size() * 2, bound_));
                continue;
            }
            if (next_read_ >= file_size_) {
                // The last member was cut short: keep its complete lines.
                dstd::Vector<std::uint8_t> kept;
                auto keep = fileio::compress::decode_truncated_member(
                    comp_.data(), comp_.size(), kept);
                if (!keep) co_return damaged();
                member_owned_.resize(*keep);
                std::memcpy(member_owned_.data(), kept.data(), *keep);
                member_data_ = member_owned_.data();
                member_size_ = *keep;
                comp_off_ = file_size_;
                comp_.clear();
                offset = comp_off_;
                co_return dstd::Result<void>{};
            }
            // Each retry decodes the member from its start, so the buffered
            // input at least doubles per retry to keep a large member linear.
            // The first read takes the member whole when its size is known.
            const std::uint64_t step =
                first_read_ != 0
                    ? std::exchange(first_read_, 0)
                    : std::uint64_t{std::max(READ_CHUNK, comp_.size())};
            auto more =
                co_await read_more(fd, comp_, next_read_, step, file_size_);
            if (!more.has_value()) co_return more.error();
        }

        member_data_ = member_owned_.data();
        member_size_ = res.out_bytes;
        take_input(offset, res.in_bytes);
        co_return dstd::Result<void>{};
    }

    /// Decode the member that `comp` starts with into `out`. BadData can just
    /// mean that the member is not fully in `comp` yet.
    template <class In, class Out>
    static fileio::compress::GzipDecode decode_buffered(
        fileio::compress::GzipMemberDecompressor& dec, const In& comp, Out& out,
        fileio::compress::DecompressResult& res) {
        if (comp.empty()) return fileio::compress::GzipDecode::BadData;
        return dec.decompress_status(comp.data(), comp.size(), out.data(),
                                     out.size(), res);
    }

    /// Append at most `step` bytes of the file at `next_read` to `comp`.
    template <class In>
    static coro::CoroTask<dstd::Result<void>> read_more(
        dstd::NativeHandle fd, In& comp, std::uint64_t& next_read,
        std::uint64_t step, std::uint64_t file_size) {
        const std::size_t want = static_cast<std::size_t>(
            std::min<std::uint64_t>(step, file_size - next_read));
        const std::size_t old = comp.size();
        comp.resize(old + want);
        const std::int64_t n = co_await dftracer::utils::runtime::io::pread(
            fd, comp.data() + old, want, next_read);
        comp.resize(old +
                    static_cast<std::size_t>(std::max<std::int64_t>(n, 0)));
        if (n <= 0) co_return fileio::compress::read_failure(n);
        next_read += static_cast<std::uint64_t>(n);
        co_return dstd::Result<void>{};
    }

    /// Called with comp_off_ past `count` zeros. An error when the file holds
    /// nothing else.
    dstd::Result<void> note_zeros(std::uint64_t count) {
        if (comp_off_ - count == zeros_end_) zeros_end_ = comp_off_;
        if (zeros_end_ >= file_size_) return damaged();
        return {};
    }

    /// Moves comp_off_ past the first `bytes` of comp_, which leave it.
    void take_input(std::uint64_t& offset, std::size_t bytes) {
        comp_off_ += bytes;
        const std::size_t rest = comp_.size() - bytes;
        std::memmove(comp_.data(), comp_.data() + bytes, rest);
        comp_.resize(rest);
        offset = comp_off_;
    }

    /// Decode the single gzip member starting at `off`, returning its bytes
    /// and the compressed size it consumed, or no bytes and the size of the
    /// zeros read there. nullopt for a member larger than `max_out`.
    /// Self-contained (own decompressor and buffers) so it is safe to run as a
    /// cache producer independent of any reader's state.
    static coro::CoroTask<dstd::Result<dstd::Optional<DecodedMember>>>
    decode_member_at(dstd::NativeHandle fd, std::uint64_t off,
                     std::uint64_t file_size, std::size_t max_out) {
        using Decoded = dstd::Optional<DecodedMember>;
        fileio::compress::GzipMemberDecompressor dec;
        dstd::Vector<unsigned char> comp;
        dstd::Vector<std::uint8_t> out(INIT_OUT);
        std::uint64_t next_read = off;
        fileio::compress::DecompressResult res{};

        while (true) {
            if (const std::size_t zeros = fileio::compress::leading_zeros(
                    dstd::Span<const std::uint8_t>(comp.data(), comp.size()));
                zeros > 0)
                co_return Decoded(DecodedMember{{}, zeros, true});
            const auto status = decode_buffered(dec, comp, out, res);
            if (status == fileio::compress::GzipDecode::Ok) break;
            if (status == fileio::compress::GzipDecode::InsufficientSpace) {
                if (out.size() >= max_out) co_return Decoded{};
                out.resize(std::min(out.size() * 2, max_out));
                continue;
            }
            if (next_read >= file_size) {
                // The last member was cut short: keep its complete lines.
                auto keep = fileio::compress::decode_truncated_member(
                    comp.data(), comp.size(), out);
                if (!keep) co_return damaged();
                out.resize(*keep);
                co_return Decoded(
                    DecodedMember{std::move(out), comp.size(), false, true});
            }
            const std::size_t step = std::max(READ_CHUNK, comp.size());
            auto more =
                co_await read_more(fd, comp, next_read, step, file_size);
            if (!more.has_value()) co_return more.error();
        }

        out.resize(res.out_bytes);
        // The cache holds the member: give back a buffer it does not fill.
        if (out.capacity() / 2 > out.size()) dstd::shrink_to_fit(out);
        co_return Decoded(DecodedMember{std::move(out), res.in_bytes});
    }

    fileio::compress::GzipMemberDecompressor dec_;
    dstd::RawBuffer<unsigned char> comp_;
    dstd::RawBuffer<unsigned char> member_owned_;
    MemberDecodeCache::Bytes member_shared_;
    const unsigned char* member_data_ = nullptr;
    std::size_t member_size_ = 0;
    std::size_t member_pos_ = 0;
    std::uint64_t comp_off_ = 0;
    std::uint64_t next_read_ = 0;
    // The zeros that the file opens with end here.
    std::uint64_t zeros_end_ = 0;
    // The compressed size of the member the reader was put at; 0 once read.
    std::uint64_t first_read_ = 0;
    std::uint64_t file_size_ = 0;
    bool exhausted_ = false;
    // A stream hit damage after it had given text; the next decode fails.
    bool failed_ = false;

    fileio::compress::GzipStreamInflater zs_;
    dstd::Vector<unsigned char> tail_;
    std::uint64_t stream_base_ = 0;
    /// Compressed end of a streamed member the index gives whole, else 0, and
    /// its indexed bytes not inflated yet.
    std::uint64_t stream_end_ = 0;
    std::uint64_t stream_left_ = 0;
    bool stream_open_ = false;
    bool stream_raw_ = false;

    bool has_global_cache_ = false;
    MemberDecodeCache* cache_ = nullptr;
    std::uint64_t file_token_ = 0;

    std::size_t bound_ = BOUND_DEFAULT;
    dstd::Span<const std::uint64_t> big_heads_;
    bool hinted_ = false;
};

}  // namespace dftracer::utils::trace::reader::internal

#endif  // DFTRACER_UTILS_TRACE_READER_INTERNAL_INFLATER_H
