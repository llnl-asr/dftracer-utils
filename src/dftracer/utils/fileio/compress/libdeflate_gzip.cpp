// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/buffer_room.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/gzip_stream_inflater.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <libdeflate.h>

#include <algorithm>
#include <climits>
#include <cstddef>
#include <utility>

namespace dftracer::utils::fileio::compress {

namespace {

// libdeflate selects its crc32, adler32 and inflate kernels (and reads the CPU
// features) on first use by writing unsynchronized globals. Resolve them once,
// under a function-local static, so concurrent codecs only read them.
libdeflate_options tracked_options(void* (*malloc_func)(std::size_t)) {
    libdeflate_options options{};
    options.sizeof_options = sizeof(options);
    options.malloc_func = malloc_func;
    options.free_func = dftracer::utils::memory::detail::c_free;
    return options;
}

constexpr dstd::StringView COMPRESS_STEP = "gzip compression";

// The size of the last allocation of this thread that libdeflate did not get.
thread_local std::size_t t_refused_bytes = 0;

void* allocate_or_note(std::size_t bytes) {
    void* block = memory::detail::c_malloc(bytes);
    if (block == nullptr) t_refused_bytes = bytes;
    return block;
}

void resolve_dispatch() {
    [[maybe_unused]] static const bool RESOLVED = [] {
        static const unsigned char EMPTY_BLOCK[] = {0x03, 0x00};
        unsigned char byte = 0;
        libdeflate_crc32(0, &byte, 0);
        libdeflate_adler32(1, &byte, 0);
        if (libdeflate_decompressor* d = libdeflate_alloc_decompressor()) {
            std::size_t n = 0;
            libdeflate_deflate_decompress(d, EMPTY_BLOCK, sizeof(EMPTY_BLOCK),
                                          &byte, 0, &n);
            libdeflate_free_decompressor(d);
        }
        return true;
    }();
}

}  // namespace

std::uint32_t gzip_crc32(std::uint32_t crc, const void* data, std::size_t len) {
    resolve_dispatch();
    return libdeflate_crc32(crc, data, len);
}

GzipMemberDecompressor::GzipMemberDecompressor()
    : d_((resolve_dispatch(), [] {
          const libdeflate_options options =
              tracked_options(memory::detail::c_malloc_required);
          return libdeflate_alloc_decompressor_ex(&options);
      }())) {}

GzipMemberDecompressor::~GzipMemberDecompressor() {
    if (d_) libdeflate_free_decompressor(d_);
}

GzipMemberDecompressor::GzipMemberDecompressor(
    GzipMemberDecompressor&& other) noexcept
    : d_(other.d_) {
    other.d_ = nullptr;
}

GzipMemberDecompressor& GzipMemberDecompressor::operator=(
    GzipMemberDecompressor&& other) noexcept {
    if (this != &other) {
        if (d_) libdeflate_free_decompressor(d_);
        d_ = other.d_;
        other.d_ = nullptr;
    }
    return *this;
}

GzipDecode GzipMemberDecompressor::decompress_status(
    const void* comp, std::size_t comp_size, void* out, std::size_t out_cap,
    DecompressResult& result) const {
    if (!d_) return GzipDecode::BadData;
    std::size_t actual_in = 0;
    std::size_t actual_out = 0;
    const libdeflate_result r = libdeflate_gzip_decompress_ex(
        d_, comp, comp_size, out, out_cap, &actual_in, &actual_out);
    switch (r) {
        case LIBDEFLATE_SUCCESS:
            result = DecompressResult{actual_out, actual_in};
            return GzipDecode::Ok;
        case LIBDEFLATE_SHORT_OUTPUT:
            return GzipDecode::ShortOutput;
        case LIBDEFLATE_INSUFFICIENT_SPACE:
            return GzipDecode::InsufficientSpace;
        default:
            return GzipDecode::BadData;
    }
}

dstd::Optional<DecompressResult> GzipMemberDecompressor::decompress(
    const void* comp, std::size_t comp_size, void* out,
    std::size_t out_cap) const {
    DecompressResult result{};
    if (decompress_status(comp, comp_size, out, out_cap, result) ==
        GzipDecode::Ok) {
        return result;
    }
    return dstd::nullopt;
}

dstd::Optional<dstd::Vector<std::uint8_t>>
GzipMemberDecompressor::decompress_member(const void* comp,
                                          std::size_t comp_size,
                                          std::size_t uncompressed_size) const {
    dstd::Vector<std::uint8_t> out(uncompressed_size);
    auto res = decompress(comp, comp_size, out.data(), out.size());
    if (!res) return dstd::nullopt;
    out.resize(res->out_bytes);
    return out;
}

GzipMemberCompressor::GzipMemberCompressor(int level)
    : c_((resolve_dispatch(), [level] {
          const libdeflate_options options = tracked_options(allocate_or_note);
          t_refused_bytes = 0;
          return libdeflate_alloc_compressor_ex(level, &options);
      }())) {
    if (!c_) refused_bytes_ = t_refused_bytes;
}

GzipMemberCompressor::~GzipMemberCompressor() {
    if (c_) libdeflate_free_compressor(c_);
}

GzipMemberCompressor::GzipMemberCompressor(
    GzipMemberCompressor&& other) noexcept
    : scratch_(std::move(other.scratch_)),
      scratch_cap_(other.scratch_cap_),
      refused_bytes_(other.refused_bytes_),
      c_(other.c_) {
    other.scratch_cap_ = 0;
    other.c_ = nullptr;
}

GzipMemberCompressor& GzipMemberCompressor::operator=(
    GzipMemberCompressor&& other) noexcept {
    if (this != &other) {
        if (c_) libdeflate_free_compressor(c_);
        scratch_ = std::move(other.scratch_);
        scratch_cap_ = other.scratch_cap_;
        refused_bytes_ = other.refused_bytes_;
        other.scratch_cap_ = 0;
        c_ = other.c_;
        other.c_ = nullptr;
    }
    return *this;
}

std::size_t GzipMemberCompressor::bound(std::size_t len) const {
    return libdeflate_gzip_compress_bound(c_, len);
}

dstd::Optional<std::size_t> GzipMemberCompressor::compress(
    const void* data, std::size_t len, void* out, std::size_t out_cap) const {
    if (!c_) return dstd::nullopt;
    const std::size_t n = libdeflate_gzip_compress(c_, data, len, out, out_cap);
    if (n == 0) return dstd::nullopt;  // did not fit
    return n;
}

dstd::Result<void> GzipMemberCompressor::compress_member_into(
    dstd::Vector<std::uint8_t>& out, const void* data, std::size_t len) {
    if (!c_) {
        if (refused_bytes_ != 0)
            return dstd::no_memory(COMPRESS_STEP, refused_bytes_);
        return common::make_error(common::ErrorCode::Compression,
                                  "gzip compression: no such level");
    }
    // The worst-case buffer is a member's size again, and a vector would zero
    // fill and fault in all of it to keep a few percent. The scratch buffer is
    // reused across members and only its used part is written.
    const std::size_t cap = bound(len);
    if (scratch_cap_ < cap) {
        scratch_.reset();
        scratch_cap_ = 0;
        auto scratch = dstd::try_new_array<std::uint8_t>(cap, COMPRESS_STEP);
        if (!scratch) return scratch.error();
        scratch_ = std::move(*scratch);
        scratch_cap_ = cap;
    }
    auto n = compress(data, len, scratch_.get(), cap);
    if (!n)
        return common::make_error(
            common::ErrorCode::Compression,
            "gzip compression: the member did not compress");
    out.clear();
    if (auto grown = dstd::grow(out, *n, COMPRESS_STEP); !grown) return grown;
    out.assign(scratch_.get(), scratch_.get() + *n);
    return {};
}

dstd::Optional<dstd::Vector<std::uint8_t>>
GzipMemberCompressor::compress_member(const void* data, std::size_t len) {
    dstd::Vector<std::uint8_t> out;
    if (!compress_member_into(out, data, len)) return dstd::nullopt;
    return out;
}

GzipDecode decode_truncated_member(const void* comp, std::size_t comp_size,
                                   void* out, std::size_t out_cap,
                                   std::size_t& keep) {
    GzipStreamInflater gz;
    if (!gz.init(common::constants::indexer::ZLIB_GZIP_WINDOW_BITS))
        return GzipDecode::BadData;
    const auto* in = static_cast<const unsigned char*>(comp);
    auto* const text = static_cast<unsigned char*>(out);
    std::size_t in_left = comp_size;
    std::size_t produced = 0;
    while (true) {
        if (gz.avail_in() == 0 && in_left > 0) {
            const std::size_t take = std::min<std::size_t>(in_left, UINT_MAX);
            gz.set_input(in, take);
            in += take;
            in_left -= take;
        }
        // One byte past a full `out` tells a text that fits from a longer one.
        unsigned char past = 0;
        const bool is_full = produced == out_cap;
        const std::size_t room =
            is_full ? 1 : std::min<std::size_t>(out_cap - produced, UINT_MAX);
        gz.set_output(is_full ? &past : text + produced, room);
        const InflateStatus rc = gz.inflate();
        const std::size_t made = room - gz.avail_out();
        if (is_full && made != 0) return GzipDecode::InsufficientSpace;
        produced += made;
        if (rc == InflateStatus::StreamEnd) {
            keep = produced;
            return GzipDecode::Ok;
        }
        if (rc == InflateStatus::Ok) continue;
        if (rc != InflateStatus::BufError) return GzipDecode::BadData;
        if (gz.avail_out() == 0) continue;
        if (gz.avail_in() != 0) return GzipDecode::BadData;
        if (in_left != 0) continue;
        break;
    }
    while (produced > 0 && text[produced - 1] != '\n') --produced;
    keep = produced;
    return GzipDecode::Ok;
}

}  // namespace dftracer::utils::fileio::compress
