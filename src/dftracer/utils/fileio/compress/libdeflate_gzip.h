// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_COMPRESS_LIBDEFLATE_GZIP_H
#define DFTRACER_UTILS_FILEIO_COMPRESS_LIBDEFLATE_GZIP_H

#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>

/// Opaque handles keep <libdeflate.h> out of this header.
struct libdeflate_decompressor;
struct libdeflate_compressor;

namespace dftracer::utils::fileio::compress {

// One-shot (whole-buffer) gzip codec over libdeflate. libdeflate has no
// streaming API; a single gzip member is the unit of work.

/// No deflate stream expands past this many output bytes for an input byte, so
/// a member that claims more is damaged or forged.
inline constexpr std::size_t MAX_DEFLATE_RATIO = 1032;

struct DecompressResult {
    std::size_t out_bytes;
    std::size_t in_bytes;  ///< input consumed (this member's compressed length)
};

/// BadData is returned both for corrupt input and for a member not yet fully
/// buffered, so streaming callers should read more and retry before giving up.
enum class GzipDecode : std::uint8_t {
    Ok,
    BadData,
    ShortOutput,
    InsufficientSpace,
};

/// CRC32 as zlib's crc32(), computed by libdeflate. Start from 0. Thread-safe.
std::uint32_t gzip_crc32(std::uint32_t crc, const void* data, std::size_t len);

/// Reusable, not thread-safe (one per thread), move-only.
class GzipMemberDecompressor {
   public:
    GzipMemberDecompressor();
    ~GzipMemberDecompressor();
    GzipMemberDecompressor(const GzipMemberDecompressor&) = delete;
    GzipMemberDecompressor& operator=(const GzipMemberDecompressor&) = delete;
    GzipMemberDecompressor(GzipMemberDecompressor&& other) noexcept;
    GzipMemberDecompressor& operator=(GzipMemberDecompressor&& other) noexcept;

    /// out_cap must be >= the member's uncompressed size. nullopt on failure.
    dstd::Optional<DecompressResult> decompress(const void* comp,
                                                std::size_t comp_size,
                                                void* out,
                                                std::size_t out_cap) const;

    /// Reports the exact status so streaming callers can tell InsufficientSpace
    /// from BadData. `result` is filled on Ok.
    GzipDecode decompress_status(const void* comp, std::size_t comp_size,
                                 void* out, std::size_t out_cap,
                                 DecompressResult& result) const;

    dstd::Optional<dstd::Vector<std::uint8_t>> decompress_member(
        const void* comp, std::size_t comp_size,
        std::size_t uncompressed_size) const;

    bool valid() const { return d_ != nullptr; }

   private:
    libdeflate_decompressor* d_;
};

/// Decode a gzip member that ends at end of file before its trailer (a trace
/// cut while being written), which the libdeflate decoder cannot do. `comp`
/// holds every byte from the member start to end of file. It writes at most
/// `out_cap` bytes to `out` and takes no memory for text: InsufficientSpace
/// means that the text does not fit, and the caller grows `out` or streams the
/// member. On Ok `keep` is the number of leading bytes of `out` to keep: all
/// output when the member turns out complete, else the output up to and
/// including its last '\n' (0 when no line is complete). BadData means that the
/// deflate data is invalid rather than short, so corruption is never recovered.
/// The kept bytes are not checksum-verified.
GzipDecode decode_truncated_member(const void* comp, std::size_t comp_size,
                                   void* out, std::size_t out_cap,
                                   std::size_t& keep);

/// Compresses a whole buffer into one gzip member. Reusable, not thread-safe,
/// move-only.
class GzipMemberCompressor {
   public:
    explicit GzipMemberCompressor(int level = 6);
    ~GzipMemberCompressor();
    GzipMemberCompressor(const GzipMemberCompressor&) = delete;
    GzipMemberCompressor& operator=(const GzipMemberCompressor&) = delete;
    GzipMemberCompressor(GzipMemberCompressor&& other) noexcept;
    GzipMemberCompressor& operator=(GzipMemberCompressor&& other) noexcept;

    /// Worst-case compressed size, for sizing `out`.
    std::size_t bound(std::size_t len) const;

    /// out_cap must be >= bound(len). nullopt if it did not fit.
    dstd::Optional<std::size_t> compress(const void* data, std::size_t len,
                                         void* out, std::size_t out_cap) const;

    /// Compress one gzip member into `out`, resized to the exact member length.
    /// `out`'s capacity is reused when large enough and the worst-case buffer
    /// is never allocated in `out`. A failure leaves `out` in an unspecified
    /// state: OutOfMemory when there is no memory for the compressor or a
    /// buffer, else Compression. Prefer this over compress_member() on hot
    /// paths. The worst-case buffer is kept in this compressor until it is
    /// destroyed.
    dstd::Result<void> compress_member_into(dstd::Vector<std::uint8_t>& out,
                                            const void* data, std::size_t len);

    /// One-shot convenience: allocates a fresh buffer per call. Prefer
    /// compress_member_into() when compressing repeatedly.
    dstd::Optional<dstd::Vector<std::uint8_t>> compress_member(const void* data,
                                                               std::size_t len);

    bool valid() const { return c_ != nullptr; }

   private:
    dstd::UniquePtr<std::uint8_t[]> scratch_;
    std::size_t scratch_cap_ = 0;
    std::size_t refused_bytes_ = 0;  ///< what libdeflate could not get
    libdeflate_compressor* c_;
};

}  // namespace dftracer::utils::fileio::compress

#endif  // DFTRACER_UTILS_FILEIO_COMPRESS_LIBDEFLATE_GZIP_H
