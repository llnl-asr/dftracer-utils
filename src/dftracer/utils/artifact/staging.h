// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_STAGING_H
#define DFTRACER_UTILS_ARTIFACT_STAGING_H

#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/private_file.h>
#include <dftracer/utils/artifact/room.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// Packed bytes that are in no artifact yet. They wait in memory up to a limit,
/// or as far as the budget goes, and then in a private file. Position 0 lies at
/// FIRST_SESSION of that file, so that it can become an artifact itself.
class Staging {
   public:
    using MakeFile = dstd::Function<dstd::Result<PrivateFile>()>;

    Staging(std::uint64_t limit, MakeFile make_file)
        : limit_(limit), make_file_(std::move(make_file)) {}
    // `out_` holds the address of the file.
    Staging(const Staging&) = delete;
    Staging& operator=(const Staging&) = delete;

    std::uint64_t position() const;
    /// After an error, go back with @ref rewind.
    dstd::Result<void> append(dstd::ByteView bytes);
    dstd::Result<void> align_to(std::uint64_t align);
    /// Drops the bytes from @p position on, which this has reached before.
    void rewind(std::uint64_t position);

    bool is_in_file() const { return file_.has_value(); }

    /// Appends all bytes to @p out, an Output or another Staging.
    template <class Out>
    dstd::Result<void> copy_to(Out& out);

    /// Moves the bytes that are in memory to the private file, which it makes
    /// when there is none. On an error they stay in memory.
    dstd::Result<void> move_to_file();
    /// The end of the private file. Only after @ref move_to_file.
    Output& out() { return *out_; }
    PrivateFile& file() { return *file_; }

   private:
    /// The size of the chunk at @p index when it is full. The first is shorter,
    /// so that in the private file each ends at a multiple of WRITE_BYTES.
    static constexpr std::size_t full_size(std::size_t index) {
        return static_cast<std::size_t>(Output::WRITE_BYTES -
                                        (index == 0 ? FIRST_SESSION : 0));
    }

    /// The next bytes of the last chunk, @p size of them at most, or none when
    /// the budget or the limit is reached.
    dstd::Span<std::uint8_t> next_bytes(std::size_t size);

    std::uint64_t limit_;
    MakeFile make_file_;
    Room room_;
    /// Each but the last is full.
    dstd::Vector<dstd::RawBuffer<std::uint8_t>> chunks_;
    std::uint64_t held_ = 0;
    dstd::Optional<PrivateFile> file_;
    dstd::Optional<Output> out_;
};

template <class Out>
dstd::Result<void> Staging::copy_to(Out& out) {
    for (const auto& chunk : chunks_)
        DFTRACER_UTILS_TRY_VOID(
            out.append(dstd::ByteView(chunk.data(), chunk.size())));
    if (!out_) return {};
    DFTRACER_UTILS_TRY_VOID(out_->flush());
    return copy_bytes(file_->file(), FIRST_SESSION, position(), out);
}

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_STAGING_H
