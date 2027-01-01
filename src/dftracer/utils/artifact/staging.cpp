// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/format.h>
#include <dftracer/utils/artifact/staging.h>
#include <dftracer/utils/dstd/bits.h>

#include <algorithm>
#include <cstring>

namespace dftracer::utils::artifact::detail {

std::uint64_t Staging::position() const {
    return out_ ? out_->position() - FIRST_SESSION : held_;
}

dstd::Span<std::uint8_t> Staging::next_bytes(std::size_t size) {
    constexpr std::size_t LEAST = 4096;
    if (held_ >= limit_) return {};
    size =
        static_cast<std::size_t>(std::min<std::uint64_t>(size, limit_ - held_));
    if (chunks_.empty() ||
        chunks_.back().size() == full_size(chunks_.size() - 1))
        chunks_.emplace_back();
    const std::size_t full = full_size(chunks_.size() - 1);
    dstd::RawBuffer<std::uint8_t>& chunk = chunks_.back();
    const std::size_t before = chunk.size();
    const std::size_t after = std::min(before + size, full);
    if (after > chunk.capacity()) {
        // Many writers hold little, so only the first chunk grows step by step.
        const std::size_t capacity =
            chunks_.size() > 1 ? full
                               : std::clamp(2 * chunk.capacity(),
                                            std::max(after, LEAST), full);
        if (!room_.take(capacity - chunk.capacity(),
                        [&] { chunk.reserve(capacity); }))
            return {};
    }
    chunk.resize(after);
    held_ += after - before;
    return {chunk.data() + before, after - before};
}

dstd::Result<void> Staging::append(dstd::ByteView bytes) {
    while (!out_ && !bytes.empty()) {
        const dstd::Span<std::uint8_t> to = next_bytes(bytes.size());
        if (to.empty()) {
            DFTRACER_UTILS_TRY_VOID(move_to_file());
            break;
        }
        std::memcpy(to.data(), bytes.data(), to.size());
        bytes = bytes.subspan(to.size());
    }
    return bytes.empty() ? dstd::Result<void>{} : out_->append(bytes);
}

dstd::Result<void> Staging::align_to(std::uint64_t align) {
    static constexpr std::uint8_t ZEROS[SESSION_ALIGN] = {};
    const std::uint64_t at = position();
    return append(dstd::ByteView(
        ZEROS, static_cast<std::size_t>(dstd::bits::align_up(at, align) - at)));
}

void Staging::rewind(std::uint64_t position) {
    if (out_) {
        out_->rewind(FIRST_SESSION + position);
        // A full disk gets its room back.
        file_->file().resize(FIRST_SESSION + position).discard();
        return;
    }
    while (held_ > position) {
        dstd::RawBuffer<std::uint8_t>& last = chunks_.back();
        const std::uint64_t extra = held_ - position;
        if (extra < last.size()) {
            last.resize(last.size() - static_cast<std::size_t>(extra));
            held_ = position;
            break;
        }
        held_ -= last.size();
        const std::size_t capacity = last.capacity();
        chunks_.pop_back();
        room_.give_back(capacity);
    }
}

dstd::Result<void> Staging::move_to_file() {
    if (out_) return {};
    DFTRACER_UTILS_TRY(PrivateFile made, make_file_());
    DFTRACER_UTILS_TRY_VOID(made.file().resize(FIRST_SESSION));
    std::uint64_t at = FIRST_SESSION;
    for (const auto& chunk : chunks_) {
        DFTRACER_UTILS_TRY_VOID(write_all(
            made.file(), at, dstd::ByteView(chunk.data(), chunk.size())));
        at += chunk.size();
    }
    chunks_.clear();
    room_.give_back(room_.bytes());
    held_ = 0;
    file_.emplace(std::move(made));
    out_.emplace(file_->file(), at);
    return {};
}

}  // namespace dftracer::utils::artifact::detail
