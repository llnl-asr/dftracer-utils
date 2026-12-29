// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/common/spill_dir_internal.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/temp_file.h>

#include <memory>

namespace dftracer::utils::common {

dstd::Result<dstd::UniquePtr<SpillFile>> SpillFile::create() {
    dstd::Path dir;
    auto temp = detail::make_in_spill_dir(
        "create a file in", dir,
        [](dstd::PathView at) { return dstd::TempFile::create(at); });
    if (!temp) return dstd::Unexpected(std::move(temp).error());
    auto f = dstd::make_unique<SpillFile>(Key{}, std::move(dir));
    f->file_ = std::move(temp->file());
    return f;
}

dstd::Result<SpillFile::Room> SpillFile::reserve(std::size_t bytes,
                                                 std::size_t align) {
    std::uint64_t cur = end_.load(std::memory_order_relaxed);
    for (;;) {
        const std::uint64_t at =
            align > 1 ? (cur + align - 1) / align * align : cur;
        const Room room{cur, at, at + bytes};
        if (end_.compare_exchange_weak(cur, room.end,
                                       std::memory_order_relaxed)) {
            if (auto taken = charge_->admit(room.end - room.from, room.end);
                !taken) {
                take_from_end(room);
                return dstd::Unexpected(std::move(taken).error());
            }
            return room;
        }
    }
}

bool SpillFile::take_from_end(const Room& room) noexcept {
    std::uint64_t end = room.end;
    return end_.compare_exchange_strong(end, room.from,
                                        std::memory_order_relaxed);
}

void SpillFile::give_back(const Room& room) noexcept {
    if (take_from_end(room)) charge_->release(room.end - room.from);
}

dstd::Result<void> SpillFile::write_at(std::uint64_t offset, const void* data,
                                       std::size_t n) {
    auto written = file_.write_all_at(
        offset, dstd::ByteView(static_cast<const char*>(data), n));
    if (!written) return spill_error("write a file in", dir_, written.error());
    return {};
}

dstd::Result<std::uint64_t> SpillFile::append(const void* data, std::size_t n) {
    const auto room = reserve(n);
    if (!room) return room.error();
    auto written = write_at(room->at, data, n);
    if (!written) {
        give_back(*room);
        return dstd::Unexpected(written.error());
    }
    return room->at;
}

dstd::Result<void> SpillFile::read(std::uint64_t offset, void* out,
                                   std::size_t n) const {
    auto got = file_.read_exact_at(
        offset, dstd::Span<std::uint8_t>(static_cast<std::uint8_t*>(out), n));
    if (!got) return spill_error("read a file in", dir_, got.error());
    return {};
}

}  // namespace dftracer::utils::common
