// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/codec.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/store/crc.h>
#include <dftracer/utils/store/extent_codec.h>

#include <cstring>

namespace dftracer::utils::artifact::detail {

using common::ErrorCode;

namespace {

constexpr int ZSTD_LEVEL = 3;
/// A smaller buffer is not worth the question how much memory is free.
constexpr std::uint64_t SMALL_BUFFER = std::uint64_t{16} << 20;

}  // namespace

Packed pack(dstd::ByteView raw, dstd::Vector<std::uint8_t>& scratch) {
    if (store::engine::compress_frame(raw, ZSTD_LEVEL, scratch))
        return {dstd::ByteView(scratch), Codec::Zstd};
    return {raw, Codec::None};
}

Extent extent_of(const Packed& packed, std::uint64_t offset,
                 std::uint64_t decoded) {
    return {offset, packed.bytes.size(), decoded,
            static_cast<std::uint32_t>(packed.codec),
            store::engine::crc32(0, packed.bytes.data(), packed.bytes.size())};
}

dstd::Result<void> unpack(const Extent& extent, dstd::ByteView stored,
                          dstd::Span<std::uint8_t> out, dstd::StringView what) {
    if (stored.size() != extent.stored || out.size() != extent.decoded)
        return common::make_error<"{}: a size does not agree">(ErrorCode::Parse,
                                                               what);
    if (store::engine::crc32(0, stored.data(), stored.size()) != extent.crc)
        return common::make_error<"{}: the checksum does not match">(
            ErrorCode::Parse, what);
    switch (extent.codec) {
        case static_cast<std::uint32_t>(Codec::None):
            if (stored.size() != out.size())
                return common::make_error<"{}: a size does not agree">(
                    ErrorCode::Parse, what);
            if (!out.empty())
                std::memcpy(out.data(), stored.data(), out.size());
            return {};
        case static_cast<std::uint32_t>(Codec::Zstd):
            if (!store::engine::decompress_frame(stored, MAX_WINDOW, out))
                return common::make_error<"{}: the zstd frame is not valid">(
                    ErrorCode::Parse, what);
            return {};
        default:
            return common::make_error<"{}: unknown codec {}">(
                dstd::Condition::Unsupported, what, extent.codec);
    }
}

dstd::Result<void> check_room(std::uint64_t bytes, dstd::StringView what) {
    if (bytes > SMALL_BUFFER && bytes > memory::detect_available_memory())
        return common::make_error<"{}: {} bytes do not fit in memory">(
            dstd::Condition::OutOfMemory, what, bytes);
    return {};
}

dstd::Result<memory::BufferView> room_for(std::uint64_t bytes,
                                          dstd::StringView what) {
    DFTRACER_UTILS_TRY_VOID(check_room(bytes, what));
    if (bytes == 0) return dataframe::new_buffer(0);
    memory::BufferView view =
        dataframe::try_new_buffer(static_cast<std::size_t>(bytes));
    if (!view.block())
        return common::make_error<"{}: no memory for {} bytes">(
            dstd::Condition::OutOfMemory, what, bytes);
    return view;
}

}  // namespace dftracer::utils::artifact::detail
