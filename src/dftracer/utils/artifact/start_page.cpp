// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/start_page.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/store/crc.h>

#include <algorithm>
#include <cstring>

namespace dftracer::utils::artifact::detail {

using common::ErrorCode;

namespace {

constexpr std::size_t CRC_AT = PAGE_BYTES - 4;

// The page at `bytes`, or nothing when its magic, checksum or generation says
// that no whole page was written there.
dstd::Optional<StartPage> decode_start_page(const std::uint8_t* bytes) {
    if (std::memcmp(bytes, MAGIC, sizeof MAGIC) != 0 ||
        store::engine::crc32(0, bytes, CRC_AT) !=
            dstd::read_u32_le(bytes + CRC_AT))
        return dstd::nullopt;
    StartPage page;
    page.major = dstd::read_u16_le(bytes + 8);
    page.minor = dstd::read_u16_le(bytes + 10);
    page.generation = dstd::read_u64_le(bytes + 16);
    page.end = dstd::read_u64_le(bytes + 24);
    page.list.offset = dstd::read_u64_le(bytes + 32);
    page.list.stored = dstd::read_u64_le(bytes + 40);
    page.list.decoded = dstd::read_u64_le(bytes + 48);
    page.list.codec = dstd::read_u32_le(bytes + 56);
    page.list.crc = dstd::read_u32_le(bytes + 60);
    if (page.generation == 0) return dstd::nullopt;
    return page;
}

dstd::Result<ItemList> read_item_list(const dstd::File& file,
                                      const StartPage& page) {
    if (page.list.decoded > MAX_LIST || page.list.stored > MAX_LIST)
        return common::make_error<"the list of items is too large">(
            ErrorCode::Parse);
    DFTRACER_UTILS_TRY(memory::BufferView stored,
                       room_for(page.list.stored, "the list of items"));
    DFTRACER_UTILS_TRY(memory::BufferView text,
                       room_for(page.list.decoded, "the list of items"));
    auto* stored_bytes = dataframe::writable(stored);
    auto* text_bytes = dataframe::writable(text);
    DFTRACER_UTILS_TRY_VOID(
        read_exact(file, page.list.offset,
                   dstd::Span<std::uint8_t>(stored_bytes, page.list.stored)));
    DFTRACER_UTILS_TRY_VOID(
        unpack(page.list, dstd::ByteView(stored_bytes, page.list.stored),
               dstd::Span<std::uint8_t>(text_bytes, page.list.decoded),
               "the list of items"));
    return parse_item_list(
        dstd::StringView(reinterpret_cast<const char*>(text_bytes),
                         page.list.decoded),
        page.end);
}

}  // namespace

void encode_start_page(const StartPage& page,
                       dstd::Span<std::uint8_t, PAGE_BYTES> out) {
    std::uint8_t* bytes = out.data();
    std::memset(bytes, 0, PAGE_BYTES);
    std::memcpy(bytes, MAGIC, sizeof MAGIC);
    dstd::write_u16_le(bytes + 8, page.major);
    dstd::write_u16_le(bytes + 10, page.minor);
    dstd::write_u64_le(bytes + 16, page.generation);
    dstd::write_u64_le(bytes + 24, page.end);
    dstd::write_u64_le(bytes + 32, page.list.offset);
    dstd::write_u64_le(bytes + 40, page.list.stored);
    dstd::write_u64_le(bytes + 48, page.list.decoded);
    dstd::write_u32_le(bytes + 56, page.list.codec);
    dstd::write_u32_le(bytes + 60, page.list.crc);
    dstd::write_u32_le(bytes + CRC_AT, store::engine::crc32(0, bytes, CRC_AT));
}

dstd::Result<FirstBytes> first_bytes(const dstd::File& file) {
    constexpr char ZEROS[sizeof MAGIC] = {};
    auto found = FirstBytes::Other;
    for (const std::uint64_t at : {PAGE_A, PAGE_B}) {
        std::uint8_t start[sizeof MAGIC];
        DFTRACER_UTILS_TRY(const std::size_t size, file.read_at(at, start));
        const bool is_magic = std::memcmp(start, MAGIC, size) == 0;
        if (is_magic && size == sizeof start) return FirstBytes::Artifact;
        if (at == PAGE_A && (is_magic || std::memcmp(start, ZEROS, size) == 0))
            found = FirstBytes::NotYet;
    }
    return found;
}

dstd::Result<PageState> page_state(const dstd::File& file,
                                   std::uint64_t offset) {
    std::uint8_t bytes[PAGE_BYTES];
    DFTRACER_UTILS_TRY_VOID(
        read_exact(file, offset, dstd::Span<std::uint8_t>(bytes)));
    if (decode_start_page(bytes)) return PageState::Valid;
    const bool is_empty = std::all_of(bytes, bytes + sizeof bytes,
                                      [](std::uint8_t b) { return b == 0; });
    return is_empty ? PageState::Empty : PageState::Damaged;
}

dstd::Result<FileState> read_file_state(const dstd::File& file) {
    DFTRACER_UTILS_TRY(std::uint64_t file_size, file.size());
    if (file_size < FIRST_SESSION)
        return common::make_error<"no artifact file: {} bytes is too short">(
            ErrorCode::Parse, file_size);
    std::uint8_t head[PAGE_B + PAGE_BYTES];
    dstd::Optional<StartPage> a;
    dstd::Optional<StartPage> b;
    // A page that a change is writing now reads as none. The other one is then
    // valid, but in a file that is new both can be read at a bad moment.
    for (int attempt = 0; attempt < 2 && !a && !b; ++attempt) {
        DFTRACER_UTILS_TRY_VOID(
            read_exact(file, 0, dstd::Span<std::uint8_t>(head)));
        a = decode_start_page(head + PAGE_A);
        b = decode_start_page(head + PAGE_B);
    }
    if (!a && !b)
        return common::make_error<"no artifact file: no valid start page">(
            ErrorCode::Parse);
    if (a && b && a->generation == b->generation)
        return common::make_error<"both start pages have the generation {}">(
            ErrorCode::Parse, a->generation);
    FileState state;
    const bool is_second = !a || (b && b->generation > a->generation);
    state.page = is_second ? *b : *a;
    state.page_offset = is_second ? PAGE_B : PAGE_A;
    const StartPage& page = state.page;
    if (page.major != FORMAT_MAJOR)
        return common::make_error<
            "the file has format {}.{} and this build reads {}">(
            dstd::Condition::Unsupported, page.major, page.minor, FORMAT_MAJOR);
    if (page.generation > LAST_GENERATION)
        return common::make_error<"the file has no valid generation">(
            ErrorCode::Parse);
    // A change can have added its bytes after the size was read.
    if (page.end > file_size) {
        DFTRACER_UTILS_TRY(file_size, file.size());
    }
    if (page.end > file_size)
        return common::make_error<
            "the file is cut short: it has {} bytes of {}">(
            ErrorCode::Parse, file_size, page.end);
    if (page.list.offset < FIRST_SESSION || page.list.offset > page.end ||
        page.list.stored > page.end - page.list.offset)
        return common::make_error<"the list of items lies outside the file">(
            ErrorCode::Parse);
    DFTRACER_UTILS_TRY(state.list, read_item_list(file, page));
    DFTRACER_UTILS_TRY_VOID(
        state.room.need(item_list_size(state.list), "the list of items"));
    return state;
}

}  // namespace dftracer::utils::artifact::detail
