// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/artifact.h>
#include <dftracer/utils/artifact/change.h>
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/format.h>
#include <dftracer/utils/artifact/list_change.h>
#include <dftracer/utils/artifact/lock_file.h>
#include <dftracer/utils/artifact/part_file.h>
#include <dftracer/utils/artifact/private_file.h>
#include <dftracer/utils/artifact/room.h>
#include <dftracer/utils/artifact/start_page.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/raw_buffer.h>

#include <algorithm>

namespace dftracer::utils::artifact {

namespace {

/// Bytes of the old file whose place the list names.
struct Place {
    std::uint64_t* offset = nullptr;
    std::uint64_t size = 0;
};

dstd::Vector<Place> places_of(detail::ItemList& list) {
    dstd::Vector<Place> out;
    for (detail::Entry& entry : list.entries) {
        if (!entry.table) {
            out.push_back({&entry.offset, entry.item.size});
            continue;
        }
        for (detail::Partition& p : entry.table->partitions)
            if (p.file.empty()) out.push_back({&p.offset, p.size});
    }
    return out;
}

/// Appends the bytes at @p places of @p from to @p out and changes the list to
/// their new places.
dstd::Result<void> copy_places(const dstd::File& from,
                               dstd::Span<const Place> places,
                               detail::Output& out) {
    detail::Room room;
    DFTRACER_UTILS_TRY_VOID(room.need(detail::Output::WRITE_BYTES, "a copy"));
    dstd::RawBuffer<std::uint8_t> buffer;
    buffer.reserve(detail::Output::WRITE_BYTES);
    for (std::size_t first = 0; first < places.size();) {
        // The items that one read brings, or one that takes many reads.
        const std::uint64_t start = *places[first].offset;
        std::uint64_t end = start + places[first].size;
        std::size_t last = first + 1;
        while (last < places.size() && *places[last].offset >= end &&
               *places[last].offset - end < detail::RangeReads::NEAR_BYTES &&
               *places[last].offset + places[last].size - start <=
                   detail::Output::WRITE_BYTES) {
            end = *places[last].offset + places[last].size;
            ++last;
        }
        std::uint64_t held = start;
        const auto read_next = [&] {
            held += buffer.size();
            buffer.resize(static_cast<std::size_t>(std::min<std::uint64_t>(
                detail::Output::WRITE_BYTES, end - held)));
            return detail::read_exact(from, held,
                                      {buffer.data(), buffer.size()});
        };
        buffer.clear();
        DFTRACER_UTILS_TRY_VOID(read_next());
        for (; first < last; ++first) {
            const Place& item = places[first];
            DFTRACER_UTILS_TRY_VOID(out.align_to(detail::ITEM_ALIGN));
            const std::uint64_t place = out.position();
            for (std::uint64_t left = item.size; left > 0;) {
                std::uint64_t at = *item.offset + item.size - left - held;
                if (at == buffer.size()) {
                    DFTRACER_UTILS_TRY_VOID(read_next());
                    at = 0;
                }
                const std::uint64_t n = std::min(left, buffer.size() - at);
                DFTRACER_UTILS_TRY_VOID(out.append(dstd::ByteView(
                    buffer.data() + at, static_cast<std::size_t>(n))));
                left -= n;
            }
            *item.offset = place;
        }
    }
    return {};
}

/// Copies the table of each part file that @p list names to @p out and makes it
/// a partition in the artifact. The part files are dropped, with no time.
dstd::Result<void> copy_parts(dstd::PathView beside, detail::ItemList& list,
                              detail::Output& out) {
    for (detail::Entry& entry : list.entries) {
        if (!entry.table) continue;
        detail::PartitionedTable& table = *entry.table;
        for (detail::Partition& p : table.partitions) {
            if (p.file.empty()) continue;
            DFTRACER_UTILS_TRY(const detail::OpenPart part,
                               detail::open_part(beside, p, entry.item.name));
            detail::drop_part(list, p);
            DFTRACER_UTILS_TRY_VOID(out.align_to(detail::ITEM_ALIGN));
            entry.item.size -= p.size;
            p.file.clear();
            p.list_crc = 0;
            p.directory_size = 0;
            p.offset = out.position();
            p.size = part.entry.item.size;
            p.directory = *part.entry.content;
            entry.item.size += p.size;
            DFTRACER_UTILS_TRY_VOID(
                detail::copy_bytes(part.file, part.entry.offset, p.size, out));
        }
    }
    return {};
}

}  // namespace

dstd::Result<void> compact(dstd::PathView path) {
    DFTRACER_UTILS_TRY(const dstd::Path file, detail::resolve(path));
    DFTRACER_UTILS_TRY(const detail::LockFile lock,
                       detail::LockFile::take(file));
    DFTRACER_UTILS_TRY(dstd::Optional<detail::Target> target,
                       detail::open_target(file, true));
    if (!target)
        return common::make_error<"{} is not there">(
            common::ErrorCode::NotFound, file.str());
    detail::StartPage& page = target->state.page;
    detail::ItemList& list = target->state.list;
    if (page.generation == detail::LAST_GENERATION) page.generation = 0;
    DFTRACER_UTILS_TRY(
        detail::PrivateFile copy,
        detail::PrivateFile::make(detail::private_path(file), 0600));
    detail::Output out(copy.file(), detail::FIRST_SESSION);
    DFTRACER_UTILS_TRY_VOID(copy_places(target->file, places_of(list), out));
    const std::size_t dropped_before = list.dropped.size();
    DFTRACER_UTILS_TRY_VOID(copy_parts(file.view().parent(), list, out));
    DFTRACER_UTILS_TRY(const std::int64_t now_us, lock.now_us());
    detail::settle_dropped(file, list, dropped_before, now_us);
    DFTRACER_UTILS_TRY(const detail::StartPage next,
                       detail::write_list(out, list, page));
    // Before the sync of the page, so that a crash cannot lose the mode.
    DFTRACER_UTILS_TRY_VOID(
        dstd::fs::set_permissions(copy.path(), target->mode));
    DFTRACER_UTILS_TRY_VOID(detail::write_page(
        copy.file(), next, detail::PAGE_A, dstd::SyncMode::All));
    // Both files are closed when the new one gets its name: a file system can
    // refuse to rename or remove one that is open.
    DFTRACER_UTILS_TRY_VOID(copy.file().close());
    DFTRACER_UTILS_TRY_VOID(target->file.close());
    dstd::Result<void> done = detail::rename_over(copy.path(), file);
    if (done) {
        copy.keep();
        done = detail::sync_folder_of(file);
    }
    if (!done) return detail::unknown_outcome(done.error());

    detail::delete_unnamed_parts(file, now_us);
    detail::remove_leftovers(file, now_us);
    return {};
}

}  // namespace dftracer::utils::artifact
