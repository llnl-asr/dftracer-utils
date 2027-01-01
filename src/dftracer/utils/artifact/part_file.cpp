// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/format.h>
#include <dftracer/utils/artifact/part_file.h>
#include <dftracer/utils/artifact/start_page.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <fcntl.h>

#include <cstdlib>
#include <utility>

namespace dftracer::utils::artifact::detail {

using common::ErrorCode;

namespace {

constexpr dstd::StringView NEW_SUFFIX = ".new";
constexpr dstd::StringView ARTIFACT_SUFFIX = ".dfa";
constexpr dstd::StringView FOLDER_SUFFIX = ".parts";

/// What the artifacts of a folder say about some part files.
struct Neighbours {
    /// Those that one of them uses.
    dstd::HashSet<dstd::StringView> used;
    /// A list is damaged or of a later version, so it can use any of them.
    bool has_unreadable = false;
    /// A list could not be read now, or a file went away.
    bool has_unknown = false;
};

/// Whether nobody can read a file any more that was dropped at @p dropped_us.
bool is_old(std::int64_t dropped_us, std::int64_t now_us) {
    return dropped_us <= now_us - DROPPED_US;
}

std::int64_t changed_us(const dstd::fs::FileStat& stat) {
    return static_cast<std::int64_t>(stat.mtime_ns / 1000);
}

/// Asks the artifacts in @p beside, the folder of @p path, which of @p files
/// they use. One that an artifact dropped so late that a reader of it can still
/// open the file counts. That at @p path itself uses none, but another one can
/// have got its name.
Neighbours ask_neighbours(dstd::PathView path, const dstd::Dir& beside,
                          const dstd::HashSet<dstd::StringView>& files,
                          std::int64_t now_us) {
    Neighbours out;
    const auto use = [&](dstd::StringView file) {
        if (const auto found = files.find(file); found != files.end())
            out.used.insert(*found);
    };
    const auto ask = [&](dstd::StringView name) {
        run_read_hook();
        const auto stat = beside.lstat(name);
        if (!stat) {
            out.has_unknown = true;
            return;
        }
        if (stat->kind != dstd::fs::FileKind::File) return;
        auto opened =
            beside.open_file(name, O_RDONLY | O_NOFOLLOW | O_NONBLOCK);
        if (!opened) {
            out.has_unknown = true;
            return;
        }
        const auto file = dstd::File::from_native_handle(opened->release());
        // A copy that somebody writes now reads as damaged, and as no artifact
        // when its first bytes are not there yet.
        const auto is_written_now = [&] {
            const auto now = file.stat();
            return !now || std::abs(now_us - changed_us(*now)) < DROPPED_US;
        };
        const auto first = first_bytes(file);
        if (!first || (*first == FirstBytes::NotYet && is_written_now())) {
            out.has_unknown = true;
            return;
        }
        if (*first != FirstBytes::Artifact) return;
        const auto state = read_file_state(file);
        if (!state) {
            const bool is_lasting =
                state.error().is(dstd::Condition::Unsupported) ||
                (state.error().is(dstd::Condition::Parse) && !is_written_now());
            (is_lasting ? out.has_unreadable : out.has_unknown) = true;
            return;
        }
        for (const Entry& e : state->list.entries) {
            if (!e.table) continue;
            for (const Partition& p : e.table->partitions) use(p.file);
        }
        for (const DroppedFile& d : state->list.dropped)
            if (!is_old(d.dropped_us, now_us)) use(d.file);
    };
    // The artifact that a folder has its name from can have a name of any form.
    dstd::HashSet<dstd::StringView> owners;
    for (const dstd::StringView file : files)
        if (const auto part = PartPath::parse(file);
            part && part->folder.ends_with(FOLDER_SUFFIX))
            owners.insert(part->folder.substr(
                0, part->folder.size() - FOLDER_SUFFIX.size()));
    const auto is_asked = [&](dstd::StringView name) {
        return name == path.filename() || owners.contains(name) ||
               (name.find(ARTIFACT_SUFFIX) != dstd::StringView::npos &&
                !is_helper_name(name));
    };
    // Users copy and rename the files meanwhile, that at @p path too. One that
    // moves before the second look is seen there at its last place, and one
    // that moves later was seen at its first place by the first look.
    constexpr int LOOKS = 2;
    for (int look = 0; look < LOOKS; ++look) {
        const bool is_whole = for_each_name(beside, [&](dstd::StringView name) {
            if (!out.has_unknown && is_asked(name)) ask(name);
        });
        if (!is_whole) out.has_unknown = true;
        if (out.has_unknown || out.has_unreadable ||
            out.used.size() == files.size())
            break;
    }
    return out;
}

/// Opens the folder @p name of part files in @p beside. Nothing when there is
/// none that this may clean: it is gone, or a link that a user made.
dstd::Result<dstd::Optional<dstd::Dir>> open_own_folder(const dstd::Dir& beside,
                                                        dstd::StringView name) {
    auto folder = beside.open_dir_nofollow(name);
    if (folder) return dstd::Optional<dstd::Dir>(std::move(*folder));
    if (folder.error().is(dstd::Condition::NotFound))
        return dstd::Optional<dstd::Dir>();
    const auto stat = beside.lstat(name);
    if (stat && stat->kind != dstd::fs::FileKind::Directory)
        return dstd::Optional<dstd::Dir>();
    return folder.error();
}

/// Gives @p files, which lie in @p beside, the time of now, so that they stay
/// for the readers of this artifact also when it goes away. Best effort, as a
/// file can belong to another user.
void touch_parts(const dstd::Dir& beside, dstd::Span<const DroppedFile> files) {
    dstd::StringView name;
    dstd::Optional<dstd::Dir> folder;
    for (const DroppedFile& d : files) {
        const auto path = PartPath::parse(d.file);
        if (!path) continue;
        if (path->folder != name) {
            name = path->folder;
            auto opened = open_own_folder(beside, name);
            folder = opened ? std::move(*opened) : dstd::nullopt;
        }
        if (!folder) continue;
        // The owner needs no right to write for that.
        auto file = folder->open_file(path->file, O_RDONLY | O_NOFOLLOW);
        if (file)
            dstd::File::from_native_handle(file->release()).touch().discard();
    }
}

/// Whether nobody can read the part file @p name in @p folder any more, because
/// it got no new time for so long, or is gone.
bool is_old_on_disk(const dstd::Dir& folder, dstd::StringView name,
                    std::int64_t now_us) {
    const auto stat = folder.lstat(name);
    return stat ? is_old(changed_us(*stat), now_us)
                : stat.error().is(dstd::Condition::NotFound);
}

/// Gives the open folder and the name of the part file @p file, which lies in
/// @p beside, to @p visit. True when there is no such folder.
bool visit_part(
    const dstd::Dir& beside, dstd::StringView file,
    dstd::FunctionRef<bool(const dstd::Dir&, const PartPath&)> visit) {
    const auto path = PartPath::parse(file);
    if (!path) return true;
    const auto folder = open_own_folder(beside, path->folder);
    if (!folder) return false;
    return !*folder || visit(**folder, *path);
}

}  // namespace

dstd::Result<dstd::String> part_folder_of(dstd::PathView path) {
    dstd::String folder = dstd::fmt<"{}{}">(path.filename(), FOLDER_SUFFIX);
    if (!is_folder_name(folder))
        return common::make_error<
            "the folder '{}' cannot hold partitions: its name must have at "
            "most 255 bytes of UTF-8 and no control character">(
            ErrorCode::InvalidArgument, folder);
    return folder;
}

dstd::Result<PrivateFile> make_part_file(dstd::PathView folder,
                                         std::uint64_t id, std::uint32_t mode) {
    // A `compact` can remove the empty folder before the file is in it.
    constexpr int ATTEMPTS = 100;
    for (int attempt = 1;; ++attempt) {
        DFTRACER_UTILS_TRY_VOID(make_folder(folder));
        const dstd::String name = PartName{id, new_id()}.text();
        dstd::Result<PrivateFile> made = PrivateFile::make(
            folder / dstd::fmt<"{}{}">(name, NEW_SUFFIX), mode);
        if (made || attempt == ATTEMPTS ||
            !made.error().is(dstd::Condition::NotFound))
            return made;
    }
}

dstd::Result<PrivateFile> finish_part_file(Staging& staging, Entry entry,
                                           Partition& partition) {
    entry.offset = FIRST_SESSION;
    partition.directory_size = entry.content->decoded;
    ItemList list;
    list.entries.push_back(std::move(entry));
    DFTRACER_UTILS_TRY(const StartPage page,
                       write_list(staging.out(), list, StartPage{}));
    PrivateFile part = std::move(staging.file());
    DFTRACER_UTILS_TRY_VOID(write_page(part.file(), page, PAGE_A));
    partition.size = page.end;
    partition.list_crc = page.list.crc;
    DFTRACER_UTILS_TRY_VOID(part.file().close());
    return part;
}

dstd::Result<OpenPart> open_part(dstd::PathView beside,
                                 const Partition& partition,
                                 dstd::StringView table) {
    const dstd::Path path = beside / partition.file;
    const auto differs = [&](dstd::StringView why) {
        return common::make_error<
            "the partition {} of the table '{}' is not the one that the list "
            "names: {}: {}; open the file again">(
            ErrorCode::Parse, partition.number, table, path.str(), why);
    };
    coro::BlockingRegion blocking;
    auto file = dstd::File::open(path, {});
    if (!file) {
        if (!file.error().is(dstd::Condition::NotFound)) return file.error();
        return common::make_error<
            "the partition {} of the table '{}' is gone: {}; open the file "
            "again. A file with partitions needs `compact` before you move or "
            "copy it to another folder">(ErrorCode::NotFound, partition.number,
                                         table, path.str());
    }
    DFTRACER_UTILS_TRY(const std::uint64_t size, file->size());
    if (size != partition.size) return differs("it has another size");
    auto state = read_file_state(*file);
    if (!state) {
        if (!state.error().is(dstd::Condition::Parse)) return state.error();
        return differs(state.error().message());
    }
    auto& entries = state->list.entries;
    if (state->page.list.crc != partition.list_crc)
        return differs("its list has another checksum");
    if (entries.size() != 1 || entries[0].item.kind != Kind::Table ||
        entries[0].table || entries[0].item.rows != partition.rows ||
        entries[0].content->decoded != partition.directory_size)
        return differs("it does not hold one table with the same rows");
    return OpenPart{std::move(*file), std::move(entries[0])};
}

void settle_dropped(dstd::PathView path, ItemList& list, std::size_t first,
                    std::int64_t now_us) {
    for (std::size_t i = first; i < list.dropped.size(); ++i)
        list.dropped[i].dropped_us = now_us;
    dstd::HashSet<dstd::StringView> files;
    for (const DroppedFile& d : list.dropped)
        if (is_old(d.dropped_us, now_us)) files.insert(d.file);
    if (files.empty() && first == list.dropped.size()) return;
    coro::BlockingRegion blocking;
    const auto beside = dstd::Dir::open(path.parent());
    if (!beside) return;
    touch_parts(*beside,
                dstd::Span<const DroppedFile>(list.dropped).subspan(first));
    const auto is_old_part = [&](const dstd::Dir& folder,
                                 const PartPath& part) {
        return is_old_on_disk(folder, part.file, now_us);
    };
    // False when the file can be there after that.
    const auto delete_part = [&](const dstd::Dir& folder,
                                 const PartPath& part) {
        if (!is_old_part(folder, part)) return false;
        const auto done = folder.unlink(part.file);
        if (!done && !done.error().is(dstd::Condition::NotFound)) return false;
        // It stays when something is in it.
        beside->remove_dir(part.folder).discard();
        return true;
    };
    for (const DroppedFile& d : list.dropped)
        if (files.contains(d.file) && !visit_part(*beside, d.file, is_old_part))
            files.erase(d.file);
    if (files.empty()) return;
    const Neighbours others = ask_neighbours(path, *beside, files, now_us);
    if (others.has_unknown) return;
    dstd::Vector<DroppedFile> kept;
    for (DroppedFile& d : list.dropped) {
        // Another artifact looks after the files that it uses from now on.
        const bool leaves =
            files.contains(d.file) &&
            (others.has_unreadable || others.used.contains(d.file) ||
             visit_part(*beside, d.file, delete_part));
        if (!leaves) kept.push_back(d);
    }
    list.dropped = std::move(kept);
}

void delete_unnamed_parts(dstd::PathView path, std::int64_t now_us) {
    coro::BlockingRegion blocking;
    const auto name = part_folder_of(path);
    const auto beside = dstd::Dir::open(path.parent());
    if (!name || !beside) return;
    const auto folder = open_own_folder(*beside, *name);
    if (!folder || !*folder) return;
    for_each_name(**folder, [&](dstd::StringView file) {
        if (file.ends_with(NEW_SUFFIX) &&
            PartName::parse(file.substr(0, file.size() - NEW_SUFFIX.size())))
            remove_if_old(**folder, file, now_us, UNNAMED_US);
    });
    beside->remove_dir(*name).discard();
}

}  // namespace dftracer::utils::artifact::detail
