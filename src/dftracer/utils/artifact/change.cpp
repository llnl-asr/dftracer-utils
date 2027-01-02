// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/change.h>
#include <dftracer/utils/artifact/codec.h>
#include <dftracer/utils/artifact/format.h>
#include <dftracer/utils/artifact/lock_file.h>
#include <dftracer/utils/artifact/private_file.h>
#include <dftracer/utils/artifact/room.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/hex64.h>
#include <dftracer/utils/dstd/open_dirs.h>

#include <algorithm>

namespace dftracer::utils::artifact::detail {

using common::ErrorCode;

namespace {

constexpr dstd::StringView PRIVATE_SUFFIX = ".new";

/// Whether @p name is `<file>.<16 hex digits>.new`.
bool is_private_name(dstd::StringView name, dstd::StringView file) {
    constexpr std::size_t DIGITS = dstd::hash::HEX64_DIGITS;
    return name.size() == file.size() + 1 + DIGITS + PRIVATE_SUFFIX.size() &&
           name.starts_with(file) && name[file.size()] == '.' &&
           name.ends_with(PRIVATE_SUFFIX) &&
           dstd::hash::parse_hex64(name.substr(file.size() + 1, DIGITS));
}

/// The private names of @p file, which a crash left between the link of the
/// artifact and the end of its private name.
dstd::Vector<dstd::Path> private_names_of(const dstd::File& file,
                                          dstd::PathView path) {
    dstd::Vector<dstd::Path> out;
    const auto stat = file.stat();
    if (!stat) return out;
    const auto folder = dstd::Dir::open(path.parent());
    if (!folder) return out;
    for_each_name(*folder, [&](dstd::StringView name) {
        if (!is_private_name(name, path.filename())) return;
        const auto found = folder->lstat(name);
        if (found && dstd::fs::same_file(*found, *stat))
            out.push_back(path.parent() / name);
    });
    return out;
}

dstd::Result<void> check_single_name(const dstd::File& file,
                                     dstd::PathView path, bool is_locked) {
    DFTRACER_UTILS_TRY(std::uint64_t links, file.link_count());
    if (links == 1) return {};
    const dstd::Vector<dstd::Path> own = private_names_of(file, path);
    if (is_locked)
        for (const dstd::Path& name : own) dstd::fs::remove(name).discard();
    // Without the lock another writer can remove such a name at any time.
    DFTRACER_UTILS_TRY(const std::uint64_t left, file.link_count());
    links = std::min(links - own.size(), left);
    if (links > 1)
        return common::make_error<
            "{} has {} hard links, and a change under one name would not lock "
            "or change the others; copy the file first">(
            ErrorCode::InvalidArgument, path.str(), links);
    return {};
}

}  // namespace

dstd::Result<dstd::Path> resolve(dstd::PathView path) {
    if (path.empty())
        return common::make_error<"a file needs a name">(
            ErrorCode::InvalidArgument);
    coro::BlockingRegion blocking;
    auto resolved = dstd::fs::weakly_canonical(path);
    // A link stays in the path when its file is missing, as it can be for a
    // moment while Windows replaces it.
    const auto is_link = [&] {
        const auto stat = dstd::fs::lstat(*resolved);
        return stat && stat->kind == dstd::fs::FileKind::Symlink;
    };
    int attempt = 0;
    for (; resolved && is_link() && dstd::internal::wait_to_retry(attempt);
         ++attempt)
        resolved = dstd::fs::weakly_canonical(path);
    // The file can come back later, and the link is not its name.
    if (attempt > 0 && resolved && is_link())
        return common::make_error<"the file of the link {} is not there">(
            ErrorCode::NotFound, path.str());
    return resolved;
}

dstd::Path private_path(dstd::PathView path) {
    return dstd::Path(
        dstd::fmt<"{}.{:016x}{}">(path.str(), new_id(), PRIVATE_SUFFIX));
}

dstd::Result<dstd::Optional<Target>> open_target(dstd::PathView path,
                                                 bool is_locked) {
    coro::BlockingRegion blocking;
    DFTRACER_UTILS_TRY(const bool is_there, dstd::fs::exists(path));
    if (!is_there) return dstd::Optional<Target>();
    Target out;
    DFTRACER_UTILS_TRY(
        out.file, dstd::File::open(path, {.access = dstd::Access::ReadWrite}));
    DFTRACER_UTILS_TRY_VOID(check_single_name(out.file, path, is_locked));
    DFTRACER_UTILS_TRY(const dstd::fs::FileStat stat, out.file.stat());
    out.mode = stat.mode & 07777;
    DFTRACER_UTILS_TRY(out.state, read_file_state(out.file));
    return dstd::Optional<Target>(std::move(out));
}

namespace {

dstd::Result<void> check_text_size(const ItemList& list, std::uint64_t size) {
    if (size <= MAX_LIST && list.entries.size() <= MAX_ITEMS) return {};
    return common::make_error<
        "the list of items has {} bytes and can have {}: compact the file, or "
        "use fewer items and partitions">(ErrorCode::InvalidArgument, size,
                                          MAX_LIST);
}

}  // namespace

dstd::Result<void> check_list(const ItemList& list, bool has_new_schema,
                              std::uint64_t end) {
    const std::uint64_t most = item_list_size(list);
    if (!has_new_schema && most <= MAX_LIST) return check_text_size(list, most);
    Room room;
    DFTRACER_UTILS_TRY_VOID(room.need(most, "the list of items"));
    const dstd::String text = item_list_text(list);
    DFTRACER_UTILS_TRY_VOID(check_text_size(list, text.size()));
    if (!has_new_schema) return {};
    const auto read = parse_item_list(text, end);
    if (read) return {};
    if (!read.error().is(dstd::Condition::Parse)) return read.error();
    return common::make_error<"no reader would take the file after this: {}">(
        ErrorCode::InvalidArgument, read.error().message());
}

dstd::Result<StartPage> write_list(Output& out, const ItemList& list,
                                   const StartPage& before) {
    Room room;
    // The text and its packed form.
    DFTRACER_UTILS_TRY_VOID(
        room.need(2 * item_list_size(list), "the list of items"));
    const dstd::String text = item_list_text(list);
    DFTRACER_UTILS_TRY_VOID(check_text_size(list, text.size()));
    DFTRACER_UTILS_TRY_VOID(out.align_to(ITEM_ALIGN));
    dstd::Vector<std::uint8_t> scratch;
    const Packed packed = pack(dstd::ByteView(text), scratch);
    StartPage page;
    // What a later minor version added stays in the file.
    page.minor = std::max(page.minor, before.minor);
    page.generation = before.generation + 1;
    page.list = extent_of(packed, out.position(), text.size());
    page.end = page.list.offset + page.list.stored;
    DFTRACER_UTILS_TRY_VOID(out.append(packed.bytes));
    DFTRACER_UTILS_TRY_VOID(out.flush());
    return page;
}

dstd::Result<void> write_page(const dstd::File& file, const StartPage& page,
                              std::uint64_t offset, dstd::SyncMode mode) {
    std::uint8_t bytes[PAGE_BYTES];
    encode_start_page(page, bytes);
    DFTRACER_UTILS_TRY_VOID(
        write_all(file, offset, dstd::ByteView(bytes, sizeof bytes)));
    return sync_file(file, mode);
}

bool is_helper_name(dstd::StringView name) {
    constexpr std::size_t PRIVATE_BYTES =
        1 + dstd::hash::HEX64_DIGITS + PRIVATE_SUFFIX.size();
    return (name.size() > PRIVATE_BYTES &&
            is_private_name(name,
                            name.substr(0, name.size() - PRIVATE_BYTES))) ||
           is_lock_name(name);
}

bool for_each_name(const dstd::Dir& folder,
                   dstd::FunctionRef<void(dstd::StringView)> visit) {
    coro::BlockingRegion blocking;
    auto entries = folder.entries();
    if (!entries) return false;
    for (const dstd::DirEntry& entry : *entries) visit(entry.name);
    return entries->error() == 0;
}

void remove_if_old(const dstd::Dir& folder, dstd::StringView name,
                   std::int64_t now_us, std::int64_t kept_us) {
    coro::BlockingRegion blocking;
    const auto stat = folder.lstat(name);
    if (stat && stat->kind == dstd::fs::FileKind::File &&
        static_cast<std::int64_t>(stat->mtime_ns / 1000) + kept_us <= now_us)
        folder.unlink(name).discard();
}

dstd::Result<void> unknown_outcome(const dstd::Error& error) {
    return common::make_error<
        "the outcome of the change is not known, open the file to see it: {}">(
        error.condition(), error.message());
}

void remove_leftovers(dstd::PathView path, std::int64_t now_us) {
    const auto folder = dstd::Dir::open(path.parent());
    if (!folder) return;
    for_each_name(*folder, [&](dstd::StringView name) {
        if (is_private_name(name, path.filename()) ||
            is_lock_record_name(name, path.filename()))
            remove_if_old(*folder, name, now_us, KEPT_US);
    });
}

}  // namespace dftracer::utils::artifact::detail
