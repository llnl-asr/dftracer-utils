// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/store/removal_mark.h>
#include <dftracer/utils/store/store_id.h>

#include <cstdint>
#include <cstring>

namespace dftracer::utils::store::detail {

namespace {

// A removal deletes this file while the root still has its mark.
bool has_publish_lock(const dstd::Dir& root) {
    return root.lstat(common::constants::store::STORE_PUBLISH_LOCK_NAME)
        .has_value();
}

constexpr dstd::StringView MARK_TEXT =
    "dftracer-utils: a removal of this store began\n";

dstd::Expected<bool, dstd::Error> false_when_gone(const dstd::Error& error) {
    if (path_is_gone(error)) return false;
    return dstd::Unexpected<dstd::Error>(error);
}

dstd::Expected<bool, dstd::Error> read_mark(const dstd::Dir& root) {
    const auto found = root.lstat(REMOVAL_MARK);
    if (!found) return false_when_gone(found.error());
    if (found->kind != dstd::fs::FileKind::File ||
        found->size != MARK_TEXT.size()) {
        return false;
    }
    const auto file =
        root.open_file(REMOVAL_MARK, {.access = dstd::Access::Read});
    if (!file) return false_when_gone(file.error());
    std::uint8_t text[MARK_TEXT.size()];
    if (auto read = file->read_exact_at(0, text); !read)
        return dstd::Unexpected<dstd::Error>(read.error());
    return std::memcmp(text, MARK_TEXT.data(), sizeof(text)) == 0;
}

dstd::Expected<void, dstd::Error> write_mark(const dstd::Dir& root) {
    // A file of someone else under the name can be a link to one outside the
    // root, so it goes and none is written that was there.
    root.unlink(REMOVAL_MARK).discard();
    const auto file = root.open_file(
        REMOVAL_MARK,
        {.access = dstd::Access::Write, .creation = dstd::Creation::OnlyIfNew});
    if (!file) return dstd::Unexpected<dstd::Error>(file.error());
    if (auto written = file->write_all_at(0, dstd::ByteView(MARK_TEXT));
        !written) {
        return written;
    }
    // On the disk before the first file of the root goes.
    return file->sync();
}

}  // namespace

dstd::Expected<bool, dstd::Error> has_removal_mark(const dstd::File& root) {
    if (!removes_in_place()) return false;
    // Most roots have no such name, and a root that was deleted opens no more.
    if (const auto found = root.stat_at(REMOVAL_MARK); !found)
        return false_when_gone(found.error());
    const auto dir = dstd::Dir::open_handle(root.native_handle());
    if (!dir) return false_when_gone(dir.error());
    return read_mark(*dir);
}

dstd::Expected<bool, dstd::Error> has_removal_mark(const dstd::Dir& root) {
    if (!removes_in_place()) return false;
    return read_mark(root);
}

dstd::Expected<void, dstd::Error> make_removal_mark(const dstd::Dir& root) {
    const auto there = read_mark(root);
    if (!there.has_value()) return dstd::Unexpected<dstd::Error>(there.error());
    if (*there) return {};
    auto written = write_mark(root);
    if (written) return {};
    root.unlink(REMOVAL_MARK).discard();
    if (read_mark(root).value_or(false)) return {};
    return written;
}

RemovalWatch::RemovalWatch(const dstd::Dir& root) : root_(root) {
    if (!removes_in_place()) return;
    // The lock before the mark: a removal that starts between the two is seen.
    locked_ = has_publish_lock(root);
    named_ = root.lstat(STORE_ID_FILE).has_value();
    marked_ = read_mark(root);
}

dstd::Expected<bool, dstd::Error> RemovalWatch::is_removed() const {
    if (!removes_in_place()) return false;
    if (!marked_.has_value() || *marked_) return marked_;
    auto now = read_mark(root_);
    if (!now.has_value() || *now) return now;
    return (locked_ && !has_publish_lock(root_)) ||
           (named_ && !root_.lstat(STORE_ID_FILE).has_value());
}

}  // namespace dftracer::utils::store::detail
