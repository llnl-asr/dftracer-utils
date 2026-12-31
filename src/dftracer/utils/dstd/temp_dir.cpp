// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/dir_internal.h>
#include <dftracer/utils/dstd/fs_internal.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/temp_dir.h>

#include <cerrno>

namespace dftracer::utils::dstd {

Expected<TempDir, Error> TempDir::create(StringView prefix, PathView parent) {
    if (parent.str().find('\0') != StringView::npos ||
        PathView(prefix).filename() != prefix ||
        prefix.find('\0') != StringView::npos)
        return Unexpected(
            internal::errno_error(EINVAL, "temporary directory prefix"));
    auto root = fs::absolute(parent);
    if (!root) return Unexpected(root.error());
    // By path, because a parent that can be written need not be readable.
    const auto name = internal::make_unique(prefix, [&](StringView made) {
        return internal::make_directory((root->view() / made).view(), 0700);
    });
    if (!name) return Unexpected(name.error());
    return TempDir(root->view() / *name);
}
TempDir::~TempDir() {
    if (!path_.empty()) fs::remove_all(path_).discard();
}
TempDir::TempDir(TempDir&& other) noexcept : path_(other.release()) {}
TempDir& TempDir::operator=(TempDir&& other) noexcept {
    if (this != &other) {
        TempDir previous(release());
        path_ = other.release();
    }
    return *this;
}
}  // namespace dftracer::utils::dstd
