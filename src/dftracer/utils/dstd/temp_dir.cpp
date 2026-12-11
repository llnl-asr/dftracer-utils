// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/temp_dir.h>

#include <cerrno>
#include <cstdlib>

namespace dftracer::utils::dstd {

Expected<TempDir, Error> TempDir::create(StringView prefix, PathView parent) {
    if (parent.str().find('\0') != StringView::npos ||
        prefix.find('/') != StringView::npos ||
        prefix.find('\0') != StringView::npos)
        return Unexpected(
            internal::errno_error(EINVAL, "temporary directory prefix"));
    auto root = fs::absolute(parent);
    if (!root) return Unexpected(root.error());
    String path((root->view() / fmt<"{}XXXXXX">(prefix)).str());
    if (!::mkdtemp(path.data()))
        return Unexpected(internal::errno_error(errno, path));
    return TempDir(Path::from_string(std::move(path)));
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
