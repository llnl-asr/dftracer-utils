// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/private_file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <dftracer/utils/dstd/random.h>

#include <utility>

namespace dftracer::utils::artifact::detail {

std::uint64_t new_id() {
    const auto bits = dstd::random_bits();
    return bits ? *bits : dstd::unique_bits();
}

dstd::Result<PrivateFile> PrivateFile::make(dstd::Path path,
                                            std::uint32_t mode) {
    DFTRACER_UTILS_TRY(dstd::File file, create_file(path, mode));
    return PrivateFile(std::move(path), std::move(file));
}

PrivateFile::PrivateFile(PrivateFile&& other) noexcept
    : path_(std::exchange(other.path_, dstd::Path())),
      file_(std::move(other.file_)),
      maker_(other.maker_) {}

PrivateFile& PrivateFile::operator=(PrivateFile&& other) noexcept {
    if (this != &other) {
        remove();
        path_ = std::exchange(other.path_, dstd::Path());
        file_ = std::move(other.file_);
        maker_ = other.maker_;
    }
    return *this;
}

dstd::Result<bool> PrivateFile::rename_new(dstd::Path to) {
    DFTRACER_UTILS_TRY_VOID(file_.close());
    DFTRACER_UTILS_TRY(const bool is_done, detail::rename_new(path_, to));
    if (is_done) path_ = std::move(to);
    return is_done;
}

void PrivateFile::remove() {
    file_.close().discard();
    if (!path_.empty() && maker_ == dstd::internal::process_id())
        dstd::fs::remove(path_).discard();
    path_ = dstd::Path();
}

}  // namespace dftracer::utils::artifact::detail
