// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/temp_file.h>
#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstdlib>

namespace dftracer::utils::dstd {

Expected<TempFile, Error> TempFile::create(PathView dir) {
    if (dir.empty() || dir.str().find('\0') != StringView::npos)
        return Unexpected(
            internal::errno_error(EINVAL, "temporary file directory"));
#if defined(__linux__)
    const internal::PathCString parent(dir.str());
    constexpr mode_t PRIVATE_MODE = 0600;
    int fd = ::open(parent.c_str(), O_TMPFILE | O_RDWR | O_EXCL | O_CLOEXEC,
                    PRIVATE_MODE);
    if (fd >= 0) return TempFile(File::from_native_handle(fd));
    if (errno != EOPNOTSUPP && errno != EISDIR && errno != EINVAL)
        return Unexpected(internal::errno_error(errno, dir.str()));
#endif
#if defined(__linux__) || defined(__APPLE__) || defined(__EMSCRIPTEN__)
    String path((dir / "dstd-XXXXXX").str());
    File file = File::from_native_handle(::mkostemp(path.data(), O_CLOEXEC));
    if (!file.is_open()) return Unexpected(internal::errno_error(errno, path));
    if (::unlink(path.c_str()) != 0)
        return Unexpected(
            internal::unlink_failed(std::move(file), path, errno));
    return TempFile(std::move(file));
#else
    return Unexpected(internal::errno_error(ENOTSUP, dir.str()));
#endif
}
}  // namespace dftracer::utils::dstd
