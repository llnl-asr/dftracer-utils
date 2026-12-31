// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/os_error.h>

#include <cerrno>

namespace dftracer::utils::dstd::internal {

namespace {

// Windows has no errno for a full quota, so no error matches there.
#ifdef EDQUOT
constexpr int QUOTA_ERRNO = EDQUOT;
#else
constexpr int QUOTA_ERRNO = -1;
#endif

}  // namespace

Condition condition_from_errno(int error) noexcept {
    if (error == ENOENT || error == ENOTDIR) return Condition::NotFound;
    if (error == EINVAL || error == ENAMETOOLONG) {
        return Condition::InvalidArgument;
    }
    if (error == ENOSPC || error == QUOTA_ERRNO) return Condition::NoSpace;
    if (error == ENOMEM) return Condition::OutOfMemory;
    if (error == ENOTSUP || error == ENOSYS) return Condition::Unsupported;
#if ENOTSUP != EOPNOTSUPP
    if (error == EOPNOTSUPP) return Condition::Unsupported;
#endif
    // The lock table is full for now; a later try can work.
    if (error == ENOLCK) return Condition::Timeout;
    return Condition::Io;
}

String make_message(StringView first, StringView second, StringView text) {
    if (first.empty()) return String(text);
    if (second.empty()) return fmt<"{}: {}">(first, text);
    return fmt<"{} -> {}: {}">(first, second, text);
}

Error errno_error(int error, StringView first, StringView second) {
    return error_with_text(error,
                           make_message(first, second, errno_text(error)));
}

Error error_with_text(int error, StringView text) {
    if (error == EMFILE || error == ENFILE)
        return Error(OsError::TooManyOpenFiles, text);
    if (error == ENOMEM) return Error(OsError::OutOfMemory, text);
    if (error == QUOTA_ERRNO) return Error(OsError::QuotaReached, text);
    return Error(condition_from_errno(error), text);
}

Error direct_refused(StringView path) {
    return Error(Condition::Unsupported,
                 make_message(path, {}, "no direct I/O here"));
}

Error unlink_failed(File file, StringView path, int error) {
    Error result = errno_error(error, path);
    file.close().discard();
    fs::remove(PathView(path)).discard();
    return result;
}

Span<const ByteView> skip_written(Span<const ByteView> data,
                                  std::size_t& bytes) noexcept {
    while (!data.empty() && bytes >= data.front().size()) {
        bytes -= data.front().size();
        data = data.subspan(1);
    }
    return data;
}

}  // namespace dftracer::utils::dstd::internal
