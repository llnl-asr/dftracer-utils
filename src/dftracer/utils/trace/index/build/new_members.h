// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_BUILD_NEW_MEMBERS_H
#define DFTRACER_UTILS_TRACE_INDEX_BUILD_NEW_MEMBERS_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/trace/index/gzip/gzip_member_record.h>

#include <cstdint>

namespace dftracer::utils::trace::index::build {

/// The end of the whole members of `fd` from `from`, which is a member
/// boundary, to `file_size`; `from` when there is none. The fast form looks for
/// the last header and proves only its member whole, since the inflate pass
/// checks the others. With `walk` it inflates each member in turn and stops at
/// the first one that is short or bad, so the end is proven, at the price of a
/// second inflate. An Io error on a read failure.
coro::CoroTask<dstd::Result<std::uint64_t>> find_new_members_end(
    dstd::NativeHandle fd, std::uint64_t from, std::uint64_t file_size,
    bool walk);

/// When the bytes at `from` do not open a gzip member, the offset of the first
/// whole member after them. Nullopt when `from` opens a member, which is then
/// short or bad, or when no whole member follows. An Io error on a read
/// failure.
coro::CoroTask<dstd::Result<dstd::Optional<std::uint64_t>>>
find_member_after_hole(dstd::NativeHandle fd, std::uint64_t from,
                       std::uint64_t file_size);

/// The end of the whole members that `records`, the index of the file at
/// `path`, cover with no gap from byte 0. A reader of those records can see
/// rows past it, of a cut member or behind a hole. Reads the file only when the
/// index is `truncated`.
coro::CoroTask<dstd::Result<std::uint64_t>> find_indexed_end(
    dstd::PathView path, dstd::Span<const gzip::GzipMemberRecord> records,
    bool truncated);

}  // namespace dftracer::utils::trace::index::build

#endif  // DFTRACER_UTILS_TRACE_INDEX_BUILD_NEW_MEMBERS_H
