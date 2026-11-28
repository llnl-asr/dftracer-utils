// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_FILE_UTILITY_ERROR_H
#define DFTRACER_UTILS_FILEIO_FILE_UTILITY_ERROR_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>

namespace dftracer::utils::fileio::detail {

/// Removes the partial output and reports the cause as a Compression error
/// with the format `Msg`, which takes the cause message.
template <dstd::FixedString Msg>
dstd::Unexpected<dstd::Error> fail_and_remove(dstd::StringView output_path,
                                              const dstd::Error& cause) {
    dstd::fs::remove(dstd::PathView(output_path)).discard();
    return common::make_error<Msg>(common::ErrorCode::Compression,
                                   cause.message());
}

/// The error for an input file that cannot be checked or is missing, else
/// nothing. A failed check removes the partial output like fail_and_remove.
template <dstd::FixedString Msg>
dstd::Optional<dstd::Error> missing_input_error(dstd::StringView input_path,
                                                dstd::StringView output_path) {
    const auto found = dstd::fs::exists(dstd::PathView(input_path));
    if (!found.has_value())
        return fail_and_remove<Msg>(output_path, found.error()).error();
    if (*found) return dstd::nullopt;
    return common::make_error<"Input file does not exist: {}">(
               common::ErrorCode::NotFound, input_path)
        .error();
}

}  // namespace dftracer::utils::fileio::detail

#endif  // DFTRACER_UTILS_FILEIO_FILE_UTILITY_ERROR_H
