// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_FILEIO_FILE_UTILITY_H
#define DFTRACER_UTILS_TESTS_FILEIO_FILE_UTILITY_H

// Steps that the file compression tests share.

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/fileio/file_compressor_utility.h>
#include <doctest/doctest.h>
#include <testing_utilities.h>

namespace fileio_test {

/// A scratch directory that the test requires to exist.
struct ScratchDir : dftu_utils_test::ScopedTestDir {
    explicit ScratchDir(dftracer::utils::dstd::StringView tag)
        : ScopedTestDir(tag) {
        REQUIRE(dftracer::utils::dstd::fs::exists(path()).value());
    }
};

inline void write(dftracer::utils::dstd::PathView path,
                  dftracer::utils::dstd::StringView content) {
    dftracer::utils::dstd::fs::write_file(dftracer::utils::dstd::PathView(path),
                                          content)
        .discard();
}

/// What a new compressor gives for @p input.
inline auto compress_file(
    const dftracer::utils::fileio::FileCompressionUtilityInput& input) {
    dftracer::utils::fileio::FileCompressorUtility compressor;
    return compressor(input).get();
}

/// Checks that @p result succeeded and wrote the file @p output.
template <class Result>
void check_written_to(const Result& result,
                      dftracer::utils::dstd::PathView output) {
    REQUIRE(result.has_value());
    CHECK(result->output_path.str() == output.str());
    CHECK(dftracer::utils::dstd::fs::exists(output).value());
}

/// Checks that @p result is the error of an input file that does not exist.
template <class Result>
void check_missing_input(const Result& result) {
    REQUIRE(!result);
    CHECK(result.error().is_code(dftracer::utils::common::ErrorCode::NotFound));
    CHECK(result.error().message().find("does not exist") !=
          dftracer::utils::dstd::String::npos);
}

}  // namespace fileio_test

#endif  // DFTRACER_UTILS_TESTS_FILEIO_FILE_UTILITY_H
