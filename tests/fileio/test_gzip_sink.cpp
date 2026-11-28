// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/python/trace/gzip_sink.h>
#include <doctest/doctest.h>
#include <fileio/gunzip.h>
#include <testing_utilities.h>

#include <iterator>

using namespace dftracer::utils;

TEST_CASE("GzipSink - pieces split mid-line") {
    auto dir = dftu_utils_test::make_unique_test_path("dftracer_test_sink");
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    const dstd::String path = dstd::String((dir / "out.pfw.gz").str());

    dstd::String expected;
    for (int i = 0; i < 9000; ++i) {
        expected +=
            dstd::fmt<"{\"id\":{},\"p\":\"{}\"}\n">(i, dstd::String(1000, 'x'));
    }
    expected += "{\"unterminated\":1}";
    {
        python::trace::GzipSink sink(path, 6);
        for (std::size_t off = 0; off < expected.size(); off += 7777) {
            sink.write(dstd::StringView(expected).substr(off, 7777));
        }
    }

    dstd::String last;
    CHECK(dftu_fileio_test::inflate_members(path, last) == expected);
    REQUIRE(last.size() >= 2);
    for (std::size_t i = 0; i + 1 < last.size(); ++i) CHECK(last[i] == '\n');
    dstd::fs::remove_all(dir).discard();
}
