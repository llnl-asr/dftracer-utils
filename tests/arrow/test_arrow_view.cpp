// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/string_view_put.h>
#include <dftracer/utils/arrow/ipc.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

#include <cstdint>
#include <cstring>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

/// A VIEW column over two blobs: row 0 is inline, rows 1 and 2 out of line.
/// The IPC writer must write the values, not the 16-byte views.
struct ViewFixture : ViewBlobs {
    std::uint8_t validity = 0b0000'0111;

    ViewFixture()
        : ViewBlobs("a value longer than twelve",
                    "zz another long value here") {}

    Series make() const {
        return Series{dftu_series_new_string_view(DFTU_TYPE_STRING, views, 3,
                                                  &validity, bufs, sizes, 2,
                                                  nullptr, nullptr)};
    }
};

}  // namespace

TEST_CASE("IPC writes a view column as values") {
    ViewFixture f;
    DataFrame frame;
    frame.names = dstd::make_shared_strings({"s"});
    frame.columns.push_back(f.make());
    REQUIRE(frame.columns[0].valid());

    arrow::WriterOptions options;
    options.compression = arrow::Compression::None;
    arrow::Writer writer = arrow::Writer::to_buffer(options);
    REQUIRE(writer.write(frame));
    REQUIRE(writer.finish());
    const dstd::Vector<std::uint8_t>& bytes = writer.take_bytes();
    const dstd::String text(bytes.begin(), bytes.end());
    CHECK(text.find("a value longer than twelve") != dstd::String::npos);
    CHECK(text.find("zz another long value here") != dstd::String::npos);
}
