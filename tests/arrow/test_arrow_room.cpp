// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <arrow/arrow_helpers.h>
#include <dataframe/little_room.h>
#include <dftracer/utils/arrow/arrow.h>
#include <dftracer/utils/arrow/ipc.h>
#include <dftracer/utils/arrow/stream.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/frame_native.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/shared_string.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cerrno>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftu_utils_test::check_rooms;
using dftu_utils_test::check_steps;
using dftu_utils_test::ok;
using dftu_utils_test::run_step;
using dftu_utils_test::Step;

namespace {

constexpr std::int64_t ROWS = 200'000;

// Columns that a filter left as selections, which an export gathers: enough of
// them that one batch of a stream needs more than the first room.
DataFrame filtered() {
    dstd::Vector<std::int64_t> number;
    for (std::int64_t i = 0; i < ROWS; ++i) number.push_back(i);
    const Series n = Series::flat_i64(number.data(), ROWS);
    dstd::Vector<dstd::SharedString> names;
    dstd::Vector<Series> columns;
    for (int c = 0; c < 12; ++c) {
        names.emplace_back(dstd::fmt<"n{}">(c));
        columns.push_back(n.share());
    }
    return DataFrame(std::move(names), std::move(columns))
        .filter(n.ne(std::int64_t{7}));
}

// Plain text that the engine holds as views, as after a filter of a table from
// Arrow. Its export is plain text again, so it copies every byte.
DataFrame with_text() {
    dstd::Vector<dstd::String> texts;
    for (int i = 0; i < 1000; ++i)
        texts.push_back(
            dstd::fmt<"a value of the text {} that is longer than a "
                      "view can hold in place">(i));
    dstd::Vector<std::int64_t> at;
    for (std::int64_t i = 0; i < ROWS; ++i) at.push_back(i * 7 % 1000);
    const Series views = text_views(Series::strings(texts)).take(at);
    REQUIRE(views.encoding() == Encoding::View);
    dstd::Vector<dstd::SharedString> names;
    names.emplace_back("text");
    dstd::Vector<Series> columns;
    columns.push_back(views.share());
    return DataFrame(std::move(names), std::move(columns));
}

// The bytes of the rows in a batch, which are taken with no limit set.
dstd::String frame_bytes(const arrow::Batch& batch) {
    ArrowSchema schema;
    REQUIRE(ArrowSchemaDeepCopy(batch.schema(), &schema) == NANOARROW_OK);
    const DataFrame df = test_types::import_frame(&schema, batch.array());
    schema.release(&schema);
    return dftu_utils_test::text_of(ok(frame_to_native(df)));
}

template <DataFrame (*MAKE)()>
void check_frame(const Step& step) {
    const DataFrame df = MAKE();
    check_rooms(step, [&] { return arrow::to_arrow(df); }, frame_bytes);
}

dstd::Result<arrow::Batch> only_batch(ArrowArrayStream& stream) {
    ArrowSchema schema{};
    ArrowArray array{};
    int rc = stream.get_schema(&stream, &schema);
    if (rc == 0) rc = stream.get_next(&stream, &array);
    arrow::Batch batch = arrow::Batch::adopt(&schema, &array);
    if (rc == 0) return batch;
    return dstd::Error(
        rc == ENOMEM ? dstd::Condition::OutOfMemory : dstd::Condition::Unknown,
        dstd::StringView(stream.get_last_error(&stream)));
}

template <DataFrame (*MAKE)()>
void check_stream(const Step& step) {
    const DataFrame df = MAKE();
    check_rooms(
        step,
        [&]() -> dstd::Result<arrow::Batch> {
            ArrowArrayStream stream{};
            auto made = arrow::to_arrow_stream(df, &stream);
            if (!made) return made.error();
            auto batch = only_batch(stream);
            stream.release(&stream);
            return batch;
        },
        frame_bytes);
}

void check_writer(const Step& step) {
    const DataFrame df = filtered();
    check_rooms(
        step,
        [&]() -> dstd::Result<dstd::RawBuffer<std::uint8_t>> {
            auto writer = arrow::Writer::to_buffer();
            auto written = writer.write(df);
            if (!written) return written.error();
            auto finished = writer.finish();
            if (!finished) return finished.error();
            return writer.take_bytes();
        },
        [](dstd::Span<const std::uint8_t> bytes) {
            return dstd::String(bytes.begin(), bytes.end());
        });
}

const Step STEPS[] = {
    {"frame", "to_arrow", check_frame<filtered>},
    {"stream", "to_arrow", check_stream<filtered>},
    {"text frame", "to_arrow", check_frame<with_text>},
    {"text stream", "to_arrow", check_stream<with_text>},
    {"ipc", "arrow ipc write", check_writer},
};

}  // namespace

TEST_CASE("one export under growing hard limits" * doctest::skip()) {
    run_step(STEPS);
}

TEST_CASE("an export with little room gives an error or the right rows") {
    check_steps(STEPS, "one export under growing hard limits");
}
