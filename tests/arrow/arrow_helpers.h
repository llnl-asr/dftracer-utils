// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_ARROW_ARROW_HELPERS_H
#define DFTRACER_UTILS_TESTS_ARROW_ARROW_HELPERS_H

// Conversion helpers shared by the Arrow bridge tests: build an Arrow array by
// hand, take a Batch apart, and round-trip a Series or DataFrame through the
// bridge or the IPC stream. Header-only so a doctest TU can use REQUIRE inside
// them.

#include <dftracer/utils/arrow/arrow.h>
#include <dftracer/utils/arrow/ipc.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/shared_string.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <nanoarrow/nanoarrow.h>
#include <testing_utilities.h>

#include <cstdint>
#include <initializer_list>
#include <utility>

namespace dftracer::utils::dataframe::test_types {

inline DataFrame frame_of(dstd::StringView first, Series a,
                          dstd::StringView second, Series b) {
    DataFrame frame;
    frame.names.push_back(dstd::SharedString{first});
    frame.names.push_back(dstd::SharedString{second});
    frame.columns.push_back(std::move(a));
    frame.columns.push_back(std::move(b));
    return frame;
}

/// Columns `a` and `b` of `rows` rows each, from 0, 1, ... and half of that.
inline DataFrame sample_frame(std::int64_t rows) {
    dstd::Vector<std::int64_t> a;
    dstd::Vector<double> b;
    for (std::int64_t i = 0; i < rows; ++i) {
        a.push_back(i);
        b.push_back(static_cast<double>(i) * 0.5);
    }
    return frame_of("a", Series::flat_i64(a.data(), rows), "b",
                    Series::flat_f64(b.data(), rows));
}

/// A path for the file `name` in a folder of this process that goes when the
/// process ends.
inline dstd::Path temp_path(dstd::StringView name) {
    static const dstd::TempDir dir = dftu_utils_test::make_temp_dir("arrow-");
    return dir.path() / name;
}

/// A file `name` that holds one record batch per frame; returns its path.
inline dstd::Path write_ipc_file(dstd::StringView name,
                                 std::initializer_list<DataFrame> frames) {
    dstd::Path path = temp_path(name);
    auto writer = arrow::Writer::open(path);
    REQUIRE(writer.has_value());
    for (const DataFrame& frame : frames) REQUIRE(writer->write(frame));
    REQUIRE(writer->finish());
    return path;
}

struct BuiltArrow {
    ArrowSchema schema{};
    ArrowArray array{};
    ~BuiltArrow() {
        if (array.release) array.release(&array);
        if (schema.release) schema.release(&schema);
    }
};

inline void finish_building(ArrowArray* a) {
    ArrowError err;
    REQUIRE(ArrowArrayFinishBuildingDefault(a, &err) == NANOARROW_OK);
}

inline void start_appending(BuiltArrow& b) {
    REQUIRE(ArrowArrayInitFromSchema(&b.array, &b.schema, nullptr) ==
            NANOARROW_OK);
    REQUIRE(ArrowArrayStartAppending(&b.array) == NANOARROW_OK);
}

inline void append_i64(ArrowArray* a, std::int64_t v) {
    REQUIRE(ArrowArrayAppendInt(a, v) == NANOARROW_OK);
}

inline void append_str(ArrowArray* a, dstd::StringView s) {
    ArrowStringView sv{s.data(), static_cast<std::int64_t>(s.size())};
    REQUIRE(ArrowArrayAppendString(a, sv) == NANOARROW_OK);
}

/// The bridge's export as caller-owned structs: the batch hands both structs
/// out and the caller releases them.
inline void export_series(const Series& col, ArrowSchema* schema,
                          ArrowArray* array) {
    auto batch = arrow::to_arrow(col);
    REQUIRE(batch.has_value());
    batch->release_into(schema, array);
}

/// The batch the bridge produced for `value`, which the test then reads or
/// imports.
inline arrow::Batch exported(const Series& col) {
    auto batch = arrow::to_arrow(col);
    REQUIRE(batch.has_value());
    return std::move(*batch);
}

inline arrow::Batch exported(const DataFrame& frame) {
    auto batch = arrow::to_arrow(frame);
    REQUIRE(batch.has_value());
    return std::move(*batch);
}

// A batch owns both structs, so it gets a copy of the caller's schema and
// takes the array over, which leaves the caller's schema releasable.
inline arrow::Batch adopt_copy(const ArrowSchema* schema,
                               const ArrowArray* array) {
    ArrowSchema copy;
    REQUIRE(ArrowSchemaDeepCopy(schema, &copy) == NANOARROW_OK);
    return arrow::Batch::adopt(&copy, const_cast<ArrowArray*>(array));
}

inline Series import_series(const ArrowSchema* schema,
                            const ArrowArray* array) {
    auto series = arrow::series_from_arrow(adopt_copy(schema, array));
    REQUIRE(series.has_value());
    return std::move(*series);
}

inline DataFrame import_frame(const ArrowSchema* schema,
                              const ArrowArray* array) {
    auto frame = arrow::dataframe_from_arrow(adopt_copy(schema, array));
    REQUIRE(frame.has_value());
    return std::move(*frame);
}

/// `col` exported through the bridge and imported again.
inline Series bridge_round_trip(const Series& col) {
    arrow::Batch out = exported(col);
    Series back = import_series(out.schema(), out.array());
    REQUIRE(back.valid());
    return back;
}

/// The batch's array for a test that rewrites it in place (a slice).
inline ArrowArray* mutable_array(arrow::Batch& batch) {
    return const_cast<ArrowArray*>(batch.array());
}

/// The IPC stream bytes of `frame`, as a Python consumer would write them.
inline dstd::RawBuffer<std::uint8_t> export_ipc(
    const DataFrame& frame, arrow::WriterOptions options = {}) {
    arrow::Writer writer = arrow::Writer::to_buffer(options);
    REQUIRE(writer.write(frame));
    REQUIRE(writer.finish());
    return writer.take_bytes();
}

/// The one record batch of an IPC stream, read back.
inline DataFrame import_ipc(dstd::Span<const std::uint8_t> bytes) {
    auto reader = arrow::Reader::from_bytes(bytes);
    REQUIRE(reader.has_value());
    auto next = reader->next();
    REQUIRE(next.has_value());
    REQUIRE(next->has_value());
    return std::move(**next);
}

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_ARROW_ARROW_HELPERS_H
