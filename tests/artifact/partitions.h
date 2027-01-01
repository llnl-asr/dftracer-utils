// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_ARTIFACT_PARTITIONS_H
#define DFTRACER_UTILS_TESTS_ARTIFACT_PARTITIONS_H

// Tables with partitions, and what the tests of them compare.

#include <artifact/files.h>
#include <dftracer/utils/dataframe/batch_ops.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::artifact::test_files {

inline constexpr std::int64_t SMALL = 100;
/// So many random numbers do not fit in the artifact itself.
inline constexpr std::int64_t LARGE = 140'000;

/// `rows` rows of the partition `number`. The numbers of a large one do not
/// pack.
inline DataFrame rows_of(std::uint64_t number, std::int64_t rows = SMALL) {
    Random random(number);
    dstd::Vector<std::int64_t> values;
    for (std::int64_t i = 0; i < rows; ++i)
        values.push_back(static_cast<std::int64_t>(
            rows == LARGE ? random() : number * 1000 + i));
    DataFrame out;
    out.names = {dstd::SharedString("part"), dstd::SharedString("v")};
    const dstd::Vector<std::int64_t> same(values.size(),
                                          static_cast<std::int64_t>(number));
    out.columns.push_back(Series::flat_i64(same.data(), rows));
    out.columns.push_back(Series::flat_i64(values.data(), rows));
    return out;
}

inline DataFrame joined(dstd::Span<const DataFrame* const> frames) {
    DataFrame out;
    out.names = frames[0]->names;
    for (std::size_t c = 0; c < out.names.size(); ++c) {
        dstd::Vector<const Series*> parts;
        for (const DataFrame* f : frames) parts.push_back(&f->columns[c]);
        auto column = dataframe::concat_columns(parts);
        require_ok(column, "concat_columns");
        out.columns.push_back(std::move(*column));
    }
    return out;
}

inline DataFrame joined(dstd::Span<const DataFrame> frames) {
    dstd::Vector<const DataFrame*> all;
    for (const DataFrame& f : frames) all.push_back(&f);
    return joined(dstd::Span<const DataFrame* const>(all));
}

template <class... Frames>
DataFrame joined(const DataFrame& first, const Frames&... rest) {
    const DataFrame* const all[] = {&first, &rest...};
    return joined(dstd::Span<const DataFrame* const>(all));
}

inline dstd::Result<void> save_part(
    dstd::PathView path, const DataFrame& frame, std::uint64_t number,
    dstd::Optional<std::uint64_t> count = dstd::nullopt,
    dstd::StringView name = "t") {
    DFTRACER_UTILS_TRY(Writer writer, Writer::open(path));
    DFTRACER_UTILS_TRY_VOID(writer.add_table(
        name, frame, {.partition = number, .num_partitions = count}));
    return writer.commit();
}

inline const Item& item_of(const File& file, dstd::StringView name = "t") {
    for (const Item& item : file.items())
        if (item.name == name) return item;
    REQUIRE_MESSAGE(false, "the item is not there");
    return file.items()[0];
}

/// The names of the part files of `path`, without those of private files.
inline dstd::Vector<dstd::String> part_files(const ScopedTestDir& dir) {
    const dstd::Path folder = dir.file("a.dfa.parts");
    if (!*dstd::fs::exists(folder)) return {};
    return others_in(folder, {});
}

inline DataFrame swapped(DataFrame frame) {
    std::swap(frame.names[0], frame.names[1]);
    std::swap(frame.columns[0], frame.columns[1]);
    return frame;
}

inline bool has_text(const dstd::Error& error, dstd::StringView text) {
    INFO(error.message());
    const bool is_there =
        dstd::StringView(error.message()).find(text) != dstd::StringView::npos;
    CHECK(is_there);
    return is_there;
}

/// Whether `result` is an error of `condition` that says `text`.
template <class T>
void check_error(const dstd::Result<T>& result, dstd::Condition condition,
                 dstd::StringView text) {
    REQUIRE(!result.has_value());
    CHECK(result.error().is(condition));
    has_text(result.error(), text);
}

inline DataFrame one(dstd::StringView name, Series column) {
    DataFrame out;
    out.names = {dstd::SharedString(name)};
    out.columns.push_back(std::move(column));
    return out;
}

inline Series numbers_column(dstd::Vector<std::int64_t> values) {
    return Series::flat_i64(values.data(),
                            static_cast<std::int64_t>(values.size()));
}

inline Series texts_column(dstd::Vector<dstd::String> values) {
    return Series::strings(dstd::Span<const dstd::String>(values));
}

inline Series nulls_of(const DataType& type, std::int64_t rows) {
    Random random(1);
    return make_frame(random, {type}, rows, 100, Shape::Mixed)
        .columns[0]
        .share();
}

}  // namespace dftracer::utils::artifact::test_files

#endif  // DFTRACER_UTILS_TESTS_ARTIFACT_PARTITIONS_H
