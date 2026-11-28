// SPDX-License-Identifier: MIT
// The parts of the C++ SDK test formats whose file is a magic line and then one
// integer per line, in the column "id".
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_SDK_ID_ROWS_H
#define DFTRACER_UTILS_TESTS_PLUGINS_SDK_ID_ROWS_H

#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/plugin.h>
#include <dftracer/utils/plugins/plugin/file_format.h>

#include <cstddef>
#include <cstdint>
#include <utility>

namespace dftracer::utils::sdk_id_rows {

// One frame of `ids`; `format`, a literal, names the plugin in an error.
class IdCursor : public plugins::FormatCursor {
   public:
    IdCursor(dstd::Vector<std::int64_t> ids, dstd::StringView format)
        : ids_(std::move(ids)), format_(format) {}

    dstd::Result<dstd::Optional<plugins::OwnedDataFrame>> next(
        std::int64_t) override {
        if (done_) return dstd::Optional<plugins::OwnedDataFrame>();
        done_ = true;
        plugins::FrameBuilder builder;
        builder.add("id", plugins::Column::from_int64(std::move(ids_)));
        auto built = builder.build();
        if (!built)
            return dstd::Unexpected(plugins::invalid_argument(
                dstd::fmt<"{}: cannot build a frame">(format_)));
        return dstd::Optional<plugins::OwnedDataFrame>(std::move(*built));
    }

   private:
    dstd::Vector<std::int64_t> ids_;
    dstd::StringView format_;
    bool done_ = false;
};

// The rows after the 5 byte magic line of the file at `path`. `offsets`, when
// not null, gets the byte offset of each row, or of the end when there is none.
inline dstd::Result<dstd::Vector<std::int64_t>> read_ids(
    dstd::StringView path, dstd::StringView format,
    dstd::Vector<std::uint64_t>* offsets = nullptr) {
    auto text = dstd::fs::read_file(dstd::PathView(path));
    if (!text)
        return dstd::Unexpected(
            plugins::io_error(dstd::fmt<"{}: cannot read file">(format)));
    const dstd::StringView body(*text);
    dstd::Vector<std::int64_t> ids;
    std::size_t at = 5;
    while (at < body.size()) {
        const std::size_t newline = body.find('\n', at);
        const std::size_t end =
            newline == dstd::StringView::npos ? body.size() : newline;
        const dstd::Optional<std::int64_t> id =
            dstd::from_chars<std::int64_t>(body.substr(at, end - at));
        if (!id)
            return dstd::Unexpected(plugins::invalid_argument(
                dstd::fmt<"{}: a row is not an integer">(format)));
        ids.push_back(*id);
        if (offsets) offsets->push_back(at);
        at = end + 1;
    }
    if (offsets && offsets->empty()) offsets->push_back(at);
    return ids;
}

// A format that claims a file by its first line.
class MagicFormat : public plugins::FileFormat {
   public:
    explicit MagicFormat(dstd::StringView magic) : magic_(magic) {}

    std::int32_t probe(dstd::ByteView head, dstd::CStringView) override {
        const dstd::StringView text(reinterpret_cast<const char*>(head.data()),
                                    head.size());
        return text.starts_with(magic_) ? 90 : 0;
    }

   private:
    dstd::StringView magic_;  // a literal
};

}  // namespace dftracer::utils::sdk_id_rows

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_SDK_ID_ROWS_H
