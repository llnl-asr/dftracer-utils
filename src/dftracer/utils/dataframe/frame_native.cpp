// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/internal/byte_writer.h>
#include <dftracer/utils/dataframe/internal/frame_native.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstring>

namespace dftracer::utils::dataframe {

namespace {

constexpr char MAGIC[4] = {'D', 'F', 'T', 'N'};
constexpr std::uint32_t VERSION = 0;

template <class T>
void put(ByteWriter& out, T v) {
    out.append(&v, sizeof v);
}
void put_name(ByteWriter& out, dstd::StringView name) {
    put<std::uint32_t>(out, static_cast<std::uint32_t>(name.size()));
    out.append(name.data(), name.size());
}

template <class T>
bool take(const std::uint8_t*& p, const std::uint8_t* end, T& v) {
    if (static_cast<std::size_t>(end - p) < sizeof v) return false;
    std::memcpy(&v, p, sizeof v);
    p += sizeof v;
    return true;
}

dstd::Unexpected<dstd::Error> no_frame() {
    return common::make_error<"not a table that to_bytes wrote">(
        common::ErrorCode::Parse);
}

// The error of a part that could not be read: `cause` when it had no room.
dstd::Unexpected<dstd::Error> not_read(const dstd::Error& cause) {
    if (!cause.is(dstd::Condition::OutOfMemory)) return no_frame();
    return dstd::Unexpected(named_refusal("from_bytes", cause));
}

}  // namespace

dstd::Result<dstd::RawBuffer<char>> frame_to_native(const DataFrame& f) {
    const dstd::Span<const dstd::SharedString> index = f.index_names();
    // One block for all of it, so the bytes never move as they grow.
    std::size_t bytes = 64;
    for (std::size_t c = 0; c < f.columns.size(); ++c)
        bytes =
            dstd::bits::add_sat(bytes, 4 + dstd::StringView(f.names[c]).size() +
                                           spill::encoded_bytes(f.columns[c]));
    for (const dstd::SharedString& name : index)
        bytes += 4 + dstd::StringView(name).size();
    ByteWriter out;
    const auto write = [&]() -> dstd::Result<void> {
        DFTRACER_UTILS_TRY_VOID(out.restart(bytes));
        out.append(MAGIC, sizeof MAGIC);
        put<std::uint32_t>(out, VERSION);
        put<std::int64_t>(out, f.num_rows());
        put<std::uint32_t>(out, static_cast<std::uint32_t>(f.columns.size()));
        for (std::size_t c = 0; c < f.columns.size(); ++c) {
            put_name(out, f.names[c]);
            DFTRACER_UTILS_TRY_VOID(spill::put_series(out, f.columns[c]));
        }
        if (index.empty()) return out.state();
        put<std::uint32_t>(out, static_cast<std::uint32_t>(index.size()));
        for (const dstd::SharedString& name : index) put_name(out, name);
        return out.state();
    };
    DFTRACER_UTILS_TRY_VOID(named("to_bytes", write()));
    return std::move(out).take();
}

dstd::Result<DataFrame> frame_from_native(dstd::StringView bytes) {
    if (bytes.size() < sizeof MAGIC ||
        std::memcmp(bytes.data(), MAGIC, sizeof MAGIC) != 0)
        return no_frame();
    const auto* p = reinterpret_cast<const std::uint8_t*>(bytes.data());
    const auto* end = p + bytes.size();
    p += sizeof MAGIC;
    std::uint32_t version = 0;
    std::int64_t rows = 0;
    std::uint32_t columns = 0;
    if (!take(p, end, version) || version != VERSION || !take(p, end, rows) ||
        !take(p, end, columns))
        return no_frame();
    DataFrame f;
    for (std::uint32_t c = 0; c < columns; ++c) {
        std::uint32_t name_bytes = 0;
        if (!take(p, end, name_bytes) ||
            static_cast<std::size_t>(end - p) < name_bytes)
            return no_frame();
        f.names.emplace_back(
            dstd::StringView{reinterpret_cast<const char*>(p), name_bytes});
        p += name_bytes;
        auto column = spill::get_series(p, end);
        if (!column) return not_read(column.error());
        f.columns.push_back(std::move(*column));
        if (f.columns.back().length() != rows) return no_frame();
    }
    if (p == end) return f;
    std::uint32_t index_count = 0;
    if (!take(p, end, index_count) || index_count == 0) return no_frame();
    dstd::Vector<dstd::StringView> index;
    for (std::uint32_t i = 0; i < index_count; ++i) {
        std::uint32_t name_bytes = 0;
        if (!take(p, end, name_bytes) ||
            static_cast<std::size_t>(end - p) < name_bytes)
            return no_frame();
        index.emplace_back(reinterpret_cast<const char*>(p), name_bytes);
        p += name_bytes;
    }
    if (p != end) return no_frame();
    auto indexed = f.with_index(index);
    if (!indexed) return not_read(indexed.error());
    return indexed;
}

}  // namespace dftracer::utils::dataframe
