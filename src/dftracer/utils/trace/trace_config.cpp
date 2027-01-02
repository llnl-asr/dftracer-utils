// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/scoped_fd.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/json/dom_form.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/json/line.h>
#include <dftracer/utils/trace/event.h>
#include <dftracer/utils/trace/internal/head_lines.h>
#include <dftracer/utils/trace/time_metric_event.h>
#include <dftracer/utils/trace/trace_config.h>
#include <simdjson.h>

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <limits>

namespace dftracer::utils::trace {

namespace {

constexpr std::size_t INITIAL_TAIL = 1u << 20;  // 1 MiB

std::int64_t file_size(std::FILE* f) {
    if (fseeko(f, 0, SEEK_END) != 0) return -1;
    return static_cast<std::int64_t>(ftello(f));
}

std::size_t read_at(std::FILE* f, std::int64_t offset, void* dst,
                    std::size_t n) {
    if (fseeko(f, static_cast<off_t>(offset), SEEK_SET) != 0) return 0;
    return std::fread(dst, 1, n, f);
}

// The last 4 bytes are the final member's uncompressed size; a backward scan
// for the gzip magic finds its start, validated by decompressing to exactly
// that size. Window grows until the member fits or the whole file is scanned.
bool decompress_last_member(std::FILE* in, std::int64_t fsize,
                            dstd::Vector<std::uint8_t>& out) {
    unsigned char isz[4];
    if (read_at(in, fsize - 4, isz, 4) != 4) return false;
    const std::uint32_t isize = static_cast<std::uint32_t>(isz[0]) |
                                (static_cast<std::uint32_t>(isz[1]) << 8) |
                                (static_cast<std::uint32_t>(isz[2]) << 16) |
                                (static_cast<std::uint32_t>(isz[3]) << 24);

    fileio::compress::GzipMemberDecompressor dec;
    for (std::size_t window = INITIAL_TAIL;; window *= 4) {
        const std::size_t winlen =
            std::min<std::size_t>(window, static_cast<std::size_t>(fsize));
        dstd::Vector<unsigned char> buf(winlen);
        if (read_at(in, fsize - static_cast<std::int64_t>(winlen), buf.data(),
                    winlen) != winlen)
            return false;

        for (std::size_t i = winlen >= 3 ? winlen - 3 : 0;; --i) {
            if (buf[i] == 0x1f && buf[i + 1] == 0x8b && buf[i + 2] == 0x08) {
                auto r =
                    dec.decompress_member(buf.data() + i, winlen - i, isize);
                if (r && r->size() == isize) {
                    out = std::move(*r);
                    return true;
                }
            }
            if (i == 0) break;
        }
        if (winlen >= static_cast<std::size_t>(fsize)) return false;
    }
}

// Null for a file that does not open; no descriptor or memory left is an error.
dstd::Result<dstd::ScopedFile> open_trace(dstd::CStringView path) {
    dstd::ScopedFile in(std::fopen(path.c_str(), "rb"));
    if (!in) {
        const auto error = dstd::internal::errno_error(errno, path);
        if (dstd::is_out_of_resources(error)) return error;
    }
    return in;
}

// The views of `ev` hold until the next call on this thread.
bool parse_event(dstd::StringView line, DFTracerEvent& ev) {
    dstd::StringView record;
    if (!json::trim_and_validate_with_comma(line, record)) return false;
    thread_local simdjson::dom::parser parser;
    dstd::String padded(record);
    padded.resize(record.size() + simdjson::SIMDJSON_PADDING);
    auto doc = parser.parse(padded.data(), record.size(), false);
    if (doc.error()) doc = json::parse_refused(parser, record);
    if (doc.error() ||
        !DFTracerEvent::parse(json::JsonValue(doc.value_unsafe()), ev))
        return false;
    settle_fields(ev, doc.get_object().value_unsafe(), record);
    return true;
}

}  // namespace

dstd::Result<TimeMetric> read_time_metric(dstd::PathView trace_path) {
    TimeMetric metric = TimeMetric::Us;
    const auto file = dstd::File::open(trace_path, {});
    if (!file) {
        if (dstd::is_out_of_resources(file.error())) return file.error();
        return metric;
    }
    std::size_t lines = 0;
    auto read = internal::for_each_head_line(
        *file, trace_path.str(),
        [&](dstd::StringView line) {
            DFTracerEvent ev;
            if (parse_event(line, ev) && extract_time_metric(ev, metric))
                return false;
            return ++lines < 256;
        },
        std::numeric_limits<std::size_t>::max());
    if (!read && dstd::is_out_of_resources(read.error())) return read.error();
    return metric;
}

dstd::Optional<TraceConfig> parse_end_event(dstd::StringView line) {
    static constexpr dstd::StringView END_MARK = "\"name\":\"end\"";
    DFTracerEvent ev;
    if (line.find(END_MARK) == dstd::StringView::npos ||
        !parse_event(line, ev) || ev.name != "end")
        return dstd::nullopt;
    return TraceConfig{ev.pid, std::move(ev.args)};
}

dstd::Result<dstd::Vector<TraceConfig>> read_trace_config(
    dstd::CStringView trace_path) {
    dstd::Vector<TraceConfig> out;
    const auto opened = open_trace(trace_path);
    if (!opened) return opened.error();
    const dstd::ScopedFile& in = *opened;
    if (!in) return out;
    const std::int64_t fsize = file_size(in.get());
    if (fsize < 18) return out;  // smaller than an empty gzip member

    dstd::Vector<std::uint8_t> uc;
    if (!decompress_last_member(in.get(), fsize, uc)) return out;

    std::size_t pos = 0;
    while (pos < uc.size()) {
        std::size_t nl = pos;
        while (nl < uc.size() && uc[nl] != '\n') ++nl;
        dstd::StringView line(reinterpret_cast<const char*>(uc.data() + pos),
                              nl - pos);
        if (auto c = parse_end_event(line)) out.push_back(std::move(*c));
        pos = nl + 1;
    }
    return out;
}

}  // namespace dftracer::utils::trace
