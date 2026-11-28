// SPDX-License-Identifier: MIT
// A process-lifetime, name-keyed registry of file formats and sinks, mirroring
// the provider registry in provider_registry.cpp, and the two C entry points
// that read it: dftu_lazyframe_scan_file and dftu_format_unregister.

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/cached_state.h>
#include <dftracer/utils/dataframe/internal/file_format_registry.h>
#include <dftracer/utils/dataframe/internal/lazyframe_handle.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/singleton.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/line.h>
#include <dftracer/utils/json/value.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <utility>

namespace dftracer::utils::dataframe {
namespace {

/// How many leading bytes of a file a format sees when it is probed.
constexpr std::size_t PROBE_HEAD_BYTES = 4096;

/// The leading PROBE_HEAD_BYTES of `path`, shorter when the file is.
dstd::Result<dstd::Vector<std::uint8_t>> read_head(dstd::PathView path) {
    auto opened = dstd::File::open(path, {});
    if (!opened)
        return common::make_error<"file format probe: cannot open '{}': {}">(
            common::ErrorCode::Io, path.str(), opened.error().message());
    dstd::Vector<std::uint8_t> head(PROBE_HEAD_BYTES);
    auto read =
        opened->read_at(0, dstd::Span<std::uint8_t>(head.data(), head.size()));
    if (!read)
        return common::make_error<"file format probe: cannot read '{}': {}">(
            common::ErrorCode::Io, path.str(), read.error().message());
    head.resize(*read);
    return head;
}

int clamped_score(int score) {
    if (score < 0) return 0;
    if (score > 100) return 100;
    return score;
}

// Registers `factory` under its own name; `kind` and `noun` word the errors.
template <class Factory>
dstd::Result<void> register_factory(dstd::StringView kind,
                                    dstd::StringView noun,
                                    dstd::SharedPtr<Factory> factory) {
    if (!factory)
        return common::make_error<"{} register: the {} must be set">(
            common::ErrorCode::InvalidArgument, kind, noun);
    const dstd::StringView name = factory->name();
    if (name.empty())
        return common::make_error<"{} register: the name must be set">(
            common::ErrorCode::InvalidArgument, kind);
    if (!NameRegistry<Factory>::add(name, std::move(factory)))
        return common::make_error<"{} '{}' is already registered">(
            common::ErrorCode::InvalidArgument, kind, name);
    return {};
}

}  // namespace

dstd::Result<void> register_file_format(
    dstd::SharedPtr<FileFormatFactory> format) {
    return register_factory("file format", "format", std::move(format));
}

bool unregister_file_format(dstd::StringView name) {
    return NameRegistry<FileFormatFactory>::remove(name);
}

dstd::SharedPtr<FileFormatFactory> find_file_format(dstd::StringView name) {
    return NameRegistry<FileFormatFactory>::find(name);
}

dstd::Result<void> register_sink(dstd::SharedPtr<SinkFactory> sink) {
    return register_factory("sink", "sink", std::move(sink));
}

bool unregister_sink(dstd::StringView name) {
    return NameRegistry<SinkFactory>::remove(name);
}

dstd::SharedPtr<SinkFactory> find_sink(dstd::StringView name) {
    return NameRegistry<SinkFactory>::find(name);
}

dstd::Vector<dstd::String> registered_sink_names() {
    dstd::Vector<dstd::String> names = NameRegistry<SinkFactory>::names();
    std::sort(names.begin(), names.end());
    return names;
}

bool has_file_formats() {
    return !NameRegistry<FileFormatFactory>::names().empty();
}

namespace {

/// How well the built-in reader matches `head`: see @ref claim_reader.
int builtin_score(dstd::Span<const std::uint8_t> head) {
    constexpr int CLAIM = 50;
    constexpr int EMPTY = 10;
    if (head.size() >= 2 && head[0] == 0x1f && head[1] == 0x8b) return CLAIM;
    const char* text = reinterpret_cast<const char*>(head.data());
    std::size_t size = head.size();
    // A head cut at the limit ends in the middle of a line.
    if (size == PROBE_HEAD_BYTES) {
        const dstd::StringView whole(text, size);
        const std::size_t last = whole.rfind('\n');
        if (last == dstd::StringView::npos) return 0;
        size = last + 1;
    }
    constexpr std::size_t PROBED_LINES = 8;
    json::Document document;
    std::size_t seen = 0;
    std::size_t begin = 0;
    while (begin < size && seen < PROBED_LINES) {
        const dstd::StringView rest(text + begin, size - begin);
        std::size_t end = rest.find('\n');
        const dstd::StringView line =
            end == dstd::StringView::npos ? rest : rest.substr(0, end);
        begin += end == dstd::StringView::npos ? rest.size() : end + 1;
        dstd::StringView trimmed;
        if (!json::trim_and_validate_with_comma(line, trimmed)) continue;
        auto parsed = document.parse(trimmed);
        if (!parsed || parsed->type() != json::Value::Type::Object) return 0;
        ++seen;
    }
    return seen > 0 ? CLAIM : EMPTY;
}

struct TraceHook {
    std::mutex mutex;
    TraceOpen open = nullptr;
};

TraceHook& trace_hook() { return dstd::Singleton<TraceHook>::get(); }

}  // namespace

dstd::Vector<dstd::String> reader_names() {
    dstd::Vector<dstd::String> names = NameRegistry<FileFormatFactory>::names();
    names.push_back(dstd::String(BUILTIN_READER));
    std::sort(names.begin(), names.end());
    return names;
}

dstd::Result<Reader> claim_reader(dstd::PathView path,
                                  dstd::StringView forced) {
    if (!forced.empty()) {
        if (forced == BUILTIN_READER) return Reader{dstd::String(forced), {}};
        if (auto plugin = find_file_format(forced))
            return Reader{dstd::String(forced), std::move(plugin)};
        dstd::String known;
        dstd::fmt_append_join<", ">(known, reader_names());
        return common::make_error<"unknown format '{}'; known formats: {}">(
            common::ErrorCode::InvalidArgument, forced, known);
    }
    // A snapshot, so the plugins' probe() runs without the registry lock.
    const auto candidates = NameRegistry<FileFormatFactory>::snapshot();
    auto head = read_head(path);
    if (!head) return head.error();

    Reader best;
    dstd::String rival;
    int best_score = builtin_score(
        dstd::Span<const std::uint8_t>(head->data(), head->size()));
    if (best_score > 0) best.name = BUILTIN_READER;
    for (const dstd::SharedPtr<FileFormatFactory>& candidate : candidates) {
        const int score =
            clamped_score(candidate->probe(head->data(), head->size(), path));
        if (score > best_score) {
            best = Reader{dstd::String(candidate->name()), candidate};
            rival.clear();
            best_score = score;
        } else if (score == best_score && score > 0) {
            rival = candidate->name();
        }
    }
    if (best_score == 0)
        return common::make_error<"no format claims {}">(
            common::ErrorCode::NotFound, path.str());
    if (!rival.empty())
        return common::make_error<"file formats '{}' and '{}' both claim {}">(
            common::ErrorCode::InvalidArgument, best.name, rival, path.str());
    return best;
}

dstd::Result<Reader> claim_trace_reader(dstd::PathView path,
                                        dstd::StringView forced) {
    if (forced.empty() && !has_file_formats())
        return Reader{dstd::String(BUILTIN_READER), {}};
    return claim_reader(path, forced);
}

void set_trace_open(TraceOpen open) {
    TraceHook& hook = trace_hook();
    std::lock_guard<std::mutex> lock(hook.mutex);
    hook.open = open;
}

TraceOpen trace_open() {
    TraceHook& hook = trace_hook();
    std::lock_guard<std::mutex> lock(hook.mutex);
    return hook.open;
}

}  // namespace dftracer::utils::dataframe

int dftu_format_unregister(const char* name) {
    if (!name) return 1;
    return dftracer::utils::dataframe::unregister_file_format(name) ? 0 : 1;
}

int dftu_lazyframe_scan_file(const char* path, const char* index_dir,
                             std::size_t index_dir_len, dftu_lazyframe** out) {
    if (!path || !out || (!index_dir && index_dir_len != 0)) return 1;
    using dftracer::utils::dstd::PathView;
    using dftracer::utils::dstd::StringView;
    const PathView dir(index_dir ? StringView(index_dir, index_dir_len)
                                 : StringView());
    *out = dftracer::utils::dataframe::lazyframe_handle_wrap(
        dftracer::utils::dataframe::LazyFrame::scan_file(
            PathView(StringView(path)), dir));
    return 0;
}
