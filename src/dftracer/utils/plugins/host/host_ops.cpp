// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_compressor_utility.h>
#include <dftracer/utils/fileio/file_decompressor_utility.h>
#include <dftracer/utils/plugins/host/host_ops.h>
#include <dftracer/utils/runtime/fs/fs.h>
#include <dftracer/utils/runtime/runtime.h>

#include <cstdint>
#include <mutex>
#include <utility>

namespace dftracer::utils::plugins::host {
namespace {

using dataframe::Series;

dstd::String to_string(const char* p, std::int32_t n) {
    return (p && n > 0) ? dstd::String(p, static_cast<std::size_t>(n))
                        : dstd::String();
}

dstd::Path to_path(const char* p, std::int32_t n) {
    return (p && n > 0)
               ? dstd::Path(dstd::StringView(p, static_cast<std::size_t>(n)))
               : dstd::Path();
}

// The utilities are coroutines; a registry op is synchronous. Drive one to
// completion on the default runtime, reporting an error result as failure at
// the C ABI seam a plugin calls across.
template <class Fn>
bool run_sync(const char* name, Fn body) {
    return default_runtime()
        .block_on(coro::named(name, coro::with_scope(std::move(body))))
        .has_value();
}

dftu_series* paths_column(dstd::Span<const dstd::Path> paths) {
    dstd::Vector<dstd::StringView> views;
    views.reserve(paths.size());
    for (const dstd::Path& path : paths) views.emplace_back(path.str());
    return Series::strings(views).release();
}

// `body(scope, paths)` collects the listing a scan op returns as a column.
template <class Fn>
dftu_series* run_paths(const char* name, Fn body) {
    dstd::Vector<dstd::Path> paths;
    if (!run_sync(name,
                  [&](coro::Scope& scope) { return body(scope, paths); })) {
        return nullptr;
    }
    return paths_column(paths);
}

dftu_series* scan_dir(const char* root, std::int32_t root_size) {
    const dstd::Path dir = to_path(root, root_size);
    return run_paths("dftu.fs.scan_dir",
                     [&](coro::Scope&, dstd::Vector<dstd::Path>& paths)
                         -> coro::CoroTask<dstd::Result<void>> {
                         auto listing_task = runtime::fs::list_dir(dir);
                         auto listing = co_await std::move(listing_task);
                         if (!listing) co_return listing.error();
                         for (auto& entry : *listing)
                             paths.push_back(std::move(entry.path));
                         co_return dstd::Result<void>{};
                     });
}

dftu_series* scan_dir_pattern(const char* root, std::int32_t root_size,
                              const char* pattern, std::int32_t pattern_size) {
    const dstd::Path dir = to_path(root, root_size);
    runtime::fs::FindOptions options;
    options.recursive = false;
    options.with_stat = false;
    dstd::String name = to_string(pattern, pattern_size);
    if (!name.empty()) {
        if (name.front() == '.') name.insert(0, 1, '*');
        options.patterns.push_back(std::move(name));
    }
    return run_paths("dftu.fs.scan_dir_pattern",
                     [&](coro::Scope& scope, dstd::Vector<dstd::Path>& paths)
                         -> coro::CoroTask<dstd::Result<void>> {
                         auto found_task =
                             runtime::fs::find_all(scope, dir, options);
                         auto found = co_await std::move(found_task);
                         if (!found) co_return found.error();
                         for (auto& file : *found)
                             paths.push_back(std::move(file.path));
                         co_return dstd::Result<void>{};
                     });
}

// Runs the codec utility `Utility` on `input`; 1 when it succeeded.
template <class Utility, class Input>
std::int32_t run_codec(const char* name, Input& input) {
    bool ok = false;
    if (!run_sync(name,
                  [&](coro::Scope&) -> coro::CoroTask<dstd::Result<void>> {
                      Utility utility;
                      auto run = utility(input);
                      auto result = co_await std::move(run);
                      ok = result.has_value();
                      co_return dstd::Result<void>{};
                  })) {
        return 0;
    }
    return ok ? 1 : 0;
}

std::int32_t compress(const char* in, std::int32_t in_size, const char* out,
                      std::int32_t out_size) {
    fileio::FileCompressionUtilityInput input =
        fileio::FileCompressionUtilityInput::from_file(to_path(in, in_size))
            .with_output(to_path(out, out_size));
    return run_codec<fileio::FileCompressorUtility>("dftu.file.compress",
                                                    input);
}

std::int32_t decompress(const char* in, std::int32_t in_size, const char* out,
                        std::int32_t out_size) {
    fileio::FileDecompressionUtilityInput input =
        fileio::FileDecompressionUtilityInput::from_file(to_path(in, in_size))
            .with_output(to_path(out, out_size));
    return run_codec<fileio::FileDecompressorUtility>("dftu.file.decompress",
                                                      input);
}

dftu_series* line_filter(const dftu_series* lines, const char* needle,
                         std::int32_t needle_size) {
    dftu_series* mask = dftu_series_str_contains(lines, needle, needle_size);
    if (!mask) return nullptr;
    dftu_series* selected = dftu_series_filter(lines, mask);
    dftu_series_free(mask);
    if (!selected) return nullptr;
    // filter yields a SELECTION view over `lines`; hand back a FLAT column so
    // the caller holds the kept lines outright, as the async original did.
    dftu_series* kept = dftu_series_materialize(selected);
    dftu_series_free(selected);
    return kept;
}

// Each op materializes what its async original streamed: a scan collects the
// whole listing, line_filter the whole kept column. That is bounded by the
// directory / input column, unlike a whole-file read, which is why there is no
// dftu.file.read here.
const dftu_op_desc HOST_OPS[] = {
    {"dftu.fs.scan_dir", DFTU_OP_SIG(SERIES, STR, NONE, NONE),
     reinterpret_cast<dftu_op_generic_fn>(&scan_dir)},
    {"dftu.fs.scan_dir_pattern", DFTU_OP_SIG(SERIES, STR, STR, NONE),
     reinterpret_cast<dftu_op_generic_fn>(&scan_dir_pattern)},
    {"dftu.file.compress", DFTU_OP_SIG(BOOL, STR, STR, NONE),
     reinterpret_cast<dftu_op_generic_fn>(&compress)},
    {"dftu.file.decompress", DFTU_OP_SIG(BOOL, STR, STR, NONE),
     reinterpret_cast<dftu_op_generic_fn>(&decompress)},
    {"dftu.text.line_filter", DFTU_OP_SIG(SERIES, SERIES, STR, NONE),
     reinterpret_cast<dftu_op_generic_fn>(&line_filter)},
};

}  // namespace

void register_host_ops() {
    static std::once_flag once;
    std::call_once(once, [] {
        for (const dftu_op_desc& op : HOST_OPS) dftu_op_register(&op);
    });
}

namespace {
[[maybe_unused]] const bool REGISTERED = (register_host_ops(), true);
}  // namespace

}  // namespace dftracer::utils::plugins::host

extern "C" void dftu_register_host_ops(void) {
    dftracer::utils::plugins::host::register_host_ops();
}
