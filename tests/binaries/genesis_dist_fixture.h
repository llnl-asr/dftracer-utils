// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_BINARIES_GENESIS_DIST_FIXTURE_H
#define DFTRACER_UTILS_TESTS_BINARIES_GENESIS_DIST_FIXTURE_H

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <testing_utilities.h>
#include <zlib.h>

namespace dftu_utils_test {

inline dftracer::utils::dstd::String genesis_gen_dist_binary() {
    static const dftracer::utils::dstd::String path = find_binary_by_name(
        "DFTRACER_UTILS_GENESIS_GEN_DIST_PATH", "dftracer_genesis_gen_dist");
    return path;
}

/// One event line of a run trace.
inline dftracer::utils::dstd::String genesis_call(
    int pid, dftracer::utils::dstd::StringView name, int ts, int dur,
    dftracer::utils::dstd::StringView cat = "CPP_APP") {
    TextOut o;
    o << R"({"name":")" << name << R"(","cat":")" << cat << R"(","pid":)" << pid
      << R"(,"tid":)" << pid << R"(,"ts":)" << ts << R"(,"dur":)" << dur
      << R"(,"ph":1,"args":{"hhash":"h1"}})"
      << "\n";
    return o.str();
}

/// The folder of one matrix-layout run under `root`, with its summary.json
/// and an empty compacted folder. A caller that needs the folder checks it.
inline dftracer::utils::dstd::Path genesis_run_dir(
    const dftracer::utils::dstd::Path& root,
    dftracer::utils::dstd::StringView input, int ppn = 1) {
    const dftracer::utils::dstd::Path dir =
        root / "app" / "sys" / input / "nodes_1" /
        ("ppn_" + dftracer::utils::dstd::to_string(ppn));
    dftracer::utils::dstd::fs::create_directories(dir / "compacted").discard();
    FileOut(dir / "summary.json")
        << R"({"ok":true,"app":"app","system":"sys","input":")" << input
        << R"(","nodes":1,"ppn":)" << ppn << R"(,"sets":["set1"]})";
    return dir;
}

/// Writes `text` as the one set of the run in `dir`; returns its path.
inline dftracer::utils::dstd::Path write_genesis_set(
    const dftracer::utils::dstd::Path& dir,
    dftracer::utils::dstd::StringView text) {
    const dftracer::utils::dstd::Path set = dir / "compacted" / "set1.pfw.gz";
    write_gz_trace(dftracer::utils::dstd::String(set.str()), text);
    return set;
}

/// The non-empty lines of a gzip file.
inline dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> gz_lines(
    dftracer::utils::dstd::CStringView path) {
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> out;
    gzFile f = gzopen(path.c_str(), "rb");
    REQUIRE(f != nullptr);
    dftracer::utils::dstd::String text;
    char buf[65536];
    int n = 0;
    while ((n = gzread(f, buf, sizeof(buf))) > 0) text.append(buf, n);
    gzclose(f);
    LineStream in(text);
    dftracer::utils::dstd::String l;
    while (in.next(l))
        if (!l.empty()) out.push_back(l);
    return out;
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_BINARIES_GENESIS_DIST_FIXTURE_H
