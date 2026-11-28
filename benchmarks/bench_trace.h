// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_BENCHMARKS_BENCH_TRACE_H
#define DFTRACER_UTILS_BENCHMARKS_BENCH_TRACE_H

#include <bench_ok.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <random>

// Generated trace files for the benches.
namespace dftu::bench {

/// Writes a .gz file as members of about 1 MiB of lines each.
class GzMembers {
   public:
    /// Creates `path`, or empties it.
    explicit GzMembers(dftracer::utils::dstd::StringView path) : path_(path) {
        require_ok(dftracer::utils::dstd::fs::write_file(path_, {}),
                   "write_file");
    }

    /// The text of the next member. Append whole lines, then call end_line().
    dftracer::utils::dstd::String& chunk() { return chunk_; }

    void end_line() {
        if (chunk_.size() > (1u << 20)) flush();
    }

    /// Appends the text so far as one member.
    void flush() {
        if (chunk_.empty()) return;
        auto m = comp_.compress_member(
            reinterpret_cast<const std::uint8_t*>(chunk_.data()),
            chunk_.size());
        if (!m) {
            std::fprintf(stderr, "compress failed\n");
            std::exit(1);
        }
        require_ok(dftracer::utils::dstd::fs::append_file(
                       path_, dftracer::utils::dstd::StringView(
                                  reinterpret_cast<const char*>(m->data()),
                                  m->size())),
                   "append_file");
        chunk_.clear();
    }

   private:
    dftracer::utils::dstd::String path_;
    dftracer::utils::dstd::String chunk_;
    dftracer::utils::fileio::compress::GzipMemberCompressor comp_{6};
};

/// POSIX/STDIO reads and writes across pids with a string and a numeric arg.
inline void write_posix_trace(dftracer::utils::dstd::StringView gz,
                              std::int64_t events, std::uint64_t seed) {
    using dftracer::utils::dstd::to_string;
    GzMembers out(gz);
    const char* names[] = {"read", "write", "open", "close", "fread", "fwrite"};
    const char* cats[] = {"POSIX", "POSIX", "POSIX", "POSIX", "STDIO", "STDIO"};
    std::mt19937_64 rng(seed);
    dftracer::utils::dstd::String& chunk = out.chunk();
    for (std::int64_t i = 0; i < events; ++i) {
        const std::size_t k = rng() % 6;
        chunk += R"({"ph":1,"name":")";
        chunk += names[k];
        chunk += R"(","cat":")";
        chunk += cats[k];
        chunk += R"(","pid":)" + to_string(rng() % 16);
        chunk += R"(,"tid":)" + to_string(rng() % 4);
        chunk += R"(,"ts":)" + to_string(1000 + i * 10);
        chunk += R"(,"dur":)" + to_string(1 + rng() % 500);
        chunk += R"(,"args":{"fname":"/data/f)" + to_string(rng() % 64);
        chunk += R"(","size":)" + to_string(rng() % 65536) + "}}\n";
        out.end_line();
    }
    out.flush();
}

/// The lines of a small POSIX trace with four names, pids and ten-unit steps.
inline dftracer::utils::dstd::String smoke_trace_text(std::int64_t lines) {
    using dftracer::utils::dstd::to_string;
    static const char* const NAMES[] = {"read", "write", "open", "close"};
    dftracer::utils::dstd::String out;
    for (std::int64_t i = 0; i < lines; ++i) {
        out += R"({"ph":1,"name":")";
        out += NAMES[i % 4];
        out += R"(","cat":"POSIX","pid":)" + to_string(i % 4);
        out += R"(,"tid":1,"ts":)" + to_string(1000 + i * 10);
        out += R"(,"dur":)" + to_string(1 + i % 50);
        out += R"(,"args":{"fname":"/data/f)" + to_string(i % 8) + "\"}}\n";
    }
    return out;
}

}  // namespace dftu::bench

#endif  // DFTRACER_UTILS_BENCHMARKS_BENCH_TRACE_H
