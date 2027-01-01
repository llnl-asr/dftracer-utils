// SPDX-License-Identifier: MIT
// Benchmark: one table of trace events as a `.dfa` artifact, as a dftu.table
// file (gzip JSON lines) and as an Arrow IPC file with zstd.
//
// Every format gets the same frame of 11 columns, made from a fixed seed: ids
// with no order, names of few values, rising times and small numbers.
//
// Cases:
//   write   the whole frame to a new file, with the syncs that the format does
//   read    every column and row back into memory
//   column  one integer column of all rows
//   search  the rows with one text id, each of which is there once
//   verify  a check of the whole artifact; the other formats have none
//
// The table has the median wall time and the bytes that the case read or wrote.
// An Arrow file is mapped, so its reads are not counted. Files stay in the page
// cache: the times are those of the work and not of the disk. The artifact is
// opened as a trusted file, as the search is the case that needs it.
// The artifact and the dftu.table code run on all cores. Our Arrow code gives
// one core to each file, so its times say nothing about the Arrow format.
//
//   artifact_bench [--rows N] [--smoke] [--reps R] [--case NAME]
//   (--rows comes first; --smoke: a small table, one repetition, every result
//   checked)

#include <bench_cases.h>
#include <bench_columns.h>
#include <bench_ok.h>
#include <bench_stats.h>
#include <dftracer/utils/arrow/ipc.h>
#include <dftracer/utils/artifact/artifact.h>
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/common/versions.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/table/table_codec.h>
#include <dftracer/utils/trace/table/table_source.h>
#include <unistd.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <utility>

using namespace dftracer::utils;

namespace {

using dataframe::DataFrame;
using dataframe::LazyFrame;
using dataframe::Series;
using dftu::bench::add_column;
using dftu::bench::ok;

constexpr std::int64_t FULL_ROWS = 1'000'000;
constexpr std::int64_t SMOKE_ROWS = 40'000;

DataFrame events(std::int64_t rows) {
    std::mt19937_64 random(42);
    const auto number = [&](dstd::StringView name, auto value, DataFrame& to) {
        const auto v = dftu::bench::column_values<std::int64_t>(rows, value);
        add_column(to, name, Series::flat_i64(v.data(), rows));
    };
    const auto text = [&](dstd::StringView name, auto value, DataFrame& to) {
        add_column(to, name,
                   Series::strings(
                       dftu::bench::column_values<dstd::String>(rows, value)));
    };
    const auto below = [&](std::uint64_t n) {
        return static_cast<std::int64_t>(random() % n);
    };
    DataFrame out;
    text(
        "id", [&](std::int64_t) { return dstd::fmt<"{:016x}">(random()); },
        out);
    text(
        "name", [&](std::int64_t) { return dstd::fmt<"call_{}">(below(24)); },
        out);
    text(
        "cat",
        [&](std::int64_t) {
            return dstd::String(below(3) == 0 ? "STDIO" : "POSIX");
        },
        out);
    text(
        "file",
        [&](std::int64_t) {
            return dstd::fmt<"/p/lustre/data/train/shard_{}.npz">(below(2000));
        },
        out);
    number("pid", [&](std::int64_t i) { return 4000 + i / 100'000; }, out);
    number("tid", [&](std::int64_t) { return 9000 + below(16); }, out);
    std::int64_t now = 1'700'000'000'000'000;
    number("ts", [&](std::int64_t) { return now += below(40); }, out);
    number("dur", [&](std::int64_t) { return 1 + below(5000); }, out);
    number("size", [&](std::int64_t) { return below(8) * 65'536; }, out);
    number("offset", [&](std::int64_t i) { return i % 1000 * 65'536; }, out);
    number("epoch", [&](std::int64_t i) { return i / 200'000; }, out);
    return out;
}

DataFrame run(const LazyFrame& plan) {
    return ok(default_runtime().block_on(plan.collect()));
}

struct Format {
    const char* name;
    dstd::Path path;
    void (*write)(const DataFrame&, const dstd::Path&);
    LazyFrame (*scan)(const dstd::Path&);
};

void write_artifact(const DataFrame& frame, const dstd::Path& path) {
    auto writer = ok(artifact::Writer::open(path));
    ok(writer.add_table("events", frame));
    ok(writer.commit());
}

LazyFrame scan_artifact(const dstd::Path& path) {
    return ok(
        ok(artifact::File::open(path, {.is_trusted = true})).table("events"));
}

void write_json(const DataFrame& frame, const dstd::Path& path) {
    dstd::String fields;
    for (std::size_t i = 0; i < frame.columns.size(); ++i)
        dstd::fmt_append<R"({}{"name":"{}","dtype":"{}"})">(
            fields, i == 0 ? "" : ",", frame.names[i],
            frame.columns[i].type() == dataframe::TypeId::Int64 ? "int64"
                                                                : "object");
    ok(trace::table::write_table(
        frame, path,
        dstd::fmt<
            R"({"format":"dftu.table","format_version":"{}","table":"events","nrows":{},"index":[],"index_names":[],"fields":[{}],"meta":{"by":"bench"}})">(
            DFTRACER_UTILS_TABLE_FORMAT_VERSION_STRING, frame.num_rows(),
            fields)));
}

LazyFrame scan_json(const dstd::Path& path) {
    const trace::table::TableInput input{path, {}};
    auto source = ok(trace::table::open_table_inputs({&input, 1}));
    return LazyFrame::scan(std::move(*source));
}

void write_arrow(const DataFrame& frame, const dstd::Path& path) {
    auto writer = ok(
        arrow::Writer::open(path, {.compression = arrow::Compression::Zstd}));
    // One record batch for as many rows as a part of an artifact has.
    constexpr std::int64_t BATCH_ROWS = 16'384;
    for (std::int64_t at = 0; at < frame.num_rows(); at += BATCH_ROWS)
        ok(writer.write(frame.slice(at, BATCH_ROWS)));
    ok(writer.finish());
}

LazyFrame scan_arrow(const dstd::Path& path) {
    return ok(arrow::scan_ipc({&path, 1}));
}

struct Measure {
    double ms = 0;
    dstd::Optional<std::uint64_t> bytes;
    dstd::Optional<std::uint64_t> calls;
};

struct Case {
    const char* name;
};

class Bench {
   public:
    Bench(std::int64_t rows, dstd::PathView dir)
        : frame_(events(rows)),
          formats_{{{"artifact", dstd::Path(dir) / "events.dfa", write_artifact,
                     scan_artifact},
                    {"json gzip", dstd::Path(dir) / "events.pfw.gz", write_json,
                     scan_json},
                    {"arrow zstd", dstd::Path(dir) / "events.arrow",
                     write_arrow, scan_arrow}}} {
        for (const Format& f : formats_) f.write(frame_, f.path);
        id_ = frame_.columns[0].string_at(rows / 3 * 2);
    }

    /// Runs @p name for every format. False when a result is wrong.
    bool run_case(dstd::StringView name, int reps) const {
        bool is_right = true;
        for (const Format& f : formats_) {
            if (name == "verify" && f.scan != scan_artifact) continue;
            dstd::Vector<double> times;
            Measure last;
            for (int r = 0; r < reps; ++r) {
                last = measure(name, f, is_right);
                times.push_back(last.ms);
            }
            const auto stats = dftu::bench::summarize(std::move(times));
            const auto count = [](const dstd::Optional<std::uint64_t>& n) {
                return n ? dstd::fmt<"{}">(*n) : dstd::String("mapped");
            };
            std::printf("%-7.*s %-11s %10.2f %7.1f%% %13s %9s\n",
                        static_cast<int>(name.size()), name.data(), f.name,
                        stats.median, stats.spread_pct,
                        count(last.bytes).c_str(),
                        last.calls ? count(last.calls).c_str() : "-");
        }
        return is_right;
    }

   private:
    std::uint64_t file_bytes(const Format& f) const {
        return ok(dstd::fs::file_size(f.path));
    }

    Measure measure(dstd::StringView name, const Format& f,
                    bool& is_right) const {
        const bool is_artifact = f.scan == scan_artifact;
        const bool is_arrow = f.scan == scan_arrow;
        if (name == "write") ok(dstd::fs::remove(f.path));
        const auto before = artifact::detail::io_counters();
        Measure out;
        DataFrame got;
        out.ms = 1e3 * dftu::bench::seconds([&] {
                     if (name == "write")
                         f.write(frame_, f.path);
                     else if (name == "read")
                         got = run(f.scan(f.path));
                     else if (name == "column")
                         got = run(f.scan(f.path).select({"dur"}));
                     else if (name == "verify")
                         is_right =
                             ok(artifact::verify(f.path)).is_ok() && is_right;
                     else
                         got = run(f.scan(f.path).filter(dataframe::expr_cmp(
                             dataframe::CmpOp::Eq, dataframe::expr_col(0),
                             dataframe::str(id_))));
                 });
        const auto after = artifact::detail::io_counters();
        if (name == "write") {
            out.bytes = is_artifact ? after.bytes_written - before.bytes_written
                                    : file_bytes(f);
            if (is_artifact) out.calls = after.writes - before.writes;
            return out;
        }
        if (is_artifact) {
            out.bytes = after.bytes_read - before.bytes_read;
            out.calls = after.reads - before.reads;
        } else if (!is_arrow) {
            // A gzip member can only be read as a whole.
            out.bytes = file_bytes(f);
        }
        if (name == "verify") return out;
        const std::int64_t rows = name == "search" ? 1 : frame_.num_rows();
        const std::size_t columns =
            name == "column" ? 1 : frame_.columns.size();
        const std::int64_t row = name == "search" ? 0 : rows / 3 * 2;
        const Series first = got.columns[0].materialize();
        const bool is_same =
            got.num_rows() == rows && got.columns.size() == columns &&
            (name == "column" ? first.data<std::int64_t>()[row] ==
                                    frame_.columns[7].data<std::int64_t>()[row]
                              : first.string_at(row) == id_);
        if (!is_same) {
            std::fprintf(stderr, "wrong result: %.*s of %s\n",
                         static_cast<int>(name.size()), name.data(), f.name);
            is_right = false;
        }
        return out;
    }

    DataFrame frame_;
    dstd::Vector<Format> formats_;
    dstd::String id_;
};

int run_all(dstd::Span<const Case> cases, const dftu::bench::CaseArgs& args,
            std::int64_t full_rows) {
    const dstd::Path dir =
        dstd::fs::temp_directory() / dstd::fmt<"artifact_bench.{}">(::getpid());
    ok(dstd::fs::create_directories(dir));
    bool is_right = true;
    {
        const std::int64_t rows = args.smoke ? SMOKE_ROWS : full_rows;
        const Bench bench(rows, dir);
        std::printf("%lld rows, 11 columns, %d repetitions\n",
                    static_cast<long long>(rows), args.reps);
        std::printf("%-7s %-11s %10s %8s %13s %9s\n", "case", "format", "ms",
                    "spread", "bytes", "calls");
        for (const Case& c : cases)
            is_right = bench.run_case(c.name, args.reps) && is_right;
    }
    ok(dstd::fs::remove_all(dir));
    return is_right ? 0 : 1;
}

}  // namespace

int main(int argc, char** argv) {
    dstd::Vector<Case> cases;
    for (const char* name : {"write", "read", "column", "search", "verify"})
        cases.push_back({name});
    std::int64_t rows = FULL_ROWS;
    if (argc > 2 && dstd::StringView(argv[1]) == "--rows") {
        rows = std::max(1LL, std::atoll(argv[2]));
        argv[2] = argv[0];
        argc -= 2;
        argv += 2;
    }
    return dftu::bench::case_main(
        argc, argv, "artifact_bench", std::move(cases),
        [&](dstd::Span<const Case> picked, const dftu::bench::CaseArgs& args) {
            return run_all(picked, args, rows);
        });
}
