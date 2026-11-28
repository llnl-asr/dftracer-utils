// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_BENCHMARKS_BENCH_RECORD_H
#define DFTRACER_UTILS_BENCHMARKS_BENCH_RECORD_H

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstddef>
#include <cstdio>

// A record is a JSON file with one line per case, written by --record and read
// by --check. A Row names its case in `name` and has three static members:
//   print(FILE*, const Row&)  the fields of its line, without the braces
//   parse(line, name, row)    true when the line was read into name and row
//   is_worse(now, base)       prints the comparison, true when now is worse
namespace dftu::bench {

template <class Row>
bool write_record(dftracer::utils::dstd::CStringView path,
                  dftracer::utils::dstd::Span<const Row> rows) {
    std::FILE* f = std::fopen(path.c_str(), "w");
    if (f == nullptr) return false;
    std::fprintf(f, "{\n");
    for (std::size_t i = 0; i < rows.size(); ++i) {
        std::fprintf(f, "  \"%s\": {", rows[i].name.c_str());
        Row::print(f, rows[i]);
        std::fprintf(f, "}%s\n", i + 1 < rows.size() ? "," : "");
    }
    std::fprintf(f, "}\n");
    return std::fclose(f) == 0;
}

template <class Row>
bool read_record(dftracer::utils::dstd::CStringView path,
                 dftracer::utils::dstd::Vector<Row>& rows) {
    std::FILE* f = std::fopen(path.c_str(), "r");
    if (f == nullptr) return false;
    char line[512];
    while (std::fgets(line, sizeof(line), f) != nullptr) {
        char name[128];
        Row r;
        if (Row::parse(line, name, r)) {
            r.name = name;
            rows.push_back(r);
        }
    }
    std::fclose(f);
    return !rows.empty();
}

/// 0 when no case of `now` is worse than the same case of the record.
template <class Row>
int check_record(dftracer::utils::dstd::CStringView path,
                 dftracer::utils::dstd::Span<const Row> now) {
    dftracer::utils::dstd::Vector<Row> base;
    if (!read_record(path, base)) {
        std::fprintf(stderr, "cannot read record: %s\n", path.c_str());
        return 1;
    }
    int worse = 0;
    for (const Row& n : now) {
        for (const Row& b : base) {
            if (b.name != n.name) continue;
            if (Row::is_worse(n, b)) ++worse;
        }
    }
    return worse == 0 ? 0 : 1;
}

/// Writes and checks the record that the command line asks for; an empty path
/// asks for nothing. Returns `status`, or 1 when either step failed.
template <class Row>
int finish_record(int status, dftracer::utils::dstd::CStringView record,
                  dftracer::utils::dstd::CStringView check,
                  dftracer::utils::dstd::Span<const Row> rows) {
    if (!record.empty() && !write_record(record, rows)) {
        std::fprintf(stderr, "cannot write record: %s\n", record.c_str());
        status = 1;
    }
    if (!check.empty() && check_record(check, rows) != 0) status = 1;
    return status;
}

inline double pct_change(double now, double base) {
    return base > 0.0 ? (now / base - 1.0) * 100.0 : 0.0;
}

constexpr double CHECK_INSTR_PCT = 2.0;
constexpr double CHECK_ALLOC_SLACK = 0.001;
constexpr double CHECK_MEMORY_PCT = 5.0;

/// The counts of a case that do not depend on how busy the machine is.
struct Counts {
    double instr;
    double allocs;
    double memory;
};

/// How a bench prints the comparison of Counts.
struct CountColumns {
    int name_width;
    int instr_width;
    int allocs_width;
    dftracer::utils::dstd::CStringView memory_label;
};

/// A case is worse when its instructions per op grow by more than
/// max(`min_instr_pct`, `base_spread_pct`), when it makes more allocations per
/// op than CHECK_ALLOC_SLACK allows, or when its memory grows by more than
/// CHECK_MEMORY_PCT. Prints one line to stderr.
inline bool counts_worse(const CountColumns& columns,
                         dftracer::utils::dstd::CStringView name,
                         const Counts& now, const Counts& base,
                         double base_spread_pct, double min_instr_pct) {
    const bool have_instr = now.instr > 0.0 && base.instr > 0.0;
    const double instr_change = pct_change(now.instr, base.instr);
    const double memory_change = pct_change(now.memory, base.memory);
    const double allowed = std::max(min_instr_pct, base_spread_pct);
    const bool bad_instr = have_instr && instr_change > allowed;
    const bool bad_allocs = now.allocs > base.allocs + CHECK_ALLOC_SLACK;
    const bool bad_memory = memory_change > CHECK_MEMORY_PCT;
    std::fprintf(
        stderr,
        "check %-*s instr %*.1f vs %*.1f (%+.2f%%, allowed %.1f%%)%s "
        "allocs %*.3f vs %*.3f%s %s %.0f vs %.0f (%+.1f%%)%s\n",
        columns.name_width, name.c_str(), columns.instr_width, now.instr,
        columns.instr_width, base.instr, instr_change, allowed,
        have_instr ? (bad_instr ? " WORSE" : " ok") : " unavailable",
        columns.allocs_width, now.allocs, columns.allocs_width, base.allocs,
        bad_allocs ? " WORSE" : " ok", columns.memory_label.c_str(), now.memory,
        base.memory, memory_change, bad_memory ? " WORSE" : " ok");
    return bad_instr || bad_allocs || bad_memory;
}

}  // namespace dftu::bench

#endif  // DFTRACER_UTILS_BENCHMARKS_BENCH_RECORD_H
