// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <binaries/json_root.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <instrumentation.h>
#include <simdjson.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>

using namespace dftracer::utils;

// ============================================================================
// Helpers
// ============================================================================

namespace {

dstd::String find_gen_binary() {
    return dftu_utils_test::find_binary_by_name(
        "DFTRACER_UTILS_GEN_FAKE_TRACE_PATH", "dftracer_gen_fake_trace");
}

dstd::Path generate_pfw_gz(dftu_utils_test::TestEnvironment& env,
                           int /* event_count */, int id) {
    auto gen = find_gen_binary();
    if (gen.empty()) return {};

    dstd::Path out_dir =
        env.dir() / (dstd::String("gen_") + dstd::to_string(id));
    // Generate a tiny trace: 1 rank, 1 epoch, 2 steps
    dstd::String cmd = gen + " -o '" + dftu_utils_test::cli_arg(out_dir) +
                       "' --num-processes 1 --num-epochs 1 --steps-per-epoch 2 "
                       "--num-train-files 1"
                       " --num-val-files 1 --seed 42 2>/dev/null";
    if (std::system(cmd.c_str()) != 0) return {};

    dstd::Path src = out_dir / "rank_0.pfw.gz";
    dstd::Path dst =
        env.dir() / (dstd::String("trace_") + dstd::to_string(id) + ".pfw.gz");
    if (!dstd::fs::exists(src).value()) return {};
    REQUIRE(dstd::fs::rename(src, dst).has_value());
    return dst;
}

dstd::String find_comparator_binary() {
    return dftu_utils_test::find_binary_by_name(
        "DFTRACER_UTILS_COMPARATOR_PATH", "dftracer_comparator");
}

int run_comparator(dstd::CStringView binary, dstd::Vector<dstd::String> args,
                   dstd::CStringView stdout_file = "") {
    dstd::Vector<const char*> argv;
    argv.push_back(binary.c_str());
    for (const auto& arg : args) argv.push_back(arg.c_str());
    argv.push_back(nullptr);
    pid_t pid = ::fork();
    if (pid < 0) return -1;
    if (pid == 0) {
        if (!stdout_file.empty()) {
            int fd =
                ::open(stdout_file.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
            if (fd >= 0) {
                ::dup2(fd, STDOUT_FILENO);
                ::close(fd);
            }
        }
        ::execv(binary.c_str(), const_cast<char* const*>(argv.data()));
        ::_exit(127);
    }
    int status = 0;
    ::waitpid(pid, &status, 0);
    if (WIFEXITED(status)) return WEXITSTATUS(status);
    return -1;
}

dstd::String read_file(dstd::String path) {
    return dftu_utils_test::read_text(path);
}

bool contains(dstd::StringView haystack, dstd::StringView needle) {
    return haystack.find(needle) != dstd::String::npos;
}

struct Compared {
    int rc = 0;
    dstd::String content;
};

// Runs the comparator with `flags`, its report going to `<env dir>/<out_name>`.
Compared compare(dstd::CStringView binary,
                 const dftu_utils_test::TestEnvironment& env,
                 dstd::StringView out_name, dstd::Vector<dstd::String> flags) {
    const dstd::Path output = env.dir() / out_name;
    Compared c;
    c.rc = run_comparator(binary, flags, output);
    c.content = read_file(dstd::String(output.str()));
    return c;
}

// One generated trace of `events` events in `env`, which must be there.
dstd::Path one_trace(dftu_utils_test::TestEnvironment& env, int events,
                     int id = 0) {
    const dstd::Path f = generate_pfw_gz(env, events, id);
    REQUIRE(!f.empty());
    return f;
}

// The exit code and the sections every text report holds.
void check_summary(const Compared& c) {
    CHECK(c.rc == 0);
    REQUIRE(!c.content.empty());
    CHECK(contains(c.content, "SUMMARY"));
    CHECK(contains(c.content, "count"));
    CHECK(contains(c.content, "Comparison:"));
}

// Peak resident set of the child, from wait4. Returns 0 on a failed run.
std::uint64_t run_comparator_peak_rss(dstd::String binary,
                                      dstd::Span<const dstd::String> args,
                                      dstd::CStringView stdout_file) {
    dstd::Vector<const char*> argv;
    argv.push_back(binary.c_str());
    for (const auto& arg : args) argv.push_back(arg.c_str());
    argv.push_back(nullptr);
    pid_t pid = ::fork();
    if (pid < 0) return 0;
    if (pid == 0) {
        int fd =
            ::open(stdout_file.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd >= 0) {
            ::dup2(fd, STDOUT_FILENO);
            ::close(fd);
        }
        ::execv(binary.c_str(), const_cast<char* const*>(argv.data()));
        ::_exit(127);
    }
    int status = 0;
    struct rusage ru{};
    ::wait4(pid, &status, 0, &ru);
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) return 0;
#if defined(__APPLE__)
    return static_cast<std::uint64_t>(ru.ru_maxrss);
#else
    return static_cast<std::uint64_t>(ru.ru_maxrss) * 1024;
#endif
}

// `files` small traces, one pid per file, so the number of (pid, tid, file,
// window) groups grows with the file count the way a real run's does.
void write_scale_set(dstd::String dir, int files, bool variant) {
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    const char* names[] = {"read", "write", "open"};
    for (int f = 0; f < files; ++f) {
        dstd::String text = "[\n";
        const std::uint64_t pid = 1000 + static_cast<std::uint64_t>(f);
        for (int i = 0; i < 60; ++i) {
            const std::uint64_t ts =
                1000000000ULL + static_cast<std::uint64_t>(i) * 190000ULL;
            const std::uint64_t dur = 100 +
                                      static_cast<std::uint64_t>(i % 7) * 40 +
                                      (variant ? 30 : 0);
            text +=
                R"({"id":)" + dstd::to_string(i) + R"(,"ph":1,"pid":)" +
                dstd::to_string(pid) + R"(,"tid":)" +
                dstd::to_string(pid * 10 + static_cast<std::uint64_t>(i % 2)) +
                R"(,"name":")" + names[i % 3] + R"(","cat":"POSIX","ts":)" +
                dstd::to_string(ts) + R"(,"dur":)" + dstd::to_string(dur) +
                R"(,"args":{"fhash":"f)" + dstd::to_string(i % 4) +
                R"(","size":)" + dstd::to_string(4096 * (1 + i % 5)) +
                R"(,"level":)" + dstd::to_string(i % 11) + R"(,"epoch":)" +
                dstd::to_string(i % 3) + R"(,"step":)" + dstd::to_string(i) +
                R"(,"batch":)" + dstd::to_string(i % 17) + R"(,"rank":)" +
                dstd::to_string(f) + R"(,"hops":)" + dstd::to_string(i % 5) +
                "}}\n";
        }
        text += "]\n";
        REQUIRE(
            !dftu_utils_test::write_gz_trace(
                 dstd::PathView(dir) / dstd::fmt<"trace_{:04}.pfw.gz">(f), text)
                 .empty());
    }
}

constexpr std::uint64_t MB = 1024 * 1024;
constexpr std::uint64_t WARM_BUDGET_BYTES = 160 * MB;
constexpr std::uint64_t WARM_GROWTH_BYTES = 64 * MB;
constexpr std::uint64_t COLD_BUDGET_BYTES = 1024 * MB;

// A build whose instrumentation adds a fixed memory cost of its own, which
// the budgets measured on a release build do not hold.
bool fixed_cost_build() {
#if defined(DFTRACER_UTILS_COVERAGE_BUILD) || \
    defined(DFTRACER_UTILS_VALGRIND_MODE)
    return true;
#else
    return false;
#endif
}

struct ScaleRss {
    /// The run that builds the indexes and then compares.
    std::uint64_t cold = 0;
    /// The run on the indexes the first run left: the comparison alone.
    std::uint64_t warm = 0;
};

// Peak RSS in bytes of comparing two `files`-file sets.
ScaleRss scale_run_rss(dstd::String binary, dstd::String work_dir, int files) {
    const dstd::Path base = dstd::PathView(work_dir) /
                            (dstd::String("base_") + dstd::to_string(files));
    const dstd::Path var = dstd::PathView(work_dir) /
                           (dstd::String("var_") + dstd::to_string(files));
    write_scale_set(dstd::String(base.str()), files, false);
    write_scale_set(dstd::String(var.str()), files, true);
    const dstd::Vector<dstd::String> args{
        "--baseline", dstd::String(base.str()),
        "--variant",  dstd::String(var.str()),
        "--format",   "json",
        "--no-color"};
    ScaleRss rss;
    rss.cold = run_comparator_peak_rss(
        binary, args,
        dstd::PathView(work_dir) /
            (dstd::String("cold_") + dstd::to_string(files) + ".json"));
    rss.warm = run_comparator_peak_rss(
        binary, args,
        dstd::PathView(work_dir) /
            (dstd::String("warm_") + dstd::to_string(files) + ".json"));
    REQUIRE(rss.cold > 0);
    REQUIRE(rss.warm > 0);
    return rss;
}

// A json run of the comparator over `trace` against itself, which must succeed
// and report something. The report goes to `<env dir>/<out_name>`.
Compared compare_json_same(dstd::CStringView binary,
                           const dftu_utils_test::TestEnvironment& env,
                           dstd::StringView out_name, const dstd::Path& trace) {
    const Compared c = compare(binary, env, out_name,
                               {"--baseline", dstd::String(trace.str()),
                                "--variant", dstd::String(trace.str()),
                                "--format", "json", "-q", R"(cat == "POSIX")"});
    CHECK(c.rc == 0);
    REQUIRE(!c.content.empty());
    return c;
}

// One trace with a known number of events per kind: 6 POSIX reads, 4 POSIX
// writes, 3 STDIO fwrites, 2 COMPUTE steps and 5 dataloader fetches whose
// level arg is 1 to 5. 20 events in all.
dstd::Path write_filter_trace(dstd::String dir) {
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    struct Kind {
        const char* cat;
        const char* name;
        int count;
        bool level;
    };
    const Kind kinds[] = {{"POSIX", "read", 6, false},
                          {"POSIX", "write", 4, false},
                          {"STDIO", "fwrite", 3, false},
                          {"COMPUTE", "step", 2, false},
                          {"dataloader", "fetch", 5, true}};
    dstd::String text = "[\n";
    int id = 0;
    for (const Kind& k : kinds) {
        for (int i = 0; i < k.count; ++i, ++id) {
            text += R"({"id":)" + dstd::to_string(id) +
                    R"(,"ph":1,"pid":7,"tid":8,"name":")" + k.name +
                    R"(","cat":")" + k.cat + R"(","ts":)" +
                    dstd::to_string(1000000000ULL + id * 1000ULL) +
                    R"(,"dur":100,"args":{"fhash":"f1")" +
                    (k.level ? R"(,"level":)" + dstd::to_string(i + 1)
                             : dstd::String()) +
                    "}}\n";
        }
    }
    text += "]\n";
    const dstd::Path path = dstd::PathView(dir) / "filters.pfw.gz";
    REQUIRE(!dftu_utils_test::write_gz_trace(path, text).empty());
    return path;
}

// The events the root node counted for `query`.
std::uint64_t counted_events(dstd::String binary, dstd::StringView trace,
                             dstd::String out_dir, dstd::StringView query) {
    const dstd::Path out = dstd::PathView(out_dir) / "count.json";
    REQUIRE(run_comparator(binary,
                           {"--baseline", dstd::String(trace), "--variant",
                            dstd::String(trace), "--format", "json", "-q",
                            dstd::String(query)},
                           out) == 0);
    const dftu_utils_test::JsonRoot doc(read_file(dstd::String(out.str())));
    for (auto m : doc.root["nodes"].at(0)["summary"]["metrics"]) {
        dstd::StringView name;
        if (m["name"].get(name) == simdjson::SUCCESS && name == "count") {
            double v = 0;
            REQUIRE(m["baseline"].get(v) == simdjson::SUCCESS);
            return static_cast<std::uint64_t>(v);
        }
    }
    return UINT64_MAX;
}

// Counts, in a parsed comparator JSON, the metrics, those with a nonzero
// delta and those marked as a regression.
void count_changes(simdjson::dom::element e, std::size_t& metrics,
                   std::size_t& changed, std::size_t& regressions) {
    if (e.is_object()) {
        double delta = 0;
        if (e["delta"].get(delta) == simdjson::SUCCESS) {
            ++metrics;
            if (delta != 0.0) ++changed;
        }
        bool regression = false;
        if (e["is_regression"].get(regression) == simdjson::SUCCESS &&
            regression)
            ++regressions;
        const simdjson::dom::object object = e.get_object().value();
        for (auto field : object)
            count_changes(field.value, metrics, changed, regressions);
    } else if (e.is_array()) {
        const simdjson::dom::array array = e.get_array().value();
        for (auto item : array)
            count_changes(item, metrics, changed, regressions);
    }
}

}  // namespace

// ============================================================================
// Integration tests
// ============================================================================

TEST_SUITE("DFTracerComparator") {
    TEST_CASE("binary exists") {
        dftu_utils_test::check_binary_exists(find_comparator_binary(),
                                             "dftracer_comparator",
                                             "DFTRACER_UTILS_COMPARATOR_PATH");
    }

    TEST_CASE("help flag") {
        auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");
        int rc = run_comparator(binary, {"--help"});
        CHECK(rc == 0);
    }

    TEST_CASE("missing arguments") {
        auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");
        int rc = run_comparator(binary, {});
        CHECK(rc != 0);
    }

    TEST_CASE("a trace compared with itself shows no change") {
        auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");
        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        const dstd::Path traces = env.dir() / "traces";
        REQUIRE(dstd::fs::create_directories(traces).has_value());
        // Durations near 2^50 make a floating point sum depend on the order
        // of its adds, and many files with two threads each spread the
        // events over the workers, which merge in no fixed order.
        constexpr int FILES = 160;
        constexpr int EVENTS = 64;
        for (int f = 0; f < FILES; ++f) {
            dstd::String text = "[\n";
            for (int i = 0; i < EVENTS; ++i) {
                const std::uint64_t dur =
                    (std::uint64_t{1} << 50) +
                    static_cast<std::uint64_t>((f * 7919 + i * 104729) % 9973);
                text += R"({"id":)" + dstd::to_string(i) + R"(,"ph":1,"pid":)" +
                        dstd::to_string(100 + f) + R"(,"tid":)" +
                        dstd::to_string(i % 2) + R"(,"name":")" +
                        (i % 3 == 0 ? "read" : "write") +
                        R"(","cat":"POSIX","ts":)" +
                        dstd::to_string(1000000000ULL + i * 400000ULL) +
                        R"(,"dur":)" + dstd::to_string(dur) +
                        R"(,"args":{"fhash":"f1","ret":)" +
                        dstd::to_string(4096 + i) + "}}\n";
            }
            text += "]\n";
            REQUIRE(!dftu_utils_test::write_gz_trace(
                         traces / (dstd::String("rank_") + dstd::to_string(f) +
                                   ".pfw.gz"),
                         text)
                         .empty());
        }
        const dstd::Path out = env.dir() / "self.json";
        REQUIRE(run_comparator(
                    binary,
                    {"--baseline", dstd::String(traces.str()), "--variant",
                     dstd::String(traces.str()), "--baseline-index-dir",
                     dstd::String((env.dir() / "idx_base").str()),
                     "--variant-index-dir",
                     dstd::String((env.dir() / "idx_var").str()), "--format",
                     "json", "--executor-threads", "16"},
                    out) == 0);
        const dftu_utils_test::JsonRoot doc(read_file(dstd::String(out.str())));
        std::size_t metrics = 0, changed = 0, regressions = 0;
        count_changes(doc.root, metrics, changed, regressions);
        CHECK(metrics > 0);
        CHECK(changed == 0);
        CHECK(regressions == 0);
    }

    TEST_CASE("basic comparison - same file") {
        auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        const dstd::Path f = one_trace(env, 100);

        const Compared c = compare(
            binary, env, "cmp_output.txt",
            {"--baseline", dstd::String(f.str()), "--variant",
             dstd::String(f.str()), "--no-color", "-q", R"(cat == "POSIX")"});
        check_summary(c);
        CHECK(contains(c.content, "+0.0%"));
    }

    TEST_CASE("basic comparison - two different files") {
        auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        const dstd::Path baseline = one_trace(env, 100, 0);
        const dstd::Path variant = one_trace(env, 200, 1);

        const Compared c = compare(binary, env, "cmp_diff.txt",
                                   {"--baseline", dstd::String(baseline.str()),
                                    "--variant", dstd::String(variant.str()),
                                    "--no-color", "-q", R"(cat == "POSIX")"});
        check_summary(c);
    }

    TEST_CASE("directory comparison") {
        auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        dstd::Path base_dir = env.dir() / "baseline";
        dstd::Path var_dir = env.dir() / "variant";
        REQUIRE(dstd::fs::create_directories(base_dir).has_value());
        REQUIRE(dstd::fs::create_directories(var_dir).has_value());

        {
            dftu_utils_test::TestEnvironment base_env(100);
            auto f = base_env.create_dft_test_gzip_file(50);
            REQUIRE(!f.empty());
            REQUIRE(
                dstd::fs::rename(f, base_dir / "trace_0.pfw.gz").has_value());
        }
        {
            dftu_utils_test::TestEnvironment var_env(100);
            auto f = var_env.create_dft_test_gzip_file(80);
            REQUIRE(!f.empty());
            REQUIRE(
                dstd::fs::rename(f, var_dir / "trace_0.pfw.gz").has_value());
        }

        const Compared c = compare(binary, env, "cmp_dir.txt",
                                   {"--baseline", dstd::String(base_dir.str()),
                                    "--variant", dstd::String(var_dir.str()),
                                    "--no-color", "-q", R"(cat == "POSIX")"});
        CHECK(c.rc == 0);
        REQUIRE(!c.content.empty());
        CHECK(contains(c.content, "SUMMARY"));
        CHECK(contains(c.content, "Comparison:"));
    }
    TEST_CASE("json output - valid structure") {
        auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        const Compared c =
            compare_json_same(binary, env, "cmp_json.txt", one_trace(env, 50));

        // Parse JSON
        const dftu_utils_test::JsonRoot parsed(c.content);
        const auto& root = parsed.root;
        REQUIRE(root.is_object());

        // Top-level fields
        using dftu_utils_test::JsonKind;
        using dftu_utils_test::JsonMember;
        const JsonMember top[] = {{"baseline", JsonKind::String},
                                  {"variant", JsonKind::String},
                                  {"baseline_meta", JsonKind::Object},
                                  {"variant_meta", JsonKind::Object},
                                  {"execution_time_ms", JsonKind::Number}};
        dftu_utils_test::check_json_members(root, top);

        // Nodes array
        auto nodes = root["nodes"];
        REQUIRE(!nodes.error());
        REQUIRE(nodes.is_array());
        auto nodes_arr = nodes.get_array().value_unsafe();
        REQUIRE(nodes_arr.size() > 0);

        // First node structure
        auto node0 = nodes_arr.at(0);
        REQUIRE(node0.is_object());
        const JsonMember node[] = {{"name", JsonKind::String},
                                   {"duql", JsonKind::String},
                                   {"groups", JsonKind::Array},
                                   {"children", JsonKind::Array}};
        dftu_utils_test::check_json_members(node0, node);

        // Summary
        auto summary = node0["summary"];
        REQUIRE(!summary.error());
        REQUIRE(summary.is_object());
        auto sum_metrics = summary["metrics"];
        REQUIRE(!sum_metrics.error());
        REQUIRE(sum_metrics.is_array());
        auto sum_metrics_arr = sum_metrics.get_array().value_unsafe();
        REQUIRE(sum_metrics_arr.size() > 0);

        // First metric structure
        auto metric0 = sum_metrics_arr.at(0);
        REQUIRE(metric0.is_object());
        const JsonMember metric[] = {{"name", JsonKind::String},
                                     {"baseline", JsonKind::Number},
                                     {"variant", JsonKind::Number},
                                     {"delta", JsonKind::Number},
                                     {"pct_change", JsonKind::Number},
                                     {"cohens_d", JsonKind::Number},
                                     {"significance", JsonKind::String},
                                     {"is_regression", JsonKind::Bool}};
        dftu_utils_test::check_json_members(metric0, metric);

        // Metadata objects
        auto base_meta = root["baseline_meta"];
        REQUIRE(!base_meta.error());
        REQUIRE(base_meta.is_object());
        const JsonMember meta[] = {{"files", JsonKind::Number},
                                   {"processes", JsonKind::Number},
                                   {"threads", JsonKind::Number},
                                   {"total_bytes", JsonKind::Number},
                                   {"total_io_time_us", JsonKind::Number},
                                   {"makespan_us", JsonKind::Number}};
        dftu_utils_test::check_json_members(base_meta, meta);

        auto var_meta = root["variant_meta"];
        REQUIRE(!var_meta.error());
        REQUIRE(var_meta.is_object());
        dftu_utils_test::check_json_members(var_meta, {meta, 1});
    }

    TEST_CASE("json output - same file deltas are zero") {
        auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        const Compared c = compare_json_same(binary, env, "cmp_json_zero.txt",
                                             one_trace(env, 50));

        const dftu_utils_test::JsonRoot parsed(c.content);
        const auto& root = parsed.root;
        auto nodes_arr = root["nodes"].get_array().value_unsafe();
        auto node0 = nodes_arr.at(0);
        auto metrics_arr =
            node0["summary"]["metrics"].get_array().value_unsafe();

        // All deltas should be ~0 when comparing same file
        for (auto m : metrics_arr) {
            double baseline = m["baseline"].get_double().value();
            double variant = m["variant"].get_double().value();
            CHECK(baseline == doctest::Approx(variant).epsilon(0.01));
        }
    }

    TEST_CASE("custom time interval") {
        auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        auto f = generate_pfw_gz(env, 50, 0);
        REQUIRE(!f.empty());

        dstd::Path output = env.dir() / "cmp_interval.txt";
        int rc =
            run_comparator(binary,
                           {"--baseline", dstd::String(f.str()), "--variant",
                            dstd::String(f.str()), "--no-color", "-t", "1000",
                            "-q", R"(cat == "POSIX")"},
                           output);
        CHECK(rc == 0);
    }

    TEST_CASE("a config with no nodes compares the two traces") {
        const auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");
        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        const auto f = generate_pfw_gz(env, 50, 0);
        REQUIRE(!f.empty());
        const auto config = env.dir() / "config.json";
        const dstd::String trace(f.str());
        REQUIRE(dstd::fs::write_file(config, "{\"baseline\":\"" + trace +
                                                 "\",\"variant\":\"" + trace +
                                                 "\",\"nodes\":[]}")
                    .has_value());
        const auto result = dftu_utils_test::run_tool_result(
            binary, {"--config", dftu_utils_test::cli_arg(config)});
        CAPTURE(result.text);
        CHECK(result.exit_code == 0);
    }

    TEST_CASE("nonexistent baseline fails") {
        auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        auto f = generate_pfw_gz(env, 50, 0);
        REQUIRE(!f.empty());

        int rc = run_comparator(binary,
                                {"--baseline", "/nonexistent/path", "--variant",
                                 dstd::String(f.str()), "--no-color"});
        CHECK(rc != 0);
    }

    TEST_CASE("peak memory does not grow with the file count") {
        auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");
        dftu_utils_test::ScopedTestDir dir("comparator_scale");
        const dstd::String work = dstd::String(dir.path().str());

        const ScaleRss small = scale_run_rss(binary, work, 100);
        const ScaleRss large = scale_run_rss(binary, work, 400);
        MESSAGE("peak rss, 100 files: cold "
                << small.cold << " warm " << small.warm << "; 400 files: cold "
                << large.cold << " warm " << large.warm);
        if (instrumentation::active()) return;

        // The warm peak grows slowly with the file count. The comparator
        // before the index queries grew much faster. The budget and the
        // margin sit between the two.
        CHECK(large.warm < small.warm + WARM_GROWTH_BYTES);
        if (fixed_cost_build()) return;
        CHECK(large.warm < WARM_BUDGET_BYTES);
        // The cold run also builds the indexes, and the allocator keeps up to
        // IDLE_BACKED_CAP (1 GiB) of freed pages for reuse.
        CHECK(large.cold < COLD_BUDGET_BYTES);
    }

    TEST_CASE("the report counts the processes, threads and files") {
        auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");
        dftu_utils_test::ScopedTestDir dir("comparator_meta");
        const dstd::String work = dstd::String(dir.path().str());
        write_scale_set(dstd::String((dstd::PathView(work) / "base").str()), 3,
                        false);
        write_scale_set(dstd::String((dstd::PathView(work) / "var").str()), 3,
                        true);
        const dstd::Path out = dstd::PathView(work) / "meta.json";
        REQUIRE(
            run_comparator(binary,
                           {"--baseline",
                            dstd::String((dstd::PathView(work) / "base").str()),
                            "--variant",
                            dstd::String((dstd::PathView(work) / "var").str()),
                            "--format", "json"},
                           out) == 0);
        const dftu_utils_test::JsonRoot doc(read_file(dstd::String(out.str())));
        for (const char* side : {"baseline_meta", "variant_meta"}) {
            INFO("side: ", dstd::String(side));
            // The four file hashes of the events, not the three trace files.
            CHECK(doc.root[side]["files"].get_uint64().value() == 4);
            CHECK(doc.root[side]["processes"].get_uint64().value() == 3);
            CHECK(doc.root[side]["threads"].get_uint64().value() == 6);
        }
        std::uint64_t base_count = 0;
        std::uint64_t var_count = 0;
        double dur_delta = 0;
        for (auto m : doc.root["nodes"].at(0)["summary"]["metrics"]) {
            dstd::StringView name;
            if (m["name"].get(name) != simdjson::SUCCESS) continue;
            if (name == "count") {
                base_count = static_cast<std::uint64_t>(
                    m["baseline"].get_double().value());
                var_count = static_cast<std::uint64_t>(
                    m["variant"].get_double().value());
            } else if (name == "dur_mean") {
                dur_delta = m["delta"].get_double().value();
            }
        }
        CHECK(base_count == 180);
        CHECK(var_count == 180);
        CHECK(dur_delta == doctest::Approx(30.0));
    }

    TEST_CASE("node queries count the events a hand count says") {
        auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");
        dftu_utils_test::ScopedTestDir dir("comparator_filters");
        const dstd::String work = dstd::String(dir.path().str());
        const dstd::Path trace = write_filter_trace(
            dstd::String((dstd::PathView(work) / "data").str()));

        struct Case {
            const char* what;
            const char* query;
            std::uint64_t events;
        };
        const Case cases[] = {
            {"all events", "", 20},
            {"category equality, either case", R"(cat == "posix")", 10},
            {"category equality, other case", R"(cat == "Compute")", 2},
            {"category in a list", R"(cat in ["PoSiX", "stdio"])", 13},
            {"name in a list", R"(name in ["read", "step"])", 8},
            {"like", R"(name like "%rit%")", 7},
            {"!=", R"(cat != "POSIX")", 10},
            {"not", R"(not (name == "read"))", 14},
            {"arg", "level > 2", 3},
            {"or across fields", R"(cat == "STDIO" or name == "read")", 9},
            {"pattern on cat", R"(cat ~ "^pos")", 10},
            {"set and expression", R"(cat == "POSIX" and name != "read")", 4}};
        for (const Case& c : cases) {
            SUBCASE(c.what) {
                CHECK(counted_events(binary, trace.str(), work, c.query) ==
                      c.events);
            }
        }
    }

    // Nine reads of 10 us in the first second, one of 110 us two seconds later
    // and one write. The mean duration is the mean over the time windows, so it
    // is 20 us in one window and 60 us in two.
    TEST_CASE("a config sets the filter, the window and the metrics") {
        const auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");
        dftu_utils_test::ScopedTestDir dir("comparator_config");
        dstd::String text;
        const auto add = [&](dstd::StringView name, int ts, int dur) {
            text += dstd::fmt<
                "{\"id\":1,\"name\":\"{}\",\"cat\":\"POSIX\",\"pid\":1,"
                "\"tid\":1,\"ts\":{},\"dur\":{},\"ph\":1,"
                "\"args\":{\"ret\":8}}\n">(name, 100'000'000 + ts, dur);
        };
        for (int i = 0; i < 9; ++i) add("read", i * 1000, 10);
        add("read", 2'000'000, 110);
        add("write", 1000, 5);
        const dstd::Path trace =
            dftu_utils_test::write_gz_trace(dir.file("t.pfw.gz"), text);
        const auto config = dir.file("config.json");
        // The metric `metric` of the first node, or -1.
        const auto value_of = [&](dstd::StringView metric,
                                  dstd::StringView members,
                                  dstd::Vector<dstd::String> flags) {
            REQUIRE(
                dstd::fs::write_file(
                    config, dstd::fmt<R"({"baseline":"{}","variant":"{}"{}})">(
                                trace, trace, members))
                    .has_value());
            flags.insert(flags.begin(), {"--config", dstd::String(config.str()),
                                         "--format", "json"});
            int code = 0;
            const auto json = dftu_utils_test::run_process_capture(
                binary, flags, /*capture_stderr=*/false, &code);
            CHECK(code == 0);
            const dftu_utils_test::JsonRoot parsed(json);
            double value = -1;
            simdjson::dom::element node;
            REQUIRE(!parsed.root["nodes"].at(0).get(node));
            simdjson::dom::array metrics;
            REQUIRE(!node["summary"]["metrics"].get(metrics));
            for (const simdjson::dom::element m : metrics) {
                dstd::StringView name;
                REQUIRE(!m["name"].get(name));
                if (name == metric) REQUIRE(!m["baseline"].get(value));
            }
            return value;
        };
        const dstd::StringView reads =
            R"(,"nodes":[{"name":"r","duql":"name == \"read\""}])";
        const dstd::String fine = dstd::fmt<"{}{}">(
            reads, R"(,"defaults":{"time_interval_ms":1000})");
        CHECK(value_of("count", reads, {}) == 10);
        CHECK(value_of("dur_mean", reads, {}) == 20);
        CHECK(value_of("dur_mean", fine, {}) == 60);
        // The command line wins over the file.
        CHECK(value_of("dur_mean", fine, {"-t", "100000"}) == 20);
        // Without nodes every event counts, and --duql narrows any config.
        CHECK(value_of("count", "", {}) == 11);
        CHECK(value_of("count", "", {"-q", R"(name == "write")"}) == 1);
        CHECK(value_of("count", reads, {"-q", "dur > 50"}) == 1);
        // Metrics and percentiles are those of the file.
        const dstd::StringView few =
            R"(,"defaults":{"metrics":["duration"],"percentiles":[0.57]})";
        CHECK(value_of("count", few, {}) == -1);
        CHECK(value_of("dur_p57", few, {}) > 0);
        CHECK(value_of("dur_p95", few, {}) == -1);
    }

    TEST_CASE("a config or an option that does not fit stops the run") {
        const auto binary = find_comparator_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_comparator");
        dftu_utils_test::ScopedTestDir dir("comparator_wrong");
        const dstd::Path trace = dftu_utils_test::write_gz_trace(
            dir.file("t.pfw.gz"),
            R"({"id":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":5,)"
            R"("dur":5,"ph":1,"args":{"ret":8}})"
            "\n");
        const auto refused = [&](dstd::Vector<dstd::String> args,
                                 dstd::StringView why) {
            CAPTURE(why);
            const auto result =
                dftu_utils_test::run_tool_result(binary, std::move(args));
            CAPTURE(result.text);
            CHECK(result.exit_code == 1);
            CHECK(contains(result.text, why));
        };
        const auto config = dir.file("config.json");
        const auto with_config = [&](dstd::StringView members,
                                     dstd::StringView why) {
            REQUIRE(
                dstd::fs::write_file(
                    config, dstd::fmt<R"({"baseline":"{}","variant":"{}",{}})">(
                                trace, trace, members))
                    .has_value());
            refused({"--config", dstd::String(config.str())}, why);
        };
        with_config(R"("nodes":[{"name":"r","filter":"a"}])",
                    "'nodes[0].filter' is not a known key");
        with_config(R"("nodes":[{"name":"r","duql":"name =="}])",
                    "Invalid query for node 'r'");
        refused({"--config", dstd::String(dir.file("none.json").str())},
                "cannot read");
        const dstd::String path(trace.str());
        const auto with_flags = [&](dstd::Vector<dstd::String> flags,
                                    dstd::StringView why) {
            flags.insert(flags.begin(),
                         {"--baseline", path, "--variant", path});
            refused(std::move(flags), why);
        };
        with_flags({"--group-by", "cat,pid"}, "'pid' is not supported");
        with_flags({"--format", "xml"}, "'xml' is not table or json");
        with_flags({"-t", "0"}, "at least 1 microsecond");
        with_flags({"-t", "100000000000000000000"}, "at most 1e+12 ms");
        with_flags({"--preset", "dlio", "--group-by", "tid"},
                   "'tid' is not supported");
        REQUIRE(dstd::fs::write_file(
                    config, dstd::fmt<R"({"baseline":"{}","variant":"{}"})">(
                                trace, trace))
                    .has_value());
        refused({"--config", dstd::String(config.str()), "--group-by", "pid"},
                "'pid' is not supported");
    }
}
