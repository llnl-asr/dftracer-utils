// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <dftracer/utils/cli/common_cli.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/scoped_fd.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <signal.h>
#include <small_files.h>
#include <sys/wait.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <cstdio>
#include <utility>

using namespace dftracer::utils;
using dftu_utils_test::Capture;
using dftu_utils_test::has;
using dftu_utils_test::OneTrace;
using dftu_utils_test::run_tool_result;

namespace {

[[maybe_unused]] constexpr dstd::StringView LOST =
    "Cannot write standard output: ";

/// The standard output of this process, and so of the tools that it starts,
/// while one lives.
class StdoutTo {
   public:
    explicit StdoutTo(dstd::ScopedFd target) {
        std::fflush(stdout);
        before_.reset(::dup(STDOUT_FILENO));
        REQUIRE(target.valid());
        REQUIRE(::dup2(target.get(), STDOUT_FILENO) == STDOUT_FILENO);
    }
    ~StdoutTo() { ::dup2(before_.get(), STDOUT_FILENO); }
    StdoutTo(const StdoutTo&) = delete;
    StdoutTo& operator=(const StdoutTo&) = delete;

   private:
    dstd::ScopedFd before_;
};

/// The write end of a pipe with no reader.
dstd::ScopedFd closed_pipe() {
    int ends[2];
    REQUIRE(::pipe(ends) == 0);
    ::close(ends[0]);
    return dstd::ScopedFd(ends[1]);
}

std::size_t count_of(dstd::StringView text, dstd::StringView part) {
    std::size_t count = 0;
    for (std::size_t at = 0;
         (at = text.find(part, at)) != dstd::StringView::npos; ++at)
        ++count;
    return count;
}

dstd::String view_binary() {
    return dftu_utils_test::find_binary_by_name("DFTRACER_UTILS_VIEW_PATH",
                                                "dftracer_view");
}

/// A write to it always fails.
[[maybe_unused]] dstd::ScopedFd full_disk() {
    return dstd::ScopedFd(::open("/dev/full", O_WRONLY | O_CLOEXEC));
}

auto run_to(dstd::ScopedFd out, dstd::CStringView binary,
            dstd::Vector<dstd::String> args) {
    const StdoutTo target(std::move(out));
    return run_tool_result(binary, std::move(args), Capture::Stderr);
}

/// What SIGPIPE does to this process, and so to the tools that it starts,
/// while one lives.
class OnBrokenPipe {
   public:
    explicit OnBrokenPipe(void (*handler)(int)) {
        struct sigaction now{};
        now.sa_handler = handler;
        REQUIRE(::sigaction(SIGPIPE, &now, &before_) == 0);
    }
    ~OnBrokenPipe() { ::sigaction(SIGPIPE, &before_, nullptr); }
    OnBrokenPipe(const OnBrokenPipe&) = delete;
    OnBrokenPipe& operator=(const OnBrokenPipe&) = delete;

   private:
    struct sigaction before_{};
};

/// Less output than one buffer of stdio, and more.
constexpr int ROWS[] = {3, 2000};

/// Arguments of dftracer_view that give rows and those that give events.
dstd::Vector<dstd::Vector<dstd::String>> view_outputs(dstd::StringView trace) {
    dstd::Vector<dstd::Vector<dstd::String>> out;
    out.push_back({dstd::String(trace), "--merge"});
    out.push_back({dstd::String(trace), "--group-by", "ts"});
    out.push_back({dstd::String(trace), "--group-by", "ts", "--counters"});
    return out;
}

}  // namespace

#if defined(__linux__)
TEST_CASE("each tool fails when standard output is full") {
    for (const dstd::StringView tool :
         {"comparator", "event_count", "gen_dlio_config", "gen_fake_trace",
          "genesis_gen_dist", "index", "info", "pgzip", "plugin", "replay",
          "run", "server", "split", "stats", "validate", "view"}) {
        CAPTURE(tool);
        dstd::String variable = "DFTRACER_UTILS_";
        for (const char c : tool) variable += dstd::to_ascii_upper(c);
        variable += "_PATH";
        const auto binary = dftu_utils_test::find_binary_by_name(
            variable, dstd::fmt<"dftracer_{}">(tool));
        REQUIRE_FALSE(binary.empty());
        const auto result = run_to(full_disk(), binary, {"--help"});
        CHECK(result.exit_code == 1);
        CHECK(count_of(result.text, LOST) == 1);
        CHECK(has(result.text, "No space left on device"));
    }
}

TEST_CASE("a view on a full standard output fails with one reason") {
    const auto binary = view_binary();
    REQUIRE_FALSE(binary.empty());
    for (const int rows : ROWS) {
        CAPTURE(rows);
        const OneTrace input(rows);
        for (const auto& args : view_outputs(input.trace)) {
            CAPTURE(args.back());
            const auto result = run_to(full_disk(), binary, args);
            CHECK(result.exit_code == 1);
            CHECK(count_of(result.text, LOST) == 1);
            CHECK(count_of(result.text, "No space left on device") == 1);
        }
    }
}
#endif

TEST_CASE("a view with a reader that left is quiet") {
    const auto binary = view_binary();
    REQUIRE_FALSE(binary.empty());
    for (const int rows : ROWS) {
        CAPTURE(rows);
        const OneTrace input(rows);
        for (const bool is_ignored : {false, true}) {
            CAPTURE(is_ignored);
            const OnBrokenPipe signal(is_ignored ? SIG_IGN : SIG_DFL);
            for (const auto& args : view_outputs(input.trace)) {
                CAPTURE(args.back());
                const auto result = run_to(closed_pipe(), binary, args);
                CHECK(result.exit_code == (is_ignored ? 0 : -1));
                CHECK(result.signal == (is_ignored ? 0 : SIGPIPE));
                CHECK_FALSE(has(result.text, "annot write"));
                CHECK_FALSE(has(result.text, "Broken pipe"));
            }
        }
    }
}

// The comparator prints with std::printf.
TEST_CASE("a tool that prints more than a buffer knows why it failed") {
    const auto binary = dftu_utils_test::find_binary_by_name(
        "DFTRACER_UTILS_COMPARATOR_PATH", "dftracer_comparator");
    REQUIRE_FALSE(binary.empty());
    const OneTrace input(2000);
    const dstd::Vector<dstd::String> args{"--baseline", input.trace,
                                          "--variant", input.trace};
    REQUIRE(dftu_utils_test::run_tool_capture(binary, args).size() > 8192);
    const OnBrokenPipe signal(SIG_IGN);
    const auto left = run_to(closed_pipe(), binary, args);
    CHECK(left.exit_code == 0);
    CHECK_FALSE(has(left.text, "annot write"));
#if defined(__linux__)
    const auto full = run_to(full_disk(), binary, args);
    CHECK(full.exit_code == 1);
    CHECK(count_of(full.text, LOST) == 1);
    CHECK(count_of(full.text, "No space left on device") == 1);
#endif
}

TEST_CASE("a failed std::printf that left no reason asks for the reader") {
    const auto end_of = [](dstd::ScopedFd out) {
        const pid_t child = ::fork();
        REQUIRE(child >= 0);
        if (child == 0) {
            ::signal(SIGPIPE, SIG_IGN);
            ::dup2(out.get(), STDOUT_FILENO);
            // Nothing is left for the last flush, which would fail again.
            std::setvbuf(stdout, nullptr, _IONBF, 0);
            std::printf("lost\n");
            ::_exit(cli::finish_stdout(0));
        }
        int status = 0;
        REQUIRE(::waitpid(child, &status, 0) == child);
        REQUIRE(WIFEXITED(status));
        return WEXITSTATUS(status);
    };
    CHECK(end_of(closed_pipe()) == 0);
    // It takes no write.
    CHECK(end_of(dstd::ScopedFd(::open("/dev/null", O_RDONLY | O_CLOEXEC))) ==
          1);
}

TEST_CASE("a view whose output file cannot grow fails with one reason") {
    const auto binary = view_binary();
    REQUIRE_FALSE(binary.empty());
    const OneTrace input(2000);
    const dstd::Path out = input.env.dir() / "rows.json";
    dstd::Vector<dstd::String> args{input.trace, "--group-by", "ts", "-o",
                                    dstd::String(out.str())};
    // Builds the index, which the limit would refuse too.
    REQUIRE(run_tool_result(binary, args).exit_code == 0);
    args.push_back("--no-auto-index");
    const auto whole = dftu_utils_test::read_text(out);
    CHECK(count_of(whole, "\n") == 2000);
    const auto result = [&] {
        const dftu_utils_test::SmallFiles guard(4096);
        return run_tool_result(binary, args, Capture::Stderr);
    }();
    CHECK(result.exit_code == 1);
    CHECK(count_of(result.text, "File too large") == 1);
    CHECK(count_of(result.text, out.str()) == 1);
    CHECK(dstd::fs::file_size(out).value() == 4096);
    REQUIRE(run_tool_result(binary, args).exit_code == 0);
    CHECK((dftu_utils_test::read_text(out) == whole));
}
