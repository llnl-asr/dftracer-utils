// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/process.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <signal.h>
#include <stdlib.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <iterator>

using namespace dftracer::utils;

namespace {

dstd::internal::ProgramResult run_shell(
    dstd::CStringView script,
    dstd::Span<const dstd::internal::EnvVar> env = {}) {
    const dstd::CStringView args[] = {"-c", script};
    auto ran = dstd::internal::run_program("/bin/sh", args, env);
    REQUIRE(ran.has_value());
    return *std::move(ran);
}

}  // namespace

TEST_CASE("run_program gives the exit code and both output streams in order") {
    const auto ran = run_shell("echo one; echo two >&2; echo three; exit 7");
    CHECK(ran.end == dstd::internal::ProgramEnd::Exited);
    CHECK(ran.code == 7);
    CHECK(ran.output == "one\ntwo\nthree\n");
}

TEST_CASE("run_program passes each argument as it is") {
    const dstd::CStringView args[] = {
        "-c", "printf '[%s]' \"$@\"", "name", "a b", "", "*"};
    const auto ran = dstd::internal::run_program("/bin/sh", args);
    REQUIRE(ran.has_value());
    CHECK(ran->output == "[a b][][*]");
}

TEST_CASE("run_program tells a killed program from one that exits") {
    const auto killed = run_shell("kill -KILL $$");
    CHECK(killed.end == dstd::internal::ProgramEnd::Killed);
    CHECK(killed.code == SIGKILL);

    // A shell reports a killed command with 128 plus the signal.
    const auto exited = run_shell("exit 137");
    CHECK(exited.end == dstd::internal::ProgramEnd::Exited);
    CHECK(exited.code == 137);
}

TEST_CASE("run_program takes more output than a pipe holds") {
    const auto ran = run_shell("head -c 1000000 /dev/zero | tr '\\0' x");
    CHECK(ran.end == dstd::internal::ProgramEnd::Exited);
    CHECK(ran.code == 0);
    CHECK(ran.output.size() == 1000000);
    CHECK(ran.output.find_first_not_of('x') == dstd::String::npos);
}

TEST_CASE("run_program that cannot start is an error, not an exit code") {
    const auto missing = dstd::internal::run_program("/no/such/program", {});
    REQUIRE_FALSE(missing.has_value());
    CHECK(missing.error().is(dstd::Condition::NotFound));
    CHECK(missing.error().message().find("/no/such/program") !=
          dstd::StringView::npos);

    CHECK_FALSE(dstd::internal::run_program("/etc/hosts", {}).has_value());

    // 127 is what a shell gives for a command it cannot find.
    const auto exited = run_shell("exit 127");
    CHECK(exited.end == dstd::internal::ProgramEnd::Exited);
    CHECK(exited.code == 127);
}

TEST_CASE("run_program changes only the named environment variables") {
    dstd::ScopeExit unset([] {
        for (const char* name :
             {"DFTU_RUN_KEPT", "DFTU_RUN_KEPT_2", "DFTU_RUN_OLD"})
            ::unsetenv(name);
    });
    REQUIRE(::setenv("DFTU_RUN_KEPT", "kept", 1) == 0);
    REQUIRE(::setenv("DFTU_RUN_KEPT_2", "kept too", 1) == 0);
    REQUIRE(::setenv("DFTU_RUN_OLD", "old", 1) == 0);
    const dstd::internal::EnvVar env[] = {{"DFTU_RUN_OLD", "new"},
                                          {"DFTU_RUN_ADDED", "a=b"},
                                          {"DFTU_RUN", "short"}};
    // Not through a shell, which would hide a variable that is there twice.
    const auto ran = dstd::internal::run_program("/usr/bin/env", {}, env);
    REQUIRE(ran.has_value());
    dstd::Vector<dstd::StringView> lines;
    dstd::StringView rest(ran->output);
    while (!rest.empty()) {
        const dstd::StringView line = rest.substr(0, rest.find('\n'));
        if (line.starts_with("DFTU_RUN")) lines.push_back(line);
        rest.remove_prefix(std::min(rest.size(), line.size() + 1));
    }
    std::sort(lines.begin(), lines.end());
    const dstd::StringView expected[] = {
        "DFTU_RUN=short", "DFTU_RUN_ADDED=a=b", "DFTU_RUN_KEPT=kept",
        "DFTU_RUN_KEPT_2=kept too", "DFTU_RUN_OLD=new"};
    CHECK(std::equal(lines.begin(), lines.end(), std::begin(expected),
                     std::end(expected)));
    CHECK(run_shell("echo $DFTU_RUN_OLD").output == "old\n");
}

TEST_CASE("run_program works in a process with closed standard streams") {
    for (int closed = 0; closed < 8; ++closed) {
        CAPTURE(closed);
        const pid_t child = ::fork();
        REQUIRE(child >= 0);
        if (child == 0) {
            for (int stream = 0; stream < 3; ++stream)
                if ((closed & (1 << stream)) != 0) ::close(stream);
            const dstd::CStringView args[] = {"-c", "echo out; echo err >&2"};
            const auto ran = dstd::internal::run_program("/bin/sh", args);
            ::_exit(ran.has_value() && ran->code == 0 &&
                            ran->output == "out\nerr\n"
                        ? 0
                        : 1);
        }
        int status = 0;
        REQUIRE(::waitpid(child, &status, 0) == child);
        CHECK(WIFEXITED(status));
        CHECK(WEXITSTATUS(status) == 0);
    }
}

TEST_CASE("run_program gives the program none of its own pipes") {
    // The sleep closes its standard streams, so only a leaked pipe end could
    // keep the output open until it ends.
    const auto ran = run_shell("sleep 30 >/dev/null 2>&1 </dev/null & echo $!");
    CHECK(ran.code == 0);
    const auto stopped = run_shell(dstd::String("kill ") + ran.output);
    CHECK(stopped.code == 0);
}

TEST_CASE("process_id is this process, and its own in a forked child") {
    const std::uint64_t own = dstd::internal::process_id();
    CHECK(dstd::process_is_alive(own));
    CHECK(own == dstd::internal::process_id());

    const pid_t child = ::fork();
    REQUIRE(child >= 0);
    if (child == 0) ::_exit(dstd::internal::process_id() == own ? 1 : 0);
    int status = 0;
    REQUIRE(::waitpid(child, &status, 0) == child);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
}
