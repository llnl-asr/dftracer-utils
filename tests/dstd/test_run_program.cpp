// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/process.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <stdlib.h>
#include <unix_process.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <iterator>

using namespace dftracer::utils;

namespace {

/// Runs this program as a child that does what @p args says, see main().
dstd::internal::ProgramResult run_child(
    dstd::Span<const dstd::CStringView> args,
    dstd::Span<const dstd::internal::EnvVar> env = {}) {
    auto ran =
        dstd::internal::run_program(dstd::internal::program_path(), args, env);
    REQUIRE(ran.has_value());
    // The runtime of Windows ends a line of text with two bytes.
    std::erase(ran->output, '\r');
    return *std::move(ran);
}

/// What a program of the system says about its environment.
dstd::String environment_of_child(
    dstd::Span<const dstd::internal::EnvVar> env = {}) {
#ifdef _WIN32
    const dstd::CStringView args[] = {"/c", "set"};
    auto ran = dstd::internal::run_program("C:\\Windows\\System32\\cmd.exe",
                                           args, env);
#else
    auto ran = dstd::internal::run_program("/usr/bin/env", {}, env);
#endif
    REQUIRE(ran.has_value());
    std::erase(ran->output, '\r');
    return std::move(ran->output);
}

constexpr std::size_t MUCH = 1000000;
#ifdef _WIN32
constexpr int KILLED = STATUS_CONTROL_C_EXIT;
#else
constexpr int KILLED = SIGKILL;
#endif

int child_main(int argc, char** argv) {
    const dstd::StringView job(argv[1]);
    if (job == "--child-exit") return std::atoi(argv[2]);
    if (job == "--child-streams") {
        const char* lines[] = {"one", "two", "three"};
        for (int i = 0; i < 3; ++i) {
            std::FILE* to = i == 1 ? stderr : stdout;
            std::fprintf(to, "%s\n", lines[i]);
            std::fflush(to);
        }
        return 7;
    }
    if (job == "--child-args")
        for (int i = 2; i < argc; ++i) std::printf("[%s]", argv[i]);
    if (job == "--child-much")
        for (std::size_t i = 0; i < MUCH; ++i) std::putchar('x');
#ifdef _WIN32
    if (job == "--child-set")
        ::SetEvent(
            reinterpret_cast<HANDLE>(std::strtoull(argv[2], nullptr, 10)));
#endif
    if (job == "--child-killed") {
#ifdef _WIN32
        ::TerminateProcess(::GetCurrentProcess(), static_cast<UINT>(KILLED));
#else
        ::kill(::getpid(), KILLED);
#endif
    }
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc > 1 && dstd::StringView(argv[1]).starts_with("--child-"))
        return child_main(argc, argv);
    doctest::Context context;
    context.applyCommandLine(argc, argv);
    return context.run();
}

TEST_CASE("run_program gives the exit code and both output streams in order") {
    const dstd::CStringView args[] = {"--child-streams"};
    const auto ran = run_child(args);
    CHECK(ran.end == dstd::internal::ProgramEnd::Exited);
    CHECK(ran.code == 7);
    CHECK(ran.output == "one\ntwo\nthree\n");
}

TEST_CASE("run_program passes each argument as it is") {
    const dstd::CStringView args[] = {"--child-args", "a b", "", "*",
                                      "\"q\" \\",     "\\\\"};
    CHECK(run_child(args).output == "[a b][][*][\"q\" \\][\\\\]");
}

TEST_CASE("run_program tells a killed program from one that exits") {
    const dstd::CStringView kill[] = {"--child-killed"};
    const auto killed = run_child(kill);
    CHECK(killed.end == dstd::internal::ProgramEnd::Killed);
    CHECK(killed.code == KILLED);

    // A shell reports a killed command with 128 plus the signal, and 127 for a
    // command that it cannot find.
    const dstd::CStringView exits[][2] = {{"--child-exit", "137"},
                                          {"--child-exit", "127"}};
    for (const auto& args : exits) {
        const auto exited = run_child(args);
        CHECK(exited.end == dstd::internal::ProgramEnd::Exited);
        CHECK(exited.code == std::atoi(args[1].c_str()));
    }
}

TEST_CASE("run_program takes more output than a pipe holds") {
    const dstd::CStringView args[] = {"--child-much"};
    const auto ran = run_child(args);
    CHECK(ran.end == dstd::internal::ProgramEnd::Exited);
    CHECK(ran.code == 0);
    CHECK(ran.output == dstd::String(MUCH, 'x'));
}

TEST_CASE("run_program that cannot start is an error, not an exit code") {
    const auto missing = dstd::internal::run_program("/no/such/program", {});
    REQUIRE_FALSE(missing.has_value());
    CHECK(missing.error().is(dstd::Condition::NotFound));
    CHECK(missing.error().message().find("/no/such/program") !=
          dstd::StringView::npos);

    CHECK_FALSE(dstd::internal::run_program(__FILE__, {}).has_value());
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
    // Not through a shell of Unix, which would hide a variable that is there
    // twice.
    const dstd::String listed = environment_of_child(env);
    dstd::Vector<dstd::StringView> lines;
    dstd::StringView rest(listed);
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
    CHECK(environment_of_child().find("DFTU_RUN_OLD=old\n") !=
          dstd::StringView::npos);
}

#ifndef _WIN32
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
    const auto run_shell = [](dstd::CStringView script) {
        const dstd::CStringView args[] = {"-c", script};
        return dstd::internal::run_program("/bin/sh", args).value();
    };
    const auto ran = run_shell("sleep 30 >/dev/null 2>&1 </dev/null & echo $!");
    CHECK(ran.code == 0);
    const auto stopped = run_shell(dstd::String("kill ") + ran.output);
    CHECK(stopped.code == 0);
}
#else
TEST_CASE("run_program gives the program no handle but its streams") {
    // An inherited handle has the same number in the child.
    SECURITY_ATTRIBUTES inherited{sizeof(inherited), nullptr, TRUE};
    const unix_process::Handle event(
        ::CreateEventW(&inherited, TRUE, FALSE, nullptr));
    REQUIRE(event != nullptr);
    const dstd::String number =
        dstd::to_string(reinterpret_cast<std::uintptr_t>(event.get()));
    const dstd::CStringView args[] = {"--child-set", number};
    CHECK(run_child(args).code == 0);
    CHECK(::WaitForSingleObject(event.get(), 0) == WAIT_TIMEOUT);

    // The child does reach the event when a program inherits all handles.
    dstd::String line;
    dstd::internal::append_quoted(line, dstd::internal::program_path());
    for (const dstd::CStringView arg : args)
        dstd::internal::append_quoted(line, arg);
    dstd::Vector<wchar_t> wide_line;
    REQUIRE(dstd::internal::widen(line, wide_line) == 0);
    STARTUPINFOW startup{};
    startup.cb = sizeof(startup);
    PROCESS_INFORMATION started{};
    REQUIRE(::CreateProcessW(nullptr, wide_line.data(), nullptr, nullptr, TRUE,
                             0, nullptr, nullptr, &startup, &started) != 0);
    const unix_process::Handle thread(started.hThread);
    const unix_process::Handle process(started.hProcess);
    const bool is_done =
        ::WaitForSingleObject(process.get(), 60000) == WAIT_OBJECT_0;
    if (!is_done) ::TerminateProcess(process.get(), 1);
    CHECK(is_done);
    CHECK(::WaitForSingleObject(event.get(), 0) == WAIT_OBJECT_0);
}
#endif

TEST_CASE("process_id is this process, and its own in a forked child") {
    const std::uint64_t own = dstd::internal::process_id();
    CHECK(dstd::process_is_alive(own));
    CHECK(own == dstd::internal::process_id());

#ifndef _WIN32
    const pid_t child = ::fork();
    REQUIRE(child >= 0);
    if (child == 0) ::_exit(dstd::internal::process_id() == own ? 1 : 0);
    int status = 0;
    REQUIRE(::waitpid(child, &status, 0) == child);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
#endif
}
