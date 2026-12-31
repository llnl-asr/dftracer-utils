// SPDX-License-Identifier: MIT
// The coroutine monitor reads its environment once, so each case runs one
// scenario in a process of its own and reads the CSV and the report.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/symbolize.h>
#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/coro/async_mutex.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/coro/time.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/coro/when_any.h>
#include <dftracer/utils/coro/yield.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/asan.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <memory/fresh_process.h>
#include <scoped_env.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unix_process.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <thread>

using namespace dftracer::utils;

namespace {

using Strings = dstd::Vector<dstd::String>;

// Each coroutine body is a function of its own, so its name in the report
// tells it apart.
coro::CoroTask<void> leaf() { co_await coro::yield(); }
coro::CoroTask<void> late() { co_await coro::yield(); }
coro::CoroTask<int> ready() { co_return 1; }
// The time can pass before the sleep suspends. The yield always waits.
coro::CoroTask<void> asleep() {
    co_await coro::sleep(std::chrono::milliseconds(1));
    co_await coro::yield();
}

// Spawns `late` after the task it awaited is done.
coro::CoroTask<void> branch(coro::Scope& scope) {
    co_await coro::yield();
    co_await leaf();
    co_await asleep();
    (void)co_await ready();
    scope.spawn(late());
}

coro::CoroTask<void> top() {
    co_await coro::yield();
    co_await coro::with_scope([](coro::Scope& scope) -> coro::CoroTask<void> {
        scope.spawn(branch(scope));
        scope.spawn(branch(scope));
        co_return;
    });
}

coro::CoroTask<void> inner_failing() {
    co_await coro::yield();
    auto failure =
        coro::fail_with(dstd::Error(dstd::Condition::InvalidArgument, "no"));
    co_await failure;
}
coro::CoroTask<void> failing() {
    co_await coro::yield();
    co_await inner_failing();
}

constexpr int FAILURES = 20;
coro::CoroTask<void> fails_often() {
    co_await coro::yield();
    for (int i = 0; i < FAILURES; ++i) {
        const auto settled = co_await coro::settle(failing());
        if (!settled.error) co_return;
    }
    co_await leaf();
}

// The spawned one often gets the frame of the awaited one that failed.
coro::CoroTask<void> flaky(bool fails) {
    co_await coro::yield();
    if (!fails) co_return;
    auto failure =
        coro::fail_with(dstd::Error(dstd::Condition::InvalidArgument, "no"));
    co_await failure;
}
coro::CoroTask<void> fails_at_once() {
    auto failure =
        coro::fail_with(dstd::Error(dstd::Condition::InvalidArgument, "no"));
    co_await failure;
}
coro::CoroTask<void> above_flaky() { co_await flaky(true); }
coro::CoroTask<void> above_at_once() { co_await fails_at_once(); }
coro::CoroTask<void> fails_then_spawns() {
    co_await coro::yield();
    for (int i = 0; i < FAILURES; ++i) {
        const auto settled = co_await coro::settle(above_flaky());
        if (!settled.error) co_return;
        co_await coro::with_scope(
            [](coro::Scope& scope) -> coro::CoroTask<void> {
                scope.spawn(flaky(false));
                co_return;
            });
    }
    for (int i = 0; i < FAILURES; ++i) {
        const auto settled = co_await coro::settle(above_at_once());
        if (!settled.error) co_return;
    }
}

// Starts `late` before a queue saw it or `above_early`.
coro::CoroTask<void> early(coro::Scope& scope, bool waits) {
    scope.spawn(late());
    if (waits) co_await coro::yield();
}
coro::CoroTask<void> above_early(coro::Scope& scope, bool waits) {
    co_await early(scope, waits);
}
coro::CoroTask<void> starts_early() {
    co_await coro::yield();
    co_await coro::with_scope([](coro::Scope& scope) -> coro::CoroTask<void> {
        co_await above_early(scope, true);
        co_await above_early(scope, false);
    });
}

std::atomic<int> g_waiting{0};
coro::CoroTask<void> parked() {
    ++g_waiting;
    co_await coro::sleep(std::chrono::hours(1));
}
coro::CoroTask<void> above_parked() { co_await parked(); }

constexpr int PARKED = 8;
coro::CoroTask<void> stops_parked() {
    co_await coro::with_scope([](coro::Scope& scope) -> coro::CoroTask<void> {
        for (int i = 0; i < PARKED; ++i) scope.spawn(above_parked());
        while (g_waiting.load() < PARKED)
            co_await coro::sleep(std::chrono::milliseconds(1));
        // The last one still has to reach its wait.
        co_await coro::sleep(std::chrono::milliseconds(20));
        scope.request_stop();
    });
}

constexpr int CHAIN = 3000;
coro::CoroTask<void> chain(coro::Scope& scope, int left) {
    co_await coro::yield();
    if (left > 1) scope.spawn(chain(scope, left - 1));
}

constexpr int CROWD = 2000;
coro::CoroTask<void> crowd() {
    co_await coro::with_scope([](coro::Scope& scope) -> coro::CoroTask<void> {
        for (int i = 0; i < CROWD; ++i) scope.spawn(leaf());
        co_return;
    });
}

// Each `member` waits, and then awaits one `leaf`.
coro::CoroTask<void> member() {
    co_await coro::yield();
    co_await leaf();
}
coro::CoroTask<void> member_error() {
    co_await member();
    auto failure =
        coro::fail_with(dstd::Error(dstd::Condition::InvalidArgument, "no"));
    co_await failure;
}
dstd::Vector<coro::CoroTask<void>> members(int count) {
    dstd::Vector<coro::CoroTask<void>> out;
    for (int i = 0; i < count; ++i) out.push_back(member());
    return out;
}
constexpr int MEMBERS = 5;
coro::CoroTask<int> racer() {
    co_await coro::yield();
    co_await leaf();
    co_return 1;
}
coro::CoroTask<void> all_of_vector() {
    co_await coro::when_all(members(MEMBERS));
    co_await asleep();
}
coro::CoroTask<void> all_of_tuple() {
    (void)co_await coro::when_all(member(), member(), member());
    co_await asleep();
}
coro::CoroTask<void> all_of_failing() {
    (void)co_await coro::when_all(member(), member_error(), member());
}
coro::CoroTask<void> any_of_vector() {
    dstd::Vector<coro::CoroTask<int>> racers;
    for (int i = 0; i < MEMBERS; ++i) racers.push_back(racer());
    (void)co_await coro::when_any(std::move(racers));
    co_await asleep();
}
coro::CoroTask<void> any_of_tuple() {
    (void)co_await coro::when_any(racer(), racer(), racer());
    co_await asleep();
}
coro::CoroTask<void> all_of_nested() {
    (void)co_await coro::when_all(all_of_vector(), all_of_tuple(),
                                  all_of_vector());
    co_await asleep();
}

constexpr int ITEMS = 4;
coro::CoroTask<void> fetch() { co_await coro::yield(); }
coro::AsyncGenerator<int> source() {
    for (int i = 0; i < ITEMS; ++i) {
        co_await fetch();
        co_yield i;
    }
}
// Reads a generator and is read by one.
coro::AsyncGenerator<int> doubled() {
    auto from = source();
    while (true) {
        const auto item = co_await from.next();
        if (!item) break;
        co_await leaf();
        co_yield 2 * *item;
    }
}
coro::CoroTask<void> reads(coro::Scope& scope) {
    auto from = doubled();
    while (true) {
        const auto item = co_await from.next();
        if (!item) break;
        scope.spawn(late());
        co_await asleep();
    }
}
coro::AsyncGenerator<int> at_once() {
    co_yield 1;
    co_yield 2;
}
coro::CoroTask<void> reads_at_once() {
    auto from = at_once();
    while (true) {
        const auto item = co_await from.next();
        if (!item) break;
        co_await leaf();
    }
}

// The unlock resumes the next one in place, on the stack of this one.
coro::CoroTask<void> locked() { co_await coro::yield(); }
coro::CoroTask<void> locks(coro::AsyncMutex& mutex, coro::Scope& scope) {
    co_await mutex.lock();
    co_await locked();
    mutex.unlock();
    scope.spawn(late());
    co_await leaf();
}
coro::CoroTask<void> locks_in_turn() {
    coro::AsyncMutex mutex;
    co_await coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
        for (int i = 0; i < MEMBERS; ++i) scope.spawn(locks(mutex, scope));
        co_return;
    });
}

// The last child, which this one did not spawn itself, resumes the join.
coro::CoroTask<void> spawns_last(coro::Scope& scope) {
    co_await coro::yield();
    scope.spawn(asleep());
}
coro::CoroTask<void> joins() {
    coro::Scope scope(co_await coro::this_coro::executor);
    scope.spawn(spawns_last(scope));
    co_await scope.join_quietly();
    co_await leaf();
    // Runs other work inside the slice in which the last child ended.
    dftu_utils_test::ok(member().get());
    co_await fetch();
}

coro::CoroTask<void> blocks() {
    co_await coro::yield();
    dftu_utils_test::ok(member().get());
    co_await asleep();
}

coro::CoroTask<void> each_shape() {
    co_await all_of_vector();
    co_await all_of_tuple();
    (void)co_await coro::settle(all_of_failing());
    co_await any_of_vector();
    co_await any_of_tuple();
    co_await all_of_nested();
    co_await coro::with_scope([](coro::Scope& scope) { return reads(scope); });
    co_await reads_at_once();
    co_await locks_in_turn();
    co_await joins();
    co_await blocks();
}

// Spawns nothing, so it needs no worker.
[[maybe_unused]] coro::CoroTask<void> branched() {
    co_await late();
    (void)co_await ready();
}

coro::CoroTask<void> waits_for_ever() {
    ++g_waiting;
    co_await coro::sleep(std::chrono::hours(1));
}
constexpr int PRINTERS = 32;
coro::CoroTask<void> ends_at_once() {
    ++g_waiting;
    co_return;
}
coro::CoroTask<void> spins_for_ever() {
    ++g_waiting;
    for (;;) co_await leaf();
}

template <class Task>
dstd::String name_of(const Task& task) {
    return common::symbolize_function(
        *static_cast<const void* const*>(task.handle().address()));
}

void run_and_stop(coro::CoroTask<void> task, std::size_t threads) {
    fresh_process::announce();
    Runtime rt(threads);
    dftu_utils_test::ok(rt.block_on(std::move(task)));
    rt.shutdown();
}

// Leaves the runtime and its tasks as they are when the process ends.
void run_and_leave(coro::CoroTask<void> (*task)(), int count) {
    fresh_process::announce();
    static Runtime* rt = new Runtime(2);
    for (int i = 0; i < count; ++i) (void)rt->submit(task());
    while (g_waiting.load() < count) std::this_thread::yield();
}

#ifndef _WIN32
// Forks a child that runs coroutines and ends as a program does. A child that
// hangs is stopped and fails the case. Its stderr is `child_stderr`.
void fork_a_child(int child_stderr = STDERR_FILENO) {
    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);
    if (pid == 0) {
        ::dup2(child_stderr, STDERR_FILENO);
#ifdef DFTRACER_UTILS_MEMORY_ASAN
        // A thread that the child lost can hold a lock of ASan for ever.
        ::_exit(0);
#endif
        (void)branched().get();
        std::exit(0);
    }
    int status = 0;
    pid_t ended = 0;
    for (int i = 0; i < 6000 && ended == 0; ++i) {
        ended = ::waitpid(pid, &status, WNOHANG);
        if (ended == 0)
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    if (ended == 0) {
        ::kill(pid, SIGKILL);
        ::waitpid(pid, &status, 0);
    }
    REQUIRE(ended == pid);
    CHECK(status == 0);
}

#endif

// Writes to the pipe end `to` until it takes no more.
void fill(int to) {
#ifdef _WIN32
    const auto pipe = reinterpret_cast<HANDLE>(::_get_osfhandle(to));
    DWORD mode = PIPE_NOWAIT;
    REQUIRE(::SetNamedPipeHandleState(pipe, &mode, nullptr, nullptr) != 0);
    for (DWORD wrote = 1; wrote == 1;)
        REQUIRE(::WriteFile(pipe, "", 1, &wrote, nullptr) != 0);
    mode = PIPE_WAIT;
    REQUIRE(::SetNamedPipeHandleState(pipe, &mode, nullptr, nullptr) != 0);
#else
    const int flags = ::fcntl(to, F_GETFL);
    REQUIRE(::fcntl(to, F_SETFL, flags | O_NONBLOCK) == 0);
    while (::write(to, "", 1) == 1) {
    }
    REQUIRE(::fcntl(to, F_SETFL, flags) == 0);
#endif
}

// Starts a runtime whose workers print to a stderr that is full, and returns
// the end to read it from.
int start_printers() {
    fresh_process::announce();
    static Runtime* rt = new Runtime(2);
    int ends[2];
    REQUIRE(::pipe(ends) == 0);
    fill(ends[1]);
    REQUIRE(::dup2(ends[1], STDERR_FILENO) != -1);
    for (int i = 0; i < PRINTERS; ++i) (void)rt->submit(ends_at_once());
    while (g_waiting.load() < 1) std::this_thread::yield();
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    return ends[0];
}

void read_later(int from) {
    dstd::Thread([from] {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        char text[4096];
        while (::read(from, text, sizeof(text)) > 0) {
        }
    }).detach();
}

}  // namespace

TEST_CASE("run top" * doctest::skip()) { run_and_stop(top(), 1); }
TEST_CASE("run top wide" * doctest::skip()) { run_and_stop(top(), 4); }
TEST_CASE("run failures" * doctest::skip()) { run_and_stop(fails_often(), 1); }
TEST_CASE("run failures then spawns" * doctest::skip()) {
    run_and_stop(fails_then_spawns(), 1);
}
TEST_CASE("run early" * doctest::skip()) { run_and_stop(starts_early(), 2); }
TEST_CASE("run stops" * doctest::skip()) { run_and_stop(stops_parked(), 4); }
TEST_CASE("run crowd" * doctest::skip()) { run_and_stop(crowd(), 4); }
TEST_CASE("run shapes" * doctest::skip()) { run_and_stop(each_shape(), 1); }
TEST_CASE("run shapes wide" * doctest::skip()) {
    run_and_stop(each_shape(), 4);
}
TEST_CASE("run chain" * doctest::skip()) {
    const auto links = []() -> coro::CoroTask<void> {
        co_await coro::with_scope(
            [](coro::Scope& scope) { return chain(scope, CHAIN); });
    };
    run_and_stop(links(), 1);
}
TEST_CASE("leave waiting" * doctest::skip()) {
    run_and_leave(waits_for_ever, 3);
}
TEST_CASE("leave spinning" * doctest::skip()) {
    run_and_leave(spins_for_ever, 4);
}
// The monitor prints a line for each end, and nobody reads stderr until the
// report had time to pass the workers that wait in that print.
TEST_CASE("leave printing" * doctest::skip()) { read_later(start_printers()); }
#ifndef _WIN32
TEST_CASE("fork printing" * doctest::skip()) {
    const int from = start_printers();
    // The runtime of the child logs a line, which must not wait for a reader.
    const int null_fd = ::open("/dev/null", O_WRONLY | O_CLOEXEC);
    REQUIRE(null_fd >= 0);
    fork_a_child(null_fd);
    read_later(from);
}
// A thread that holds the lock of stderr forks while another one starts the
// monitor, which has a fault to print.
TEST_CASE("fork at start" * doctest::skip()) {
    fresh_process::announce();
    ::flockfile(stderr);
    dstd::Thread starts([] { const Runtime rt(1); });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    const pid_t pid = ::fork();
    if (pid == 0) ::_exit(0);
    ::funlockfile(stderr);
    REQUIRE(pid > 0);
    int status = 0;
    CHECK(::waitpid(pid, &status, 0) == pid);
    CHECK(status == 0);
    starts.join();
}
TEST_CASE("fork idle" * doctest::skip()) {
    run_and_leave(waits_for_ever, 3);
    static Runtime* rt = new Runtime(1);
    dftu_utils_test::ok(rt->block_on(leaf()));
    fork_a_child();
}
#endif

namespace {

struct Row {
    long long id = 0;
    long long parent = 0;
    dstd::String kind;
    dstd::String name;
    long long spawn_tid = 0;
    long long finish_tid = 0;
    long long micros = 0;
};

// RFC 4180: a quoted field can hold a comma and "" for one quote.
dstd::Vector<Strings> csv_records(dstd::StringView text) {
    dstd::Vector<Strings> out;
    Strings fields(1);
    bool quoted = false;
    for (std::size_t i = 0; i < text.size(); ++i) {
        const char c = text[i];
        if (quoted) {
            if (c != '"') {
                fields.back() += c;
            } else if (i + 1 < text.size() && text[i + 1] == '"') {
                fields.back() += c;
                ++i;
            } else {
                quoted = false;
            }
        } else if (c == '"' && fields.back().empty()) {
            quoted = true;
        } else if (c == ',') {
            fields.emplace_back();
        } else if (c == '\n') {
            out.push_back(std::move(fields));
            fields = Strings(1);
        } else {
            fields.back() += c;
        }
    }
    CHECK_MESSAGE(fields == Strings(1), "the CSV ends in the middle of a row");
    return out;
}

// The rows by id, each of them whole and with an id of its own.
dstd::Vector<Row> read_rows(dstd::PathView path) {
    const auto records = csv_records(
        dftu_utils_test::read_text(dstd::String(path.str()).c_str()));
    dstd::Vector<Row> rows;
    REQUIRE(!records.empty());
    CHECK(records[0] == Strings{"id", "parent", "kind", "coroutine",
                                "spawn_tid", "finish_tid", "micros"});
    for (std::size_t i = 1; i < records.size(); ++i) {
        const auto& r = records[i];
        REQUIRE(r.size() == 7);
        const auto number = [](dstd::StringView text) {
            const auto value = dstd::from_chars<long long>(text);
            REQUIRE(value.has_value());
            return *value;
        };
        rows.push_back({number(r[0]), number(r[1]), r[2], r[3], number(r[4]),
                        number(r[5]), number(r[6])});
        CHECK(rows.back().micros >= 0);
        CHECK(!rows.back().name.empty());
    }
    std::sort(rows.begin(), rows.end(),
              [](const Row& a, const Row& b) { return a.id < b.id; });
    for (std::size_t i = 1; i < rows.size(); ++i)
        CHECK(rows[i - 1].id != rows[i].id);
    return rows;
}

struct Report {
    fresh_process::Result process;
    dstd::Vector<Row> rows;
};

// `leaks` when the case leaves a runtime behind, whose memory stays live.
Report run(dstd::StringView test_case, dstd::CStringView mode,
           bool leaks = false) {
    dftu_utils_test::ScopedTestDir dir("monitor");
    const dstd::String csv(dir.file("run.csv").str());
    const dftu_utils_test::ScopedEnv m("DFTRACER_UTILS_MONITOR", mode);
    const dftu_utils_test::ScopedEnv f("DFTRACER_UTILS_MONITOR_FILE", csv);
    const dftu_utils_test::ScopedEnv x("DFTRACER_UTILS_MEMORY_EXIT_CHECK",
                                       leaks ? "0" : "1");
    Report out;
    out.process = fresh_process::run(test_case, 300000);
    REQUIRE(out.process.ok());
    out.rows = read_rows(csv);
    return out;
}

dstd::Vector<Row> named(dstd::Span<const Row> rows, dstd::StringView name) {
    dstd::Vector<Row> out;
    for (const auto& r : rows)
        if (r.name == name) out.push_back(r);
    return out;
}

const Row* by_id(dstd::Span<const Row> rows, long long id) {
    for (const auto& r : rows)
        if (r.id == id) return &r;
    return nullptr;
}

// Whether `row` has an ancestor called `name`.
bool under(dstd::Span<const Row> rows, const Row& row, dstd::StringView name) {
    for (const Row* at = by_id(rows, row.parent); at != nullptr;
         at = by_id(rows, at->parent))
        if (at->name == name) return true;
    return false;
}

// The lines of the report of `process` after the one that starts with `title`.
Strings report_lines(const fresh_process::Result& process,
                     dstd::StringView title) {
    Strings out;
    bool inside = false;
    dstd::StringView rest = process.output;
    while (!rest.empty()) {
        const auto end = std::min(rest.find('\n'), rest.size());
        const auto line = rest.substr(0, end);
        rest.remove_prefix(std::min(end + 1, rest.size()));
        if (inside && line.find(" ms]") == dstd::StringView::npos &&
            title.find("tree") != dstd::StringView::npos)
            break;
        if (inside) out.emplace_back(line);
        if (line.starts_with(title)) inside = true;
    }
    return out;
}

// What the tree must show for `rows`: one line for each, under its parent.
void expected_tree(dstd::Span<const Row> rows, long long parent, int depth,
                   Strings& out) {
    for (const auto& r : rows) {
        if (r.parent != parent) continue;
        out.push_back(dstd::fmt<"{} [{}] {}">(depth, r.kind, r.name));
        expected_tree(rows, r.id, depth + 1, out);
    }
}

}  // namespace

TEST_CASE("the tree puts each coroutine under the one that started it") {
    for (const char* test_case : {"run top", "run top wide"}) {
        for (const char* mode : {"tree", "deep"}) {
            CAPTURE(test_case);
            CAPTURE(mode);
            const bool deep = dstd::StringView(mode) == "deep";
            const auto report = run(test_case, mode);
            const auto& rows = report.rows;
            coro::Scope scope(nullptr);
            const auto branch_name = name_of(branch(scope));

            std::size_t roots = 0;
            for (const auto& r : rows) {
                CAPTURE(r.name);
                if (r.parent == -1) {
                    ++roots;
                    CHECK(r.kind == "task");
                } else {
                    CHECK(by_id(rows, r.parent) != nullptr);
                    CHECK(r.parent < r.id);
                }
            }
            CHECK(roots == 1);
            CHECK(named(rows, name_of(top())).size() == 1);
            CHECK(named(rows, branch_name).size() == 2);
            for (const auto& r : named(rows, branch_name))
                CHECK(under(rows, r, name_of(top())));
            for (const auto& name : {name_of(leaf()), name_of(asleep())}) {
                CHECK(named(rows, name).size() == 2);
                for (const auto& r : named(rows, name)) {
                    REQUIRE(by_id(rows, r.parent) != nullptr);
                    CHECK(by_id(rows, r.parent)->name == branch_name);
                }
            }
            // A task that never waits shows in deep mode only.
            CHECK(named(rows, name_of(ready())).size() == (deep ? 2 : 0));
            CHECK(named(rows, name_of(late())).size() == 2);
            for (const auto& r : named(rows, name_of(late()))) {
                CHECK(under(rows, r, branch_name));
                CHECK(!under(rows, r, name_of(leaf())));
                CHECK(!under(rows, r, name_of(asleep())));
            }

            Strings expected;
            expected_tree(rows, -1, 0, expected);
            Strings shown;
            for (const auto& line :
                 report_lines(report.process,
                              "=== dftracer-utils monitor coroutine tree")) {
                const auto start = line.find('[');
                REQUIRE(start != dstd::String::npos);
                const auto end = std::min(line.find(" @t"), line.rfind(" ["));
                shown.push_back(dstd::fmt<"{} {}">(
                    start / 2,
                    dstd::StringView(line).substr(start, end - start)));
            }
            CHECK(shown == expected);
        }
    }
}

TEST_CASE("the tree shows who awaits each task of a combinator") {
    for (const char* test_case : {"run shapes", "run shapes wide"}) {
        for (const char* mode : {"tree", "deep"}) {
            CAPTURE(test_case);
            CAPTURE(mode);
            const auto rows = run(test_case, mode).rows;
            const auto children = [&](const Row& row, dstd::StringView name) {
                std::size_t count = 0;
                for (const auto& r : rows)
                    if (r.parent == row.id && r.name == name) ++count;
                return count;
            };
            const auto each_has =
                [&](dstd::StringView parent, std::size_t parents,
                    dstd::StringView name, std::size_t count) {
                    CAPTURE(parent);
                    CAPTURE(name);
                    const auto found = named(rows, parent);
                    CHECK(found.size() == parents);
                    for (const auto& r : found)
                        CHECK(children(r, name) == count);
                };
            coro::Scope scope(nullptr);
            coro::AsyncMutex mutex;
            const auto shape = name_of(each_shape());
            for (const auto& name :
                 {name_of(all_of_vector()), name_of(all_of_tuple()),
                  name_of(all_of_failing()), name_of(any_of_vector()),
                  name_of(any_of_tuple()), name_of(all_of_nested()),
                  name_of(reads_at_once()), name_of(locks_in_turn()),
                  name_of(joins()), name_of(blocks())})
                each_has(shape, 1, name, 1);

            each_has(name_of(all_of_vector()), 3, name_of(member()), MEMBERS);
            each_has(name_of(all_of_vector()), 3, name_of(asleep()), 1);
            each_has(name_of(all_of_tuple()), 2, name_of(member()), 3);
            each_has(name_of(all_of_tuple()), 2, name_of(asleep()), 1);
            each_has(name_of(all_of_failing()), 1, name_of(member()), 2);
            each_has(name_of(all_of_failing()), 1, name_of(member_error()), 1);
            each_has(name_of(member_error()), 1, name_of(member()), 1);
            each_has(name_of(all_of_nested()), 1, name_of(all_of_vector()), 2);
            each_has(name_of(all_of_nested()), 1, name_of(all_of_tuple()), 1);
            each_has(name_of(all_of_nested()), 1, name_of(asleep()), 1);
            // A member that lost before it started has no row, so only one
            // worker makes sure that two of them race.
            const std::size_t racing =
                dstd::StringView(test_case) == "run shapes" ? 2 : 1;
            for (const auto& name :
                 {name_of(any_of_vector()), name_of(any_of_tuple())}) {
                each_has(name, 1, name_of(asleep()), 1);
                CHECK(children(named(rows, name).at(0), name_of(racer())) >=
                      racing);
            }
            for (const auto& r : named(rows, name_of(racer()))) {
                CHECK(children(r, name_of(leaf())) <= 1);
                const Row* race = by_id(rows, r.parent);
                REQUIRE(race != nullptr);
                CHECK((race->name == name_of(any_of_vector()) ||
                       race->name == name_of(any_of_tuple())));
            }

            each_has(name_of(reads(scope)), 1, name_of(late()), 0);
            each_has(name_of(reads(scope)), 1, name_of(asleep()), ITEMS);
            // fetch <- source <- doubled <- reads
            const auto fetches = named(rows, name_of(fetch()));
            REQUIRE(fetches.size() == ITEMS + 1);
            const Row* from = by_id(rows, fetches[0].parent);
            REQUIRE(from != nullptr);
            CHECK(children(*from, name_of(fetch())) == ITEMS);
            const Row* twice = by_id(rows, from->parent);
            REQUIRE(twice != nullptr);
            CHECK(children(*twice, name_of(leaf())) == ITEMS);
            REQUIRE(by_id(rows, twice->parent) != nullptr);
            CHECK(by_id(rows, twice->parent)->name == name_of(reads(scope)));

            each_has(name_of(reads_at_once()), 1, name_of(leaf()), 2);
            // A generator that never waits shows in deep mode only.
            const auto reader = named(rows, name_of(reads_at_once())).at(0);
            CHECK(std::count_if(rows.begin(), rows.end(), [&](const Row& r) {
                      return r.parent == reader.id;
                  }) == (dstd::StringView(mode) == "deep" ? 3 : 2));

            each_has(name_of(locks(mutex, scope)), MEMBERS, name_of(leaf()), 1);
            each_has(name_of(locks(mutex, scope)), MEMBERS, name_of(locked()),
                     1);
            each_has(name_of(joins()), 1, name_of(leaf()), 1);
            each_has(name_of(joins()), 1, name_of(fetch()), 1);
            each_has(name_of(blocks()), 1, name_of(asleep()), 1);
            // A scope runs a spawned task in a coroutine of its own.
            std::size_t read_lates = 0;
            std::size_t lock_lates = 0;
            for (const auto& r : named(rows, name_of(late()))) {
                const Row* runner = by_id(rows, r.parent);
                REQUIRE(runner != nullptr);
                const Row* spawner = by_id(rows, runner->parent);
                REQUIRE(spawner != nullptr);
                if (spawner->name == name_of(reads(scope))) ++read_lates;
                if (spawner->name == name_of(locks(mutex, scope))) ++lock_lates;
            }
            CHECK(read_lates == ITEMS);
            CHECK(lock_lates == MEMBERS);
        }
    }
}

TEST_CASE("the summary counts each coroutine once") {
    for (const char* mode : {"summary", "1", "trace"}) {
        CAPTURE(mode);
        const auto report = run("run crowd", mode);
        CHECK(named(report.rows, name_of(leaf())).size() == CROWD);
        dstd::HashMap<dstd::String, long long> expected;
        for (const auto& r : report.rows)
            ++expected[dstd::fmt<"[{}] {}">(r.kind, r.name)];
        dstd::HashMap<dstd::String, long long> shown;
        const auto lines =
            report_lines(report.process, "=== dftracer-utils monitor summary");
        for (std::size_t i = 1; i < lines.size(); ++i) {
            const dstd::StringView line = lines[i];
            const auto start = line.find('[');
            if (start == dstd::StringView::npos) continue;
            const auto digit = line.find_first_not_of(' ');
            const auto count = dstd::from_chars<long long>(
                line.substr(digit, line.find(' ', digit) - digit));
            REQUIRE(count.has_value());
            CHECK(shown.emplace(line.substr(start), *count).second);
        }
        CHECK(shown.size() == expected.size());
        for (const auto& [name, count] : expected) {
            CAPTURE(name);
            CHECK(shown[name] == count);
        }

        std::size_t traced = 0;
        dstd::StringView rest = report.process.output;
        for (auto at = rest.find("[monitor] "); at != dstd::StringView::npos;
             at = rest.find("[monitor] ", at + 1))
            ++traced;
        CHECK(traced ==
              (dstd::StringView(mode) == "trace" ? report.rows.size() : 0));
    }
}

TEST_CASE("a task that fails is one coroutine each time") {
    for (const char* mode : {"tree", "deep"}) {
        CAPTURE(mode);
        const auto rows = run("run failures", mode).rows;
        CHECK(named(rows, name_of(failing())).size() == FAILURES);
        CHECK(named(rows, name_of(inner_failing())).size() == FAILURES);
        for (const auto& r : rows) CHECK(r.finish_tid >= 0);
        for (const auto& r : named(rows, name_of(inner_failing()))) {
            const Row* outer = by_id(rows, r.parent);
            REQUIRE(outer != nullptr);
            CHECK(outer->name == name_of(failing()));
            CHECK(outer->micros >= r.micros);
        }
        for (const auto& name : {name_of(failing()), name_of(leaf())}) {
            for (const auto& r : named(rows, name)) {
                REQUIRE(by_id(rows, r.parent) != nullptr);
                CHECK(by_id(rows, r.parent)->name == name_of(fails_often()));
            }
        }
    }
}

TEST_CASE("a frame that comes again is another coroutine") {
    for (const char* mode : {"tree", "deep"}) {
        CAPTURE(mode);
        const bool deep = dstd::StringView(mode) == "deep";
        const auto rows = run("run failures then spawns", mode).rows;
        std::size_t awaited = 0;
        const auto both = named(rows, name_of(flaky(false)));
        for (const auto& r : both) {
            CHECK(r.finish_tid >= 0);
            const Row* parent = by_id(rows, r.parent);
            REQUIRE(parent != nullptr);
            if (parent->name == name_of(above_flaky())) ++awaited;
        }
        CHECK(both.size() == 2 * FAILURES);
        CHECK(awaited == FAILURES);
        // One that never waited shows in deep mode only, also when it failed.
        CHECK(named(rows, name_of(fails_at_once())).size() ==
              (deep ? FAILURES : 0));
    }
}

TEST_CASE("a coroutine started before the first wait has its true parent") {
    for (const char* mode : {"tree", "deep"}) {
        CAPTURE(mode);
        const auto rows = run("run early", mode).rows;
        coro::Scope scope(nullptr);
        const auto lates = named(rows, name_of(late()));
        CHECK(lates.size() == 2);
        const auto early_name = name_of(early(scope, false));
        for (const auto& r : lates) CHECK(under(rows, r, early_name));
        const auto parents = named(rows, early_name);
        CHECK(parents.size() == 2);
        for (const auto& r : parents) {
            const Row* above = by_id(rows, r.parent);
            REQUIRE(above != nullptr);
            CHECK(above->name == name_of(above_early(scope, false)));
            CHECK(by_id(rows, above->parent) != nullptr);
        }
    }
}

TEST_CASE("a task that is stopped ends when it is stopped") {
    for (const char* mode : {"tree", "deep"}) {
        CAPTURE(mode);
        const auto rows = run("run stops", mode).rows;
        CHECK(named(rows, name_of(parked())).size() == PARKED);
        CHECK(named(rows, name_of(above_parked())).size() == PARKED);
        for (const auto& r : rows) {
            CAPTURE(r.name);
            CHECK(r.finish_tid >= 0);
        }
    }
}

TEST_CASE("a long chain of spawns gives a tree of one line for each") {
    const auto report = run("run chain", "tree");
    const auto lines = report_lines(
        report.process, "=== dftracer-utils monitor coroutine tree");
    CHECK(lines.size() == report.rows.size());
    CHECK(report.rows.size() >= CHAIN);
    for (const auto& line : lines) CHECK(line.size() < 300);
}

TEST_CASE("a coroutine that is live at exit has its row") {
    for (const char* mode : {"1", "tree", "deep", "trace"}) {
        CAPTURE(mode);
        const auto rows = run("leave waiting", mode, true).rows;
        const auto waiting = named(rows, name_of(waits_for_ever()));
        CHECK(waiting.size() == 3);
        for (const auto& r : waiting) CHECK(r.finish_tid == -1);
    }
}

TEST_CASE("the report can come while workers run") {
    for (int round = 0; round < 5; ++round)
        CHECK(!run("leave spinning", "1", true).rows.empty());
}

TEST_CASE("a coroutine that ended has its row when the report comes first") {
    const auto rows = run("leave printing", "trace", true).rows;
    CHECK(std::count_if(rows.begin(), rows.end(), [](const Row& r) {
              return r.kind == "task";
          }) == PRINTERS);
}

#ifndef _WIN32
TEST_CASE("a forked child writes no report and no row") {
    for (const char* mode : {"1", "tree", "deep", "trace"}) {
        CAPTURE(mode);
        const auto report = run("fork idle", mode, true);
        CHECK(named(report.rows, name_of(waits_for_ever())).size() == 3);
        CHECK(named(report.rows, name_of(leaf())).size() == 1);
        CHECK(named(report.rows, name_of(late())).empty());
        const dstd::StringView output = report.process.output;
        const auto title = output.find("=== dftracer-utils monitor");
        REQUIRE(title != dstd::StringView::npos);
        CHECK(output.find("=== dftracer-utils monitor", title + 1) ==
              dstd::StringView::npos);
    }
}

TEST_CASE("a forked child ends while a worker of its parent prints") {
    const auto rows = run("fork printing", "trace", true).rows;
    CHECK(std::count_if(rows.begin(), rows.end(), [](const Row& r) {
              return r.kind == "task";
          }) == PRINTERS);
}
#endif

// Linux only: there the name of a function without a symbol starts with the
// program's. macOS always has a symbol, which has no comma or quote.
#if defined(__linux__)
TEST_CASE("a name with a comma and a quote is one field") {
    dftu_utils_test::ScopedTestDir dir("monitor");
    const dstd::String csv(dir.file("run.csv").str());
    const auto program = dir.file("a,\"b");
    if (!dftu_utils_test::has_symlink(
            dstd::PathView(fresh_process::self_path().c_str()), program))
        return;
    const dftu_utils_test::ScopedEnv f("DFTRACER_UTILS_MONITOR_FILE", csv);
    const dstd::String args[] = {"--test-case=run top", "--no-skip"};
    int code = -1;
    (void)dftu_utils_test::run_process_capture(
        dstd::String(program.str()), args, /*capture_stderr=*/true, &code);
    CHECK(code == 0);
    const auto rows = read_rows(csv);
    CHECK(rows.size() > 5);
    CHECK(std::any_of(rows.begin(), rows.end(), [](const Row& r) {
        return r.name.starts_with("a,\"b+0x");
    }));
    CHECK(dftu_utils_test::read_text(csv.c_str()).find("\"a,\"\"b+0x") !=
          dstd::String::npos);
}
#endif

TEST_CASE("the variables pick what is written") {
    dftu_utils_test::ScopedTestDir dir("monitor");
    const dstd::String csv(dir.file("run.csv").str());
    const auto run_with = [](dstd::Vector<dstd::String> pairs,
                             dstd::StringView scenario = "run top") {
        dstd::Vector<dstd::UniquePtr<dftu_utils_test::ScopedEnv>> held;
        for (const char* name :
             {"DFTRACER_UTILS_MONITOR", "DFTRACER_UTILS_MONITOR_FILE",
              "DFTRACER_UTILS_MONITOR_MIN_US"})
            held.push_back(dstd::make_unique<dftu_utils_test::ScopedEnv>(name));
        for (std::size_t i = 0; i < pairs.size(); i += 2)
            held.push_back(dstd::make_unique<dftu_utils_test::ScopedEnv>(
                pairs[i], pairs[i + 1]));
        const auto result = fresh_process::run(scenario, 300000);
        CHECK(result.ok());
        return dstd::String(result.output);
    };
    const auto has = [](dstd::StringView text, dstd::StringView part) {
        return text.find(part) != dstd::StringView::npos;
    };
    CHECK(!has(run_with({}), "monitor"));
    CHECK(!has(run_with({"DFTRACER_UTILS_MONITOR", "0"}), "monitor"));
    CHECK(!has(run_with({"DFTRACER_UTILS_MONITOR", "false"}), "monitor"));
    CHECK(has(run_with({"DFTRACER_UTILS_MONITOR", "yes"}), "monitor summary"));
    // The file alone turns it on.
    CHECK(
        has(run_with({"DFTRACER_UTILS_MONITOR_FILE", csv}), "monitor summary"));
    CHECK(read_rows(csv).size() > 5);

    // An hour hides every coroutine, in each output.
    const auto hidden = run_with(
        {"DFTRACER_UTILS_MONITOR", "trace", "DFTRACER_UTILS_MONITOR_FILE", csv,
         "DFTRACER_UTILS_MONITOR_MIN_US", "3600000000"});
    CHECK(!has(hidden, "monitor"));
    CHECK(read_rows(csv).empty());

    const auto wrong = run_with({"DFTRACER_UTILS_MONITOR", "tree",
                                 "DFTRACER_UTILS_MONITOR_MIN_US", "5ms"});
    CHECK(has(wrong, "DFTRACER_UTILS_MONITOR_MIN_US=5ms is not"));
    CHECK(has(wrong, "coroutine tree"));

    const auto unwritable = run_with(
        {"DFTRACER_UTILS_MONITOR", "tree", "DFTRACER_UTILS_MONITOR_FILE",
         dstd::String(dir.file("none/run.csv").str())});
    CHECK(has(unwritable, "cannot write"));
    CHECK(has(unwritable, "No such file"));
    CHECK(has(unwritable, "coroutine tree"));
#if defined(__linux__)
    CHECK(has(run_with({"DFTRACER_UTILS_MONITOR_FILE", "/dev/full"}),
              "rows are missing: write: No space"));
#endif
#if !defined(__EMSCRIPTEN__) && !defined(_WIN32)  // which cannot fork
    CHECK(has(run_with({"DFTRACER_UTILS_MONITOR_FILE",
                        dstd::String(dir.file("none/run.csv").str())},
                       "fork at start"),
              "cannot write"));
#endif
}
