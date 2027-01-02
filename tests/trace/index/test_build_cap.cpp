// SPDX-License-Identifier: MIT
// An index build under a memory hard cap asks for its room: it leaves what the
// heap keeps back to small things, and a refused ask ends in an error or in the
// index that a build with no cap writes.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/cap_guard.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/cap_room.h>
#include <dftracer/utils/trace/index/file_charge.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/table/table_codec.h>
#include <dftracer/utils/trace/writer/output_writer.h>
#include <dftracer/utils/trace/writer/sink_plan.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <memory/fresh_process.h>
#include <scoped_env.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/index/trace_index_helpers.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index;
using dataframe::DataFrame;
using dataframe::Series;
using dataframe::TypeId;
using dftu_utils_test::ok;
using Dump = dstd::Vector<dftu_utils_test::IndexRecord>;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr std::uint64_t NEVER = std::numeric_limits<std::uint64_t>::max();
// A machine with 4 processors keeps 3.3 MiB or more back from what can be
// refused.
constexpr std::size_t KEPT_BACK = 3 * MIB;

std::atomic<std::size_t> g_top{0};

void note_top(memory::detail::CapProbe point) noexcept {
    if (point != memory::detail::CapProbe::BackChecked) return;
    const std::size_t backed = memory::detail::backed_total();
    std::size_t top = g_top.load();
    while (backed > top && !g_top.compare_exchange_weak(top, backed)) {
    }
}

// Keeps the most bytes the heap backed while it lives.
struct TopWatch {
    TopWatch() {
        g_top = 0;
        memory::detail::set_cap_probe(note_top);
    }
    ~TopWatch() { memory::detail::set_cap_probe(nullptr); }
    TopWatch(const TopWatch&) = delete;
    TopWatch& operator=(const TopWatch&) = delete;
};

// How long an ask of a build waits for room while this lives.
struct Wait {
    explicit Wait(std::int64_t ms) { g_cap_wait_ms = ms; }
    ~Wait() { g_cap_wait_ms = 0; }
    Wait(const Wait&) = delete;
    Wait& operator=(const Wait&) = delete;
};

// Refuses the asks of the builds from `from` on and before `to`.
struct Refusal {
    Refusal(std::uint64_t from, std::uint64_t to) {
        g_cap_asks = 0;
        g_cap_refuse_from = from;
        g_cap_refuse_to = to;
    }
    ~Refusal() {
        g_cap_refuse_from = NEVER;
        g_cap_refuse_to = NEVER;
    }
    Refusal(const Refusal&) = delete;
    Refusal& operator=(const Refusal&) = delete;

   private:
    Wait wait_{1};
};

// A hard cap with `room` bytes left for data.
std::size_t cap_with(std::size_t room) {
    default_runtime().wait_all();
    memory::detail::trim(memory::detail::Mode::All);
    return cap_for(memory::detail::backed_total() + room);
}

DataFrame rows(std::int64_t count) {
    dstd::Vector<std::int64_t> i;
    dstd::Vector<dstd::String> s;
    dstd::Vector<dstd::String> k;
    for (std::int64_t r = 0; r < count; ++r) {
        const auto n = dstd::hash::splitmix64(static_cast<std::uint64_t>(r));
        i.push_back(static_cast<std::int64_t>(n >> 1));
        s.push_back(dstd::fmt<"\"{}\\\t{}">(n, dstd::hash::splitmix64(n + 1)));
        k.push_back(dstd::fmt<"k{}">(r % 7));
    }
    DataFrame frame;
    for (const char* name : {"i", "s", "k"})
        frame.names.push_back(dstd::SharedString(dstd::StringView(name)));
    frame.columns.push_back(Series::flat(TypeId::Int64, i.data(), count));
    frame.columns.push_back(
        Series::strings(dstd::Span<const dstd::String>(s.data(), s.size())));
    frame.columns.push_back(
        Series::strings(dstd::Span<const dstd::String>(k.data(), k.size())));
    return frame;
}

// Writes `frame` and its index, in one file or in one for each `partition_by`.
dstd::Result<void> sink(const DataFrame& frame, dstd::Path path,
                        dstd::StringView partition_by = {}) {
    dstd::Vector<dstd::Pair<dstd::String, dstd::String>> options;
    options.emplace_back("level", "1");
    options.emplace_back("member_size", "2097152");
    options.emplace_back("build_index", "true");
    if (!partition_by.empty())
        options.emplace_back("partition_by", partition_by);
    auto plan = trace::writer::output_sink_plan(
        frame.lazy(), trace::writer::OutputRows::Records, std::move(path),
        std::move(options));
    if (!plan) return plan.error();
    auto done = default_runtime().block_on(
        coro::named("index_cap_sink", plan->collect()));
    if (!done) return done.error();
    return {};
}

enum class Lines { Events, Short };

// A gzip trace of `text_bytes` of events, over members of 2 MiB. Short lines
// take the most memory for their text.
dstd::Path write_trace(dstd::PathView dir, std::size_t text_bytes,
                       Lines lines = Lines::Events) {
    dstd::String text;
    for (std::uint64_t e = 0; text.size() < text_bytes; ++e) {
        if (lines == Lines::Short)
            dstd::fmt_append<"{\"ph\":\"X\",\"name\":\"a\",\"ts\":{}}\n">(text,
                                                                          e);
        else
            dstd::fmt_append<
                "{\"id\":{},\"name\":\"read{}\",\"cat\":\"POSIX\",\"pid\":1,"
                "\"tid\":1,\"ts\":{},\"dur\":1,\"ph\":\"X\",\"args\":{"
                "\"fname\":\"/p/{}{}\",\"size\":{}}}\n">(
                text, e, e % 9, e, dstd::hash::splitmix64(e),
                dstd::hash::splitmix64(e + 7), e);
    }
    return trace_index_helpers::write_multimember_gz(dir, "t.pfw", text,
                                                     2 * MIB);
}

dstd::Result<void> build_index(const dstd::Path& path, const dstd::Path& dir,
                               std::uint64_t memory_budget = 0) {
    IndexerOptions options;
    options.index_dir = dir;
    options.memory_budget = memory_budget;
    auto indexer = Indexer::open({dstd::String(path.str())}, options);
    if (!indexer) return indexer.error();
    auto built = indexer->build();
    if (!built) return built.error();
    return {};
}

void check_no_memory(const dstd::Error& error) {
    const dstd::String text(error.message());
    CAPTURE(text);
    CHECK(error.is(dstd::Condition::OutOfMemory));
}

bool is_empty(dstd::PathView folder) {
    auto entries = ok(ok(dstd::Dir::open(folder)).entries());
    return entries.begin() == entries.end();
}

// Runs `body` under a cap with `room` left and a budget of the cap over
// `budget_share`, and checks that it left what the heap keeps back alone.
template <class Body>
void check_room(std::size_t room, std::size_t budget_share, Body body) {
    CAPTURE(room);
    CAPTURE(budget_share);
    const std::size_t cap = cap_with(room);
    ConfigGuard guard(CapGuard::with(cap, cap / budget_share));
    const std::size_t limit = memory::detail::fallible_cap_for(cap);
    dstd::Result<void> done;
    {
        TopWatch watch;
        done = body();
    }
    if (!done) check_no_memory(done.error());
    const std::size_t top = g_top.load();
    const std::size_t taken = top > limit ? top - limit : 0;
    MESSAGE("room " << room << " share " << budget_share << " took " << taken
                    << (done ? "" : " refused"));
    CHECK(taken < KEPT_BACK);
}

// Starts `name` in a process of its own with 4 workers.
bool runs_alone(dstd::StringView name) {
    dftu_utils_test::ScopedEnv threads("DFTRACER_UTILS_THREADS", "4");
    return fresh_process::run(name, 600000).ok();
}

}  // namespace

TEST_CASE("the ask of a file past its ticket" * doctest::skip()) {
    fresh_process::announce();
    constexpr std::size_t TICKET = 24 * MIB;
    CapGuard guard(cap_with(64 * MIB));
    auto pool =
        memory::root_pool().child("index file", memory::PoolKind::Scratch);
    REQUIRE(pool);
    FileCharge charge(TICKET);
    charge.measure(pool.get());
    charge.hold(memory::detail::PoolAccess::reserve(*pool, TICKET));
    dstd::String state;
    {
        memory::detail::Scope scope(*pool);
        state.resize(TICKET, 's');
    }
    const auto past = [&] { return charge.past_ticket(TICKET); };
    memory::Reservation room;
    // The ticket counts as promised and as backed.
    CHECK_FALSE(admit_step(room, past(), "a step"));
    CHECK(admit_step(&charge, room, past, "a step"));
    CHECK(room);
    // The budget counts the whole ticket until its end.
    CHECK(memory::detail::PoolAccess::exact_bytes(*pool) == TICKET);
    room.release();
    CHECK_FALSE(charge.settle_ticket());
    charge.end_ticket();
    CHECK(memory::detail::PoolAccess::exact_bytes(*pool) == 0);
    charge.measure(nullptr);
}

TEST_CASE("a hard cap counts the ticket of a file once") {
    CHECK(runs_alone("the ask of a file past its ticket"));
}

TEST_CASE("the room of a sink with an index" * doctest::skip()) {
    fresh_process::announce();
    Wait wait(100);
    const DataFrame frame = rows(70000);
    for (const char* partition_by : {"", "k"}) {
        CAPTURE(partition_by);
        const char* name = *partition_by ? "out" : "out.pfw.gz";
        const auto write = [&] {
            auto temp = dftu_utils_test::make_temp_dir("index-cap");
            return sink(frame, temp.path() / name, partition_by);
        };
        ok(write());
        for (const std::size_t budget_share : {1, 16})
            for (const std::size_t room : {6, 8, 12, 16})
                check_room(room * MIB, budget_share, write);
    }
}

TEST_CASE("a sink with an index leaves what a hard cap keeps back") {
    CHECK(runs_alone("the room of a sink with an index"));
}

TEST_CASE("the room of an index build with no writer" * doctest::skip()) {
    fresh_process::announce();
    Wait wait(100);
    for (const Lines lines : {Lines::Events, Lines::Short}) {
        CAPTURE(static_cast<int>(lines));
        auto temp = dftu_utils_test::make_temp_dir("index-cap");
        const dstd::Path path = write_trace(temp.path(), 12 * MIB, lines);
        int count = 0;
        const auto next_dir = [&] {
            return temp.path() / dstd::fmt<"index{}">(count++);
        };
        ok(build_index(path, next_dir()));
        for (const std::size_t budget_share : {1, 16})
            for (const std::size_t room : {8, 16, 24})
                check_room(room * MIB, budget_share,
                           [&] { return build_index(path, next_dir()); });
        for (const std::size_t room : {8, 16, 24})
            check_room(room * MIB, 1, [&] {
                return build_index(path, next_dir(), memory::NO_SPILL_BUDGET);
            });
    }
}

TEST_CASE("an index build leaves what a hard cap keeps back") {
    CHECK(runs_alone("the room of an index build with no writer"));
}

TEST_CASE("refused asks of a sink with an index" * doctest::skip()) {
    fresh_process::announce();
    const DataFrame frame = rows(10000);
    for (const char* partition_by : {"", "k"}) {
        CAPTURE(partition_by);
        const char* name = *partition_by ? "out" : "out.pfw.gz";
        ConfigGuard guard(CapGuard::with(4096 * MIB, 4096 * MIB));
        std::uint64_t ask = 0;
        for (bool is_asked = true; is_asked; ++ask) {
            CAPTURE(ask);
            auto temp = dftu_utils_test::make_temp_dir("index-cap");
            Refusal refusal(ask, NEVER);
            auto done = sink(frame, temp.path() / name, partition_by);
            is_asked = g_cap_asks.load() > ask;
            CHECK(done.has_value() == !is_asked);
            if (done) continue;
            check_no_memory(done.error());
            CHECK(is_empty(temp.path()));
        }
        MESSAGE("asks " << ask);
        CHECK(ask > 3);
    }
}

TEST_CASE("each refused ask of a sink with an index ends in an error") {
    CHECK(runs_alone("refused asks of a sink with an index"));
}

TEST_CASE("refused asks of an index build" * doctest::skip()) {
    fresh_process::announce();
    auto temp = dftu_utils_test::make_temp_dir("index-cap");
    const dstd::Path path = write_trace(temp.path(), 5 * MIB);
    const dstd::Path dir = temp.path() / "index";
    for (const bool is_cut : {false, true}) {
        CAPTURE(is_cut);
        if (is_cut) {
            const auto size = ok(dstd::fs::file_size(path));
            ok(dstd::fs::resize_file(path, size - size / 12));
        }
        ok(dstd::fs::remove_all(dir));
        ok(build_index(path, dir));
        const Dump whole = dftu_utils_test::dump_index(dir);
        ConfigGuard guard(CapGuard::with(4096 * MIB, 4096 * MIB));
        for (const std::uint64_t refusals : {NEVER, std::uint64_t{1}}) {
            CAPTURE(refusals);
            std::uint64_t ask = 0;
            for (bool is_asked = true; is_asked; ++ask) {
                CAPTURE(ask);
                ok(dstd::fs::remove_all(dir));
                Refusal refusal(ask,
                                refusals == NEVER ? NEVER : ask + refusals);
                auto done = build_index(path, dir);
                is_asked = g_cap_asks.load() > ask;
                // One refusal leads to a smaller step or to a wait that gets
                // it.
                if (!is_asked || refusals != NEVER) CHECK(done.has_value());
                if (done)
                    CHECK(dftu_utils_test::dump_index(dir) == whole);
                else
                    check_no_memory(done.error());
            }
            MESSAGE("asks " << ask);
            CHECK(ask > 3);
        }
    }
}

TEST_CASE("each refused ask of an index build ends in an error or the index") {
    CHECK(runs_alone("refused asks of an index build"));
}

TEST_CASE("two sinks with an index under one cap" * doctest::skip()) {
    fresh_process::announce();
    Wait wait(1000);
    constexpr std::int64_t ROWS = 30000;
    const DataFrame frame = rows(ROWS);
    {
        auto temp = dftu_utils_test::make_temp_dir("index-cap");
        ok(sink(frame, temp.path() / "out.pfw.gz"));
    }
    int written = 0;
    int refused = 0;
    for (const std::size_t room : {6, 12, 24, 48, 256}) {
        CAPTURE(room);
        auto temp = dftu_utils_test::make_temp_dir("index-cap");
        const dstd::Path paths[] = {temp.path() / "a.pfw.gz",
                                    temp.path() / "b.pfw.gz"};
        dstd::Result<void> done[2];
        {
            CapGuard guard(cap_with(room * MIB));
            dstd::Thread other([&] { done[1] = sink(frame, paths[1]); });
            done[0] = sink(frame, paths[0]);
            other.join();
        }
        for (int w = 0; w < 2; ++w) {
            if (!done[w]) {
                ++refused;
                check_no_memory(done[w].error());
                CHECK_FALSE(ok(dstd::fs::exists(paths[w])));
                continue;
            }
            ++written;
            CHECK(ok(trace::table::read_table(paths[w])).frame.num_rows() ==
                  ROWS);
        }
    }
    MESSAGE("written " << written << " refused " << refused);
    CHECK(written > 0);
    CHECK(refused > 0);
}

TEST_CASE("two sinks with an index under one hard cap both end") {
    CHECK(runs_alone("two sinks with an index under one cap"));
}

TEST_CASE("the index of a sink under a cap" * doctest::skip()) {
    fresh_process::announce();
    Wait wait(500);
    const DataFrame frame = rows(70000);
    auto temp = dftu_utils_test::make_temp_dir("index-cap");
    const dstd::Path folder = temp.path() / "one";
    const dstd::Path path = folder / "out.pfw.gz";
    const auto write = [&]() -> dstd::Result<Dump> {
        ok(dstd::fs::remove_all(folder));
        ok(dstd::fs::create_directories(folder));
        auto done = sink(frame, path);
        if (!done) return done.error();
        return dftu_utils_test::dump_index(
            trace::internal::determine_index_path(path));
    };
    const Dump first = ok(write());
    const Dump second = ok(write());
    REQUIRE(first.size() == second.size());
    // Only the time of the file differs between two writes.
    std::size_t equal = 0;
    for (std::size_t r = 0; r < first.size(); ++r)
        equal += first[r] == second[r] ? 1 : 0;
    REQUIRE(equal + 1 >= first.size());
    // The first room that is enough.
    for (std::size_t room = 8 * MIB;; room += 4 * MIB) {
        REQUIRE(room < 512 * MIB);
        CAPTURE(room);
        dstd::Result<Dump> got;
        {
            CapGuard guard(cap_with(room));
            got = write();
        }
        if (!got) {
            check_no_memory(got.error());
            continue;
        }
        MESSAGE("fits in " << room);
        REQUIRE(got->size() == first.size());
        for (std::size_t r = 0; r < first.size(); ++r)
            if (first[r] == second[r]) CHECK((*got)[r] == first[r]);
        break;
    }
}

TEST_CASE("a sink at a hard cap that just fits writes the whole index") {
    CHECK(runs_alone("the index of a sink under a cap"));
}
