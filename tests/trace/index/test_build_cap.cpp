// SPDX-License-Identifier: MIT
// An index build under a memory hard cap asks for its room: it leaves what the
// heap keeps back to small things, and a refused ask ends in an error or in the
// index that a build with no cap writes.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/cap_guard.h>
#include <dataframe/query_waits.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/index_visitor.h>
#include <dftracer/utils/trace/index/cap_room.h>
#include <dftracer/utils/trace/index/file_charge.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/write_feed.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/reader/internal/inflater.h>
#include <dftracer/utils/trace/reader/internal/member_decode_cache.h>
#include <dftracer/utils/trace/table/table_codec.h>
#include <dftracer/utils/trace/views/live_view.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/writer/output_writer.h>
#include <dftracer/utils/trace/writer/sink_plan.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <memory/fresh_process.h>
#include <scoped_env.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/gzip_member_helpers.h>
#include <trace/index/trace_index_helpers.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <thread>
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

// The artifacts of the gzip file at `path`, read whole or as `slice`.
dstd::Result<gzip::GzipBuildArtifacts> read_members(
    const dstd::Path& path, std::uint64_t checkpoint_size,
    gzip::CheckpointIndexer::VisitorList visitors = {},
    const gzip::GzipMemberSlice* slice = nullptr) {
    dstd::Result<gzip::GzipBuildArtifacts> done = gzip::GzipBuildArtifacts{};
    const auto read = [&](coro::Scope& scope) -> coro::CoroTask<void> {
        done = co_await gzip::build_gzip_index_artifacts(
            path, checkpoint_size, visitors, &scope, slice, 2);
    };
    ok(default_runtime().block_on(
        coro::named("index_cap_members", coro::with_scope(read))));
    return done;
}

// Leaves room for one member of 4 MiB from the start to the end of the first
// text, which it holds until the builds asked for `asks` rooms, and then for
// much longer than an ask waits. It gives `error` when it has one.
class SlowFirstText : public build::IndexVisitor {
   public:
    SlowFirstText(std::uint64_t asks, dstd::Optional<dstd::Error> error)
        : asks_(asks), error_(std::move(error)) {}

    void begin(std::size_t) override {
        auto& pool = memory::detail::current_pool();
        const auto spare = pool.try_reserve(7 * MIB);
        REQUIRE(spare);
        for (std::size_t bytes = 16 * MIB; bytes >= MIB / 16; bytes /= 2)
            while (auto more = pool.try_reserve(bytes))
                held_.push_back(std::move(more));
    }
    coro::CoroTask<dstd::Result<void>> on_checkpoint(std::size_t) override {
        co_return dstd::Result<void>{};
    }
    coro::CoroTask<dstd::Result<void>> on_chunk(dstd::StringView,
                                                std::size_t) override {
        if (std::exchange(is_first_, false)) {
            for (int ms = 0; ms < 10000 && g_cap_asks.load() < asks_; ++ms)
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            std::this_thread::sleep_for(std::chrono::milliseconds(500));
            held_.clear();
            if (error_) co_return *error_;
        }
        co_return dstd::Result<void>{};
    }

   private:
    const std::uint64_t asks_;
    dstd::Optional<dstd::Error> error_;
    dstd::Vector<memory::Reservation> held_;
    bool is_first_ = true;
};

// A gzip file with one member of `lines` lines, about `text_bytes` in all,
// that the end of the file cuts inside one more line of 2 MiB.
struct CutMember {
    dstd::Path path;
    std::uint64_t text_bytes = 0;
    std::uint64_t lines = 0;
    std::uint64_t file_bytes = 0;
};

CutMember write_cut_member(dstd::PathView dir, std::size_t text_bytes) {
    CutMember made;
    dstd::String text;
    for (; text.size() < text_bytes; ++made.lines)
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":1,"
            "\"tid\":1,\"ts\":{},\"dur\":1,\"ph\":\"X\"}\n">(text, made.lines,
                                                             made.lines);
    made.text_bytes = text.size();
    // It repeats, so a worker holds the whole member before it has its text.
    const dstd::String noise = gzip_member_helpers::hex_lines(4096, 1);
    text += "{\"name\":\"";
    while (text.size() < made.text_bytes + 2 * MIB)
        for (const char c : noise)
            if (c != '\n' && c != '"') text += c;
    auto bytes = gzip_member_helpers::gzip_member(text);
    bytes.resize(bytes.size() - 4096);
    made.file_bytes = bytes.size();
    made.path = dir / "cut.pfw.gz";
    ok(dstd::fs::write_file(
        made.path,
        {reinterpret_cast<const char*>(bytes.data()), bytes.size()}));
    return made;
}

dstd::Result<std::int64_t> count_rows(const trace::views::View& view) {
    auto rows = view.collect().get();
    if (!rows) return rows.error();
    return rows->num_rows();
}

// Blocks of a fixed size are smaller: the channel of a range, the state of
// zlib.
constexpr std::size_t LARGE = MIB / 2;
std::atomic<std::uint64_t> g_large_requests{0};

bool note_large(std::size_t bytes, bool) noexcept {
    if (bytes > LARGE) ++g_large_requests;
    return true;
}

// Checks that a read asks for each large block it takes, with no ask refused.
template <class Read>
void check_asked(Read read) {
    g_cap_asks = 0;
    g_large_requests = 0;
    memory::detail::set_request_probe(note_large);
    read();
    memory::detail::set_request_probe(nullptr);
    CHECK(g_large_requests.load() <= g_cap_asks.load());
}

dstd::Path write_bytes(dstd::PathView dir,
                       dstd::Span<const std::uint8_t> bytes) {
    dstd::Path path = dir / "bytes.pfw.gz";
    ok(dstd::fs::write_file(
        path, {reinterpret_cast<const char*>(bytes.data()), bytes.size()}));
    return path;
}

dstd::String lines_of(std::size_t bytes) {
    constexpr dstd::StringView LINE = "{\"name\":\"read\",\"ph\":\"X\"}\n";
    dstd::String text;
    while (text.size() + 2 * LINE.size() <= bytes) text += LINE;
    text.resize(bytes - 1, ' ');
    text += '\n';
    return text;
}

// `text` as one member that the end of the file cuts inside its trailer.
dstd::Vector<std::uint8_t> with_no_trailer(dstd::StringView text) {
    auto bytes = gzip_member_helpers::gzip_member(text);
    bytes.resize(bytes.size() - 8);
    return bytes;
}

using trace::reader::internal::ReaderInflater;

// What `begin` starts and then each read up to the end gives.
template <class Begin>
dstd::Result<dstd::String> read_text(ReaderInflater& inflater, int fd,
                                     Begin begin) {
    const auto read = [&]() -> coro::CoroTask<dstd::Result<dstd::String>> {
        off_t offset = 0;
        auto beginning = begin(offset);
        auto begun = co_await std::move(beginning);
        if (!begun) co_return begun.error();
        dstd::String text;
        dstd::Vector<unsigned char> buffer(UNASKED_BYTES);
        for (std::size_t got = 1; got != 0;) {
            auto reading =
                inflater.read(fd, offset, buffer.data(), buffer.size(), got);
            auto done = co_await std::move(reading);
            if (!done) co_return done.error();
            // The text that the test keeps is none of the read.
            const std::uint64_t counted = g_large_requests.load();
            text.append(reinterpret_cast<const char*>(buffer.data()), got);
            g_large_requests = counted;
        }
        co_return text;
    };
    return default_runtime().block_on(coro::named("index_cap_inflate", read()));
}

// Its first drain fails, and then it goes on as if it had not.
struct DrainVisitor : build::IndexVisitor {
    void begin(std::size_t) override {}
    coro::CoroTask<dstd::Result<void>> on_checkpoint(std::size_t) override {
        co_return dstd::Result<void>{};
    }
    coro::CoroTask<dstd::Result<void>> on_chunk(dstd::StringView,
                                                std::size_t) override {
        co_return dstd::Result<void>{};
    }
    coro::CoroTask<dstd::Result<void>> drain_pending() override {
        if (drains++ == 0) co_return error;
        co_return dstd::Result<void>{};
    }
    const dstd::Error error{common::ErrorCode::Io, "the drain failed"};
    int drains = 0;
};

// Starts `name` in a process of its own with 4 workers.
bool runs_alone(dstd::StringView name, int most_ms = 600000) {
    dftu_utils_test::ScopedEnv threads("DFTRACER_UTILS_THREADS", "4");
    return fresh_process::run(name, most_ms).ok();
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
        // The cut file is read in many ranges, some with no header to find.
        dstd::Optional<dftu_utils_test::ScopedEnv> ranges;
        if (is_cut) {
            ranges.emplace(common::constants::indexer::INDEX_RANGE_BYTES_ENV,
                           "262144");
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

TEST_CASE("a range with no room while the one before is read" *
          doctest::skip()) {
    fresh_process::announce();
    // Two members that each fill more than half of the room.
    dstd::String text;
    while (text.size() < 4 * MIB - 64)
        text += "{\"id\":1,\"name\":\"read\",\"cat\":\"POSIX\",\"ph\":1}\n";
    const auto member = gzip_member_helpers::gzip_member(text);
    dstd::String bytes;
    dstd::Vector<gzip::GzipMember> members;
    for (int m = 0; m < 2; ++m) {
        members.push_back({bytes.size(), member.size(),
                           static_cast<std::uint32_t>(text.size())});
        bytes.append(reinterpret_cast<const char*>(member.data()),
                     member.size());
    }
    auto temp = dftu_utils_test::make_temp_dir("index-cap");
    const dstd::Path path = temp.path() / "two.pfw.gz";
    ok(dstd::fs::write_file(path, bytes));
    gzip::GzipMemberSlice slice;
    slice.members = &members;
    slice.member_end = members.size();
    ok(read_members(path, 16 * MIB));

    Wait wait(50);
    const dstd::Error stopped{common::ErrorCode::Io, "the visitor stopped"};
    for (const bool is_stopped : {false, true}) {
        CAPTURE(is_stopped);
        SlowFirstText visitor(2, is_stopped
                                     ? dstd::Optional<dstd::Error>(stopped)
                                     : dstd::nullopt);
        gzip::CheckpointIndexer::VisitorList visitors;
        visitors.emplace_back(visitor);
        CapGuard guard(cap_with(24 * MIB));
        g_cap_asks = 0;
        const auto built = read_members(path, 16 * MIB, visitors, &slice);
        CHECK(g_cap_asks.load() > 2);
        if (is_stopped) {
            REQUIRE_FALSE(built);
            CHECK(built.error().message() == stopped.message());
            continue;
        }
        if (!built) FAIL(dstd::String(built.error().message()));
        CHECK(built->members.size() == 2);
        CHECK(built->total_uc_size == 2 * text.size());
    }
}

TEST_CASE("a range with no room waits for its turn") {
    CHECK(runs_alone("a range with no room while the one before is read"));
}

TEST_CASE("the index of a cut member" * doctest::skip()) {
    fresh_process::announce();
    for (const std::size_t text_bytes : {MIB, 9 * MIB}) {
        CAPTURE(text_bytes);
        auto temp = dftu_utils_test::make_temp_dir("index-cap");
        const CutMember cut = write_cut_member(temp.path(), text_bytes);
        dstd::Optional<Dump> first;
        for (const bool has_limit : {false, true}) {
            CAPTURE(has_limit);
            dstd::Optional<ConfigGuard> guard;
            if (has_limit)
                guard.emplace(CapGuard::with(4096 * MIB, 4096 * MIB));
            const auto read = ok(read_members(cut.path, 32 * MIB));
            CHECK(read.truncated);
            CHECK_FALSE(read.has_open_line);
            CHECK(read.recovered_bytes == cut.text_bytes);
            CHECK(read.total_uc_size == cut.text_bytes);
            CHECK(read.total_lines == cut.lines);
            REQUIRE(read.members.size() == 1);
            const gzip::GzipMemberRecord& record = read.members[0];
            CHECK(record.c_offset == 0);
            CHECK(record.c_size == cut.file_bytes);
            CHECK(record.uc_size == cut.text_bytes);
            CHECK(record.first_line_num == 1);
            CHECK(record.last_line_num == cut.lines);

            const dstd::Path dir = temp.path() / "index";
            ok(dstd::fs::remove_all(dir));
            ok(build_index(cut.path, dir));
            Dump dump = dftu_utils_test::dump_index(dir);
            if (first)
                CHECK(dump == *first);
            else
                first = std::move(dump);
            CHECK(ok(count_rows(trace::views::View::from_file(
                      cut.path, dir))) == static_cast<std::int64_t>(cut.lines));
        }
    }
}

TEST_CASE("the index of a cut member holds its whole lines") {
    CHECK(runs_alone("the index of a cut member"));
}

TEST_CASE("the room of a read" * doctest::skip()) {
    fresh_process::announce();
    auto temp = dftu_utils_test::make_temp_dir("index-cap");
    const dstd::Path path = write_trace(temp.path(), 5 * MIB);
    const dstd::Path dir = temp.path() / "index";
    ok(build_index(path, dir));
    const auto view = [&] { return trace::views::View::from_file(path, dir); };
    const std::int64_t rows = ok(count_rows(view()));

    {
        // The first buffer of a read, as large as the span it expects. Half of
        // what the cap keeps back must not hold it, on any machine.
        Wait wait(1);
        memory::detail::set_fallible_reserve_max(4 * MIB);
        const auto file = ok(dstd::File::open(path, dstd::OpenOptions{}));
        trace::reader::internal::ReaderInflater inflater;
        off_t offset = 0;
        CapGuard guard(cap_with(2 * MIB));
        const auto begun = ok(default_runtime().block_on(coro::named(
            "index_cap_read",
            [&]() -> coro::CoroTask<dstd::Result<dstd::String>> {
                auto made = co_await inflater.initialize(file.native_handle(),
                                                         offset, 0, 0, 8 * MIB);
                co_return made ? dstd::String()
                               : dstd::String(made.error().message());
            }())));
        CHECK(begun.find("no memory") != dstd::String::npos);
        memory::detail::set_fallible_reserve_max(64 * MIB);
    }

    ConfigGuard guard(CapGuard::with(4096 * MIB, 4096 * MIB));
    std::uint64_t ask = 0;
    for (bool is_asked = true; is_asked; ++ask) {
        CAPTURE(ask);
        Refusal refusal(ask, NEVER);
        const auto counted = count_rows(view());
        is_asked = g_cap_asks.load() > ask;
        CHECK(counted.has_value() == !is_asked);
        if (counted)
            CHECK(*counted == rows);
        else
            check_no_memory(counted.error());
    }
    MESSAGE("asks " << ask);
    CHECK(ask > 1);
}

TEST_CASE("a read of a trace asks for its room") {
    CHECK(runs_alone("the room of a read"));
}

TEST_CASE("a view whose index finds no room" * doctest::skip()) {
    fresh_process::announce();
    auto temp = dftu_utils_test::make_temp_dir("index-cap");
    const dstd::Path path = write_trace(temp.path(), 12 * MIB);
    const dstd::Path dir = temp.path() / "index";
    Wait wait(1);
    const auto refused = [&](auto read) {
        CapGuard guard(cap_with(4 * MIB));
        const auto done = read();
        REQUIRE_FALSE(done);
        check_no_memory(done.error());
    };
    const auto count = [&] {
        return count_rows(trace::views::View::from_file(path, dir));
    };
    trace::views::LiveView live({path}, temp.path() / "live");
    refused([&] { return live.snapshot(); });
    // A view builds the index of a file before it reads when its folder holds
    // others, and again when the file changed.
    ok(build_index(trace_index_helpers::write_small_trace(temp.path(), 1),
                   dir));
    refused(count);
    ok(build_index(path, dir));
    write_trace(temp.path(), 13 * MIB);
    refused(count);
}

TEST_CASE("a view whose index finds no room gives the memory error") {
    CHECK(runs_alone("a view whose index finds no room"));
}

TEST_CASE("a file that no room of a hard cap fits" * doctest::skip()) {
    fresh_process::announce();
    Wait wait(1);
    auto temp = dftu_utils_test::make_temp_dir("index-cap");
    const dstd::Path path = write_trace(temp.path(), 12 * MIB);
    CapGuard guard(cap_with(4 * MIB));
    const auto done = build_index(path, temp.path() / "index");
    REQUIRE_FALSE(done);
    check_no_memory(done.error());
    CHECK(dstd::StringView(done.error().message()).find("budget") ==
          dstd::StringView::npos);
}

TEST_CASE("a file that a hard cap refuses does not name the budget") {
    CHECK(runs_alone("a file that no room of a hard cap fits"));
}

TEST_CASE("the records that no build takes" * doctest::skip()) {
    fresh_process::announce();
    const auto member =
        gzip_member_helpers::gzip_member("{\"name\":\"a\",\"ph\":\"X\"}\n");
    dstd::Vector<std::uint8_t> bytes;
    for (int m = 0; m < 2500; ++m)
        bytes.insert(bytes.end(), member.begin(), member.end());
    auto temp = dftu_utils_test::make_temp_dir("index-cap");
    const dstd::Path path = write_bytes(temp.path(), bytes);
    const auto whole = ok(read_members(path, 32 * MIB));
    REQUIRE(whole.members.size() == 2500);
    ConfigGuard guard(CapGuard::with(4096 * MIB, 4096 * MIB));
    std::uint64_t ask = 0;
    for (bool is_asked = true; is_asked; ++ask) {
        CAPTURE(ask);
        Refusal refusal(ask, ask + 1);
        const auto read = ok(read_members(path, 32 * MIB));
        is_asked = g_cap_asks.load() > ask;
        CHECK(read.written.records == 0);
        gzip_member_helpers::check_same_artifacts(read, whole);
    }
    MESSAGE("asks " << ask);
    CHECK(ask > 3);
}

TEST_CASE("a refused ask loses no record that the caller reads") {
    CHECK(runs_alone("the records that no build takes"));
}

TEST_CASE("the room of a cut member" * doctest::skip()) {
    fresh_process::announce();
    auto temp = dftu_utils_test::make_temp_dir("index-cap");
    ConfigGuard guard(CapGuard::with(4096 * MIB, 4096 * MIB));
    SUBCASE("that fills the first buffer of a cached read") {
        const dstd::String text = lines_of(MIB);
        const dstd::Path path = write_bytes(temp.path(), with_no_trailer(text));
        const auto file = ok(dstd::File::open(path, dstd::OpenOptions{}));
        const int fd = file.native_handle();
        for (const bool is_cached : {true, false}) {
            CAPTURE(is_cached);
            trace::reader::internal::MemberDecodeCache cache(64 * MIB);
            ReaderInflater inflater;
            if (is_cached) inflater.set_cache(&cache, 1);
            dstd::Result<dstd::String> got;
            check_asked([&] {
                got = read_text(inflater, fd, [&](off_t& offset) {
                    return inflater.initialize(fd, offset);
                });
            });
            CHECK((ok(got) == text));
        }
    }
    SUBCASE("that a seek gives a small buffer") {
        const dstd::String text = lines_of(1000);
        const auto bytes = with_no_trailer(text);
        const dstd::Path path = write_bytes(temp.path(), bytes);
        const auto file = ok(dstd::File::open(path, dstd::OpenOptions{}));
        const int fd = file.native_handle();
        gzip::GzipMemberRecord member{};
        member.c_size = bytes.size();
        member.uc_size = text.size();
        ReaderInflater inflater;
        dstd::Result<dstd::String> got;
        check_asked([&] {
            const auto seek =
                [&](off_t& offset) -> coro::CoroTask<dstd::Result<void>> {
                auto seeking = inflater.seek_to_member(fd, offset, member, {});
                co_return co_await std::move(seeking);
            };
            got = read_text(inflater, fd, seek);
        });
        CHECK((ok(got) == text));
    }
    SUBCASE("with more text than the first buffer") {
        // Stored blocks, so the cut is inside plain text.
        const dstd::String text = gzip_member_helpers::hex_lines(3 * MIB, 1);
        const fileio::compress::GzipMemberCompressor stored(0);
        dstd::Vector<std::uint8_t> bytes(stored.bound(text.size()));
        bytes.resize(MIB + 40000);
        {
            dstd::Vector<std::uint8_t> all(stored.bound(text.size()));
            REQUIRE(stored.compress(text.data(), text.size(), all.data(),
                                    all.size()));
            std::copy_n(all.begin(), bytes.size(), bytes.begin());
        }
        const dstd::Path path = write_bytes(temp.path(), bytes);
        const auto file = ok(dstd::File::open(path, dstd::OpenOptions{}));
        const int fd = file.native_handle();
        for (const bool is_cached : {true, false}) {
            CAPTURE(is_cached);
            trace::reader::internal::MemberDecodeCache cache(64 * MIB);
            ReaderInflater inflater;
            if (is_cached) inflater.set_cache(&cache, 1);
            dstd::Result<dstd::String> got;
            check_asked([&] {
                got = read_text(inflater, fd, [&](off_t& offset) {
                    return inflater.initialize(fd, offset);
                });
            });
            const dstd::String lines = ok(got);
            CHECK(lines.size() > MIB);
            CHECK(lines.ends_with('\n'));
            CHECK(text.starts_with(lines));
            dstd::Result<gzip::GzipBuildArtifacts> built;
            check_asked([&] { built = read_members(path, 32 * MIB); });
            CHECK(ok(built).truncated);
            CHECK(ok(built).total_uc_size == lines.size());
        }
    }
}

TEST_CASE("a cut member takes no large block that it did not ask for") {
    CHECK(runs_alone("the room of a cut member"));
}

TEST_CASE("a read after a refused start" * doctest::skip()) {
    fresh_process::announce();
    auto temp = dftu_utils_test::make_temp_dir("index-cap");
    const dstd::String text = lines_of(3 * MIB);
    const auto bytes = gzip_member_helpers::gzip_member(text);
    const dstd::Path path = write_bytes(temp.path(), bytes);
    const auto file = ok(dstd::File::open(path, dstd::OpenOptions{}));
    const int fd = file.native_handle();
    gzip::GzipMemberRecord member{};
    member.c_size = bytes.size();
    member.uc_size = text.size();
    ConfigGuard guard(CapGuard::with(4096 * MIB, 4096 * MIB));
    for (const bool is_seek : {false, true}) {
        CAPTURE(is_seek);
        ReaderInflater inflater;
        const auto begin = [&](off_t& offset) {
            return is_seek ? inflater.seek_to_member(fd, offset, member, {})
                           : inflater.initialize(fd, offset);
        };
        {
            Refusal refusal(0, NEVER);
            const auto refused = read_text(inflater, fd, begin);
            REQUIRE_FALSE(refused);
            check_no_memory(refused.error());
        }
        const auto go_on = [](off_t&) -> coro::CoroTask<dstd::Result<void>> {
            co_return dstd::Result<void>{};
        };
        const auto next = read_text(inflater, fd, go_on);
        REQUIRE_FALSE(next);
        check_no_memory(next.error());
        CHECK((ok(read_text(inflater, fd, begin)) == text));
    }
}

TEST_CASE("a read after a refused start gives the error again") {
    CHECK(runs_alone("a read after a refused start", 60000));
}

TEST_CASE("the room of what adds up in small steps" * doctest::skip()) {
    fresh_process::announce();
    auto temp = dftu_utils_test::make_temp_dir("index-cap");
    ConfigGuard guard(CapGuard::with(4096 * MIB, 4096 * MIB));
    SUBCASE("the texts that a write gives its index") {
        const dstd::String text = lines_of(UNASKED_BYTES / 2);
        constexpr std::uint64_t TEXTS = 64;
        const auto feed_texts =
            [&](coro::Scope& scope) -> coro::CoroTask<dstd::Result<void>> {
            IndexerOptions options;
            options.index_dir = temp.path() / "idx";
            auto feed = ok(WriteFeed::open(std::move(options)));
            auto* const file = ok(feed.add_file(temp.path() / "fed.pfw.gz"));
            dstd::Result<void> fed;
            for (std::uint64_t t = 0; t < TEXTS && fed; ++t) {
                auto feeding = feed.lines(*file, text, scope);
                fed = co_await std::move(feeding);
            }
            auto abandoning = feed.abandon();
            co_await std::move(abandoning);
            co_return fed;
        };
        const auto run = [&] {
            dstd::Result<void> fed;
            const auto body = [&](coro::Scope& scope) -> coro::CoroTask<void> {
                auto feeding = feed_texts(scope);
                fed = co_await std::move(feeding);
            };
            ok(default_runtime().block_on(
                coro::named("index_cap_feed", coro::with_scope(body))));
            return fed;
        };
        g_cap_asks = 0;
        ok(run());
        CHECK(g_cap_asks.load() >= TEXTS);
        const Refusal refusal(0, NEVER);
        const auto refused = run();
        REQUIRE_FALSE(refused);
        check_no_memory(refused.error());
    }
    SUBCASE("the members that a write gives its index") {
        constexpr std::uint64_t MEMBERS = 1 << 16;
        dstd::Result<void> finished;
        const auto body = [&](coro::Scope& scope) -> coro::CoroTask<void> {
            IndexerOptions options;
            options.index_dir = temp.path() / "idx";
            auto feed = ok(WriteFeed::open(std::move(options)));
            auto* const file = ok(feed.add_file(temp.path() / "fed.pfw.gz"));
            for (std::uint64_t m = 0; m < MEMBERS; ++m) {
                auto ending = feed.end_member(*file, scope);
                ok(co_await std::move(ending));
            }
            auto draining = feed.drain(*file);
            ok(co_await std::move(draining));
            dstd::Vector<FedMember> members(MEMBERS);
            {
                const auto held = dataframe::query_waits::take_all_but(
                    memory::detail::current_pool(), MIB);
                finished = feed.finish(*file, std::move(members), -1);
            }
            auto abandoning = feed.abandon();
            co_await std::move(abandoning);
        };
        ok(default_runtime().block_on(
            coro::named("index_cap_members", coro::with_scope(body))));
        REQUIRE_FALSE(finished);
        check_no_memory(finished.error());
    }
    SUBCASE("the texts of small members") {
        constexpr std::size_t MEMBERS = 300;
        const auto member = gzip_member_helpers::gzip_member(lines_of(60000));
        dstd::Vector<std::uint8_t> bytes;
        for (std::size_t m = 0; m < MEMBERS; ++m)
            bytes.insert(bytes.end(), member.begin(), member.end());
        const dstd::Path path = write_bytes(temp.path(), bytes);
        DrainVisitor visitor;
        gzip::CheckpointIndexer::VisitorList visitors;
        visitors.emplace_back(visitor);
        g_cap_asks = 0;
        const auto built = ok(read_members(path, 32 * MIB, visitors));
        CHECK(built.members.size() == MEMBERS);
        CHECK(g_cap_asks.load() >= MEMBERS);
    }
    SUBCASE("the windows of the restart points") {
        const dstd::Path path = write_bytes(
            temp.path(), gzip_member_helpers::gzip_member(
                             gzip_member_helpers::hex_lines(8 * MIB, 1)));
        g_cap_asks = 0;
        const auto built = ok(read_members(path, MIB / 8));
        CAPTURE(built.restart_windows.size());
        CHECK(built.restart_windows.size() > 16);
        CHECK(g_cap_asks.load() > built.restart_windows.size());
    }
}

TEST_CASE("each part of what adds up asks for its room") {
    CHECK(runs_alone("the room of what adds up in small steps"));
}

TEST_CASE("a visitor that fails when it gives room back" * doctest::skip()) {
    fresh_process::announce();
    auto temp = dftu_utils_test::make_temp_dir("index-cap");
    const dstd::Path path = write_trace(temp.path(), 24 * MIB);
    ConfigGuard guard(CapGuard::with(4096 * MIB, 4096 * MIB));
    for (const bool is_last : {false, true}) {
        CAPTURE(is_last);
        int failures = 0;
        std::uint64_t ask = 0;
        for (bool is_asked = true; is_asked; ++ask) {
            CAPTURE(ask);
            DrainVisitor visitor;
            gzip::CheckpointIndexer::VisitorList visitors;
            visitors.emplace_back(visitor);
            Refusal refusal(ask, is_last ? NEVER : ask + 1);
            const auto built = read_members(path, 32 * MIB, visitors);
            is_asked = g_cap_asks.load() > ask;
            if (visitor.drains == 0) {
                if (!built) check_no_memory(built.error());
                continue;
            }
            ++failures;
            REQUIRE_FALSE(built);
            CHECK(built.error().message() == visitor.error.message());
        }
        CHECK(failures > 0);
    }
}

TEST_CASE("the error of a visitor that gives room back ends the read") {
    CHECK(runs_alone("a visitor that fails when it gives room back"));
}
