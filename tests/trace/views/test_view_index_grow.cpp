// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/fs/fs.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/index/build/resolver.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/metadata_collector_utility.h>
#include <dftracer/utils/trace/reader/trace_reader.h>
#include <dftracer/utils/trace/views/live_view.h>
#include <generator_ok.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/extension_rewrite.h>
#include <trace/views/test_view_common.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;

using namespace test_view_common;

namespace {

constexpr int MEMBER_EVENTS = 400;

dstd::String events(int first, int n, dstd::StringView cat,
                    dstd::StringView name) {
    dstd::String text;
    for (int i = first; i < first + n; ++i) {
        text += R"({"id":)" + dstd::to_string(i) + R"(,"name":")" +
                dstd::String(name) + R"(","cat":")" + dstd::String(cat) +
                R"(","pid":1,"tid":1,"ts":)" + dstd::to_string(1000 + i) +
                R"(,"dur":5,"ph":1})" + "\n";
    }
    return text;
}

dstd::String read_bytes(dstd::PathView path) {
    auto file = dstd::File::open(dstd::PathView(path), {});
    REQUIRE(file.has_value());
    const std::uint64_t size = file->size().value();
    dstd::String bytes(static_cast<std::size_t>(size), '\0');
    const dstd::Span<std::uint8_t> out(
        reinterpret_cast<std::uint8_t*>(bytes.data()), bytes.size());
    REQUIRE(file->read_exact_at(0, out).has_value());
    return bytes;
}

void write_at(dstd::PathView path, std::uint64_t offset,
              dstd::StringView bytes) {
    dstd::OpenOptions options;
    options.access = dstd::Access::Write;
    options.creation = dstd::Creation::IfNeeded;
    auto file = dstd::File::open(dstd::PathView(path), options);
    REQUIRE(file.has_value());
    REQUIRE(
        file->write_all_at(offset, dstd::ByteView(bytes.data(), bytes.size()))
            .has_value());
}

void append_bytes(dstd::PathView path, dstd::StringView bytes) {
    const auto size = dstd::fs::file_size(dstd::PathView(path));
    write_at(path, size ? *size : 0, bytes);
}

dstd::String member(dstd::PathView dir, dstd::StringView text) {
    const dstd::Path plain = dir / "member.txt";
    const dstd::Path gz = dir / "member.txt.gz";
    {
        dftu_utils_test::FileOut ofs(plain);
        ofs << text;
    }
    REQUIRE(dftu_utils_test::compress_file_to_gzip(plain, gz));
    dstd::String bytes = read_bytes(gz);
    dstd::fs::remove(plain).discard();
    dstd::fs::remove(gz).discard();
    return bytes;
}

std::uint32_t crc32_of(dstd::StringView text) {
    std::uint32_t crc = 0xFFFFFFFFu;
    for (const char c : text) {
        crc ^= static_cast<unsigned char>(c);
        for (int bit = 0; bit < 8; ++bit)
            crc = (crc >> 1) ^ (0xEDB88320u & (0u - (crc & 1u)));
    }
    return ~crc;
}

void put_u32_le(dstd::String& out, std::uint32_t value) {
    for (int i = 0; i < 4; ++i)
        out.push_back(static_cast<char>((value >> (8 * i)) & 0xFFu));
}

// One stored deflate block, so the text shows in the file as it is.
dstd::String stored_member(dstd::StringView text) {
    REQUIRE(text.size() < 0xFFFFu);
    dstd::String out("\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\xff", 10);
    const auto len = static_cast<std::uint16_t>(text.size());
    const auto nlen = static_cast<std::uint16_t>(~len);
    out.push_back('\x01');
    out.push_back(static_cast<char>(len & 0xFFu));
    out.push_back(static_cast<char>(len >> 8));
    out.push_back(static_cast<char>(nlen & 0xFFu));
    out.push_back(static_cast<char>(nlen >> 8));
    out += text;
    put_u32_le(out, crc32_of(text));
    put_u32_le(out, static_cast<std::uint32_t>(text.size()));
    return out;
}

void start_trace(dstd::PathView dir, dstd::PathView gz, int n,
                 dstd::StringView cat, dstd::StringView name) {
    append_bytes(gz,
                 member(dir, dstd::String("[\n") + events(0, n, cat, name)));
}

coro::CoroTask<std::size_t> build_tier(dstd::Path gz) {
    trace::index::build::ResolveAndBuildInput in;
    in.files.push_back(gz);
    in.require_checkpoints = true;
    trace::index::build::ResolverResult result;
    co_await coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
        result = dftu_utils_test::ok(
            co_await trace::index::build::resolve_and_build_index(
                std::move(in)));
    });
    REQUIRE(result.failures.empty());
    co_return result.appended_count;
}

coro::CoroTask<trace::index::build::ResolverResult> resolve_entries(
    trace::index::build::ResolverInput in) {
    trace::index::build::ResolverResult result;
    co_await coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
        trace::index::build::Resolver resolver;
        auto op = resolver(scope, in);
        result = dftu_utils_test::ok(co_await op);
    });
    co_return result;
}

coro::CoroTask<trace::index::build::ResolverResult> resolve_file(
    dstd::Path gz) {
    trace::index::build::ResolverInput in;
    in.files.emplace_back(gz);
    in.require_checkpoints = true;
    co_return co_await resolve_entries(std::move(in));
}

View dir_view(dstd::PathView dir) {
    return run(View::from_directory(dstd::Path(dir), dstd::Path("")));
}

std::size_t rows(dstd::PathView dir, dstd::StringView q) {
    return dftu_utils_test::ok(dir_view(dir).duql(q).collect().get())
        .num_rows();
}

std::int64_t count_of(dstd::PathView dir, dstd::StringView cat) {
    const auto df = dftu_utils_test::ok(dir_view(dir)
                                            .group_by({GroupKey::cat()})
                                            .agg({{AggOp::Count, "", "n"}})
                                            .collect()
                                            .get());
    for (std::int64_t i = 0; i < df.num_rows(); ++i)
        if (bstr(df, i, "cat") == cat)
            return static_cast<std::int64_t>(bnum(df, i, "n"));
    return 0;
}

coro::CoroTask<std::size_t> count_json(
    coro::AsyncGenerator<trace::reader::JsonLine> gen) {
    std::size_t n = 0;
    while (true) {
        auto line = co_await gen.next();
        if (!line) break;
        ++n;
    }
    co_return n;
}

struct LineSink : ExportSink {
    dstd::String text;
    void write(dstd::StringView bytes) override {
        text.append(bytes.data(), bytes.size());
    }
};

// Every event of the view, in a fixed order.
dstd::Vector<dstd::String> all_lines(dstd::PathView dir) {
    LineSink sink;
    (void)dir_view(dir).sink_json(sink).get();
    dstd::Vector<dstd::String> lines;
    std::size_t start = 0;
    while (start < sink.text.size()) {
        std::size_t end = sink.text.find('\n', start);
        if (end == dstd::String::npos) end = sink.text.size();
        if (end > start)
            lines.emplace_back(sink.text.substr(start, end - start));
        start = end + 1;
    }
    std::sort(lines.begin(), lines.end());
    return lines;
}

// The same bytes in a new folder, indexed in one fresh build.
struct Rebuilt {
    TestEnvironment env{10};
    dstd::Path dir;
    explicit Rebuilt(dstd::PathView grown) {
        REQUIRE(env.is_valid());
        dir = env.dir().str();
        const dstd::Path gz = dstd::PathView(dir) / "t.pfw.gz";
        append_bytes(gz, read_bytes(grown));
        run(build_tier(gz));
    }
};

bool grows_in_place(dstd::PathView gz) {
    const auto result = run(resolve_file(dstd::Path(gz)));
    return !result.stale_detected && result.needs_checkpoint.size() == 1;
}

// A trace of one member, "first", with its tier built.
struct BuiltTrace {
    TestEnvironment env{10};
    dstd::Path dir;
    dstd::Path gz;

    BuiltTrace() {
        REQUIRE(env.is_valid());
        dir = env.dir().str();
        gz = (dstd::PathView(dir) / "t.pfw.gz").str();
        start_trace(dir, gz, MEMBER_EVENTS, "A", "first");
        run(build_tier(gz));
    }
};

// Writes the members of `gz` as an older build did: a line left open before an
// empty last member does not show in the file's metadata.
void forget_open_line(dstd::PathView gz) {
    extension_rewrite_helpers::rewrite_extension(
        gz, determine_index_path(gz, dstd::Path()),
        trace::index::store::IndexExtension::Members,
        [](auto& build, const auto& snapshot, const auto& file) {
            for (const auto& member : dftu_utils_test::index_take(
                     trace::index::members(snapshot, file)))
                trace::index::put_gzip_member(build, member);
            const auto meta = dftu_utils_test::index_take(
                trace::index::file_metadata(snapshot, file));
            REQUIRE(meta.has_value());
            REQUIRE(meta->has_open_line);
            trace::index::put_file_metadata(
                build, meta->checkpoint_size, meta->line_count, meta->max_bytes,
                meta->truncated, false, meta->next_member_idx,
                meta->has_mid_line_chunk);
        });
}

// Counts the files that a build writes to an index while it lives.
class WriteCount {
   public:
    WriteCount() {
        g_writes = 0;
#if DFTRACER_UTILS_TEST_PROBES
        trace::index::build::g_before_write_probe.store([] { ++g_writes; });
#endif
    }
    ~WriteCount() {
#if DFTRACER_UTILS_TEST_PROBES
        trace::index::build::g_before_write_probe.store(nullptr);
#endif
    }
    WriteCount(const WriteCount&) = delete;
    WriteCount& operator=(const WriteCount&) = delete;

    // Whether there were `files` writes since the last call. A build with no
    // test probes cannot count them and says yes.
    bool has_count([[maybe_unused]] int files) const {
#if DFTRACER_UTILS_TEST_PROBES
        return g_writes.exchange(0) == files;
#else
        return true;
#endif
    }

   private:
    inline static std::atomic<int> g_writes{0};
};

// Moves the mtime `seconds` into the past, so no writer can still fill a hole
// of the file with no change of its mtime.
void settle(dstd::PathView gz, std::uint64_t seconds) {
    const auto now = static_cast<std::uint64_t>(dstd::system_now_ns());
    REQUIRE(dstd::fs::set_mtime_ns(gz, now - seconds * 1'000'000'000ULL)
                .has_value());
}

// The mtime of a write a moment ahead, so a slow machine is as close to it.
std::uint64_t write_now(dstd::PathView gz) {
    const auto at =
        static_cast<std::uint64_t>(dstd::system_now_ns()) + 1'000'000'000ULL;
    REQUIRE(dstd::fs::set_mtime_ns(gz, at).has_value());
    return at;
}

// A build of the grown trace gives what a first build of its bytes gives, and
// the next one builds nothing. `appended` is how the build took the new bytes.
void check_like_first_build(const BuiltTrace& built, std::size_t appended) {
    {
        const WriteCount writes;
        CHECK(run(build_tier(built.gz)) == appended);
        CHECK(writes.has_count(1));
        CHECK(run(build_tier(built.gz)) == 0);
        (void)rows(built.dir, R"(ts >= 1000)");
        CHECK(writes.has_count(0));
    }
    const Rebuilt fresh(built.gz);
    const auto lines = all_lines(built.dir);
    CHECK(lines == all_lines(fresh.dir));
    CHECK(rows(built.dir, R"(ts >= 1000)") == lines.size());
}

}  // namespace

TEST_SUITE("ViewIndexGrow") {
    TEST_CASE("each grown step gives what one fresh build of the bytes gives") {
        const BuiltTrace built;
        const dstd::Path& dir = built.dir;
        const dstd::Path& gz = built.gz;

        int next = MEMBER_EVENTS;
        for (const char* cat : {"B", "A", "C"}) {
            const dstd::String name = dstd::String("name_") + cat;
            append_bytes(gz, member(dir, events(next, MEMBER_EVENTS, cat,
                                                name.c_str())));
            next += MEMBER_EVENTS;
            REQUIRE(grows_in_place(gz));
            CHECK(run(build_tier(gz)) == 1);

            const Rebuilt fresh(gz);
            CHECK(all_lines(dir) == all_lines(fresh.dir));
            for (const char* key : {"a", "b", "c"}) {
                CHECK(count_of(dir, key) == count_of(fresh.dir, key));
            }
            CHECK(rows(dir, dstd::String(R"(name == ")") + name + R"(")") ==
                  MEMBER_EVENTS);
        }
        CHECK(count_of(dir, "a") == 2 * MEMBER_EVENTS);
        CHECK(rows(dir, R"(ts >= 1000)") == 4 * MEMBER_EVENTS);
    }

    TEST_CASE("a query prunes the old members after a grow") {
        const BuiltTrace built;
        const dstd::Path& dir = built.dir;
        const dstd::Path& gz = built.gz;
        append_bytes(gz, member(dir, events(MEMBER_EVENTS, MEMBER_EVENTS, "A",
                                            "second")));
        REQUIRE(grows_in_place(gz));
        CHECK(run(build_tier(gz)) == 1);

        struct NullSink : ExportSink {
            void write(dstd::StringView) override {}
        } sink;
        const auto stats = dftu_utils_test::ok(
            dir_view(dir).duql(R"(name == "second")").sink_json(sink).get());
        CHECK(stats.events_matched == MEMBER_EVENTS);
        CHECK(stats.chunks_skipped > 0);
    }

    TEST_CASE("a build that read past its scan leaves the file current") {
        const BuiltTrace built;
        const dstd::Path& dir = built.dir;
        const dstd::Path& gz = built.gz;
        const dstd::String first_bytes = read_bytes(gz);
        common::InputFileStat scanned;
        REQUIRE(common::stat_input(gz, scanned));

        append_bytes(gz, member(dir, events(MEMBER_EVENTS, MEMBER_EVENTS, "B",
                                            "second")));
        CHECK(run(build_tier(gz)) == 1);

        const auto refresh = [&] {
            trace::index::build::ResolverInput in;
            in.entries.push_back(runtime::fs::FoundFile{
                dstd::Path(gz), scanned.size,
                static_cast<std::uint64_t>(scanned.mtime_ns)});
            in.require_checkpoints = true;
            in.tail_is_current = true;
            return run(resolve_entries(std::move(in)));
        };
        const auto current = refresh();
        CHECK_FALSE(current.stale_detected);
        CHECK(current.needs_checkpoint.empty());
        CHECK(current.cached.size() == 1);

        REQUIRE(dstd::fs::write_file(gz, first_bytes).has_value());
        CHECK(refresh().stale_detected);
    }

    TEST_CASE("a cut member gives its whole lines, and all once it is whole") {
        const dstd::String second =
            member(BuiltTrace().dir,
                   events(MEMBER_EVENTS, MEMBER_EVENTS, "B", "second"));
        for (const std::size_t cut :
             {std::size_t{1}, std::size_t{9}, second.size() / 4,
              second.size() / 2, second.size() - 9, second.size() - 8,
              second.size() - 1}) {
            CAPTURE(cut);
            const BuiltTrace built;
            append_bytes(built.gz, second.substr(0, cut));
            check_like_first_build(built, 0);

            append_bytes(built.gz, second.substr(cut));
            check_like_first_build(built, 0);
            CHECK(rows(built.dir, R"(name == "second")") == MEMBER_EVENTS);

            append_bytes(built.gz, member(built.dir,
                                          events(2 * MEMBER_EVENTS,
                                                 MEMBER_EVENTS, "C", "third")));
            check_like_first_build(built, 1);
            CHECK(rows(built.dir, R"(ts >= 1000)") == 3 * MEMBER_EVENTS);
        }
    }

    TEST_CASE("a member after a hole is read, and one that fills it later") {
        const BuiltTrace built;
        const dstd::Path& dir = built.dir;
        const dstd::Path& gz = built.gz;
        const std::size_t old_size = read_bytes(gz).size();

        const dstd::String second =
            member(dir, events(MEMBER_EVENTS, MEMBER_EVENTS, "B", "second"));
        const dstd::String third =
            member(dir, events(2 * MEMBER_EVENTS, MEMBER_EVENTS, "C", "third"));
        append_bytes(gz, dstd::String(second.size(), '\0'));
        append_bytes(gz, third);
        settle(gz, 20);
        // One build: a hole that no writer fills does not cost another.
        check_like_first_build(built, 0);
        CHECK(rows(dir, R"(name == "third")") == MEMBER_EVENTS);

        write_at(gz, old_size, second);
        settle(gz, 10);
        check_like_first_build(built, 0);
        CHECK(rows(dir, R"(ts >= 1000)") == 3 * MEMBER_EVENTS);
    }

    TEST_CASE("a hole filled with the size and mtime kept is read") {
        const BuiltTrace scratch_trace;
        const dstd::Path& scratch = scratch_trace.dir;
        const dstd::String first =
            member(scratch, events(0, MEMBER_EVENTS, "A", "first"));
        const dstd::String second = member(
            scratch, events(MEMBER_EVENTS, MEMBER_EVENTS, "B", "second"));
        const dstd::String third = member(
            scratch, events(2 * MEMBER_EVENTS, MEMBER_EVENTS, "C", "third"));
        const dstd::String zeros(second.size(), '\0');
        dstd::String holed;
        dstd::String full;
        SUBCASE("between two members") {
            holed = first + zeros + third;
            full = first + second + third;
        }
        SUBCASE("before the first member") {
            holed = zeros + third;
            full = second + third;
        }
        SUBCASE("after the last member") {
            holed = first + zeros;
            full = first + second;
        }
        SUBCASE("before a cut header") {
            holed = first + zeros + third.substr(0, 9);
            full = first + second + third.substr(0, 9);
        }
        // The hole is read while the write is new. A machine that takes longer
        // begins again with another folder.
        constexpr std::uint64_t NEW_NS = 2'000'000'000;
        dstd::Optional<TestEnvironment> env;
        dstd::Path dir;
        dstd::Path gz;
        std::uint64_t written = 0;
        bool was_new = false;
        for (int i = 0; i < 20 && !was_new; ++i) {
            env.emplace(10);
            REQUIRE(env->is_valid());
            dir = env->dir();
            gz = dir / "t.pfw.gz";
            append_bytes(gz, holed);
            written = write_now(gz);
            const auto second_rows = rows(dir, R"(name == "second")");
            const auto second_count = count_of(dir, "b");
            const bool was_saved = dir_view(dir)
                                       .duql(R"(name == "second")")
                                       .materialize()
                                       .get()
                                       .has_value();
            was_new = dstd::system_now_ns() <= written + NEW_NS;
            if (!was_new) continue;
            CHECK(second_rows == 0);
            CHECK(second_count == 0);
            // Nothing that the next bytes make wrong is kept.
            CHECK_FALSE(was_saved);
        }
        REQUIRE(was_new);
        write_at(gz, 0, full);
        REQUIRE(dstd::fs::set_mtime_ns(gz, written).has_value());
        const Rebuilt fresh(gz);
        CHECK(rows(dir, R"(name == "second")") == MEMBER_EVENTS);
        CHECK(count_of(dir, "b") == MEMBER_EVENTS);
        CHECK(all_lines(dir) == all_lines(fresh.dir));
        const auto saved =
            dir_view(dir).duql(R"(name == "second")").materialize().get();
        CHECK(saved.has_value());
        const WriteCount writes;
        CHECK(rows(dir, R"(ts >= 1000)") == all_lines(fresh.dir).size());
        CHECK(writes.has_count(0));
    }

    TEST_CASE("a file with a hole is not grown from its index") {
        // The sampled hash of a file reads 64 KiB at each end.
        const BuiltTrace built;
        const dstd::Path& gz = built.gz;
        dstd::fs::remove(gz).discard();
        dstd::String holed;
        dstd::String full;
        for (int i = 0; i < 9; ++i) {
            const dstd::String part =
                stored_member(events(1000 * (i + 1), 500, "A", "part"));
            holed += i == 4 ? dstd::String(part.size(), '\0') : part;
            full += part;
        }
        REQUIRE(full.size() > (std::size_t{256} << 10));
        append_bytes(gz, holed);
        settle(gz, 20);
        CHECK(run(build_tier(gz)) == 0);
        CHECK(rows(built.dir, R"(ts >= 1000)") == 8 * 500);

        write_at(gz, 0, full);
        append_bytes(gz, stored_member(events(20000, 500, "A", "last")));
        settle(gz, 10);
        SUBCASE("a query") {
            check_like_first_build(built, 0);
            CHECK(rows(built.dir, R"(ts >= 1000)") == 10 * 500);
        }
        SUBCASE("the counts of the file") {
            trace::MetadataCollectorUtility collector;
            const auto input =
                trace::MetadataCollectorUtilityInput::from_file(dstd::Path(gz))
                    .with_index(built.dir / ".dftindex");
            const auto counts = dftu_utils_test::ok(collector(input).get());
            CHECK(counts.line_count == 10 * 500);
        }
    }

    TEST_CASE("a line that goes on past zeros is one event") {
        const BuiltTrace built;
        const dstd::String text = events(MEMBER_EVENTS, 3, "B", "second");
        const std::size_t cut = text.size() / 2;
        const auto split = [&](std::size_t zeros) {
            return member(built.dir, text.substr(0, cut)) +
                   dstd::String(zeros, '\0') +
                   member(built.dir, text.substr(cut));
        };
        for (const std::size_t zeros : {0u, 20u, 100'000u}) {
            CAPTURE(zeros);
            const BuiltTrace joined;
            append_bytes(joined.gz, split(zeros));
            settle(joined.gz, 20);
            CHECK(rows(joined.dir, R"(name == "second")") == 3);
            CHECK(rows(joined.dir, R"(id == 401)") == 1);
            CHECK(all_lines(joined.dir).size() == MEMBER_EVENTS + 3);
        }
    }

    TEST_CASE("a live refresh of a tail that is not whole builds nothing") {
        const BuiltTrace built;
        const dstd::Path& dir = built.dir;
        const dstd::Path& gz = built.gz;
        const std::size_t old_size = read_bytes(gz).size();
        const dstd::String second =
            member(dir, events(MEMBER_EVENTS, MEMBER_EVENTS, "B", "second"));
        dstd::String tail;
        dstd::String rest;
        LiveFileState state = LiveFileState::Tail;
        SUBCASE("a cut member") {
            tail = second.substr(0, second.size() / 2);
            rest = second.substr(second.size() / 2);
        }
        SUBCASE("a hole") {
            tail = dstd::String(second.size(), '\0') + second;
            state = LiveFileState::Hole;
        }
        append_bytes(gz, tail);

        LiveView live({gz});
        const WriteCount writes;
        for (int call = 0; call < 2; ++call) {
            const View now = dftu_utils_test::ok(live.snapshot());
            CHECK(dftu_utils_test::ok(now.collect().get()).num_rows() ==
                  MEMBER_EVENTS);
            REQUIRE(live.status().size() == 1);
            CHECK(live.status()[0].state == state);
            CHECK(live.status()[0].verified_bytes == old_size);
        }
        CHECK(writes.has_count(0));

        if (rest.empty())
            write_at(gz, old_size, second);
        else
            append_bytes(gz, rest);
        const View whole = dftu_utils_test::ok(live.snapshot());
        CHECK(dftu_utils_test::ok(whole.collect().get()).num_rows() ==
              (rest.empty() ? 3 : 2) * MEMBER_EVENTS);
        CHECK(writes.has_count(1));
    }

    TEST_CASE("a live view reads on from a cut tail that a query indexed") {
        const BuiltTrace built;
        const dstd::Path& gz = built.gz;
        const std::size_t old_size = read_bytes(gz).size();
        const dstd::String second = member(
            built.dir, events(MEMBER_EVENTS, MEMBER_EVENTS, "B", "second"));
        LiveView live({gz});
        // The rows of the cut tail are served and its bytes are not verified.
        const auto check_status = [&](LiveFileState state,
                                      std::size_t skipped) {
            REQUIRE(live.status().size() == 1);
            const LiveFileStatus& st = live.status()[0];
            CHECK(st.state == state);
            CHECK(st.skipped_bytes == skipped);
            CHECK(st.verified_bytes + skipped == read_bytes(gz).size());
        };
        std::int64_t returned = 0;
        const auto take_new_rows = [&] {
            const auto fresh = dftu_utils_test::ok(live.new_rows());
            if (fresh)
                returned +=
                    dftu_utils_test::ok(fresh->collect().get()).num_rows();
        };
        take_new_rows();
        append_bytes(gz, second.substr(0, second.size() / 2));
        const std::size_t with_tail = rows(built.dir, R"(ts >= 1000)");
        CHECK(with_tail > MEMBER_EVENTS);
        const View cut = dftu_utils_test::ok(live.snapshot());
        CHECK(dftu_utils_test::ok(cut.collect().get()).num_rows() == with_tail);
        check_status(LiveFileState::Tail, second.size() / 2);

        append_bytes(gz, second.substr(second.size() / 2, 40));
        const WriteCount writes;
        const View now = dftu_utils_test::ok(live.snapshot());
        CHECK(dftu_utils_test::ok(now.collect().get()).num_rows() == with_tail);
        take_new_rows();
        CHECK(writes.has_count(0));
        check_status(LiveFileState::Tail, second.size() / 2 + 40);
        CHECK(live.status()[0].verified_bytes == old_size);

        append_bytes(gz, second.substr(second.size() / 2 + 40));
        take_new_rows();
        CHECK(writes.has_count(1));
        CHECK(returned == 2 * MEMBER_EVENTS);
        check_status(LiveFileState::Whole, 0);
    }

    TEST_CASE("a live view keeps the rows behind a hole that a query indexed") {
        const BuiltTrace built;
        const dstd::Path& gz = built.gz;
        const std::size_t old_size = read_bytes(gz).size();
        const dstd::String second = member(
            built.dir, events(MEMBER_EVENTS, MEMBER_EVENTS, "B", "second"));
        const dstd::String third = member(
            built.dir, events(2 * MEMBER_EVENTS, MEMBER_EVENTS, "C", "third"));
        append_bytes(gz, dstd::String(second.size(), '\0') +
                             dstd::String(third.size(), '\0') + second);
        CHECK(rows(built.dir, R"(ts >= 1000)") == 2 * MEMBER_EVENTS);

        LiveView live({gz});
        const auto check_live = [&](std::int64_t want, std::size_t verified,
                                    std::uint64_t hole, int builds) {
            const WriteCount writes;
            const View now = dftu_utils_test::ok(live.snapshot());
            CHECK(dftu_utils_test::ok(now.collect().get()).num_rows() == want);
            CHECK(writes.has_count(builds));
            REQUIRE(live.status().size() == 1);
            const LiveFileStatus& st = live.status()[0];
            CHECK(st.state ==
                  (hole == 0 ? LiveFileState::Whole : LiveFileState::Hole));
            CHECK(st.verified_bytes == verified);
            CHECK(st.hole_bytes == hole);
        };
        check_live(2 * MEMBER_EVENTS, old_size, second.size() + third.size(),
                   0);
        write_at(gz, old_size, second);
        check_live(3 * MEMBER_EVENTS, old_size + second.size(), third.size(),
                   1);
        check_live(3 * MEMBER_EVENTS, old_size + second.size(), third.size(),
                   0);
        write_at(gz, old_size + second.size(), third);
        check_live(4 * MEMBER_EVENTS, read_bytes(gz).size(), 0, 1);
    }

    TEST_CASE("a live view reads a member after padding once it is whole") {
        const BuiltTrace built;
        const dstd::Path& gz = built.gz;
        const dstd::String second = member(
            built.dir, events(MEMBER_EVENTS, MEMBER_EVENTS, "B", "second"));
        append_bytes(gz, dstd::String(16, '\0') + second.substr(0, 20));
        CHECK(rows(built.dir, R"(ts >= 1000)") == MEMBER_EVENTS);
        append_bytes(gz, second.substr(20));
        LiveView live({gz});
        const View now = dftu_utils_test::ok(live.snapshot());
        CHECK(dftu_utils_test::ok(now.collect().get()).num_rows() ==
              2 * MEMBER_EVENTS);
        REQUIRE(live.status().size() == 1);
        CHECK(live.status()[0].state == LiveFileState::Whole);
    }

    TEST_CASE("the rows before a hole and a cut header are new rows") {
        const BuiltTrace built;
        const dstd::Path& gz = built.gz;
        const dstd::String second = member(
            built.dir, events(MEMBER_EVENTS, MEMBER_EVENTS, "B", "second"));
        append_bytes(gz, dstd::String(4096, '\0') + second.substr(0, 9));
        CHECK(rows(built.dir, R"(ts >= 1000)") == MEMBER_EVENTS);
        LiveView live({gz});
        const auto fresh = dftu_utils_test::ok(live.new_rows());
        REQUIRE(fresh.has_value());
        CHECK(dftu_utils_test::ok(fresh->collect().get()).num_rows() ==
              MEMBER_EVENTS);
    }

    TEST_CASE(
        "a live view reads a filled hole before another and a cut header") {
        const BuiltTrace built;
        const dstd::Path& gz = built.gz;
        const auto stored = [](int from) {
            return stored_member(events(from, 800, "A", "part"));
        };
        // Filled or not, the first hole is outside the 64 KiB that the sampled
        // hash of a file reads at each end.
        dstd::fs::remove(gz).discard();
        const dstd::String first = stored(1000) + stored(2000);
        const dstd::String second = stored(3000);
        REQUIRE(second.size() > 32 * 1024);
        append_bytes(gz, first + dstd::String(3 * second.size(), '\0') +
                             second.substr(0, 9));
        settle(gz, 20);
        CHECK(rows(built.dir, R"(ts >= 1000)") == 1600);
        write_at(gz, first.size(), second);
        settle(gz, 10);
        LiveView live({gz});
        const View now = dftu_utils_test::ok(live.snapshot());
        CHECK(dftu_utils_test::ok(now.collect().get()).num_rows() == 2400);
        REQUIRE(live.status().size() == 1);
        CHECK(live.status()[0].verified_bytes == first.size() + second.size());
    }

    TEST_CASE("a live view reads a member that was cut after a restart point") {
        TestEnvironment env(10);
        REQUIRE(env.is_valid());
        const dstd::Path dir = env.dir();
        const dstd::Path gz = dir / "t.pfw.gz";
        // The last line is longer than some pieces of the member, so the cut
        // piece has no whole line.
        dstd::String name;
        std::uint32_t seed = 1;
        for (int i = 0; i < 400'000; ++i) {
            seed = seed * 1664525 + 1013904223;
            name.push_back(static_cast<char>('A' + (seed >> 16) % 26));
        }
        const dstd::String bytes =
            member(dir, dstd::String("[\n") + events(1000, 10, "A", "a") +
                            events(1010, 1, "A", name));
        append_bytes(gz, bytes.substr(0, bytes.size() / 2));
        trace::index::build::ResolveAndBuildInput in;
        in.files.emplace_back(gz.str());
        in.require_checkpoints = true;
        in.checkpoint_size = 32 * 1024;
        (void)run(trace::index::build::resolve_and_build_index(std::move(in)));
        CHECK(rows(dir, R"(ts >= 1000)") == 10);
        append_bytes(gz, bytes.substr(bytes.size() / 2));
        LiveView live({gz});
        const View now = dftu_utils_test::ok(live.snapshot());
        CHECK(dftu_utils_test::ok(now.collect().get()).num_rows() == 11);
    }

    TEST_CASE("new rows behind a hole come once, after it is filled") {
        const BuiltTrace built;
        const dstd::Path& gz = built.gz;
        dstd::fs::remove(gz).discard();
        // The sampled hash of a file reads 64 KiB at each end, so it changes
        // only for the small one when the hole in the middle is filled.
        int part_rows = 0;
        SUBCASE("small file") { part_rows = 5; }
        SUBCASE("large file") { part_rows = 500; }
        dstd::String holed;
        dstd::String full;
        for (int i = 0; i < 9; ++i) {
            const dstd::String part =
                stored_member(events(1000 * (i + 1), part_rows, "A", "part"));
            holed += i == 4 ? dstd::String(part.size(), '\0') : part;
            full += part;
        }
        append_bytes(gz, holed);
        settle(gz, 20);
        CHECK(rows(built.dir, R"(ts >= 1000)") == 8 * part_rows);
        LiveView live({gz});
        const auto check_new = [&](std::int64_t want) {
            const auto fresh = dftu_utils_test::ok(live.new_rows());
            const std::int64_t got =
                fresh ? dftu_utils_test::ok(fresh->collect().get()).num_rows()
                      : 0;
            CHECK(got == want);
        };
        check_new(4 * part_rows);
        check_new(0);
        write_at(gz, 0, full);
        settle(gz, 10);
        check_new(5 * part_rows);
        check_new(0);
    }

    TEST_CASE("a live view reads past a filled hole when the tail is bad") {
        const BuiltTrace built;
        const dstd::Path& gz = built.gz;
        const std::size_t old_size = read_bytes(gz).size();
        const dstd::String second = member(
            built.dir, events(MEMBER_EVENTS, MEMBER_EVENTS, "B", "second"));
        const std::size_t hole = second.size();
        append_bytes(gz, dstd::String(2 * hole, '\0') + second);
        CHECK(rows(built.dir, R"(ts >= 1000)") == 2 * MEMBER_EVENTS);
        write_at(gz, old_size, second);
        append_bytes(gz, "no gzip member");
        LiveView live({gz});
        const View now = dftu_utils_test::ok(live.snapshot());
        CHECK(dftu_utils_test::ok(now.collect().get()).num_rows() >=
              2 * MEMBER_EVENTS);
        REQUIRE(live.status().size() == 1);
        CHECK(live.status()[0].state == LiveFileState::Hole);
        CHECK(live.status()[0].verified_bytes == old_size + hole);
    }

    TEST_CASE("a member with false header bytes in it keeps every event") {
        const BuiltTrace built;
        const dstd::Path& dir = built.dir;
        const dstd::Path& gz = built.gz;

        dstd::String text;
        text += R"({"id":9000,"name":"false)";
        text += dstd::String("\x1f\x8b\x08\x00", 3);
        text += R"(","cat":"F","pid":1,"tid":1,"ts":9000,"dur":5,"ph":1})";
        text += "\n";
        append_bytes(gz, stored_member(text));
        append_bytes(gz, member(dir, events(MEMBER_EVENTS, MEMBER_EVENTS, "B",
                                            "after")));
        CHECK(run(build_tier(gz)) == 1);
        CHECK(rows(dir, R"(ts >= 1000)") == 2 * MEMBER_EVENTS + 1);
        CHECK(rows(dir, R"(name == "after")") == MEMBER_EVENTS);
        const Rebuilt fresh(gz);
        CHECK(all_lines(dir) == all_lines(fresh.dir));

        append_bytes(gz, stored_member(text));
        CHECK(run(build_tier(gz)) == 1);
        CHECK(rows(dir, R"(ts >= 1000)") == 2 * MEMBER_EVENTS + 2);
    }

    TEST_CASE("a line split over two members stays one event") {
        bool has_empty = false;
        bool is_old = false;
        SUBCASE("next to each other") {}
        SUBCASE("with an empty one between") { has_empty = true; }
        SUBCASE("with an empty one between, in an index of an older build") {
            has_empty = true;
            is_old = true;
        }
        TestEnvironment env(10);
        REQUIRE(env.is_valid());
        const dstd::Path dir = env.dir();
        const dstd::Path gz = dir / "t.pfw.gz";
        const dstd::String line(events(MEMBER_EVENTS, 1, "S", "split").c_str());
        const std::size_t cut = line.size() / 2;
        append_bytes(gz,
                     member(dir, dstd::String("[\n") +
                                     events(0, MEMBER_EVENTS, "A", "first") +
                                     line.substr(0, cut)));
        if (has_empty) append_bytes(gz, member(dir, ""));
        run(build_tier(gz));
        CHECK(rows(dir, R"(name == "split")") == 0);
        if (is_old) forget_open_line(gz);
        LiveView live({gz});
        const auto open_rows = dftu_utils_test::ok(live.new_rows());
        CHECK_FALSE(open_rows.has_value());

        append_bytes(gz, member(dir, line.substr(cut)));
        run(build_tier(gz));
        const auto whole_rows = dftu_utils_test::ok(live.new_rows());
        REQUIRE(whole_rows.has_value());
        CHECK(dftu_utils_test::ok(whole_rows->collect().get()).num_rows() ==
              MEMBER_EVENTS + 1);
        const Rebuilt once(gz);
        CHECK(rows(once.dir, R"(name == "split")") == 1);
        CHECK(rows(dir, R"(name == "split")") == 1);
        trace::reader::TraceReader reader({.file_path = gz});
        trace::reader::ReadConfig config;
        config.query = R"(name == "split")";
        CHECK(dftu_utils_test::ok(count_json(dftu_utils_test::ok_items(
                                                 reader.read_json(config)))
                                      .get()) == 1);
        CHECK(rows(dir, R"(ts >= 1000)") == MEMBER_EVENTS + 1);
        const Rebuilt fresh(gz);
        CHECK(all_lines(dir) == all_lines(fresh.dir));
    }

    TEST_CASE("changed old bytes in a larger file force a full rebuild") {
        const BuiltTrace built;
        const dstd::Path& dir = built.dir;
        const dstd::Path& gz = built.gz;

        dstd::fs::remove(gz).discard();
        start_trace(dir, gz, 2 * MEMBER_EVENTS, "B", "other");
        const auto result = run(resolve_file(gz));
        CHECK(result.stale_detected);
        run(build_tier(gz));
        CHECK(rows(dir, R"(name == "first")") == 0);
        CHECK(rows(dir, R"(name == "other")") == 2 * MEMBER_EVENTS);
    }

    TEST_CASE("a refresh with no new bytes leaves the index as it is") {
        const BuiltTrace built;
        const dstd::Path& gz = built.gz;
        const auto result = run(resolve_file(gz));
        CHECK(result.needs_checkpoint.empty());
        CHECK_FALSE(result.stale_detected);
    }

    TEST_CASE("a line across a restart piece is found by its keys") {
        TestEnvironment env(10);
        REQUIRE(env.is_valid());
        const dstd::Path dir = env.dir();
        const dstd::Path gz = dir / "t.pfw.gz";
        dstd::String text("[\n");
        constexpr int COUNT = 40000;
        for (int i = 0; i < COUNT; ++i) {
            const dstd::String name = dstd::String("n_") + dstd::to_string(i);
            text += events(i, 1, "A", name.c_str());
        }
        append_bytes(gz, member(dir, text));
        trace::index::build::ResolveAndBuildInput in;
        in.files.emplace_back(gz.str());
        in.require_checkpoints = true;
        in.checkpoint_size = 32 * 1024;
        (void)run(trace::index::build::resolve_and_build_index(std::move(in)));

        const auto snapshot =
            dftu_utils_test::index_snapshot(determine_index_path(gz));
        const auto file =
            dftu_utils_test::require_indexed_file(snapshot, gz.str());
        const auto spans =
            dftu_utils_test::ok(trace::index::spans(snapshot, file));
        std::size_t split_lines = 0;
        for (const auto& span : spans) {
            if (!span.opens_mid_line) continue;
            ++split_lines;
            // Line 1 is the opening bracket, and event i is on line i + 2.
            const int id = static_cast<int>(span.first_line_num) - 2;
            REQUIRE(id >= 0);
            REQUIRE(id < COUNT);
            const dstd::String name = dstd::to_string(id);
            CHECK(rows(dir, dstd::String(R"(name == "n_)") + name + R"(")") ==
                  1);
            trace::reader::TraceReader reader({.file_path = gz});
            trace::reader::ReadConfig config;
            config.query = dstd::String(R"(name == "n_)") + name + R"(")";
            CHECK(dftu_utils_test::ok(count_json(dftu_utils_test::ok_items(
                                                     reader.read_json(config)))
                                          .get()) == 1);
        }
        CHECK(split_lines > 0);
    }
}
