// SPDX-License-Identifier: MIT
// Trace and table writes under a memory hard cap end with the right file or
// with an OutOfMemory error, and never end the process.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <cap_sweep.h>
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/decimal_arith.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/gzip_line_writer.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/cap_room.h>
#include <dftracer/utils/trace/table/table_codec.h>
#include <dftracer/utils/trace/table/table_source.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/writer/output_writer.h>
#include <dftracer/utils/trace/writer/sink_plan.h>
#include <dftracer/utils/trace/writer/trace_writer.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <task_result.h>
#include <testing_runtime.h>

#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::writer;
using dataframe::DataFrame;
using dataframe::LazyFrame;
using dataframe::Series;
using dataframe::TypeId;
using dftu_utils_test::ok;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr std::size_t ROOMS[] = {0,        MIB / 4,  1 * MIB,  2 * MIB,
                                 3 * MIB,  6 * MIB,  8 * MIB,  12 * MIB,
                                 24 * MIB, 48 * MIB, 256 * MIB};
// More than one batch of a scan.
constexpr std::int64_t ROWS = 70000;

struct Mixer {
    std::uint64_t state = 88172645463325252ULL;
    std::uint64_t next() {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        return state;
    }
};

// `ROWS` rows of a number, a float, a text that deflate does not make much
// smaller and that has bytes to escape, `control_bytes` of them written as six
// bytes each, and a key of a few values.
DataFrame rows(std::size_t control_bytes = 0) {
    const dstd::String control(control_bytes, '\x01');
    Mixer mix;
    dstd::Vector<std::int64_t> i;
    dstd::Vector<double> f;
    dstd::Vector<dstd::String> s;
    dstd::Vector<dstd::String> k;
    for (std::int64_t r = 0; r < ROWS; ++r) {
        i.push_back(static_cast<std::int64_t>(mix.next() >> 1));
        f.push_back(static_cast<double>(r) / 3);
        s.push_back(dstd::fmt<"\"{}\\\t{}{}">(mix.next(), mix.next(),
                                              dstd::StringView(control)));
        k.push_back(dstd::fmt<"k{}">(r % 7));
    }
    DataFrame frame;
    for (const char* name : {"i", "f", "s", "k"})
        frame.names.push_back(dstd::SharedString(dstd::StringView(name)));
    frame.columns.push_back(Series::flat(TypeId::Int64, i.data(), ROWS));
    frame.columns.push_back(Series::flat(TypeId::Float64, f.data(), ROWS));
    frame.columns.push_back(
        Series::strings(dstd::Span<const dstd::String>(s.data(), s.size())));
    frame.columns.push_back(
        Series::strings(dstd::Span<const dstd::String>(k.data(), k.size())));
    return frame;
}

dstd::String header_args(dstd::StringView meta = {}) {
    dstd::String args =
        "{\"format\":\"dftu.table\",\"format_version\":\"1.0\",\"table\":\"t\","
        "\"index\":[],\"index_names\":[],\"fields\":[{\"name\":\"i\",\"dtype\":"
        "\"int64\"},{\"name\":\"f\",\"dtype\":\"float64\"},{\"name\":\"s\","
        "\"dtype\":\"object\"},{\"name\":\"k\",\"dtype\":\"object\"}],"
        "\"meta\":{\"note\":\"";
    dstd::fmt_append<"{}\"},\"nrows\":{}">(args, meta, ROWS);
    args += '}';
    return args;
}

using SinkOptions = dstd::Vector<dstd::Pair<dstd::String, dstd::String>>;

dstd::Result<void> sink(const LazyFrame& plan, dstd::Path path,
                        SinkOptions options) {
    auto wrapped = output_sink_plan(plan, OutputRows::Records, std::move(path),
                                    std::move(options));
    if (!wrapped) return wrapped.error();
    auto done =
        default_runtime().block_on(coro::named("cap_sink", wrapped->collect()));
    if (!done) return done.error();
    return {};
}

SinkOptions sink_options(dstd::StringView build_index,
                         dstd::StringView partition_by = {}) {
    SinkOptions o;
    o.emplace_back("level", "1");
    o.emplace_back("member_size", "2097152");
    o.emplace_back("build_index", build_index);
    if (!partition_by.empty()) o.emplace_back("partition_by", partition_by);
    return o;
}

void check_swept(const cap_sweep::Outcome& outcome) {
    CHECK(outcome.written > 0);
    CHECK(outcome.refused > 0);
}

}  // namespace

TEST_CASE("a trace under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    Mixer mix;
    dstd::String big(12 * MIB, 'x');
    big.back() = '\n';
    for (const bool compress : {true, false}) {
        CAPTURE(compress);
        const char* name = compress ? "t.pfw.gz" : "t.pfw";
        check_swept(cap_sweep::run(
            ROOMS,
            [&](dstd::PathView folder) -> dstd::Result<void> {
                TraceWriterOptions o;
                o.level = 1;
                o.workers = 4;
                o.member_size = 2 * MIB;
                o.compress = compress;
                auto writer = TraceWriter::open(folder / name, o);
                if (!writer) return writer.error();
                for (std::uint64_t e = 0; e < 60000; ++e) {
                    const dstd::String text =
                        dstd::fmt<"\n{}{}{}">(mix.next(), mix.next(), e);
                    const Arg args[] = {{"text", dstd::StringView(text)},
                                        {"size", e}};
                    auto wrote =
                        writer->write_event("read", "POSIX", e, 1, 1, 1, args);
                    if (!wrote) break;
                }
                // The first error comes back from every later call.
                writer->write_raw(big).discard();
                return writer->close();
            },
            [&](dstd::PathView folder) {
                CHECK(ok(dstd::fs::file_size(folder / name)) > MIB / 64);
            }));
    }
}

TEST_CASE("a trace write under a hard cap ends with an error") {
    CHECK(fresh_process::run("a trace under a hard cap", 600000).ok());
}

TEST_CASE("a table under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    const DataFrame frame = rows();
    const dstd::String args = header_args();
    for (const bool compress : {true, false}) {
        CAPTURE(compress);
        for (const std::size_t budget_share : {1, 16}) {
            CAPTURE(budget_share);
            const char* name = compress ? "t.pfw.gz" : "t.pfw";
            check_swept(cap_sweep::run(
                ROOMS,
                [&](dstd::PathView folder) {
                    trace::table::WriteOptions o;
                    o.level = 1;
                    o.workers = 4;
                    o.member_size = 2 * MIB;
                    o.compress = compress;
                    return trace::table::write_table(frame, folder / name, args,
                                                     o);
                },
                [&](dstd::PathView folder) {
                    auto got = ok(trace::table::read_table(folder / name));
                    CHECK(got.frame.num_rows() == ROWS);
                    CHECK(got.frame.columns[2].string_at(ROWS - 1) ==
                          frame.columns[2].string_at(ROWS - 1));
                },
                budget_share));
        }
    }
}

TEST_CASE("a table write under a hard cap ends with an error") {
    CHECK(fresh_process::run("a table under a hard cap", 600000).ok());
}

TEST_CASE("sinks under a hard cap" * doctest::skip()) {
    fresh_process::announce();
#if DFTRACER_UTILS_TEST_PROBES
    // A refused index build waits for room first, which here never comes.
    trace::index::g_cap_wait_ms = 200;
#endif
    const DataFrame frame = rows();
    for (const char* build_index : {"false", "true"}) {
        for (const char* partition_by : {"", "k"}) {
            CAPTURE(build_index);
            CAPTURE(partition_by);
            const char* name = *partition_by ? "out" : "out.pfw.gz";
            for (const std::size_t budget_share : {1, 16}) {
                CAPTURE(budget_share);
                check_swept(cap_sweep::run(
                    ROOMS,
                    [&](dstd::PathView folder) {
                        return sink(frame.lazy(), folder / name,
                                    sink_options(build_index, partition_by));
                    },
                    [&](dstd::PathView folder) {
                        CHECK(ok(dstd::fs::exists(folder / name)));
                    },
                    budget_share));
            }
        }
    }
}

TEST_CASE("a sink under a hard cap ends with an error") {
    CHECK(fresh_process::run("sinks under a hard cap",
                             dftu_utils_test::SLOW_BUILD ? 1500000 : 600000)
              .ok());
}

TEST_CASE("a group-by to a file under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    // The text of the file is larger than the groups, so the writer is refused
    // at limits that hold the group-by.
    const DataFrame frame = rows(40);
    dstd::Vector<dataframe::GroupAgg> aggs;
    aggs.push_back({dataframe::Agg::Sum, "i", "total"});
    const LazyFrame plan = frame.lazy().group_by("s", aggs);
    SinkOptions options;
    options.emplace_back("level", "1");
    options.emplace_back("member_size", "33554432");
    options.emplace_back("build_index", "false");
    // Each share takes every third of the same steps.
    std::size_t first = 4;
    for (const std::size_t budget_share : {1, 2, 4}) {
        CAPTURE(budget_share);
        dstd::Vector<std::size_t> rooms;
        for (std::size_t mib = first; mib <= 128; mib += 24)
            rooms.push_back(mib * MIB);
        first += 8;
        check_swept(cap_sweep::run(
            rooms,
            [&](dstd::PathView folder) {
                return sink(plan, folder / "g.pfw.gz", options);
            },
            [&](dstd::PathView folder) {
                auto got = ok(trace::table::read_table(folder / "g.pfw.gz"));
                CHECK(got.frame.num_rows() == ROWS);
            },
            budget_share));
    }
}

TEST_CASE("a group-by to a file under a hard cap ends with an error") {
    CHECK(fresh_process::run("a group-by to a file under a hard cap", 600000)
              .ok());
}

TEST_CASE("a table read back under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    const DataFrame frame = rows();
    auto temp = dftu_utils_test::make_temp_dir("cap-read");
    const dstd::String args = header_args();
    for (const char* name : {"t.pfw.gz", "t.pfw"}) {
        CAPTURE(name);
        const dstd::Path path = temp.path() / name;
        trace::table::WriteOptions o;
        o.level = 1;
        o.member_size = 2 * MIB;
        o.compress = dstd::StringView(name).ends_with(".gz");
        ok(trace::table::write_table(frame, path, args, o));
        check_swept(cap_sweep::run(
            ROOMS,
            [&](dstd::PathView) -> dstd::Result<void> {
                auto got = trace::table::read_table(path);
                if (!got) return got.error();
                CHECK(got->frame.num_rows() == ROWS);
                return {};
            },
            [](dstd::PathView) {}));
        dstd::Vector<trace::table::TableInput> inputs;
        inputs.push_back({path, {}});
        for (const bool streamed : {false, true}) {
            CAPTURE(streamed);
            check_swept(cap_sweep::run(
                ROOMS,
                [&](dstd::PathView) -> dstd::Result<void> {
                    auto source = trace::table::open_table_inputs(inputs);
                    if (!source) return source.error();
                    LazyFrame plan = LazyFrame::scan(**source);
                    // A limit makes the scan read in batches.
                    if (streamed) plan = plan.head(ROWS - 1);
                    auto got = default_runtime().block_on(
                        coro::named("cap_read", plan.collect()));
                    if (!got) return got.error();
                    CHECK(got->num_rows() == ROWS - (streamed ? 1 : 0));
                    return {};
                },
                [](dstd::PathView) {}));
        }
    }
}

TEST_CASE("a table read under a hard cap ends with an error") {
    CHECK(
        fresh_process::run("a table read back under a hard cap", 600000).ok());
}

TEST_CASE("number columns under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    constexpr std::int64_t NUMBERS = 40000;
    constexpr int COLUMNS = 16;
    const dstd::Vector<std::int64_t> zeros(NUMBERS);
    DataFrame frame;
    dstd::String args =
        "{\"format\":\"dftu.table\",\"format_version\":\"1.0\",\"table\":\"t\","
        "\"index\":[],\"index_names\":[],\"fields\":[";
    for (int c = 0; c < COLUMNS; ++c) {
        const dstd::String name = dstd::fmt<"{}">(c);
        frame.names.push_back(dstd::SharedString(name));
        frame.columns.push_back(
            Series::flat(TypeId::Int64, zeros.data(), NUMBERS));
        args += c != 0 ? ",{" : "{";
        dstd::fmt_append<"\"name\":\"{}\",\"dtype\":\"int64\"}">(args, name);
    }
    dstd::fmt_append<"],\"nrows\":{}">(args, NUMBERS);
    args += '}';
    auto temp = dftu_utils_test::make_temp_dir("cap-numbers");
    const dstd::Path path = temp.path() / "t.pfw.gz";
    trace::table::WriteOptions o;
    o.level = 1;
    ok(trace::table::write_table(frame, path, args, o));
    // One part, so the columns and not the parsers take the most.
    trace::table::ReadOptions one_part;
    one_part.parts = 1;
    dstd::Vector<std::size_t> rooms;
    for (std::size_t mib = 2; mib <= 24; ++mib) rooms.push_back(mib * MIB);
    // Each thread keeps memory of its own, so a machine with many processors
    // needs more than the 21 MiB of one with few.
    rooms.push_back(48 * MIB);
    rooms.push_back(96 * MIB);
    rooms.push_back(160 * MIB);
    check_swept(cap_sweep::run(
        rooms,
        [&](dstd::PathView) -> dstd::Result<void> {
            auto got = trace::table::read_table(path, one_part);
            if (!got) return got.error();
            CHECK(got->frame.num_rows() == NUMBERS);
            return {};
        },
        [](dstd::PathView) {}));
}

TEST_CASE("number columns read under a hard cap end with an error") {
    CHECK(fresh_process::run("number columns under a hard cap", 600000).ok());
}

TEST_CASE("a long list under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    // One long line, which the arrays of the JSON parser follow.
    constexpr std::int32_t ITEMS = 1 << 20;
    const dstd::Vector<std::int64_t> zeros(ITEMS);
    const std::int32_t offsets[] = {0, ITEMS};
    DataFrame frame;
    frame.names.push_back(dstd::SharedString("v"));
    frame.columns.push_back(Series::list(
        offsets, Series::flat(TypeId::Int64, zeros.data(), ITEMS)));
    auto temp = dftu_utils_test::make_temp_dir("cap-list");
    const dstd::Path path = temp.path() / "t.pfw.gz";
    trace::table::WriteOptions o;
    o.level = 1;
    ok(trace::table::write_table(
        frame, path,
        "{\"format\":\"dftu.table\",\"format_version\":\"1.0\",\"table\":\"t\","
        "\"index\":[],\"index_names\":[],\"fields\":[{\"name\":\"v\",\"dtype\":"
        "\"object\",\"elem\":\"list\",\"elem_dtype\":\"int64\"}],\"nrows\":1}",
        o));
    dstd::Vector<std::size_t> rooms;
    for (std::size_t mib = 4; mib <= 64; mib += 12) rooms.push_back(mib * MIB);
    check_swept(cap_sweep::run(
        rooms,
        [&](dstd::PathView) -> dstd::Result<void> {
            auto got = trace::table::read_table(path);
            if (!got) return got.error();
            CHECK(got->frame.num_rows() == 1);
            return {};
        },
        [](dstd::PathView) {}));
}

TEST_CASE("a long list under a hard cap ends with an error") {
    CHECK(fresh_process::run("a long list under a hard cap", 600000).ok());
}

TEST_CASE("lists of decimals with many zeros under a hard cap" *
          doctest::skip()) {
    fresh_process::announce();
    constexpr std::int64_t ITEMS = 1500000;
    dstd::Vector<std::uint8_t> bytes(ITEMS * 16, 0);
    for (std::int64_t i = 0; i < ITEMS; ++i)
        dataframe::store_i128(bytes.data() + i * 16, dataframe::I128{-1 - i});
    Series items = Series::flat(TypeId::Decimal128, bytes.data(), ITEMS);
    items.handle()->set_decimal(38, -100);
    const std::int32_t offsets[] = {0, static_cast<std::int32_t>(ITEMS)};
    DataFrame frame;
    frame.names.push_back(dstd::SharedString("d"));
    frame.columns.push_back(Series::list(offsets, std::move(items)));
    const std::size_t rooms[] = {160 * MIB, 200 * MIB, 240 * MIB, 1024 * MIB};
    check_swept(cap_sweep::run(
        rooms,
        [&](dstd::PathView folder) {
            return sink(frame.lazy(), folder / "d.pfw.gz",
                        sink_options("false"));
        },
        [](dstd::PathView) {}));
}

TEST_CASE("lists of long decimals under a hard cap end with an error") {
    CHECK(fresh_process::run(
              "lists of decimals with many zeros under a hard cap", 600000)
              .ok());
}

TEST_CASE("a row of escaped texts under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    // Each text is unescaped to about its own size, and the reader keeps the
    // texts of a row beside the arrays of the parser.
    dstd::String text(2 * MIB, 'x');
    text.front() = '"';
    DataFrame frame;
    for (int i = 0; i < 6; ++i) {
        frame.names.push_back(dstd::SharedString(dstd::fmt<"t{}">(i)));
        frame.columns.push_back(
            Series::strings(dstd::Span<const dstd::String>(&text, 1)));
    }
    auto temp = dftu_utils_test::make_temp_dir("cap-escaped");
    const dstd::Path path = temp.path() / "t.pfw.gz";
    ok(sink(frame.lazy(), path, {}));
    const auto read = [&](dstd::Span<const std::size_t> rooms) {
        return cap_sweep::run(
            rooms,
            [&](dstd::PathView) -> dstd::Result<void> {
                auto got = trace::table::read_table(path);
                if (!got) return got.error();
                CHECK(got->frame.columns[5].string_at(0) == text);
                return {};
            },
            [](dstd::PathView) {});
    };
    dstd::Vector<std::size_t> rooms;
    for (std::size_t mib = 16; mib <= 256; mib += 16)
        rooms.push_back(mib * MIB);
    check_swept(read(rooms));
    // The arrays of the parser, 6 times the line of 12 MiB, count once.
    const std::size_t enough[] = {176 * MIB};
    CHECK(read(enough).written == 1);
}

TEST_CASE("a row of escaped texts under a hard cap ends with an error") {
    CHECK(fresh_process::run("a row of escaped texts under a hard cap", 600000)
              .ok());
}

TEST_CASE("a cut row of escaped texts under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    dstd::String text(8 * MIB, 'x');
    text.front() = '"';
    DataFrame frame;
    frame.names.push_back(dstd::SharedString("t"));
    frame.columns.push_back(
        Series::strings(dstd::Span<const dstd::String>(&text, 1)));
    auto temp = dftu_utils_test::make_temp_dir("cap-cut");
    const dstd::Path path = temp.path() / "t.pfw";
    trace::table::WriteOptions o;
    o.compress = false;
    ok(trace::table::write_table(
        frame, path,
        "{\"format\":\"dftu.table\",\"format_version\":\"1.0\","
        "\"table\":\"t\",\"index\":[],\"index_names\":[],\"fields\":["
        "{\"name\":\"t\",\"dtype\":\"object\"}],\"meta\":{},\"nrows\":1}",
        o));
    const std::uintmax_t size = ok(dstd::fs::file_size(path));
    ok(dstd::fs::resize_file(path, size - 16));
    int no_memory = 0;
    int not_json = 0;
    for (std::size_t mib = 8; mib <= 128; mib += 8) {
        CAPTURE(mib);
        default_runtime().wait_all();
        memory::detail::trim(memory::detail::Mode::All);
        const CapGuard cap(cap_for(memory::detail::backed_total() + mib * MIB));
        auto got = trace::table::read_table(path);
        REQUIRE_FALSE(got.has_value());
        ++(got.error().is(dstd::Condition::OutOfMemory) ? no_memory : not_json);
    }
    CHECK(no_memory > 0);
    CHECK(not_json > 0);
}

TEST_CASE("a cut row of escaped texts under a hard cap ends with an error") {
    CHECK(fresh_process::run("a cut row of escaped texts under a hard cap",
                             600000)
              .ok());
}

TEST_CASE("a table with a long header under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    const DataFrame frame = rows();
    const dstd::String args = header_args(dstd::String(8 * MIB, 'm'));
    auto temp = dftu_utils_test::make_temp_dir("cap-header");
    const dstd::Path path = temp.path() / "t.pfw.gz";
    trace::table::WriteOptions o;
    o.level = 1;
    ok(trace::table::write_table(frame, path, args, o));
    const std::size_t rooms[] = {3 * MIB,  8 * MIB,  16 * MIB, 28 * MIB,
                                 40 * MIB, 64 * MIB, 512 * MIB};
    dstd::Vector<trace::table::TableInput> inputs;
    inputs.push_back({path, {}});
    check_swept(cap_sweep::run(
        rooms,
        [&](dstd::PathView) -> dstd::Result<void> {
            auto source = trace::table::open_table_inputs(inputs);
            if (!source) return source.error();
            return {};
        },
        [](dstd::PathView) {}));
}

TEST_CASE("a table with a long header under a hard cap ends with an error") {
    CHECK(fresh_process::run("a table with a long header under a hard cap",
                             600000)
              .ok());
}

namespace {

constexpr dstd::StringView EVENT_START =
    "{\"id\":0,\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":1,\"tid\":1,"
    "\"ts\":1,\"dur\":1,\"ph\":\"X\",\"args\":";

struct CountingSink : trace::views::ExportSink {
    std::size_t bytes = 0;
    void write(dstd::StringView data) override { bytes += data.size(); }
};

// The fields `select` of a trace of `lines` events with `args`, written to a
// file and to a sink for the JSON export.
class Projection {
   public:
    Projection(int lines, dstd::StringView args,
               dstd::Vector<dstd::String> select)
        : temp_(dftu_utils_test::make_temp_dir("cap-project")),
          path_(temp_.path() / "t.pfw.gz"),
          select_(std::move(select)) {
        dstd::String line(EVENT_START);
        line += args;
        line += "}\n";
        auto writer = ok(fileio::GzipLineWriterBlocking::open(path_, {}));
        for (int i = 0; i < lines; ++i) ok(writer.append(line));
        ok(writer.close());
        ok(View::from_file(path_, {}).collect().get());
    }

    cap_sweep::Outcome to_file(dstd::Span<const std::size_t> rooms) const {
        return cap_sweep::run(
            rooms,
            [&](dstd::PathView folder) -> dstd::Result<void> {
                trace::views::TraceWriteOptions o;
                o.output_path = folder / "p.pfw.gz";
                auto done = view().sink_trace(o).get();
                if (!done) return done.error();
                return {};
            },
            [](dstd::PathView) {});
    }

    cap_sweep::Outcome to_json(dstd::Span<const std::size_t> rooms) const {
        std::size_t bytes = 0;
        return cap_sweep::run(
            rooms,
            [&](dstd::PathView) -> dstd::Result<void> {
                CountingSink sink;
                auto done = view().sink_json(sink).get();
                if (!done) return done.error();
                if (bytes == 0) bytes = sink.bytes;
                CHECK(sink.bytes == bytes);
                return {};
            },
            [](dstd::PathView) {});
    }

   private:
    using View = trace::views::View;

    // Of all phases, because a scan of one keeps a parser in each thread that
    // met the line, and the room of a run then depends on the thread.
    View view() const {
        return View::from_file(path_, {})
            .phase(trace::views::Phase::Any)
            .select(select_);
    }

    dstd::TempDir temp_;
    dstd::Path path_;
    dstd::Vector<dstd::String> select_;
};

// The reader alone takes up to 24 MiB.
constexpr std::size_t PROJECTION_ROOMS[] = {
    32 * MIB, 40 * MIB,  48 * MIB,  56 * MIB,  64 * MIB,  72 * MIB,
    80 * MIB, 104 * MIB, 128 * MIB, 192 * MIB, 1024 * MIB};

}  // namespace

TEST_CASE("long projected numbers under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    // Each number takes 21 bytes in the line of the view.
    dstd::String args = "{\"v\":[1e20";
    for (std::size_t i = 0; i < MIB / 2; ++i) args += ",1e20";
    args += "]}";
    const Projection numbers(1, args, {"name", "args.v"});
    check_swept(numbers.to_file(PROJECTION_ROOMS));
    check_swept(numbers.to_json(PROJECTION_ROOMS));
}

TEST_CASE("long projected numbers under a hard cap end with an error") {
    CHECK(fresh_process::run("long projected numbers under a hard cap", 600000)
              .ok());
}

TEST_CASE("many short projected members under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    dstd::String args = "{\"\":0";
    for (std::size_t i = 0; i < MIB / 2; ++i) args += ",\"\":0";
    args += '}';
    const Projection members(3, args, {"args"});
    check_swept(members.to_file(PROJECTION_ROOMS));
    check_swept(members.to_json(PROJECTION_ROOMS));
}

TEST_CASE("many short projected members under a hard cap end with an error") {
    CHECK(fresh_process::run("many short projected members under a hard cap",
                             600000)
              .ok());
}

TEST_CASE("projected parents beside a child under a hard cap" *
          doctest::skip()) {
    fresh_process::announce();
    constexpr int LEVELS = 32;
    dstd::String args;
    dstd::Vector<dstd::String> select{"args"};
    for (int i = 0; i < LEVELS; ++i) {
        args += "{\"a\":";
        select.push_back(select.back() + ".a");
    }
    args += '"';
    args.append(MIB, 'x');
    args += '"';
    args.append(LEVELS, '}');
    const Projection parents(2, args, std::move(select));
    check_swept(parents.to_file(PROJECTION_ROOMS));
    check_swept(parents.to_json(PROJECTION_ROOMS));
}

TEST_CASE(
    "projected parents beside a child under a hard cap end with an "
    "error") {
    CHECK(fresh_process::run(
              "projected parents beside a child under a hard cap", 600000)
              .ok());
}

TEST_CASE("a refused JSON export writes no line twice" * doctest::skip()) {
    fresh_process::announce();
    auto temp = dftu_utils_test::make_temp_dir("cap-export");
    const dstd::Path path = temp.path() / "t.pfw.gz";
    {
        auto writer = ok(fileio::GzipLineWriterBlocking::open(path, {}));
        dstd::String line(EVENT_START);
        ok(writer.append(line + "{}}\n"));
        line += "{\"v\":\"";
        line.append(10 * MIB, 'x');
        ok(writer.append(line + "\"}}\n"));
        ok(writer.close());
    }
    const auto view = trace::views::View::from_file(path, {});
    ok(view.collect().get());
    const auto names = view.phase(trace::views::Phase::Any).select({"name"});
    CountingSink sink;
    default_runtime().wait_all();
    memory::detail::trim(memory::detail::Mode::All);
    const CapGuard cap(cap_for(memory::detail::backed_total() + 160 * MIB));
    dftu_utils_test::expect_condition(names.sink_json(sink).get(),
                                      dstd::Condition::OutOfMemory);
    CHECK(sink.bytes == dstd::StringView("{\"name\":\"read\"}\n").size());
}

TEST_CASE("a JSON export that is refused runs once") {
    CHECK(
        fresh_process::run("a refused JSON export writes no line twice", 300000)
            .ok());
}

TEST_CASE("a small part of a long line under a hard cap" * doctest::skip()) {
    fresh_process::announce();
    dstd::String args = "{\"v\":\"";
    args.append(10 * MIB, 'x');
    args += "\"}";
    const Projection small(1, args, {"name"});
    // The scan holds about 120 MiB, and the parser of the line and its copy
    // take 15 times the line and an eighth more.
    const std::size_t rooms[] = {330 * MIB};
    CHECK(small.to_file(rooms).written == 1);
    CHECK(small.to_json(rooms).written == 1);
}

TEST_CASE("a small part of a long line needs no room for all of it") {
    CHECK(fresh_process::run("a small part of a long line under a hard cap",
                             600000)
              .ok());
}
