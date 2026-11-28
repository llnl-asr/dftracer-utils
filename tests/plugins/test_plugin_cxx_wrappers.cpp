// SPDX-License-Identifier: MIT
// Exercises the additive C++ wrappers layered over the plugin C ABI: the typed
// Agg accumulator (Host::agg, the agg:: factories, Host::agg_result), the
// Config array accessors, and the typed publish/consume ports. Each keeps the
// raw Host method it wraps.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/abi.h>
#include <dftracer/utils/plugins/host/fold_adapter.h>
#include <dftracer/utils/plugins/plugin.h>
#include <dftracer/utils/plugins/result_registry.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/schema.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <doctest/doctest.h>
#include <plugins/fold_harness.h>
#include <plugins/series_cols.h>
#include <plugins/test_abi_ctx.h>
#include <task_result.h>

#include <cstdint>
#include <cstring>
#include <tuple>
#include <variant>

using namespace dftracer::utils;

namespace {

using plugin_test::finalize_now;
using plugin_test::num_at;
using plugin_test::PortHolder;
using plugin_test::result_frame;
using plugin_test::run_slices;
using plugin_test::SeriesCols;
using plugin_test::stateless_plugin;
using plugin_test::str_at;

trace::views::detail::FoldEvent evt(dstd::StringIntern& intern,
                                    std::uint64_t pid, std::uint64_t dur,
                                    dstd::StringView name = "read") {
    trace::views::detail::FoldEvent e;
    e.pid = pid;
    e.dur = dur;
    e.has_dur = true;
    e.name_id = intern.get_or_insert(name);
    e.phase = trace::RecordPhase::Complete;
    return e;
}

dstd::Result<void> accumulate_wrappers(plugins::Host h,
                                       dataframe::FrameView df) {
    DFTRACER_UTILS_TRY(
        plugins::Agg scalar,
        h.agg("wrap_scalar", {},
              {plugins::agg::count("n"), plugins::agg::sum("dur", "sum_dur")}));
    DFTRACER_UTILS_TRY_VOID(scalar.accumulate(df));
    DFTRACER_UTILS_TRY(
        plugins::Agg by_pid,
        h.agg("wrap_by_pid", {"pid"},
              {plugins::agg::count("hits"), plugins::agg::sum("dur", "sum_dur"),
               plugins::agg::mean("dur", "mean_dur")}));
    DFTRACER_UTILS_TRY_VOID(by_pid.accumulate(df));
    DFTRACER_UTILS_TRY(
        plugins::Agg by_pid_name,
        h.agg("wrap_by_pid_name", {"pid", "name"}, {plugins::agg::count("n")}));
    DFTRACER_UTILS_TRY_VOID(by_pid_name.accumulate(df));
    DFTRACER_UTILS_TRY(plugins::Agg names,
                       h.agg("wrap_names", {"pid"},
                             {plugins::agg::set_union("name", "names")}));
    return names.accumulate(df);
}

// One columnar step builds every accumulator the cases below read: the
// zero-key scalar form, a pid-keyed pair of reductions, a two-key
// (pid, name) count, and a per-pid name set. All through Host::agg + the
// agg:: factories, so no case names a raw DFTU_AGG_* code.
dftu_status wrappers_columns(dftu_ctx* ctx, void*, const dftu_dataframe* df,
                             const dftu_plugin_host* host) {
    plugins::Host h = plugins::detail::host_from_raw(host, ctx);
    return test_plugin_common::as_status(
        accumulate_wrappers(h, dataframe::FrameView{df}));
}

dftu_plugin make_wrappers_plugin() {
    return stateless_plugin(wrappers_columns,
                            [](dftu_ctx*, void*, const dftu_plugin_host*,
                               dftu_task** pending) -> dftu_status {
                                *pending = nullptr;
                                return DFTU_OK;
                            });
}

// Two worker slices merged into a master. pid 1: durs {10, 20, 5}, names
// {read, read, write}; pid 2: dur 7, name write.
void run_wrappers(dstd::StringIntern& intern,
                  plugins::NamedResultRegistry& named) {
    dftu_plugin p = make_wrappers_plugin();
    plugins::host::PluginFold master(&p, intern, nullptr, &named);
    const dstd::Vector<dstd::Vector<trace::views::detail::FoldEvent>> slices = {
        {evt(intern, 1, 10, "read"), evt(intern, 1, 20, "read")},
        {evt(intern, 1, 5, "write"), evt(intern, 2, 7, "write")}};
    run_slices(master, slices);
    finalize_now(master);
}

}  // namespace

TEST_SUITE("PluginCxxWrappers") {
    TEST_CASE("a zero-key Agg reduces the whole scan to one row") {
        dstd::StringIntern intern;
        plugins::NamedResultRegistry named;
        run_wrappers(intern, named);

        dftu_dataframe* out = result_frame(named, "wrap_scalar");
        REQUIRE(out != nullptr);
        REQUIRE(dftu_dataframe_num_rows(out) == 1);

        SeriesCols cols(out, {"n", "sum_dur"});

        CHECK(num_at(cols["n"], 0) == doctest::Approx(4.0));
        CHECK(num_at(cols["sum_dur"], 0) == doctest::Approx(42.0));
    }

    TEST_CASE("a keyed Agg merges several reductions per key") {
        dstd::StringIntern intern;
        plugins::NamedResultRegistry named;
        run_wrappers(intern, named);

        dftu_dataframe* out = result_frame(named, "wrap_by_pid");
        REQUIRE(out != nullptr);
        REQUIRE(dftu_dataframe_num_rows(out) == 2);

        SeriesCols cols(out, {"pid", "hits", "sum_dur", "mean_dur"});

        bool saw1 = false, saw2 = false;
        for (std::int64_t r = 0; r < dftu_dataframe_num_rows(out); ++r) {
            if (num_at(cols["pid"], r) == doctest::Approx(1.0)) {
                CHECK(num_at(cols["hits"], r) == doctest::Approx(3.0));
                CHECK(num_at(cols["sum_dur"], r) == doctest::Approx(35.0));
                CHECK(num_at(cols["mean_dur"], r) ==
                      doctest::Approx(35.0 / 3.0));
                saw1 = true;
            } else if (num_at(cols["pid"], r) == doctest::Approx(2.0)) {
                CHECK(num_at(cols["hits"], r) == doctest::Approx(1.0));
                CHECK(num_at(cols["sum_dur"], r) == doctest::Approx(7.0));
                CHECK(num_at(cols["mean_dur"], r) == doctest::Approx(7.0));
                saw2 = true;
            }
        }
        CHECK(saw1);
        CHECK(saw2);
    }

    TEST_CASE("a String key column materializes as text, not a raw id") {
        dstd::StringIntern intern;
        plugins::NamedResultRegistry named;
        run_wrappers(intern, named);

        dftu_dataframe* out = result_frame(named, "wrap_by_pid_name");
        REQUIRE(out != nullptr);
        REQUIRE(dftu_dataframe_num_rows(out) == 3);

        SeriesCols cols(out, {"pid", "name", "n"});

        // Each key column keeps its own type: pid stays numeric, name resolves
        // to the interned bytes.
        dstd::Map<dstd::String, double> counts;
        for (std::int64_t r = 0; r < dftu_dataframe_num_rows(out); ++r)
            counts[dstd::to_string(static_cast<int>(num_at(cols["pid"], r))) +
                   "/" + str_at(cols["name"], r)] = num_at(cols["n"], r);
        CHECK(counts["1/read"] == doctest::Approx(2.0));
        CHECK(counts["1/write"] == doctest::Approx(1.0));
        CHECK(counts["2/write"] == doctest::Approx(1.0));
    }

    TEST_CASE("set_union collapses each key's distinct values") {
        dstd::StringIntern intern;
        plugins::NamedResultRegistry named;
        run_wrappers(intern, named);

        dftu_dataframe* out = result_frame(named, "wrap_names");
        REQUIRE(out != nullptr);
        REQUIRE(dftu_dataframe_num_rows(out) == 2);

        SeriesCols cols(out, {"pid", "names"});

        for (std::int64_t r = 0; r < dftu_dataframe_num_rows(out); ++r) {
            const dstd::String v = str_at(cols["names"], r);
            if (num_at(cols["pid"], r) == doctest::Approx(1.0)) {
                CHECK(v.find("read") != dstd::String::npos);
                CHECK(v.find("write") != dstd::String::npos);
            } else {
                CHECK(v.find("write") != dstd::String::npos);
                CHECK(v.find("read") == dstd::String::npos);
            }
        }
    }

    TEST_CASE("Host::agg_result yields an empty frame for an unknown name") {
        dstd::StringIntern intern;
        dftu_plugin p = make_wrappers_plugin();
        auto fold = dstd::make_unique<plugins::host::PluginFold>(&p, intern);
        test_plugin_common::Ctx c;
        plugins::Host h =
            plugins::detail::host_from_raw(&fold->host(), c.get());
        const dstd::Result<plugins::OwnedDataFrame> miss =
            h.agg_result("no_such_accumulator");
        REQUIRE(miss.has_value());
        CHECK(miss->get() == nullptr);
        fold.reset();
    }
}

TEST_SUITE("PluginCxxConfigArrays") {
    TEST_CASE("Config array accessors read i64/f64/str arrays") {
        dftu_value ints[3];
        for (int i = 0; i < 3; ++i) {
            ints[i] = {};
            ints[i].kind = DFTU_VAL_I64;
            ints[i].as.i64 = 10 * (i + 1);
        }
        dftu_value dbls[2];
        for (int i = 0; i < 2; ++i) {
            dbls[i] = {};
            dbls[i].kind = DFTU_VAL_F64;
            dbls[i].as.f64 = 1.5 * (i + 1);
        }
        const char* words[2] = {"alpha", "beta"};
        dftu_value strs[2];
        for (int i = 0; i < 2; ++i) {
            strs[i] = {};
            strs[i].kind = DFTU_VAL_STR;
            strs[i].as.str = words[i];
            strs[i].count = static_cast<std::uint32_t>(std::strlen(words[i]));
        }

        dftu_value arr_i{};
        arr_i.kind = DFTU_VAL_ARRAY;
        arr_i.count = 3;
        arr_i.as.items = ints;
        dftu_value arr_f{};
        arr_f.kind = DFTU_VAL_ARRAY;
        arr_f.count = 2;
        arr_f.as.items = dbls;
        dftu_value arr_s{};
        arr_s.kind = DFTU_VAL_ARRAY;
        arr_s.count = 2;
        arr_s.as.items = strs;

        dftu_member members[3] = {
            {"nums", 4, &arr_i}, {"reals", 5, &arr_f}, {"words", 5, &arr_s}};
        dftu_value root{};
        root.kind = DFTU_VAL_OBJECT;
        root.count = 3;
        root.as.members = members;

        dftracer::utils::plugins::Config cfg =
            dftracer::utils::plugins::detail::config_from_raw(&root);
        CHECK(cfg.get_int_array("nums") ==
              dstd::Vector<std::int64_t>{10, 20, 30});
        CHECK(cfg.get_double_array("reals") == dstd::Vector<double>{1.5, 3.0});
        auto ws = cfg.get_string_array("words");
        REQUIRE(ws.size() == 2);
        CHECK(ws[0] == "alpha");
        CHECK(ws[1] == "beta");

        // Absent / wrong-kind keys yield empty vectors and a null array().
        CHECK(cfg.get_int_array("missing").empty());
        CHECK(cfg.array("missing").is_null());
    }
}

namespace {

constexpr const char* PORT_CAP = "com.example.wrap.port";

struct Edge {
    std::uint64_t count;
    double sum;
};

std::uint64_t g_count = 0;
double g_sum = 0;
bool g_present = false;

// #7 typed ports: the producer publishes an Edge; the consumer reads it back
// as a typed value the same batch.
struct PortProducer {
    explicit PortProducer(const dftracer::utils::plugins::Config&) {}
    void step(const dftracer::utils::plugins::Batch& b,
              dftracer::utils::plugins::Host h) {
        Edge e{static_cast<std::uint64_t>(b.size()), 0.0};
        for (const dftracer::utils::plugins::Event& ev : b)
            e.sum += static_cast<double>(ev.dur());
        auto port = h.publish_port<Edge>(PORT_CAP);
        port.send(e);
    }
    void merge(PortProducer&) {}
    void finalize(dftracer::utils::plugins::Host) {}
};

struct PortConsumer {
    explicit PortConsumer(const dftracer::utils::plugins::Config&) {}
    void step(const dftracer::utils::plugins::Batch&,
              dftracer::utils::plugins::Host h) {
        auto in = h.consume_port<Edge>(PORT_CAP);
        dstd::Optional<Edge> v = in.recv();
        g_present = v.has_value();
        g_count = g_present ? v->count : 0;
        g_sum = g_present ? v->sum : 0.0;
    }
    void merge(PortConsumer&) {}
    void finalize(dftracer::utils::plugins::Host) {}
};

}  // namespace

TEST_SUITE("PluginCxxPorts") {
    TEST_CASE("typed publish_port/consume_port round-trip a struct value") {
        dstd::StringIntern intern;
        trace::views::detail::FoldPortBus bus;
        PortHolder prod(
            dftracer::utils::plugins::make_plugin<PortProducer>(nullptr),
            intern, &bus);
        PortHolder cons(
            dftracer::utils::plugins::make_plugin<PortConsumer>(nullptr),
            intern, &bus);

        dstd::Vector<trace::views::detail::FoldEvent> evs = {
            evt(intern, 1, 10), evt(intern, 1, 20), evt(intern, 2, 30)};
        trace::views::detail::ScanUnit unit;
        trace::views::detail::FoldBatch fb{
            dstd::Span<const trace::views::detail::FoldEvent>(evs), unit};

        g_present = false;
        g_count = 0;
        g_sum = 0;
        bus.clear();
        dftu_utils_test::ok(prod.fold->step(fb));
        dftu_utils_test::ok(cons.fold->step(fb));
        CHECK(g_present);
        CHECK(g_count == 3);
        CHECK(g_sum == doctest::Approx(60.0));

        // Consumer before producer sees nothing (the ordering rule).
        bus.clear();
        g_present = true;
        dftu_utils_test::ok(cons.fold->step(fb));
        CHECK_FALSE(g_present);
    }
}
