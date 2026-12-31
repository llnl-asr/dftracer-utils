// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/time_metric_event.h>
#include <dftracer/utils/trace/trace_config.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <few_files.h>
#include <refused_lines.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <fstream>

using namespace dftracer::utils;

using namespace dftracer::utils::trace;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;

namespace {

dstd::String complete(int i) {
    return R"({"name":"read","cat":"POSIX","type":3,"pid":1,"tid":1,"ts":)" +
           dstd::to_string(1000 + i) +
           R"(,"dur":5,"ph":1,"args":{"hhash":"h"}})";
}

void add_completes(dstd::String& body, int from, int to) {
    for (int i = from; i < to; ++i) body += complete(i) + "\n";
}

dstd::String end_event(std::uint64_t pid, bool with_args) {
    dstd::String s =
        R"({"id":99,"name":"end","cat":"dftracer","type":1,"pid":)" +
        dstd::to_string(pid) + R"(,"tid":)" + dstd::to_string(pid) +
        R"(,"ts":9000,"dur":0,"ph":1)";
    if (with_args)
        s += R"(,"args":{"hhash":"h","num_events":41,"cfg":{"compression":1},)"
             R"("used":{"MPI":1},"app":{"model":"resnet50"}}})";
    else
        s += R"(})";
    return s;
}

dstd::Path make_gz(TestEnvironment& env, dstd::StringView body) {
    dstd::Path pfw = env.dir() / "tc.pfw";
    {
        dftu_utils_test::FileOut(pfw) << body;
    }
    dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
    compress_file_to_gzip_multimember(pfw.str(), gz, 512);
    dstd::fs::remove(pfw).discard();
    return gz;
}

}  // namespace

TEST_SUITE("trace-config") {
    TEST_CASE("reads end-event config from the last member") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::String body;
        add_completes(body, 0, 40);
        body += end_event(1, true) + "\n";

        auto cfgs = ok(read_trace_config(make_gz(env, body)));
        REQUIRE(cfgs.size() == 1);
        CHECK(cfgs[0].pid == 1);
        CHECK(cfgs[0].args["num_events"].get<std::uint64_t>() == 41);
        CHECK(cfgs[0].args["cfg.compression"].get<std::uint64_t>() == 1);
        CHECK(cfgs[0].args["used.MPI"].get<std::uint64_t>() == 1);
        CHECK(cfgs[0].args["app.model"].get<dstd::StringView>() == "resnet50");
    }

    TEST_CASE("multiple end events -> one config per process") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::String body;
        add_completes(body, 0, 20);
        body += end_event(1, true) + "\n";
        body += end_event(2, true) + "\n";

        auto cfgs = ok(read_trace_config(make_gz(env, body)));
        REQUIRE(cfgs.size() == 2);
        CHECK(cfgs[0].pid == 1);
        CHECK(cfgs[1].pid == 2);
    }

    TEST_CASE("end without args -> entry present, args empty") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::String body;
        add_completes(body, 0, 20);
        body += end_event(7, false) + "\n";

        auto cfgs = ok(read_trace_config(make_gz(env, body)));
        REQUIRE(cfgs.size() == 1);
        CHECK(cfgs[0].pid == 7);
        CHECK_FALSE(cfgs[0].args.exists());
    }

    TEST_CASE("the pid of an end event reads as a query reads it") {
        for (const char* fields :
             {R"("pid":"7","args":{"a":1})", R"("pid":7.0,"args":{"a":1})",
              R"("args":{"a":1,"pid":7})",
              R"("args.pid":"7","args":{"a":1})"}) {
            CAPTURE(fields);
            TestEnvironment env(200);
            REQUIRE(env.is_valid());
            dstd::String body;
            add_completes(body, 0, 20);
            dstd::fmt_append<
                "{\"id\":99,\"name\":\"end\",\"cat\":\"dftracer\",\"ph\":1,"
                "{}}\n">(body, dstd::CStringView(fields));
            const auto cfgs = ok(read_trace_config(make_gz(env, body)));
            REQUIRE(cfgs.size() == 1);
            CHECK(cfgs[0].pid == 7);
        }
    }

    TEST_CASE("no end event -> empty (caller falls back)") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::String body;
        add_completes(body, 0, 40);

        CHECK(ok(read_trace_config(make_gz(env, body))).empty());
    }

    // View::config() tail path: end in the last member, no index needed.
    TEST_CASE("View::config reads end from the tail") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::String body;
        add_completes(body, 0, 40);
        body += end_event(1, true) + "\n";
        dstd::Path gz = make_gz(env, body);

        auto cfgs = dftu_utils_test::ok(
            View::from_file(dstd::Path(gz), determine_index_path(gz)).config());
        REQUIRE(cfgs.size() == 1);
        CHECK(cfgs[0].args["app.model"].get<dstd::StringView>() == "resnet50");
    }

#ifndef _WIN32
    TEST_CASE("a view that failed gives its cause, not a default" *
              doctest::skip(dftu_utils_test::NO_FILES_BLIND_UBSAN)) {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::String body;
        add_completes(body, 0, 40);
        body += end_event(1, true) + "\n";
        const dstd::Path gz = make_gz(env, body);
        const auto open = [&] {
            return View::from_file(dstd::Path(gz), determine_index_path(gz));
        };
        const View failed = [&] {
            FewFiles few;
            few.leave(0);
            return open();
        }();
        const auto status = failed.status();
        REQUIRE_FALSE(status);
        const auto check = [&](const auto& answer) {
            REQUIRE_FALSE(answer.has_value());
            CHECK(answer.error().format() == status.error().format());
        };
        check(failed.config());
        check(failed.time_metric());
        check(failed.schema_status());
        CHECK(ok(open().config()).size() == 1);
    }
#endif

    // Scattered end (not in the last member): tail probe misses it, so
    // View::config falls back to a bloom-pruned scan over the index.
    TEST_CASE("View::config finds a scattered end via the index") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::String body;
        add_completes(body, 0, 20);
        body += end_event(5, true) + "\n";
        add_completes(body, 20, 60);  // end buried
        dstd::Path gz = make_gz(env, body);
        dstd::Path idx = determine_index_path(gz);

        REQUIRE(
            ok(read_trace_config(gz)).empty());  // tail probe alone misses it
        auto cfgs =
            dftu_utils_test::ok(View::from_file(dstd::Path(gz), idx).config());
        REQUIRE(cfgs.size() == 1);
        CHECK(cfgs[0].pid == 5);
        CHECK(cfgs[0].args["num_events"].get<std::uint64_t>() == 41);
    }

    TEST_CASE("an end event and a time metric the DOM parser refuses") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        for (int k = 0; k < REFUSED_KINDS; ++k) {
            INFO("kind: ", k);
            dstd::String body;
            const dstd::String member = refused_member(k);
            body += R"({"name":"CM","cat":"dftracer","pid":1,"tid":1,"ts":1,)"
                    R"("ph":4,"args":{"name":"time_metric","value":"NS",)" +
                    member + "}}\n";
            add_completes(body, 0, 20);
            body += R"({"id":99,"name":"end","cat":"dftracer","pid":1,)"
                    R"("tid":1,"ts":9000,"dur":0,"ph":1,"args":{"hhash":"h",)"
                    R"("num_events":41,"cfg":{"compression":1},)" +
                    member + "}}\n";
            const dstd::Path gz = make_gz(env, body);
            CHECK(ok(read_time_metric(gz)) == TimeMetric::Ns);
            auto cfgs = ok(read_trace_config(gz));
            REQUIRE(cfgs.size() == 1);
            CHECK(cfgs[0].pid == 1);
            CHECK(cfgs[0].args["num_events"].get<std::uint64_t>() == 41);
            CHECK(cfgs[0].args["cfg.compression"].get<std::uint64_t>() == 1);
        }
    }

    TEST_CASE("the time metric of plain, one-member and many-member traces") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::String body =
            R"({"name":"CM","cat":"dftracer","pid":1,"tid":1,"ts":1,)"
            R"("ph":4,"args":{"name":"time_metric","value":"NS"}})"
            "\n";
        // Text that barely compresses, so the one member passes 1 MiB.
        std::uint64_t noise = 1;
        for (int i = 0; i < 60000; ++i) {
            noise = noise * 6364136223846793005ULL + 1442695040888963407ULL;
            body += R"({"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)" +
                    dstd::to_string(noise) + R"(,"dur":)" +
                    dstd::to_string(noise >> 7) + R"(,"ph":1})" + "\n";
        }
        const dstd::Path plain = env.dir() / "plain.pfw";
        dftu_utils_test::FileOut(plain) << body;
        const dstd::Path one = env.dir() / "one.pfw.gz";
        REQUIRE(compress_file_to_gzip(plain, one));
        REQUIRE(ok(dstd::fs::file_size(one)) > (1u << 20));
        const dstd::Path many = env.dir() / "many.pfw.gz";
        REQUIRE(compress_file_to_gzip_multimember(plain, many, 4096));
        for (const auto& path : {plain, one, many}) {
            CAPTURE(path);
            CHECK(ok(View::from_file(path).time_metric()) == TimeMetric::Ns);
        }
        REQUIRE(dstd::fs::resize_file(one, 1u << 19));
        CHECK(ok(read_time_metric(one)) == TimeMetric::Ns);
        const dstd::Path escaped = make_gz(
            env, R"({"name":"CM","ph":4,"args":{"name":"time\u005fmetric",)"
                 R"("value":"NS"}})"
                 "\n");
        CHECK(ok(read_time_metric(escaped)) == TimeMetric::Ns);
        CHECK(ok(read_time_metric(dstd::Path(env.dir()))) == TimeMetric::Us);

        dstd::String late;
        for (int i = 0; i < 17; ++i)
            late += R"({"name":")" + dstd::String(1u << 20, 'x') + "\"}\n";
        dftu_utils_test::FileOut(plain) << late << body;
        CHECK(ok(read_time_metric(plain)) == TimeMetric::Ns);
    }

    TEST_CASE("the time metric and the end event under each comma layout") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const char* const layouts[][2] = {
            {"", ",\n"}, {",", "\n"}, {" ,", " \n"}};
        for (const auto& [before, after] : layouts) {
            CAPTURE(before);
            dstd::String body = "[\n";
            body += dstd::String(before) + complete(0) + after;
            body += dstd::String(before) +
                    R"({"name":"CM","cat":"dftracer","pid":1,"tid":1,"ts":1,)"
                    R"("ph":4,"args":{"name":"time_metric","value":"NS"}})" +
                    after;
            body += dstd::String(before) + end_event(1, true) + after;
            body += "]\n";
            const dstd::Path gz = make_gz(env, body);
            CHECK(ok(read_time_metric(gz)) == TimeMetric::Ns);
            auto cfgs = ok(read_trace_config(gz));
            REQUIRE(cfgs.size() == 1);
            CHECK(cfgs[0].args["num_events"].get<std::uint64_t>() == 41);
        }
    }
}
