// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/cpu_features.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/jcc_variant.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/trace/index/plan/prefilter.h>
#include <dftracer/utils/trace/index/plan/prefilter_kernel.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <task_result.h>

#include <cstdlib>
#include <initializer_list>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index;

using Clauses = dstd::Vector<dstd::Vector<dstd::String>>;

namespace {

plan::Prefilter of(dstd::StringView q) {
    return plan::Prefilter(
        dftu_utils_test::ok(dftracer::utils::duql::Query::from_string(q)));
}

void agree(const plan::Prefilter& p, std::initializer_list<const char*> lines,
           bool expect_any_true = true) {
    bool any_true = false;
    for (const char* l : lines) {
        CAPTURE(l);
        const bool a = p.may_match(l);
        CHECK(a == p.may_match_per_needle(l));
        any_true = any_true || a;
    }
    CHECK(any_true == expect_any_true);
}

}  // namespace

TEST_SUITE("Prefilter") {
    TEST_CASE("equality and in give value needles") {
        CHECK(of(R"(name == "read")").clauses() == Clauses{{"\"read\""}});
        CHECK(of("pid == 1234").clauses() == Clauses{{"1234"}});
        CHECK(of(R"(cat in ["POSIX", "STDIO"])").clauses() ==
              Clauses{{"\"POSIX\"", "\"STDIO\""}});
        CHECK(of(R"(args.io.op == "seek")").clauses() == Clauses{{"\"seek\""}});
    }

    TEST_CASE("and joins clauses, or distributes") {
        CHECK(of(R"(name == "read" and cat == "POSIX")").clauses() ==
              Clauses{{"\"read\""}, {"\"POSIX\""}});
        CHECK(of(R"(name == "read" or name == "write")").clauses() ==
              Clauses{{"\"read\"", "\"write\""}});
        CHECK(of(R"((name == "read" and cat == "POSIX") or pid == 1234)")
                  .clauses() ==
              Clauses{{"\"read\"", "1234"}, {"\"POSIX\"", "1234"}});
    }

    TEST_CASE("leaves that cannot require bytes add nothing") {
        for (const char* q :
             {R"(name != "read")", "dur != 100", R"(not (name == "read"))",
              R"(name ilike "%rea%")", R"(name !~ "cuda")",
              R"q(name ~ "(cuda|hip)")q", R"(name ~* "cuda")",
              R"(name like "a%b")", R"(name not in ["read"])",
              R"(fpath == "/tmp/x")", R"(name == "a\"b")",
              R"(name == "read" or dur > 5)", "tags.0 > 5",
              R"(not (dur > 5))"}) {
            CAPTURE(q);
            CHECK(of(q).empty());
        }
        // One side of an and still requires its needle.
        CHECK(of(R"(name == "read" and dur > 100)").clauses() ==
              Clauses{{"\"read\""}});
    }

    TEST_CASE("case-sensitive patterns require their literals") {
        CHECK(of(R"(name like "%rea%")").clauses() == Clauses{{"rea"}});
        CHECK(of(R"(name ~ "cuda.*Memcpy")").clauses() ==
              Clauses{{"Memcpy"}, {"cuda"}});
        CHECK(of(R"q(name ~ "^MPI_(Send|Recv)$")q").clauses() ==
              Clauses{{"MPI_"}});
        const auto p = of(R"(name ~ "cuda.*Memcpy")");
        CHECK(p.may_match(R"({"name":"cudaMemcpyAsync"})"));
        CHECK_FALSE(p.may_match(R"({"name":"cudaMalloc"})"));
    }

    TEST_CASE("lines pass on needles, whatever the spacing") {
        const auto p = of(R"(name == "read" and pid in [1234, 5678])");
        CHECK(p.may_match(R"({"name":"read","pid":1234})"));
        CHECK(p.may_match(R"({"name": "read", "pid": 5678})"));
        CHECK_FALSE(p.may_match(R"({"name":"write","pid":1234})"));
        CHECK_FALSE(p.may_match(R"({"name":"read","pid":99})"));
    }

    TEST_CASE("order leaves test the numbers written after their key") {
        const auto p = of("ts >= 100 and ts < 200 and dur > 5");
        CHECK_FALSE(p.empty());
        CHECK(p.may_match(R"({"ts":150,"dur":6})"));
        CHECK(p.may_match(R"({"ts" : 100 , "dur": 7.5})"));
        CHECK_FALSE(p.may_match(R"({"ts":200,"dur":6})"));
        CHECK_FALSE(p.may_match(R"({"ts":150,"dur":5})"));
        CHECK_FALSE(p.may_match(R"({"ts":150})"));
        // args.ts and a flat "args.ts" key both answer `ts`.
        CHECK(p.may_match(R"({"ts":0,"args":{"ts":150},"dur":9})"));
        CHECK(p.may_match(R"({"args.ts":150,"dur":9})"));
        // A key merely ending in the name is another field only when no dot
        // or quote precedes the name.
        CHECK_FALSE(p.may_match(R"({"xts":150,"dur":9})"));
        // Not a number: the evaluator fails the leaf too.
        CHECK_FALSE(p.may_match(R"({"ts":"150","dur":9})"));
        CHECK_FALSE(p.may_match(R"({"ts":[150],"dur":9})"));
        // One field reads one value, which must meet all of its bounds.
        CHECK_FALSE(p.may_match(R"({"ts":50,"args":{"ts":250},"dur":9})"));
        // Different paths read different values, though their keys match.
        const auto two = of("args.ts >= 5 and ts <= 3");
        CHECK(two.may_match(R"({"ts":1,"args":{"ts":9}})"));
    }

    TEST_CASE("numeric equality is a range with equal ends") {
        const auto zero = of("ts == 0");
        CHECK(zero.may_match(R"({"ts":0,"dur":7})"));
        CHECK(zero.may_match(R"({"ts": 0.0})"));
        CHECK_FALSE(zero.may_match(R"({"ts":1788011425034752})"));
        CHECK_FALSE(zero.may_match(R"({"ts":"0"})"));
        CHECK(of("dur == 1.5").may_match(R"({"dur":1.5})"));
        CHECK_FALSE(of("dur == 1.5").may_match(R"({"dur":2})"));
    }

    TEST_CASE("numbers the prefilter cannot read exactly keep the line") {
        const auto p = of("ts < 9007199254740993");
        CHECK(p.may_match(R"({"ts":9.1e15})"));
        CHECK(p.may_match(R"({"ts":99999999999999999999})"));
        CHECK_FALSE(of("ts < 10").may_match(R"({"ts":1e2})"));
    }

    TEST_CASE("a gate stops checking needles that do not select") {
        const auto p = of(R"(name == "read")");
        plan::Prefilter::Gate gate(p);
        for (std::size_t i = 0; i < plan::Prefilter::CHECK_WINDOW; ++i)
            CHECK(gate.may_match(R"({"name":"read"})"));
        CHECK(gate.may_match(R"({"name":"write"})"));

        plan::Prefilter::Gate selective(p);
        for (std::size_t i = 0; i < plan::Prefilter::CHECK_WINDOW; ++i)
            selective.may_match(R"({"name":"write"})");
        CHECK_FALSE(selective.may_match(R"({"name":"write"})"));
    }

    TEST_CASE("one scan agrees with the per-needle path") {
        const auto one = of(R"(name == "read")");
        agree(one, {R"({"name":"read"})", R"({"name":"write"})", "", "read"});
        CHECK(one.may_match(R"("read")"));
        CHECK_FALSE(one.may_match(""));

        const auto several = of(
            R"(name == "read" and cat in ["POSIX", "STDIO"] and pid == 1234)");
        agree(several, {R"({"name":"read","cat":"POSIX","pid":1234})",
                        R"({"name":"read","cat":"STDIO","pid":1234})",
                        R"({"name":"read","cat":"MPI","pid":1234})",
                        R"({"name":"read","cat":"POSIX","pid":12})", ""});
        CHECK(several.may_match(R"({"name":"read","cat":"STDIO","pid":1234})"));
        CHECK_FALSE(
            several.may_match(R"({"name":"read","cat":"MPI","pid":1234})"));

        dstd::String many = "pid in [";
        dstd::String last;
        for (int i = 100; i < 200; ++i) {
            if (i > 100) many += ",";
            many += dstd::to_string(i);
            last = dstd::to_string(i);
        }
        const auto big = of((many + "]").c_str());
        REQUIRE(big.clauses().size() == 1);
        REQUIRE(big.clauses()[0].size() == 100);
        CHECK(big.may_match("x " + last));
        CHECK(big.may_match("100"));
        CHECK_FALSE(big.may_match("x 99 y 200"));
        agree(big, {"199", "100 x", "99 200", ""});
    }

    TEST_CASE("clauses below and above HS_MIN_ALTERNATIVES agree") {
        constexpr std::size_t MIN = plan::Prefilter::HS_MIN_ALTERNATIVES;
        for (const std::size_t k : {std::size_t{1}, MIN - 1, MIN, MIN + 1,
                                    2 * MIN, std::size_t{16}}) {
            dstd::String q = "name in [";
            for (std::size_t i = 0; i < k; ++i)
                q += (i ? ", \"n" : "\"n") + dstd::to_string(i) + "\"";
            const auto p = of((q + "]").c_str());
            REQUIRE(p.clauses().size() == 1);
            REQUIRE(p.clauses()[0].size() == k);
            const dstd::String last = "\"n" + dstd::to_string(k - 1) + "\"";
            CHECK(p.may_match("x " + last + " y"));
            CHECK_FALSE(p.may_match(R"({"name":"other"})"));
            agree(p, {"\"n0\"", last.c_str(), R"("n)", "", R"({"name":"zz"})"});
        }
    }

    TEST_CASE("overlapping needles and line ends") {
        const auto p = of(R"(name like "%abcde%" and cat like "%cde%")");
        REQUIRE(p.clauses().size() == 2);
        agree(p, {"abcde", "abcde cde", "cde abcde", "abcd cde", "cde",
                  "xabcde", "abcdecde", ""});
        CHECK(p.may_match("abcde"));
        CHECK_FALSE(p.may_match("abcd cde"));
        CHECK_FALSE(p.may_match("cde"));
        CHECK(p.may_match("cde abcde"));
    }

    TEST_CASE("needles at the start and end of the line, or across clauses") {
        const auto p =
            of(R"((name == "read" or pid == 1234) and cat == "POSIX")");
        CHECK(p.may_match(R"("read" "POSIX")"));
        CHECK(p.may_match(R"("POSIX" "read")"));
        CHECK(p.may_match(R"(1234 "POSIX")"));
        CHECK_FALSE(p.may_match(R"("read" "STDIO")"));
        CHECK_FALSE(p.may_match(R"("POSIX" 123)"));
        CHECK_FALSE(p.may_match(""));
        agree(p, {R"("read" "POSIX")", R"("POSIX" 1234)", "1234", "",
                  "1234POSIX"});
    }

    TEST_CASE("a needle shared by clauses and ranges still apply") {
        const auto p = of(R"(name == "read" or pid == 1234)");
        agree(p, {R"("read")", "1234", "123", ""});
        const auto r = of(R"(name == "read" and ts > 5)");
        CHECK(r.may_match(R"({"name":"read","ts":6})"));
        CHECK_FALSE(r.may_match(R"({"name":"read","ts":5})"));
        CHECK_FALSE(r.may_match(R"({"name":"write","ts":6})"));
        CHECK_FALSE(r.may_match(""));
    }

    TEST_CASE("the plain and jcc kernels give the same answers") {
        const char* queries[] = {
            R"(name == "read")",
            R"(name == "read" and cat in ["POSIX", "STDIO"] and pid == 1234)",
            R"(name in ["read", "write", "open", "close", "fsync"])",
            R"(name == "read" and ts > 5)",
            R"(ts >= 10 and ts < 20.5 and dur != 3)",
            R"(name like "%abcde%" and cat like "%cde%")",
            R"((name == "read" or pid == 1234) and cat == "POSIX")",
            R"(pid in [100, 101, 102, 103, 104, 105])"};
        const char* lines[] = {
            R"({"name":"read","cat":"POSIX","pid":1234,"ts":6,"dur":3})",
            R"({"name":"write","cat":"STDIO","pid":1234,"ts":12})",
            R"({"name":"fsync","cat":"MPI","pid":103,"ts":20.5})",
            R"({"name":"read","cat":"POSIX","pid":12,"ts":5})",
            R"({"name":"open","args":{"ts":15},"ts":"x"})",
            R"({"ts": 11.5, "dur": 4, "name":"close"})",
            R"(abcde cde)",
            R"(abcd cde)",
            R"("read" "POSIX")",
            R"(1234 "POSIX")",
            "104",
            "",
            "ts"};
        const plan::PrefilterKernel* plain = common::jcc_variant(
            common::JccKernels::Plain, plan::prefilter_kernel_builds());
        const plan::PrefilterKernel* jcc = common::jcc_variant(
            common::JccKernels::Jcc, plan::prefilter_kernel_builds());
        REQUIRE(plain != nullptr);
        if (!jcc) MESSAGE("jcc variant not built in this configuration");
        for (const char* q : queries) {
            CAPTURE(q);
            const auto p = of(q);
            for (const char* l : lines) {
                CAPTURE(l);
                const bool expect = plain->may_match_per_needle(p.parts(), l);
                CHECK(plain->may_match(p.parts(), l) == expect);
                if (!jcc) continue;
                CHECK(jcc->may_match(p.parts(), l) == expect);
                CHECK(jcc->may_match_per_needle(p.parts(), l) == expect);
            }
            if (!jcc) continue;
            plan::Prefilter::GateState a{!p.empty()};
            plan::Prefilter::GateState b{!p.empty()};
            for (std::size_t i = 0; i < 2 * plan::Prefilter::CHECK_WINDOW;
                 ++i) {
                const char* l = lines[i % (sizeof(lines) / sizeof(lines[0]))];
                CHECK(plain->gate_may_match(p.parts(), a, l) ==
                      jcc->gate_may_match(p.parts(), b, l));
            }
            CHECK(a.on == b.on);
        }
    }

    TEST_CASE("a request picks its kernel") {
        const plan::PrefilterKernel* plain = common::jcc_variant(
            common::JccKernels::Plain, plan::prefilter_kernel_builds());
        const plan::PrefilterKernel* jcc = common::jcc_variant(
            common::JccKernels::Jcc, plan::prefilter_kernel_builds());
        const plan::PrefilterKernel* on_affected = jcc ? jcc : plain;
        CHECK(&common::resolve_jcc_variant(common::JccKernels::Plain, true,
                                           plan::prefilter_kernel_builds()) ==
              plain);
        CHECK(&common::resolve_jcc_variant(common::JccKernels::Jcc, false,
                                           plan::prefilter_kernel_builds()) ==
              on_affected);
        CHECK(&common::resolve_jcc_variant(common::JccKernels::Auto, true,
                                           plan::prefilter_kernel_builds()) ==
              on_affected);
        CHECK(&common::resolve_jcc_variant(common::JccKernels::Auto, false,
                                           plan::prefilter_kernel_builds()) ==
              plain);
    }

    // A Linux x86-64 build (the wheels) must carry the padded copy; a
    // toolchain without the branch-padding flag would drop it silently.
    TEST_CASE("a Linux x86-64 build carries the jcc prefilter kernel") {
#if defined(__linux__) && defined(__x86_64__)
        CHECK(common::jcc_variant(common::JccKernels::Jcc,
                                  plan::prefilter_kernel_builds()) != nullptr);
#else
        MESSAGE("only a Linux x86-64 build must carry the jcc kernel");
#endif
    }

    // The choice is cached on first use, so each request runs in a new process.
    TEST_CASE("the request in the environment picks the kernel" *
              doctest::skip()) {
        fresh_process::announce();
        const auto request = common::Env::get("DFTRACER_UTILS_JCC_KERNELS");
        REQUIRE(request.has_value());
        const plan::PrefilterKernel* want =
            common::jcc_variant(*request == "jcc" ? common::JccKernels::Jcc
                                                  : common::JccKernels::Plain,
                                plan::prefilter_kernel_builds());
        if (!want)
            want = common::jcc_variant(common::JccKernels::Plain,
                                       plan::prefilter_kernel_builds());
        CHECK(&plan::prefilter_kernel() == want);
    }

    TEST_CASE("DFTRACER_UTILS_JCC_KERNELS picks the prefilter kernel") {
        for (const char* request : {"plain", "jcc"}) {
            CAPTURE(request);
            ::setenv("DFTRACER_UTILS_JCC_KERNELS", request, 1);
            const auto result = fresh_process::run(
                "the request in the environment picks the kernel");
            ::unsetenv("DFTRACER_UTILS_JCC_KERNELS");
            CHECK(result.ok());
        }
    }
}
