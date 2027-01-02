// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/event_source.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <doctest/doctest.h>
#include <simdjson.h>
#include <trace/views/fold_event_helpers.h>

#include <optional>

using namespace dftracer::utils;

// PodSource must give what a raw top-then-args simdjson extraction gives.
using namespace dftracer::utils::trace::views::detail;
using namespace fold_event_helpers;

namespace {

simdjson::dom::element parse(simdjson::dom::parser& p, dstd::String& buf,
                             dstd::StringView json) {
    buf = padded(dstd::String(json));
    return p.parse(buf.data(), buf.size() - simdjson::SIMDJSON_PADDING, false)
        .value_unsafe();
}

// Independent references: a top-then-args string / number extraction straight
// over the simdjson element, mirroring the contract EventSource must satisfy.
dstd::String to_str_ref(simdjson::dom::element e) {
    dstd::StringView s;
    if (e.get_string().get(s) == simdjson::SUCCESS) return dstd::String(s);
    std::int64_t i;
    if (e.get_int64().get(i) == simdjson::SUCCESS) return dstd::to_string(i);
    std::uint64_t u;
    if (e.get_uint64().get(u) == simdjson::SUCCESS) return dstd::to_string(u);
    double d;
    if (e.get_double().get(d) == simdjson::SUCCESS)
        return dstd::String(dstd::double_text(d));
    bool b;
    if (e.get_bool().get(b) == simdjson::SUCCESS) return b ? "true" : "false";
    return {};
}

dstd::Optional<double> to_number_ref(simdjson::dom::element e) {
    switch (e.type()) {
        case simdjson::dom::element_type::DOUBLE:
            return e.get_double().value_unsafe();
        case simdjson::dom::element_type::INT64:
            return static_cast<double>(e.get_int64().value_unsafe());
        case simdjson::dom::element_type::UINT64:
            return static_cast<double>(e.get_uint64().value_unsafe());
        default:
            return dstd::nullopt;
    }
}

// `convert` of the member `key` of `root`, or of the one in its args, or
// `missing`.
template <class Convert, class T>
T top_or_args(simdjson::dom::element root, dstd::StringView key,
              Convert convert, T missing) {
    auto r = root[key];
    if (!r.error()) return convert(r.value_unsafe());
    auto args = root["args"];
    if (!args.error() && args.is_object()) {
        auto rr = args[key];
        if (!rr.error()) return convert(rr.value_unsafe());
    }
    return missing;
}

dstd::String top_or_args_str(simdjson::dom::element root,
                             dstd::StringView key) {
    return top_or_args(root, key, to_str_ref, dstd::String());
}

dstd::Optional<double> agg_field(simdjson::dom::element root,
                                 dstd::StringView field) {
    return top_or_args(root, field, to_number_ref,
                       dstd::Optional<double>(dstd::nullopt));
}

}  // namespace

// The event of the record `root` as the fold reads it.
struct Pod {
    explicit Pod(simdjson::dom::element root)
        : event(extract_fold_event(root, intern, /*needs_args=*/true)),
          source(event, intern) {}

    dstd::StringIntern intern;
    FoldEvent event;
    PodSource source;
};

TEST_SUITE("EventSource") {
    TEST_CASE("value matches top_or_args_str across field shapes") {
        simdjson::dom::parser p;
        dstd::String buf;
        auto root = parse(
            p, buf,
            R"({"ph":1,"name":"read","cat":"POSIX","pid":42,"tid":7,"ts":100,"dur":9,"args":{"fhash":"fh1","ret":4096,"level":"warn"}})");
        const Pod pod(root);
        const PodSource& src = pod.source;

        // top-level string, top-level int, args string, args int, missing.
        for (const char* field : {"name", "cat", "pid", "tid", "ts", "dur",
                                  "fhash", "ret", "level", "absent"}) {
            CAPTURE(field);
            CHECK(dstd::String(src.value(field)) ==
                  top_or_args_str(root, field));
        }
    }

    TEST_CASE("number matches a raw top-then-args agg_field") {
        simdjson::dom::parser p;
        dstd::String buf;
        auto root = parse(
            p, buf,
            R"({"ph":1,"name":"read","pid":1,"ts":10,"dur":3,"args":{"ret":8192,"offset":512}})");
        const Pod pod(root);
        const PodSource& src = pod.source;

        // Non-derived fields: agg_field is a plain top-then-args number.
        for (const char* field : {"pid", "ts", "dur", "ret", "offset"}) {
            CAPTURE(field);
            auto got = src.number(field);
            auto want = agg_field(root, field);
            REQUIRE(got.has_value() == want.has_value());
            if (got) CHECK(*got == doctest::Approx(*want));
        }
        CHECK_FALSE(src.number("absent").has_value());
    }

    TEST_CASE("append_value writes the same bytes value returns") {
        simdjson::dom::parser p;
        dstd::String buf;
        auto root = parse(
            p, buf, R"({"ph":1,"name":"n","pid":123,"args":{"k":"v","m":9}})");
        const Pod pod(root);
        const PodSource& src = pod.source;
        for (const char* field : {"name", "pid", "k", "m", "absent"}) {
            dstd::String out = "pre|";
            src.append_value(out, field);
            CHECK(out == "pre|" + src.value(field));
        }
    }

    TEST_CASE("append_arg reads the args alone") {
        simdjson::dom::parser p;
        dstd::String buf;
        auto root = parse(
            p, buf,
            R"({"ph":1,"name":"read","cat":"POSIX","pid":42,"tid":7,"ts":100,"dur":9,"args":{"fhash":"fh1","hhash":"hh2","ret":4096,"rate":1.5,"path":"/x"}})");
        const Pod pod(root);
        const PodSource& src = pod.source;
        for (const char* field :
             {"name", "cat", "pid", "tid", "ts", "dur", "fhash", "hhash", "ret",
              "rate", "path", "absent"}) {
            CAPTURE(field);
            CHECK(src.value(field) == top_or_args_str(root, field));
        }
        for (const char* key :
             {"fhash", "hhash", "ret", "path", "name", "absent"}) {
            CAPTURE(key);
            dstd::String got;
            src.append_arg(got, key);
            auto arg = root["args"][key];
            CHECK(got == (arg.error() ? dstd::String()
                                      : to_str_ref(arg.value_unsafe())));
        }
        CHECK(src.phase() == trace::RecordPhase::Complete);
    }

    // An arg key that itself contains dots ("cqe.raw_ns") is one flat member,
    // not a nested object. It must resolve by its stored name, written bare or
    // with the explicit "args." prefix.
    TEST_CASE("flat dotted arg key resolves bare and args.-prefixed") {
        simdjson::dom::parser p;
        dstd::String buf;
        auto root = parse(
            p, buf,
            R"({"ph":1,"name":"rdma_send","pid":9,"args":{"cqe.raw_ns":2850744041253792,"ibv.qp":4712,"mlx5.op":"SEND"}})");

        const Pod pod(root);
        const PodSource& src = pod.source;
        const dstd::Pair<const char*, const char*> texts[] = {
            {"cqe.raw_ns", "2850744041253792"},
            {"ibv.qp", "4712"},
            {"mlx5.op", "SEND"}};
        for (const auto& [name, text] : texts) {
            CAPTURE(name);
            CHECK(src.value(name) == text);
            CHECK(src.value(dstd::fmt<"args.{}">(dstd::CStringView(name))) ==
                  text);
        }
        CHECK(src.number("cqe.raw_ns") == 2850744041253792.0);
        CHECK(src.number("args.ibv.qp") == 4712.0);
        CHECK_FALSE(src.number("mlx5.op").has_value());
    }

    TEST_CASE("for_each_numeric_arg visits every numeric arg once") {
        simdjson::dom::parser p;
        dstd::String buf;
        auto root = parse(
            p, buf,
            R"({"ph":1,"name":"n","args":{"ret":4096,"offset":512,"path":"/x","dur_d":1.5}})");
        const Pod pod(root);
        const PodSource& src = pod.source;

        dstd::Map<dstd::String, double> seen;
        src.for_each_numeric_arg(
            [&](dstd::StringView k, double v) { seen[dstd::String(k)] = v; });

        CHECK(seen.size() == 3);  // ret, offset, dur_d -- not the string path
        CHECK(seen["ret"] == doctest::Approx(4096));
        CHECK(seen["offset"] == doctest::Approx(512));
        CHECK(seen["dur_d"] == doctest::Approx(1.5));
    }
}
