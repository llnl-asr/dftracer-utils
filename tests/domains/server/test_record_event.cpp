// SPDX-License-Identifier: MIT
// The walk over a record that spares the viz folds a full read.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/domains/server/viz/record_event.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/json/value.h>
#include <doctest/doctest.h>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;

namespace {

constexpr dstd::StringView PLAIN[] = {
    R"({"id":1,"name":"read","cat":"POSIX","pid":2,"tid":3,"ts":4,"dur":5,"ph":"X","args":{"hhash":"h","fhash":"f","ret":7}})",
    R"({"name": "read", "cat": "POSIX", "pid": 2, "tid": 3, "ts": 4, "dur": 5, "ph": 1, "args": {"fhash": "f"}})",
    R"({"name":"cpu","cat":"sys","pid":2,"tid":3,"ts":4,"ph":"C","args":{"user":7}})",
    R"({"name":"HH","cat":"dftracer","pid":1,"tid":1,"ph":"M","args":{"name":"node0","value":"h0"}})",
    R"({"name":"read","cat":"POSIX","pid":2,"tid":3,"ts":4,"dur":5,"ph":"X"})",
    R"({"name":"read","cat":"POSIX","pid":2,"tid":3,"ts":4,"dur":5,"ph":"X","args":{}})",
    R"({"name":"op","cat":"cpu","pid":2,"tid":3,"ts":4,"dur":5,"ph":"X","args":{"shape":[[1,2]],"hhash":"h"}})",
};

PlainForm full_read(dstd::StringView raw, dstd::String& out) {
    json::Document document;
    auto record = document.parse(raw);
    REQUIRE(record.has_value());
    return make_plain(*record, out);
}

// Whether the walk alone shows that `raw` is plain, the same for both parsers.
bool looks_plain(dstd::StringView raw) {
    json::Document document;
    auto record = document.parse(raw);
    EventScalars on_demand;
    REQUIRE(record.has_value());
    REQUIRE(parse_event_scalars(*record, on_demand));
    EventReader reader;
    ReadEvent event;
    REQUIRE(reader.parse(raw, event));
    const bool plain = is_plain(event.scalars, raw, HashUse::Read);
    CHECK(is_plain(on_demand, raw, HashUse::Read) == plain);
    CHECK(on_demand.seen == event.scalars.seen);
    CHECK(on_demand.phase == event.scalars.phase);
    return plain;
}

}  // namespace

TEST_SUITE("RecordEvent") {
    TEST_CASE("a usual record needs no full read") {
        for (const dstd::StringView raw : PLAIN) {
            CAPTURE(raw);
            CHECK(looks_plain(raw));
        }
    }

    TEST_CASE("the walk never passes a record that is not plain") {
        constexpr dstd::StringView VALUES[] = {"7",
                                               "\"7\"",
                                               "\"x\"",
                                               "-1",
                                               "7.0",
                                               "7e1",
                                               "null",
                                               "true",
                                               "[]",
                                               "{}",
                                               "\"\\u0037\"",
                                               "[1]",
                                               "\"\"",
                                               "\"X\"",
                                               "4",
                                               "5",
                                               "18446744073709551616"};
        constexpr dstd::StringView FIELDS[] = {
            "pid", "tid", "ts", "dur", "name", "cat", "fhash", "hhash", "ph"};
        std::size_t passed = 0;
        dstd::String out;
        const auto check = [&](dstd::StringView raw) {
            if (!looks_plain(raw)) return;
            ++passed;
            CAPTURE(raw);
            CHECK(full_read(raw, out) == PlainForm::AsIs);
        };
        for (const dstd::StringView field : FIELDS) {
            for (const dstd::StringView value : VALUES) {
                // The other fields, then `field` at the root before and after
                // args, in args and at "args.<field>".
                dstd::String rest;
                for (const dstd::StringView other : FIELDS) {
                    if (other == field || other.ends_with("hash")) continue;
                    const bool is_text = other == "name" || other == "cat";
                    dstd::fmt_append<"\"{}\":{},">(rest, other,
                                                   is_text ? "\"n\"" : "1");
                }
                const auto member = dstd::fmt<"\"{}\":{}">(field, value);
                const auto dotted = dstd::fmt<"\"args.{}\":{}">(field, value);
                const auto spaced = dstd::fmt<"\"{}\" : {}">(field, value);
                constexpr dstd::StringView ARGS = "\"args\":{\"k\":1}";
                const auto object = [](dstd::StringView members) {
                    return dstd::fmt<"{}{}{}">("{", members, "}");
                };
                const auto args = [&](dstd::StringView members) {
                    return dstd::fmt<"\"args\":{}">(object(members));
                };
                for (const dstd::StringView root : {
                         dstd::StringView(member),
                         dstd::StringView(dotted),
                     }) {
                    check(object(dstd::fmt<"{}{},{}">(rest, root, ARGS)));
                    check(object(dstd::fmt<"{}{},{}">(rest, ARGS, root)));
                    check(object(dstd::fmt<"{}{}">(rest, root)));
                }
                for (const dstd::StringView before :
                     {"", "\"k\":[1],", "\"k\":-1.5 ,"})
                    check(object(dstd::fmt<"{}{}">(
                        rest, args(dstd::fmt<"{}{}">(before, spaced)))));
                check(object(dstd::fmt<"{}{},{}">(
                    rest, args("\"fhash\":\"f\",\"hhash\":\"h\""), member)));
                check(object(dstd::fmt<"{},{}{}">(
                    member, rest, args(dstd::fmt<"\"{}\":\"f\"">(field)))));
            }
        }
        CHECK(passed > 50);
    }

    TEST_CASE("an escaped name or value needs a full read") {
        constexpr dstd::StringView ESCAPED[] = {
            R"({"name":"r","cat":"c","pid":2,"tid":3,"ts":4,"ph":"X","args":{"\u0064ur":5}})",
            R"({"name":"r","cat":"c","\u0070id":"2","tid":3,"ts":4,"dur":1,"ph":"X"})",
        };
        for (const dstd::StringView raw : ESCAPED) {
            CAPTURE(raw);
            CHECK(!looks_plain(raw));
        }
    }

    TEST_CASE("a reader gives each field in its plain form") {
        EventReader reader;
        ReadEvent event;
        REQUIRE(reader.read(
            R"({"name":5,"pid":"2","tid":-3,"ts":4.0,"ph":"X","args":{"dur":"6","cat":"c"}})",
            HashUse::None, event));
        const EventScalars& s = event.scalars;
        CHECK(s.name == "5");
        CHECK(s.cat == "c");
        CHECK(s.pid == 2);
        CHECK(s.tid == NO_ID);
        CHECK(s.ts == 4);
        CHECK(s.dur == 6);
        CHECK(s.phase == trace::RecordPhase::Complete);
        CHECK(!reader.read(R"({"name":"a","ts":4,"args":{"ph":1}})",
                           HashUse::None, event));
    }

    TEST_CASE("a hash that is no text is found when it is used") {
        constexpr dstd::StringView RAW =
            R"({"name":"a","cat":"c","pid":1,"tid":2,"ts":3,"dur":4,"ph":"X","args":{"fhash":5.0}})";
        EventReader reader;
        ReadEvent event;
        REQUIRE(reader.read(RAW, HashUse::Read, event));
        dstd::StringView hash;
        REQUIRE(event.root["fhash"].get_string().get(hash) ==
                simdjson::SUCCESS);
        CHECK(hash == "5.0");
        const dstd::String read(event.text);
        REQUIRE(reader.read(RAW, HashUse::None, event));
        CHECK(event.text == RAW);
        dstd::String hold;
        CHECK(with_text_hashes(event.text, hold) == read);
        CHECK(with_text_hashes(PLAIN[0], hold) == PLAIN[0]);
    }
}
