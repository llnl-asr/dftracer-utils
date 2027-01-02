// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_arena.h>
#include <dftracer/utils/duql/builtin_field.h>
#include <dftracer/utils/json/record_parser.h>
#include <doctest/doctest.h>
#include <simdjson.h>

using namespace dftracer::utils;
using namespace dftracer::utils::duql;

namespace {

dstd::String spelled(const BuiltinValue& value) {
    switch (value.kind) {
        case BuiltinValue::Kind::Null:
            return "null";
        case BuiltinValue::Kind::Unfit:
            return "unfit";
        case BuiltinValue::Kind::Whole:
            return dstd::fmt<"{}">(value.number);
        case BuiltinValue::Kind::Text:
            return dstd::fmt<"text {}">(value.text);
    }
    return "";
}

// `field` of `record` by the DOM reader, with the text of the line or without.
dstd::String read_record(BuiltinField field, dstd::StringView record,
                         bool has_line) {
    json::RecordParser parser;
    const simdjson::padded_string padded(record.data(), record.size());
    simdjson::dom::object root;
    REQUIRE(parser.parse(padded).get(root) == simdjson::SUCCESS);
    dstd::StringArena strings;
    return spelled(read_builtin(field, root, strings,
                                has_line ? record : dstd::StringView()));
}

}  // namespace

TEST_SUITE("BuiltinField") {
    TEST_CASE("the text reader and the DOM reader give one value") {
        struct Case {
            BuiltinField field;
            const char* json;
            const char* value;
        };
        const Case cases[] = {
            {BuiltinField::Pid, "7", "7"},
            {BuiltinField::Pid, "\"7\"", "7"},
            {BuiltinField::Pid, "7.0", "7"},
            {BuiltinField::Pid, "\"7e2\"", "700"},
            {BuiltinField::Pid, "18446744073709551615", "18446744073709551615"},
            {BuiltinField::Pid, "184467440737095516160", "unfit"},
            {BuiltinField::Pid, "9007199254740993", "9007199254740993"},
            {BuiltinField::Pid, "-1", "unfit"},
            {BuiltinField::Pid, "7.5", "unfit"},
            {BuiltinField::Pid, "\" 7\"", "unfit"},
            {BuiltinField::Pid, "true", "unfit"},
            {BuiltinField::Pid, "[7]", "unfit"},
            {BuiltinField::Pid, "[]", "null"},
            {BuiltinField::Pid, "{}", "null"},
            {BuiltinField::Pid, "null", "null"},
            {BuiltinField::Name, "5", "text 5"},
            {BuiltinField::Name, "-5", "text -5"},
            {BuiltinField::Name, "true", "text true"},
            {BuiltinField::Name, "\"\"", "text "},
            {BuiltinField::Name, "{\"a\":1}", "unfit"},
            {BuiltinField::Name, "9223372036854775808",
             "text 9223372036854775808"},
            {BuiltinField::Name, "18446744073709551615",
             "text 18446744073709551615"},
            {BuiltinField::Ph, "1", "1"},
            {BuiltinField::Ph, "4.0", "4"},
            {BuiltinField::Ph, "\"M\"", "4"},
            {BuiltinField::Ph, "\"4\"", "4"},
            {BuiltinField::Ph, "\"B\"", "text B"},
            {BuiltinField::Ph, "[1]", "unfit"},
            {BuiltinField::Ph, "[]", "null"},
        };
        for (const Case& c : cases) {
            CAPTURE(c.json);
            const dstd::StringView name = builtin_name(c.field);
            dstd::StringArena strings;
            CHECK(spelled(read_builtin(c.field, dstd::StringView(c.json),
                                       strings)) == c.value);
            // A key written with an escape is the same key.
            const dstd::String records[] = {
                dstd::fmt<"{\"{}\":{}}">(name, c.json),
                dstd::fmt<"{\"\\u00{:x}{}\":{}}">(
                    static_cast<unsigned>(name[0]), name.substr(1), c.json),
            };
            for (const dstd::String& record : records)
                for (const bool has_line : {true, false}) {
                    CAPTURE(record);
                    CAPTURE(has_line);
                    CHECK(read_record(c.field, record, has_line) == c.value);
                }
        }
    }

    // The DOM parser refuses this record, so the text alone gives the value.
    TEST_CASE("the first number past 64 bits does not fit") {
        dstd::StringArena strings;
        CHECK(spelled(read_builtin(BuiltinField::Pid,
                                   dstd::StringView("18446744073709551616"),
                                   strings)) == "unfit");
    }

    TEST_CASE("the record comes first, then its args, then the root arg key") {
        const auto pid = [](dstd::StringView record) {
            return read_record(BuiltinField::Pid, record, true);
        };
        CHECK(pid(R"({"args.pid":3,"args":{"pid":2},"pid":1})") == "1");
        CHECK(pid(R"({"args.pid":3,"args":{"pid":2}})") == "2");
        CHECK(pid(R"({"args.pid":3,"args":{}})") == "3");
        CHECK(pid(R"({"args":{"pid":2},"pid":null})") == "null");
        CHECK(pid(R"({"args":{"pid":[]},"args.pid":3})") == "null");
        CHECK(pid("{}") == "null");
    }

    TEST_CASE("a phase is one of the record alone") {
        for (const char* record :
             {R"({"args":{"ph":1}})", R"({"args.ph":1})"}) {
            CAPTURE(record);
            CHECK(read_record(BuiltinField::Ph, record, true) == "null");
        }
        CHECK(read_record(BuiltinField::Ph, R"({"ph":2,"args":{"ph":1}})",
                          true) == "2");
    }
}
