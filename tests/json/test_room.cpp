// SPDX-License-Identifier: MIT
// What a reader or a writer of JSON asks for under a hard memory limit, against
// what it takes.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/cap_guard.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/canonical.h>
#include <dftracer/utils/json/dom_form.h>
#include <dftracer/utils/json/parser_bytes.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <doctest/doctest.h>
#include <instrumentation.h>
#include <memory/fresh_process.h>
#include <task_result.h>

using namespace dftracer::utils;
using dftu_utils_test::ok;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;

std::size_t live() { return memory::detail::Manager::get().root().live(); }

// A sanitizer keeps its own operator new and Windows that of the C++ runtime,
// so the bytes of simdjson do not show in the pool.
bool counts_simdjson() {
#ifdef _WIN32
    return false;
#else
    return !instrumentation::active();
#endif
}

// `taken` bytes are no more than `asked` with the round-up of large blocks, but
// for a few pages, and no less than the bytes asked for.
void check_asked(std::size_t taken, std::size_t asked) {
    constexpr std::size_t PAGES = std::size_t{256} << 10;
    CAPTURE(taken);
    CAPTURE(asked);
    CHECK(taken <= asked + asked / memory::detail::LARGE_BLOCK_STEPS + PAGES);
    CHECK(asked <= taken + PAGES);
}

dstd::String line_of(std::size_t size) {
    dstd::String line = "{\"v\":\"";
    line.resize(size - 2, 'x');
    line += "\"}";
    return line;
}

dstd::String repeated(dstd::StringView piece, std::size_t count) {
    dstd::String line = "{\"v\":[";
    for (std::size_t i = 0; i < count; ++i) {
        if (i) line += ',';
        line += piece;
    }
    line += "]}";
    return line;
}

}  // namespace

TEST_CASE("a DOM parser takes the bytes that are asked for a line") {
    if (!counts_simdjson()) return;
    for (const std::size_t size : {MIB, 4 * MIB + 12345}) {
        const dstd::String line = line_of(size);
        json::RecordParser parser;
        const std::size_t before = live();
        REQUIRE(!ok(json::try_parse(parser, line, "test")).error());
        check_asked(live() - before, json::dom_parser_bytes(size) +
                                         json::padded_copy_bytes(size));
    }
}

TEST_CASE("a document takes the bytes that are asked for a line") {
    if (!counts_simdjson()) return;
    for (const std::size_t size : {MIB, 4 * MIB + 12345}) {
        const dstd::String line = line_of(size);
        json::Document doc;
        const std::size_t before = live();
        ok(doc.parse(line));
        check_asked(live() - before, json::on_demand_parser_bytes(size) +
                                         json::padded_copy_bytes(size));
    }
}

TEST_CASE("the decoded texts of a line stay under the bytes asked for them") {
    dstd::String longer(dstd::StringArena::BLOCK_SIZE, 'x');
    longer += "\\n";
    dstd::String line = "[";
    for (int i = 0; i < 32; ++i) {
        line += "\"\\n\",\"";
        line += longer;
        line += "\",";
    }
    line += "0]";
    json::Document doc;
    json::Value root = ok(doc.parse(line));
    const std::size_t before = live();
    std::size_t texts = 0;
    root.for_each_element([&](json::Value v) {
        if (const auto text = v.as_string()) texts += text->size();
    });
    CHECK(texts > 32 * longer.size() - 64);
    CHECK(live() - before <= json::decoded_text_bytes(line.size()));
}

TEST_CASE("the form of a refused line is at most four times the line") {
    simdjson::dom::parser parser;
    for (const dstd::StringView piece :
         {"1e309", "-1e309", "1e400", "\"\\q\"", "\"\t\"", "\"\xff\"", "+1",
          ".5", "x", "1e15", "\"\\u0001\"", "123456789012345678901", "1E9"}) {
        CAPTURE(piece);
        const dstd::String line = repeated(piece, 1000);
        dstd::String form;
        if (!json::dom_form(line, form)) continue;
        CHECK(form.size() <= 4 * line.size());
    }
}

TEST_CASE("a canonical text under a hard limit" * doctest::skip()) {
    fresh_process::announce();
    const dstd::String many = [] {
        dstd::String line = "{";
        for (std::size_t i = 0; i < MIB / 4; ++i) {
            if (i) line += ',';
            line += i % 2 ? "\"b\\n\":[1,-2.5,true]"
                          : "\"a\":{\"z\":null,\"y\":1e20}";
        }
        line += '}';
        return line;
    }();
    json::RecordParser parser;
    const auto root = ok(json::try_parse(parser, many, "test"));
    dstd::String expected;
    json::append_canonical_json(expected, root.value_unsafe());
    int written = 0;
    int refused = 0;
    for (std::size_t mib = 1; mib <= 64; mib += 3) {
        CAPTURE(mib);
        memory::detail::trim(memory::detail::Mode::All);
        dstd::String text;
        dstd::Result<void> done;
        {
            const CapGuard cap(
                cap_for(memory::detail::backed_total() + mib * MIB));
            done = json::try_append_canonical_json(text, root.value_unsafe(),
                                                   "test");
        }
        if (done) {
            ++written;
            CHECK(text == expected);
        } else {
            ++refused;
            CHECK(done.error().is(dstd::Condition::OutOfMemory));
        }
    }
    CHECK(written > 0);
    CHECK(refused > 0);
}

TEST_CASE("a canonical text under a hard limit is whole or an error") {
    CHECK(
        fresh_process::run("a canonical text under a hard limit", 300000).ok());
}
