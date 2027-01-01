// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/base64.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/store.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <testing_utilities.h>
#include <trace/index/build_batch_helpers.h>
#include <trace/views/test_view_common.h>

#include <cstdint>

using namespace dftracer::utils;

namespace {

using Texts = dstd::Vector<dstd::String>;

dstd::Vector<dstd::StringView> split(dstd::StringView text, char by) {
    dstd::Vector<dstd::StringView> out;
    while (!text.empty()) {
        const std::size_t end = text.find(by);
        out.push_back(text.substr(0, end));
        if (end == dstd::StringView::npos) break;
        text.remove_prefix(end + 1);
    }
    return out;
}

std::uint64_t number(dstd::StringView text) {
    std::uint64_t out = 0;
    for (const char digit : text) {
        REQUIRE(digit >= '0');
        REQUIRE(digit <= '9');
        out = out * 10 + static_cast<std::uint64_t>(digit - '0');
    }
    return out;
}

dstd::String bytes(dstd::StringView text) {
    if (text == "=") return {};
    auto out = dstd::base64_decode(text);
    REQUIRE(out.has_value());
    return std::move(*out);
}

// Writes the recorded trace and its index under `dir`. Gives the trace.
dstd::Path write_recorded(const dstd::Path& dir) {
    const auto text =
        dstd::fs::read_file(dstd::Path(DFTRACER_UTILS_TEST_SOURCE_DIR) /
                            "trace" / "index" / "data" / "old_index.txt");
    REQUIRE(text.has_value());
    const dstd::Path trace = dir / "trace.pfw.gz";
    const dstd::Path index = trace::internal::determine_index_path(trace);
    REQUIRE(dstd::fs::create_directories(index).has_value());
    auto store = dftu_utils_test::index_take(
        dftracer::utils::store::Store::open(index / "store"));
    dftracer::utils::store::Namespace ns;
    dstd::Optional<dftracer::utils::store::Batch> batch;
    const auto commit = [&] {
        if (!batch) return;
        REQUIRE(default_runtime()
                    .submit(store.commit(std::move(*batch)))
                    .get()
                    .has_value());
        batch.reset();
    };
    for (const auto line : split(*text, '\n')) {
        const auto words = split(line, ' ');
        const auto kind = words[0];
        if (kind == "trace") {
            REQUIRE(dstd::fs::write_file(trace, bytes(words[1])).has_value());
            build_batch_helpers::set_fixed_mtime(trace);
        } else if (kind == "namespace") {
            commit();
            dftracer::utils::store::NamespaceSpec spec;
            spec.name = words[1];
            spec.format_version = static_cast<std::uint32_t>(number(words[2]));
            spec.shared = words[3] == "1";
            ns = dftu_utils_test::index_take(store.ns(spec));
        } else if (kind == "root") {
            batch = store.batch(ns, dftracer::utils::store::ScopeKey::root(),
                                number(words[1]));
        } else if (kind == "file") {
            const auto stat = dstd::fs::stat(trace);
            REQUIRE(stat.has_value());
            const dstd::Vector<dftracer::utils::store::SourceStat> sources{
                {1'700'000'000'000'000'000, stat->size, number(words[2])}};
            batch = store.batch(ns,
                                dftracer::utils::store::ScopeKey::file(
                                    fileio::get_logical_path(trace)),
                                number(words[1]), &sources);
        } else if (kind == "record") {
            REQUIRE(batch.has_value());
            const dstd::String key = bytes(words[1]);
            const dstd::String value = bytes(words[2]);
            batch->put(dstd::ByteView(key), dstd::ByteView(value));
        }
    }
    commit();
    REQUIRE(default_runtime().submit(store.flush()).get().has_value());
    return trace;
}

}  // namespace

// The records with an odd k are the odd ones: pid at 1 to 13, tid at 15, ts and
// dur at 17 to 25, the text fields at 27 to 41 and ph at 43 to 57.
TEST_CASE("an index of an older build gives the values of the records") {
    dftu_utils_test::TestEnvironment env;
    const dstd::Path trace = write_recorded(env.dir());
    const dstd::Path index = trace::internal::determine_index_path(trace);
    const auto before = dftu_utils_test::dump_index(index);
    REQUIRE(before.size() > 100);
    const auto snapshot = dftu_utils_test::index_snapshot(index);
    const auto file = dftu_utils_test::require_indexed_file(snapshot, trace);
    CHECK(snapshot.extension(file, trace::index::store::IndexExtension::Members,
                             0) == trace::index::Freshness::Current);

    const auto view = test_view_common::view_of(trace);
    const auto column = [&](dstd::StringView query, dstd::StringView name) {
        return test_view_common::column_texts(
            test_view_common::flat_frame(view.duql(query)), name);
    };
    const auto kept = [&](dstd::StringView where) {
        return column(dstd::fmt<"{} | select args.k">(where), "args.k");
    };
    CHECK(kept("where pid == 7") == Texts{"1", "7", "9"});
    CHECK(kept("where pid is null") == Texts{"3", "5"});
    CHECK(kept("where pid == 0") == Texts{"11"});
    CHECK(kept("where tid == 700") == Texts{"15"});
    CHECK(kept("where ts < 10") == Texts{"17", "19"});
    CHECK(kept("where dur is null") == Texts{"17", "25"});
    CHECK(kept("where dur == 5") == Texts{"23"});
    CHECK(kept("where name == \"5\"") == Texts{"27"});
    CHECK(kept("where name is null") == Texts{"29", "31"});
    CHECK(kept("where fhash == \"5\"") == Texts{"39"});
    CHECK(kept("where ph == 2") == Texts{"45"});
    CHECK(kept("where ph == \"i\"") == Texts{"47"});
    CHECK(kept("from all | where ph is missing") == Texts{"51", "53"});
    CHECK(kept("from all | where args.k > 40 and args.k < 60").size() == 19);

    const auto one = [&](dstd::StringView query) { return column(query, "n"); };
    CHECK(one("agg { n = count() }") == Texts{"55"});
    CHECK(one("from all | agg { n = count() }") == Texts{"60"});
    CHECK(one("agg { n = min(ts) }") == Texts{"7"});
    CHECK(one("where pid is null | agg { n = count() }") == Texts{"2"});
    CHECK(one("where pid == 7 | agg { n = count() }") == Texts{"3"});
    CHECK(one("group pid { n = count() } | sort pid") ==
          Texts{"1", "48", "3", "1", "2"});
    CHECK(one("group ph { n = count() } | sort ph") == Texts{"53", "1", "1"});

    // No query found the index out of date and wrote another one.
    CHECK(dftu_utils_test::dump_index(index) == before);
}
