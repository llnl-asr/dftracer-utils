// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/store/shard_manifest.h>
#include <doctest/doctest.h>
#include <file_faults.h>
#include <memory/fresh_process.h>
#include <small_files.h>
#include <sys/stat.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unix_process.h>

using namespace dftracer::utils;

namespace {

trace::index::store::IndexShardManifest sample() {
    trace::index::store::IndexShardManifest m;
    m.format_version = 8;
    m.shards.push_back({"shard-0000.dftindex", 128, 10482375});
    m.shards.push_back({"shard-0001.dftindex", 73, 512});
    return m;
}

std::size_t count_of(dstd::StringView text, dstd::StringView part) {
    std::size_t count = 0;
    for (std::size_t at = 0;
         (at = text.find(part, at)) != dstd::StringView::npos; ++at)
        ++count;
    return count;
}

}  // namespace

TEST_SUITE("shard_manifest") {
    TEST_CASE("round-trips through JSON") {
        trace::index::store::IndexShardManifest in = sample();
        const dstd::String json = trace::index::store::to_json(in);
        CHECK(json.find("file_id") == dstd::String::npos);
        trace::index::store::IndexShardManifest out =
            dftu_utils_test::ok(trace::index::store::parse_manifest(json));

        CHECK(out.format_version == in.format_version);
        REQUIRE(out.shards.size() == in.shards.size());
        for (std::size_t i = 0; i < in.shards.size(); ++i) {
            CHECK(out.shards[i].path == in.shards[i].path);
            CHECK(out.shards[i].file_count == in.shards[i].file_count);
            CHECK(out.shards[i].event_count == in.shards[i].event_count);
        }
    }

    TEST_CASE("an empty manifest round-trips") {
        trace::index::store::IndexShardManifest in;
        in.format_version = 8;
        trace::index::store::IndexShardManifest out =
            dftu_utils_test::ok(trace::index::store::parse_manifest(
                trace::index::store::to_json(in)));
        CHECK(out.format_version == 8);
        CHECK(out.shards.empty());
    }

    TEST_CASE("write then read from a directory") {
        dftu_utils_test::ScopedTestDir dir("dftu_shard_manifest_test");
        dftu_utils_test::ok(trace::index::store::write_shard_manifest(
            dstd::String(dir.path().str()), sample()));
        auto loaded =
            dftu_utils_test::ok(trace::index::store::read_shard_manifest(
                dstd::String(dir.path().str())));
        REQUIRE(loaded.has_value());
        REQUIRE(loaded->shards.size() == 2);
        CHECK(loaded->shards[1].file_count == 73);
        CHECK(loaded->shards[1].event_count == 512);
    }

    TEST_CASE("reading a directory with no manifest returns nullopt") {
        dftu_utils_test::ScopedTestDir dir("dftu_shard_manifest_test");
        CHECK_FALSE(
            dftu_utils_test::ok(trace::index::store::read_shard_manifest(
                                    dstd::String(dir.path().str())))
                .has_value());
    }

    // The publish is a rename over any prior manifest; a reader that opens the
    // file at any instant sees a complete manifest, never a partial one.
    TEST_CASE("write replaces a prior manifest atomically") {
        dftu_utils_test::ScopedTestDir dir("dftu_shard_manifest_test");
        dftu_utils_test::ok(trace::index::store::write_shard_manifest(
            dstd::String(dir.path().str()), sample()));

        trace::index::store::IndexShardManifest second;
        second.format_version = 8;
        second.shards.push_back({"only.dftindex", 1, 1});
        dftu_utils_test::ok(trace::index::store::write_shard_manifest(
            dstd::String(dir.path().str()), second));

        auto loaded =
            dftu_utils_test::ok(trace::index::store::read_shard_manifest(
                dstd::String(dir.path().str())));
        REQUIRE(loaded.has_value());
        REQUIRE(loaded->shards.size() == 1);
        CHECK(loaded->shards[0].path == "only.dftindex");
    }

    TEST_CASE("a full disk keeps the prior manifest and no other file") {
        dftu_utils_test::ScopedTestDir dir("dftu_shard_manifest_test");
        dftu_utils_test::ok(
            trace::index::store::write_shard_manifest(dir.path(), sample()));
        const auto before = dftu_utils_test::file_texts(dir.path());
        REQUIRE(before.size() == 1);
        for (const std::uint64_t room : {0, 20}) {
            CAPTURE(room);
            const dftu_utils_test::SmallFiles guard(room);
            const auto full =
                trace::index::store::write_shard_manifest(dir.path(), sample());
            REQUIRE_FALSE(full.has_value());
            CHECK(dstd::StringView(full.error().message())
                      .find(dftu_utils_test::PAST_LIMIT_TEXT) !=
                  dstd::StringView::npos);
            CHECK(count_of(full.error().message(), "shards.json") == 1);
            CHECK((dftu_utils_test::file_texts(dir.path()) == before));
        }
    }

    TEST_CASE("a write that fails keeps the prior manifest and no other file") {
        dftu_utils_test::ScopedTestDir dir("dftu_shard_manifest_test");
        dftu_utils_test::ok(
            trace::index::store::write_shard_manifest(dir.path(), sample()));
        const auto before = dftu_utils_test::file_texts(dir.path());
        REQUIRE(before.size() == 1);
        trace::index::store::IndexShardManifest second = sample();
        second.shards.push_back({"third.dftindex", 1, 1});
        const auto write = [&] {
            return trace::index::store::write_shard_manifest(dir.path(),
                                                             second);
        };
#if DFTRACER_UTILS_TEST_PROBES
        {
            using dftu_utils_test::FileCall;
            using dftu_utils_test::FileFault;
            dftu_utils_test::PlannedFault rename(FileCall::Rename,
                                                 FileFault::Failed);
            const auto lost = write();
            CHECK(rename.was_taken());
            REQUIRE_FALSE(lost.has_value());
            // The old name and the new one.
            CHECK(count_of(lost.error().message(), "shards.json") == 2);
            CHECK((dftu_utils_test::file_texts(dir.path()) == before));
        }
#endif
        // Root writes in a folder of any mode.
        if (::geteuid() != 0) {
            REQUIRE(::chmod(dir.path().c_str(), 0555) == 0);
            CHECK_FALSE(write().has_value());
            REQUIRE(::chmod(dir.path().c_str(), 0755) == 0);
            CHECK((dftu_utils_test::file_texts(dir.path()) == before));
        }
        dftu_utils_test::ok(write());
        CHECK(dftu_utils_test::file_texts(dir.path()).size() == 1);
        CHECK(dftu_utils_test::ok(
                  trace::index::store::read_shard_manifest(dir.path()))
                  ->shards.size() == 3);
    }

    TEST_CASE("a manifest whose name a folder has leaves no other file") {
        dftu_utils_test::ScopedTestDir dir("dftu_shard_manifest_test");
        const dstd::Path name = trace::index::shard_manifest_path(dir.path());
        REQUIRE(dstd::fs::create_directories(name).has_value());
        CHECK_FALSE(
            trace::index::store::write_shard_manifest(dir.path(), sample())
                .has_value());
        CHECK(dftu_utils_test::file_texts(dir.path()).empty());
        REQUIRE(dstd::fs::remove(name).has_value());
        dftu_utils_test::ok(
            trace::index::store::write_shard_manifest(dir.path(), sample()));
    }

    TEST_CASE("a path with quotes and control chars survives escaping") {
        trace::index::store::IndexShardManifest in;
        in.format_version = 8;
        in.shards.push_back({"weird\"\\\n\tname.dftindex", 1, 1});
        trace::index::store::IndexShardManifest out =
            dftu_utils_test::ok(trace::index::store::parse_manifest(
                trace::index::store::to_json(in)));
        REQUIRE(out.shards.size() == 1);
        CHECK(out.shards[0].path == "weird\"\\\n\tname.dftindex");
    }

    TEST_CASE("resolve_shard_set_root names the root holding the manifest") {
        dftu_utils_test::ScopedTestDir dir("dftu_shard_manifest_test");
        CHECK(trace::index::store::resolve_shard_set_root(
                  dstd::String(dir.path().str()))
                  .empty());

        const dstd::Path root =
            (dir.path() /
             dstd::String(dftracer::utils::trace::index::INDEX_ROOT_NAME));
        dftu_utils_test::ok(
            trace::index::store::write_shard_manifest(root, sample()));
        CHECK(trace::index::store::resolve_shard_set_root(dir.path()) == root);
        CHECK(trace::index::store::resolve_shard_set_root(root) == root);
        CHECK(
            dstd::fs::exists(trace::index::shard_manifest_path(root)).value());
        CHECK_FALSE(
            dstd::fs::exists(dir.path() / dstd::String(".dftindex-shards"))
                .value());
    }

    TEST_CASE("a manifest with no format version has none, not 0") {
        auto m = dftu_utils_test::ok(
            trace::index::store::parse_manifest(R"({"shards":[]})"));
        CHECK_FALSE(m.format_version.has_value());
        auto written = dftu_utils_test::ok(trace::index::store::parse_manifest(
            trace::index::store::to_json(sample())));
        REQUIRE(written.format_version.has_value());
        CHECK(*written.format_version == 8);
    }

    TEST_CASE("malformed JSON is a Parse error") {
        const auto parsed = trace::index::store::parse_manifest("{ not json");
        REQUIRE_FALSE(parsed.has_value());
        CHECK(parsed.error().is_code(common::ErrorCode::Parse));
    }

    TEST_CASE("a shard entry missing its path is a Parse error") {
        const auto parsed = trace::index::store::parse_manifest(
            R"({"format_version":8,"shards":[{"num_files":1}]})");
        REQUIRE_FALSE(parsed.has_value());
        CHECK(parsed.error().is_code(common::ErrorCode::Parse));
    }

    TEST_CASE("writing a manifest with no version ends the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        trace::index::store::IndexShardManifest unset;
        (void)trace::index::store::to_json(unset);
    }

    TEST_CASE("serializing a manifest with no format version is fatal") {
        auto result = fresh_process::run(
            "writing a manifest with no version ends the "
            "process");
        CHECK(result.aborted_with("the format version is not set"));
    }
}
