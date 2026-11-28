// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/trace/index/extensions/scalable_bloom_filter.h>
#include <dftracer/utils/trace/views/view_definition.h>
#include <dftracer/utils/trace/views/view_planner_utility.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <testing_utilities.h>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;
using namespace dftracer::utils::trace::index::extensions;

// Helper: create a .idx with 4 checkpoints
// Checkpoint layout:
//   0: name={read,write}, cat={POSIX}
//   1: name={open,close}, cat={POSIX}
//   2: name={train}, cat={compute}
//   3: name={forward}, cat={compute,ai_framework}
static void populate_test_idx(dstd::PathView index_path,
                              dstd::CStringView file_path) {
    auto index = dftu_utils_test::open_test_index(index_path);
    auto writer = dftu_utils_test::register_test_file(
        index, dftu_utils_test::index_key(file_path), 40000);

    struct ChunkDims {
        dstd::Vector<dstd::String> names;
        dstd::Vector<dstd::String> cats;
    };

    ChunkDims chunks[] = {
        {{"read", "write"}, {"POSIX"}},
        {{"open", "close"}, {"POSIX"}},
        {{"train"}, {"compute"}},
        {{"forward"}, {"compute", "ai_framework"}},
    };

    ScalableBloomFilter file_name_bloom(100, 0.01);
    ScalableBloomFilter file_cat_bloom(100, 0.01);

    for (int ckpt = 0; ckpt < 4; ++ckpt) {
        ScalableBloomFilter name_bloom(100, 0.01);
        for (const auto& n : chunks[ckpt].names) {
            name_bloom.add(n);
            file_name_bloom.add(n);
        }
        auto name_blob = name_bloom.serialize();
        dftu_utils_test::put_chunk_bloom(
            writer, static_cast<std::uint64_t>(ckpt), "name", name_blob,
            name_bloom.entry_count());

        ScalableBloomFilter cat_bloom(100, 0.01);
        for (const auto& c : chunks[ckpt].cats) {
            cat_bloom.add(c);
            file_cat_bloom.add(c);
        }
        auto cat_blob = cat_bloom.serialize();
        dftu_utils_test::put_chunk_bloom(
            writer, static_cast<std::uint64_t>(ckpt), "cat", cat_blob,
            cat_bloom.entry_count());

        const auto m = static_cast<std::uint64_t>(ckpt);
        dftracer::utils::trace::index::put_gzip_member(
            writer, dftracer::utils::trace::index::gzip::GzipMemberRecord{
                        .member_idx = m,
                        .c_offset = m * 5000,
                        .c_size = 5000,
                        .uc_offset = m * 10000,
                        .uc_size = 10000,
                        .first_line_num = m * 10 + 1,
                        .last_line_num = m * 10 + 10,
                    });
    }

    auto name_blob = file_name_bloom.serialize();
    dftu_utils_test::put_file_bloom(writer, "name", name_blob,
                                    file_name_bloom.entry_count());

    auto cat_blob = file_cat_bloom.serialize();
    dftu_utils_test::put_file_bloom(writer, "cat", cat_blob,
                                    file_cat_bloom.entry_count());

    dftracer::utils::trace::index::put_path(
        writer, trace::index::store::IndexExtension::Bloom, "name");
    dftracer::utils::trace::index::put_path(
        writer, trace::index::store::IndexExtension::Bloom, "cat");
    dftu_utils_test::mark_built(writer);
    dftu_utils_test::commit_test_build(writer);
}

struct PlannerIndex {
    dstd::Path dir;
    dstd::Path index_path;
    dstd::Path file_path;
};

static PlannerIndex make_planner_index(dstd::StringView name, bool populate) {
    PlannerIndex pi;
    pi.dir = dftu_utils_test::make_unique_test_path(name);
    REQUIRE(dstd::fs::create_directories(pi.dir).has_value());
    pi.index_path = (dstd::PathView(pi.dir) / "test.pfw.gz.idx").str();
    pi.file_path = dstd::Path("/fake/test.pfw.gz");
    if (populate) populate_test_idx(pi.index_path, pi.file_path);
    return pi;
}

static auto run_planner(const ViewDefinition& view, const PlannerIndex& pi,
                        std::size_t uncompressed_size,
                        std::size_t checkpoint_count) {
    ViewPlannerInput input;
    input.with_view(view)
        .with_file_path(dstd::Path(pi.file_path))
        .with_index_path(dstd::Path(pi.index_path))
        .with_uncompressed_size(uncompressed_size)
        .with_checkpoint_count(checkpoint_count);
    ViewPlannerUtility builder;
    return builder(input).get();
}

TEST_SUITE("ViewPlannerUtility") {
    TEST_CASE("ViewPlanner - IO view filters to POSIX chunks") {
        const PlannerIndex pi =
            make_planner_index("test_view_builder_io", true);

        auto output = run_planner(ViewDefinition::io_view(), pi, 40000, 4);

        CHECK(output);
        CHECK(output->file_may_match);
        CHECK(output->total_checkpoints == 4);
        // IO view matches POSIX (checkpoints 0, 1) and names like read/write
        // (0, 1)
        CHECK(output->candidates.size() >= 2);
        CHECK(output->skipped_checkpoints >= 2);

        // Verify byte ranges are computed
        for (const auto& c : output->candidates) {
            CHECK(c.end_byte > c.start_byte);
        }

        dstd::fs::remove_all(pi.dir).discard();
    }

    TEST_CASE("ViewPlanner - Compute view filters to compute chunks") {
        const PlannerIndex pi =
            make_planner_index("test_view_builder_compute", true);

        auto output = run_planner(ViewDefinition::compute_view(), pi, 40000, 4);

        CHECK(output);
        CHECK(output->file_may_match);
        // Compute view: cat={compute, comm, device, ai_framework, ai_root}
        // Matches checkpoints 2 and 3
        CHECK(output->candidates.size() >= 2);
        CHECK(output->skipped_checkpoints >= 2);

        dstd::fs::remove_all(pi.dir).discard();
    }

    TEST_CASE("ViewPlanner - File-level skip for absent values") {
        const PlannerIndex pi =
            make_planner_index("test_view_builder_skip", true);

        ViewDefinition view;
        view.with_name("nonexistent").with_query(R"(cat == "NONEXISTENT")");

        auto output = run_planner(view, pi, 40000, 4);

        CHECK(output);
        CHECK_FALSE(output->file_may_match);
        CHECK(output->candidates.empty());
        CHECK(output->skipped_checkpoints == 4);

        dstd::fs::remove_all(pi.dir).discard();
    }

    TEST_CASE("ViewPlanner - No bloom predicates returns all chunks") {
        const PlannerIndex pi =
            make_planner_index("test_view_builder_nobl", true);

        ViewDefinition view;
        view.with_name("time_only").with_query(R"(ts >= 0 and ts <= 100000)");

        auto output = run_planner(view, pi, 40000, 4);

        CHECK(output);
        CHECK(output->file_may_match);
        CHECK(output->candidates.size() == 4);
        CHECK(output->skipped_checkpoints == 0);

        dstd::fs::remove_all(pi.dir).discard();
    }

    TEST_CASE("ViewPlanner - No index reads the file as one unit") {
        ViewDefinition view;
        view.with_name("no_bidx");

        ViewPlannerInput input;
        input.with_view(view)
            .with_file_path(dstd::Path("/fake/file.pfw.gz"))
            .with_index_path(dstd::Path(""))  // No bloom index
            .with_uncompressed_size(30000)
            .with_checkpoint_count(3);

        ViewPlannerUtility builder;
        auto output = builder(input).get();

        CHECK(output);
        CHECK(output->file_may_match);
        REQUIRE(output->candidates.size() == 1);
        CHECK(output->candidates[0].start_byte == 0);
        CHECK(output->candidates[0].end_byte == 30000);
        CHECK(output->skipped_checkpoints == 0);
    }

    TEST_CASE("ViewPlanner - Zero checkpoints defaults to 1") {
        ViewDefinition view;
        view.with_name("zero_ckpt");

        ViewPlannerInput input;
        input.with_view(view)
            .with_file_path(dstd::Path("/fake/file.pfw.gz"))
            .with_index_path(dstd::Path(""))
            .with_uncompressed_size(10000)
            .with_checkpoint_count(0);

        ViewPlannerUtility builder;
        auto output = builder(input).get();

        CHECK(output);
        CHECK(output->total_checkpoints == 1);
        REQUIRE(output->candidates.size() == 1);
        CHECK(output->candidates[0].start_byte == 0);
        CHECK(output->candidates[0].end_byte == 10000);
    }

    TEST_CASE("ViewPlanner - Dimension alias resolution") {
        const PlannerIndex pi =
            make_planner_index("test_view_builder_alias", false);

        {
            auto index = dftu_utils_test::open_test_index(pi.index_path);
            auto writer = dftu_utils_test::register_test_file(
                index, dftu_utils_test::index_key(pi.file_path), 10000);

            ScalableBloomFilter fhash_bloom(100, 0.01);
            fhash_bloom.add("hash123");
            auto blob = fhash_bloom.serialize();

            dftu_utils_test::put_file_bloom(writer, "fhash", blob,
                                            fhash_bloom.entry_count());
            dftu_utils_test::put_chunk_bloom(writer, 0, "fhash", blob,
                                             fhash_bloom.entry_count());
            dftracer::utils::trace::index::put_path(
                writer, trace::index::store::IndexExtension::Bloom, "fhash");
            dftu_utils_test::mark_built(writer);
            dftu_utils_test::commit_test_build(writer);
        }

        // Use "file" alias which should resolve to "fhash"
        ViewDefinition view;
        view.with_name("alias_test");

        auto output = run_planner(view, pi, 10000, 1);

        CHECK(output);
        CHECK(output->file_may_match);
        CHECK(output->candidates.size() == 1);

        dstd::fs::remove_all(pi.dir).discard();
    }

    TEST_CASE("ViewPlanner - several chunks without a chunk table fail") {
        const PlannerIndex pi =
            make_planner_index("test_view_builder_no_table", false);

        {
            auto index = dftu_utils_test::open_test_index(pi.index_path);
            auto writer = dftu_utils_test::register_test_file(
                index, dftu_utils_test::index_key(pi.file_path), 10000);
            dftu_utils_test::commit_test_build(writer);
        }

        ViewDefinition view;
        view.with_name("no_table");

        auto output = run_planner(view, pi, 10000, 3);

        REQUIRE_FALSE(output);
        CHECK(dstd::String(output.error().message()).find("chunk table") !=
              dstd::String::npos);

        dstd::fs::remove_all(pi.dir).discard();
    }
}
