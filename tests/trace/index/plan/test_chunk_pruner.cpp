// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/trace/index/extensions/chunk_dimension_stats.h>
#include <dftracer/utils/trace/index/extensions/kinds/payloads.h>
#include <dftracer/utils/trace/index/extensions/scalable_bloom_filter.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/plan/chunk_pruner.h>
#include <dftracer/utils/trace/index/schemas/dft/chunk_statistics.h>
#include <dftracer/utils/trace/index/schemas/dft/merged_statistics.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/gzip_member_helpers.h>
#include <trace/index/extension_rewrite.h>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index::extensions;
using namespace dftracer::utils::trace::index::plan;

struct ChunkDims {
    dstd::StringView cat[2];
    dstd::StringView name[2];
    dstd::StringView dur[2];
};

template <class Writer>
static void put_chunk_dims(Writer& writer, std::uint64_t ckpt,
                           const ChunkDims& dims) {
    ChunkDimensionStats cat_ds;
    cat_ds.dimension = "cat";
    for (const auto v : dims.cat) cat_ds.observe(v);
    dftu_utils_test::put_dimension_stats(writer, ckpt, cat_ds, 2);

    ChunkDimensionStats name_ds;
    name_ds.dimension = "name";
    for (const auto v : dims.name) name_ds.observe(v);
    dftu_utils_test::put_dimension_stats(writer, ckpt, name_ds, 2);

    ChunkDimensionStats dur_ds;
    dur_ds.dimension = "dur";
    dur_ds.numeric_text = true;
    for (const auto v : dims.dur) dur_ds.observe(v);
    dftu_utils_test::put_dimension_stats(writer, ckpt, dur_ds, 2);
}

static trace::index::gzip::GzipMemberRecord member_record(
    std::uint64_t idx, std::uint64_t c_offset, std::uint64_t uc_offset,
    std::uint64_t uc_size, std::uint64_t first_line, std::uint64_t last_line) {
    return trace::index::gzip::GzipMemberRecord{
        .member_idx = idx,
        .c_offset = c_offset,
        .c_size = 100,
        .uc_offset = uc_offset,
        .uc_size = uc_size,
        .first_line_num = first_line,
        .last_line_num = last_line,
    };
}

// `members` replaces the base member of the same index, or adds a new one.
// `name_file_bloom` adds the file-level "name" bloom that the tier-0 file skip
// probes. The base fixture writes none, which is itself a case worth keeping:
// a file without blooms must stay unpruned. `chunk1_counts` replaces the stored
// counts of "cat" in chunk 1.
static void populate_test_idx(
    dstd::PathView index_path, dstd::CStringView file_path,
    dstd::Vector<trace::index::gzip::GzipMemberRecord> members = {},
    bool name_file_bloom = false, dstd::StringView chunk1_counts = {}) {
    auto index = dftu_utils_test::open_test_index(index_path);
    auto writer = dftu_utils_test::register_test_file(
        index, dftu_utils_test::index_key(file_path), 12345);

    for (const char* path : {"cat", "name", "dur"})
        dftracer::utils::trace::index::put_path(
            writer, trace::index::store::IndexExtension::Bloom, path);
    const ChunkDims chunks[] = {
        {{"POSIX", "POSIX"}, {"read", "read"}, {"100", "200"}},
        {{"STDIO", "STDIO"}, {"write", "write"}, {"500", "600"}},
        {{"POSIX", "MPI"}, {"read", "send"}, {"50", "1000"}},
    };
    for (std::uint64_t ckpt = 0; ckpt < 3; ++ckpt)
        put_chunk_dims(writer, ckpt, chunks[ckpt]);
    if (!chunk1_counts.empty())
        dftracer::utils::trace::index::put_path_granule(
            writer, trace::index::store::IndexExtension::Counts, "cat", 1,
            chunk1_counts);
    // Two data events per chunk, one line each, so the statistics describe
    // every record and all-match proofs (NOT) are allowed.
    dstd::Vector<trace::index::gzip::GzipMemberRecord> all;
    for (std::uint64_t ckpt = 0; ckpt < 3; ++ckpt) {
        dftracer::utils::trace::index::schemas::dft::ChunkStatistics stats;
        stats.total_events = 2;
        dftracer::utils::trace::index::put_chunk_statistics(writer, ckpt,
                                                            stats);
        all.push_back(member_record(ckpt, ckpt * 100, ckpt * 200, 200,
                                    ckpt * 2 + 1, ckpt * 2 + 2));
    }
    for (const auto& member : members) {
        if (member.member_idx < all.size())
            all[member.member_idx] = member;
        else
            all.push_back(member);
    }
    for (const auto& member : all)
        dftracer::utils::trace::index::put_gzip_member(writer, member);

    if (name_file_bloom) {
        ScalableBloomFilter bloom(1024, 0.01);
        bloom.add("read");
        bloom.add("write");
        bloom.add("send");
        auto blob = bloom.serialize();
        dftu_utils_test::put_file_bloom(
            writer, "name",
            dstd::Span<const unsigned char>(blob.data(), blob.size()),
            bloom.entry_count());
    }

    dftu_utils_test::mark_built(writer);
    dftu_utils_test::commit_test_build(writer);
}

static ChunkPrunerOutput run_pruner(dstd::PathView index_path,
                                    dstd::CStringView file_path,
                                    dstd::StringView query_str) {
    auto q = duql::Query::from_string(query_str);
    REQUIRE(q.has_value());

    ChunkPrunerInput input{dstd::Path(index_path), dstd::Path(file_path),
                           std::move(*q), nullptr};

    ChunkPruner pruner;
    return dftu_utils_test::ok(pruner(input).get());
}

struct PrunerIndex {
    dstd::Path index_path;
    dstd::Path file_path;
};

static PrunerIndex make_pruner_index(
    dstd::StringView name,
    dstd::Vector<trace::index::gzip::GzipMemberRecord> members = {},
    bool name_file_bloom = false, dstd::StringView chunk1_counts = {}) {
    const dstd::Path test_dir = dftu_utils_test::make_unique_test_path(name);
    REQUIRE(dstd::fs::create_directories(test_dir).has_value());
    PrunerIndex pi{(dstd::PathView(test_dir) / "test.pfw.gz.idx"),
                   dstd::Path("/fake/test.pfw.gz")};
    populate_test_idx(pi.index_path, pi.file_path, std::move(members),
                      name_file_bloom, chunk1_counts);
    return pi;
}

static ChunkPrunerOutput run_pruner(const PrunerIndex& pi,
                                    dstd::StringView query_str) {
    return run_pruner(pi.index_path, pi.file_path, query_str);
}

// The bytes `raw` of a count map as a granule stores them.
static dstd::Vector<std::uint8_t> stored_counts(
    dstd::Span<const std::uint8_t> raw) {
    dstd::Vector<std::uint8_t> out;
    dstd::append_u32_le(out, static_cast<std::uint32_t>(raw.size()));
    const auto member = gzip_member_helpers::gzip_member(dstd::StringView(
        reinterpret_cast<const char*>(raw.data()), raw.size()));
    out.insert(out.end(), member.begin(), member.end());
    return out;
}

// Whether the index has the counts of "cat" of all six events.
static bool has_whole_counts(const PrunerIndex& pi) {
    const auto snapshot = dftu_utils_test::index_snapshot(pi.index_path);
    const auto file =
        dftu_utils_test::require_indexed_file(snapshot, pi.file_path);
    dstd::StringViewMap<std::uint64_t> cats;
    return dftu_utils_test::ok(trace::index::schemas::dft::add_path_counts(
        snapshot, file, "cat", 6, cats));
}

using Chunks = dstd::Vector<std::uint64_t>;

static void check_candidates(const PrunerIndex& pi, dstd::StringView query,
                             const Chunks& expected) {
    CAPTURE(query);
    auto out = run_pruner(pi, query);
    CHECK(out.success);
    REQUIRE(out.candidate_checkpoints.size() == expected.size());
    for (std::size_t i = 0; i < expected.size(); ++i)
        CHECK(out.candidate_checkpoints[i] == expected[i]);
}

static void check_candidate_count(const PrunerIndex& pi, dstd::StringView query,
                                  std::size_t expected) {
    CAPTURE(query);
    auto out = run_pruner(pi, query);
    CHECK(out.success);
    CHECK(out.candidate_checkpoints.size() == expected);
}

TEST_SUITE("ChunkPruner") {
    TEST_CASE("Pruner - equality match via dictionary") {
        const PrunerIndex pi = make_pruner_index("test_pruner_eq");

        auto out = run_pruner(pi, R"(cat == "POSIX")");
        CHECK(out.success);
        CHECK(out.total_checkpoints == 3);
        // Chunks 0 and 2 have POSIX, chunk 1 has only STDIO
        CHECK(out.candidate_checkpoints.size() == 2);
        CHECK(out.candidate_checkpoints[0] == 0);
        CHECK(out.candidate_checkpoints[1] == 2);
    }

    TEST_CASE("Pruner - equality no match") {
        const PrunerIndex pi = make_pruner_index("test_pruner_eq_none");

        auto out = run_pruner(pi, R"(cat == "HDF5")");
        CHECK(out.success);
        CHECK(out.candidate_checkpoints.empty());
        CHECK_FALSE(out.file_may_match);
    }

    TEST_CASE("Pruner - in operator") {
        const PrunerIndex pi = make_pruner_index("test_pruner_in");

        check_candidate_count(pi, R"(cat in ["POSIX", "STDIO"])", 3);
    }

    TEST_CASE("Pruner - not in operator") {
        const PrunerIndex pi = make_pruner_index("test_pruner_notin");

        // Chunk 0: only POSIX -> excluded by not in ["POSIX"]
        // Chunk 1: only STDIO -> kept
        // Chunk 2: POSIX + MPI -> MPI not in list -> kept
        check_candidates(pi, R"(cat not in ["POSIX"])", {1, 2});
    }

    TEST_CASE("Pruner - AND intersection") {
        const PrunerIndex pi = make_pruner_index("test_pruner_and");

        // cat == "POSIX" -> chunks 0, 2
        // name == "read" -> chunks 0, 2
        // AND -> chunks 0, 2
        check_candidate_count(pi, R"(cat == "POSIX" and name == "read")", 2);
    }

    TEST_CASE("Pruner - AND narrows results") {
        const PrunerIndex pi = make_pruner_index("test_pruner_and2");

        // cat == "POSIX" -> chunks 0, 2
        // name == "send" -> chunk 2 only
        // AND -> chunk 2
        check_candidates(pi, R"(cat == "POSIX" and name == "send")", {2});
    }

    TEST_CASE("Pruner - OR union") {
        const PrunerIndex pi = make_pruner_index("test_pruner_or");

        // cat == "STDIO" -> chunk 1
        // name == "send" -> chunk 2
        // OR -> chunks 1, 2
        check_candidates(pi, R"(cat == "STDIO" or name == "send")", {1, 2});
    }

    TEST_CASE("Pruner - NOT via dictionary") {
        const PrunerIndex pi = make_pruner_index("test_pruner_not");

        // cat == "STDIO" -> chunk 1
        // NOT -> chunks 0, 2
        check_candidates(pi, R"(not cat == "STDIO")", {0, 2});
    }

    TEST_CASE("Pruner - NOT keeps a chunk with records the stats missed") {
        // Chunk 1 holds a third line (a metadata record, say) that has no
        // cat, so `not cat == "STDIO"` may match it.
        const PrunerIndex pi = make_pruner_index(
            "test_pruner_not_meta", {member_record(1, 100, 200, 300, 3, 5)});
        auto out = run_pruner(pi, R"(not cat == "STDIO")");
        CHECK(out.success);
        CHECK(out.candidate_checkpoints ==
              dstd::Vector<std::uint64_t>{0, 1, 2});
    }

    TEST_CASE("Pruner - a member without statistics stays a candidate") {
        // Member 3 holds only metadata records, so the index has no
        // statistics or bloom rows for it.
        const PrunerIndex pi = make_pruner_index(
            "test_pruner_bare_member", {member_record(3, 300, 600, 200, 7, 8)});
        auto neg = run_pruner(pi, R"(not cat == "STDIO")");
        CHECK(neg.total_checkpoints == 4);
        CHECK(neg.candidate_checkpoints ==
              dstd::Vector<std::uint64_t>{0, 2, 3});
        auto eq = run_pruner(pi, R"(cat == "POSIX")");
        CHECK(eq.candidate_checkpoints == dstd::Vector<std::uint64_t>{0, 2, 3});
    }

    TEST_CASE("Pruner - NOT keeps a chunk holding both sides") {
        const PrunerIndex pi = make_pruner_index("test_pruner_not_mixed");

        // Chunk 2 holds cat POSIX AND MPI, so its MPI events match the
        // negation. The pruner used to complement the operand's MAY-match set
        // ({0, 2}) and answer {1}, dropping chunk 2 and every MPI event in it.
        check_candidates(pi, R"(not cat == "POSIX")", {1, 2});
    }

    TEST_CASE("Pruner - NOT over a range keeps straddling chunks") {
        const PrunerIndex pi = make_pruner_index("test_pruner_not_range");

        // dur ranges: chunk 0 [100,200], chunk 1 [500,600], chunk 2 [50,1000].
        // Only chunk 1 has EVERY event over 300, so only it can be dropped;
        // chunk 2 straddles and must be scanned.
        check_candidates(pi, "not dur > 300", {0, 2});
    }

    TEST_CASE("Pruner - range via min/max") {
        const PrunerIndex pi = make_pruner_index("test_pruner_range");

        // dur > "500": chunk 0 max=200 (skip), chunk 1 max=600 (keep),
        // chunk 2 max=1000 (keep)
        check_candidates(pi, R"(dur > "500")", {1, 2});
    }

    TEST_CASE("Pruner - case-insensitive keywords") {
        const PrunerIndex pi = make_pruner_index("test_pruner_case");

        check_candidate_count(pi, R"(cat == "POSIX" AND name == "send")", 1);
    }

    TEST_CASE("Pruner - file bloom skips the file before any chunk work") {
        const PrunerIndex pi =
            make_pruner_index("test_pruner_file_bloom", {}, true);

        SUBCASE("absent value prunes the whole file") {
            auto out = run_pruner(pi, R"(name == "absent")");
            CHECK(out.success);
            CHECK_FALSE(out.file_may_match);
            CHECK(out.candidate_checkpoints.empty());
        }

        SUBCASE("present value still reaches chunk pruning") {
            auto out = run_pruner(pi, R"(name == "read")");
            CHECK(out.success);
            CHECK(out.file_may_match);
            CHECK(out.candidate_checkpoints.size() == 2);
        }

        SUBCASE("OR keeps the file when one side may match") {
            auto out = run_pruner(pi, R"(name == "absent" OR name == "read")");
            CHECK(out.success);
            CHECK(out.file_may_match);
        }

        SUBCASE("AND prunes when either side is absent") {
            auto out = run_pruner(pi, R"(name == "read" AND name == "absent")");
            CHECK(out.success);
            CHECK_FALSE(out.file_may_match);
        }

        SUBCASE("non-equality predicates stay conservative") {
            auto out = run_pruner(pi, R"(dur > 100)");
            CHECK(out.success);
            CHECK(out.file_may_match);
        }
    }

    TEST_CASE("Pruner - damaged counts keep their chunk") {
        CHECK(has_whole_counts(make_pruner_index("test_pruner_whole")));
        const std::uint8_t no_entries[] = {0, 0, 0, 0};
        const dstd::String damaged[] = {
            kinds::encode_counts({2, dstd::Vector<std::uint8_t>{9, 0, 0, 0}}),
            kinds::encode_counts({2, stored_counts(no_entries)}), "short"};
        for (const auto& payload : damaged) {
            CAPTURE(payload.size());
            const PrunerIndex pi =
                make_pruner_index("test_pruner_damaged", {}, false, payload);
            // Chunk 1 holds only STDIO.
            check_candidates(pi, R"(cat == "STDIO")", {1});
            check_candidates(pi, R"(cat == "MPI")", {1, 2});
            check_candidates(pi, R"(NOT cat == "STDIO")", {0, 1, 2});
            CHECK_FALSE(has_whole_counts(pi));
        }
    }

    TEST_CASE("Pruner - counts with a value cut to its length keep the chunk") {
        // As older writers left them: the length field holds 65535 at most.
        const dstd::String value(70000, 'a');
        CountsBuilder builder;
        builder.add_text(value);
        const auto raw = builder.serialize();
        REQUIRE(raw.size() == 4 + 2 + 65535 + 8);
        const PrunerIndex pi =
            make_pruner_index("test_pruner_cut_value", {}, false,
                              kinds::encode_counts({2, stored_counts(raw)}));
        check_candidates(pi, dstd::fmt<R"(cat == "{}")">(value), {1});
        CHECK_FALSE(has_whole_counts(pi));
    }

    TEST_CASE("a filter gives the rows of chunks with damaged counts") {
        dftu_utils_test::TestEnvironment env;
        REQUIRE(env.is_valid());
        dstd::String text = "[\n";
        for (int i = 0; i < 300; ++i)
            dstd::fmt_append<
                "{\"id\":{},\"name\":\"read\",\"cat\":\"{}\",\"pid\":1,"
                "\"tid\":1,\"ph\":\"X\",\"ts\":{},\"dur\":5}\n">(
                text, i, i % 100 == 0 ? "RARE" : "POSIX", i * 10);
        const dstd::Path trace = env.dir() / "t.pfw.gz";
        dftu_utils_test::write_gz_trace(trace, text);
        dftu_utils_test::ok(
            dftu_utils_test::ok(
                trace::index::Indexer::open({dstd::String(trace.str())}, {}))
                .build());

        constexpr auto COUNTS = trace::index::store::IndexExtension::Counts;
        int damaged = 0;
        extension_rewrite_helpers::rewrite_extension(
            trace, trace::internal::determine_index_path(trace), COUNTS,
            [&](auto& build, const auto& snapshot, const auto& file) {
                for (const auto& path : dftu_utils_test::index_take(
                         trace::index::paths(snapshot, file, COUNTS))) {
                    trace::index::put_path(build, COUNTS, path);
                    for (const auto& [granule, bytes] :
                         dftu_utils_test::index_take(trace::index::granules(
                             snapshot, file, COUNTS, path))) {
                        dstd::String cut(bytes);
                        // The last bytes are the length of the counts.
                        cut.back() = static_cast<char>(cut.back() ^ 1);
                        trace::index::put_path_granule(build, COUNTS, path,
                                                       granule, cut);
                        ++damaged;
                    }
                }
            });
        REQUIRE(damaged > 0);
        CHECK(dftu_utils_test::ok(trace::views::View::from_file(trace, {})
                                      .duql(R"(cat == "RARE")")
                                      .collect()
                                      .get())
                  .num_rows() == 3);
    }
}
