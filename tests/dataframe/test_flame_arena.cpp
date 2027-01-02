// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/flame_arena.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

using Arena = dstd::Vector<FlameNode>;

Arena empty_arena() {
    Arena arena(1);
    arena[0].name = "all";
    return arena;
}

// Folds the calls of `path`, outermost first, each one into the call before it.
// The outermost takes as many units as `path` has calls, each next one 1 less.
void fold_path(Arena& arena, dstd::Span<const dstd::StringView> path) {
    std::uint32_t at = 0;
    for (std::size_t i = 0; i < path.size(); ++i)
        at = fold_flame_node(arena, path[i],
                             static_cast<double>(path.size() - i), at);
}

// One text per node: name total/self/count [children].
dstd::Vector<dstd::String> rows_of(dstd::Span<const FlameNode> arena) {
    dstd::Vector<dstd::String> rows;
    for (const FlameNode& n : arena) {
        auto& row = rows.emplace_back(
            dstd::fmt<"{} {}/{}/{} [">(n.name, static_cast<int>(n.total),
                                       static_cast<int>(n.self), n.count));
        for (const std::uint32_t c : n.children)
            dstd::fmt_append<" {}">(row, c);
        row += " ]";
    }
    return rows;
}

// A tree of `depth` calls, one inside the other.
Arena deep_arena(std::uint32_t depth) {
    Arena arena = empty_arena();
    std::uint32_t at = 0;
    for (std::uint32_t i = 0; i < depth; ++i)
        at = fold_flame_node(arena, "call", depth - i, at);
    return arena;
}

Arena round_trip(const Arena& arena) {
    const auto blob = serialize_flame_arena(arena);
    return deserialize_flame_arena(blob.data(), blob.size());
}

constexpr std::uint32_t DEPTH = 200000;

}  // namespace

TEST_CASE("a merge numbers the nodes depth first and sums each name path") {
    Arena a = empty_arena();
    const dstd::StringView a_paths[][3] = {{"run", "read", "pread"},
                                           {"run", "open", "stat"},
                                           {"end", "read", "x"}};
    for (const auto& path : a_paths) fold_path(a, path);
    Arena b = empty_arena();
    const dstd::StringView b_paths[][3] = {{"end", "close", "fsync"},
                                           {"run", "open", "stat"},
                                           {"run", "read", "lseek"},
                                           {"new", "run", "read"}};
    for (const auto& path : b_paths) fold_path(b, path);

    Arena merged = empty_arena();
    merge_flame_arena(merged, 0, a, 0);
    CHECK(rows_of(merged) ==
          dstd::Vector<dstd::String>{
              "all 0/0/0 [ 1 6 ]", "run 6/2/2 [ 2 4 ]", "read 2/1/1 [ 3 ]",
              "pread 1/1/1 [ ]", "open 2/1/1 [ 5 ]", "stat 1/1/1 [ ]",
              "end 3/1/1 [ 7 ]", "read 2/1/1 [ 8 ]", "x 1/1/1 [ ]"});
    merge_flame_arena(merged, 0, round_trip(b), 0);
    CHECK(rows_of(merged) ==
          dstd::Vector<dstd::String>{
              "all 0/0/0 [ 1 6 12 ]", "run 12/4/4 [ 2 4 ]",
              "read 4/2/2 [ 3 11 ]", "pread 1/1/1 [ ]", "open 4/2/2 [ 5 ]",
              "stat 2/2/2 [ ]", "end 6/2/2 [ 7 9 ]", "read 2/1/1 [ 8 ]",
              "x 1/1/1 [ ]", "close 2/1/1 [ 10 ]", "fsync 1/1/1 [ ]",
              "lseek 1/1/1 [ ]", "new 3/1/1 [ 13 ]", "run 2/1/1 [ 14 ]",
              "read 1/1/1 [ ]"});
}

TEST_CASE("a fold finds the children it made before the arena grew") {
    constexpr int NAMES = 1000;
    Arena arena = empty_arena();
    // The text that a node of the arena held takes the place of freed nodes.
    dstd::Vector<dstd::String> junk;
    for (int round = 0; round < 2; ++round)
        for (int i = 0; i < NAMES; ++i) {
            const FlameNode* before = arena.data();
            const std::size_t bytes = arena.capacity() * sizeof(FlameNode);
            fold_flame_node(arena, dstd::to_string(i), 1, 0);
            if (arena.data() != before) junk.emplace_back(bytes - 1, 'Z');
        }
    CHECK(junk.size() > 1);
    REQUIRE(arena.size() == NAMES + 1);
    CHECK(arena[0].children.size() == NAMES);
    for (int i = 0; i < NAMES; ++i) {
        CHECK(arena[static_cast<std::size_t>(i) + 1].name ==
              dstd::to_string(i));
        CHECK(arena[static_cast<std::size_t>(i) + 1].count == 2);
    }
}

TEST_CASE("a deep tree is written, read and merged") {
    const Arena read = round_trip(deep_arena(DEPTH));
    REQUIRE(read.size() == DEPTH + 1);
    Arena merged = empty_arena();
    for (int round = 0; round < 2; ++round)
        merge_flame_arena(merged, 0, read, 0);
    REQUIRE(merged.size() == DEPTH + 1);
    CHECK(merged[1].total == 2.0 * DEPTH);
    CHECK(merged[DEPTH].total == 2);
    CHECK(merged[DEPTH].self == 2);
    CHECK(merged[DEPTH].count == 2);
}

TEST_CASE("a tree with a child before its parent reads as empty") {
    Arena loop = deep_arena(2);
    loop[2].children.push_back(1);
    CHECK(round_trip(loop).empty());
    Arena past = deep_arena(2);
    past[2].children.push_back(3);
    CHECK(round_trip(past).empty());
}
