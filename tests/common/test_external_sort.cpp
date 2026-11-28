// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/external_sort.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

#include <algorithm>
#include <cstdint>
#include <random>
#include <thread>

using namespace dftracer::utils;

namespace {

struct Rec {
    std::int64_t key;
    std::int64_t seq;
};

struct Less {
    bool operator()(const Rec& a, const Rec& b) const {
        return a.key != b.key ? a.key < b.key : a.seq < b.seq;
    }
};

dstd::Vector<Rec> shuffled(std::size_t n) {
    std::mt19937_64 rng(7);
    dstd::Vector<Rec> v;
    for (std::size_t i = 0; i < n; ++i)
        v.push_back({static_cast<std::int64_t>(rng() % 50),
                     static_cast<std::int64_t>(i)});
    return v;
}

dstd::Vector<Rec> sorted_through(dstd::Span<const Rec> in, std::uint64_t budget,
                                 std::size_t* runs) {
    dftracer::utils::common::ExternalSorter<Rec, Less> s(Less{}, budget);
    for (const Rec& r : in) REQUIRE(s.add(r).has_value());
    dstd::Vector<Rec> out;
    REQUIRE(s.drain([&](const Rec& r) { out.push_back(r); }).has_value());
    if (runs) *runs = s.runs();
    return out;
}

/// Checks that @p out holds the records of @p in in sorted order.
void check_sorted_of(dstd::Span<const Rec> out, dstd::Span<const Rec> in) {
    dstd::Vector<Rec> want(in.begin(), in.end());
    std::sort(want.begin(), want.end(), Less{});
    REQUIRE(out.size() == want.size());
    for (std::size_t i = 0; i < out.size(); ++i)
        CHECK(out[i].seq == want[i].seq);
}

}  // namespace

TEST_CASE("input within the budget is sorted without a spill file") {
    const auto in = shuffled(1000);
    std::size_t runs = 99;
    auto out = sorted_through(in, 1 << 20, &runs);
    CHECK(runs == 0);
    check_sorted_of(out, in);
}

TEST_CASE("input above the budget spills runs and merges to the same order") {
    const auto in = shuffled(100000);
    std::size_t runs = 0;
    auto out = sorted_through(in, 64 * sizeof(Rec) * 16, &runs);
    CHECK(runs > 50);
    auto want = in;
    std::sort(want.begin(), want.end(), Less{});
    REQUIRE(out.size() == want.size());
    for (std::size_t i = 0; i < out.size(); ++i) {
        REQUIRE(out[i].key == want[i].key);
        REQUIRE(out[i].seq == want[i].seq);
    }
}

TEST_CASE("an empty sorter drains nothing") {
    CHECK(sorted_through({}, 1024, nullptr).empty());
}

TEST_CASE("a spill file returns what was appended at the returned offsets") {
    auto made = dftracer::utils::common::SpillFile::create();
    REQUIRE(made.has_value());
    dftracer::utils::common::SpillFile& f = **made;
    const char a[] = "abcdef";
    const char b[] = "XYZ";
    const auto oa = *f.append(a, 6);
    const auto ob = *f.append(b, 3);
    char buf[7] = {};
    REQUIRE(f.read(ob, buf, 3).has_value());
    CHECK(dstd::StringView(buf, 3) == "XYZ");
    REQUIRE(f.read(oa, buf, 6).has_value());
    CHECK(dstd::StringView(buf, 6) == "abcdef");
    CHECK_FALSE(f.read(ob, buf, 7).has_value());
}

TEST_CASE("runs added from several threads merge to the sorted order") {
    const auto in = shuffled(20000);
    dftracer::utils::common::ExternalSorter<Rec, Less> s(Less{}, 1 << 20);
    dstd::Vector<dstd::Thread> threads;
    for (std::size_t t = 0; t < 4; ++t) {
        threads.emplace_back([&, t] {
            dstd::Vector<Rec> run;
            for (std::size_t i = t; i < in.size(); i += 4) {
                run.push_back(in[i]);
                if (run.size() == 1000) REQUIRE(s.add_run(run).has_value());
            }
            if (!run.empty()) REQUIRE(s.add_run(run).has_value());
        });
    }
    for (auto& th : threads) th.join();
    CHECK(s.runs() == 20);
    dstd::Vector<Rec> out;
    REQUIRE(s.drain([&](const Rec& r) { out.push_back(r); }).has_value());
    check_sorted_of(out, in);
}
