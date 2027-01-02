// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/external_sort.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/heap_page.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstdint>
#include <random>
#include <thread>
#include <utility>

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

TEST_CASE("the records pulled in blocks are the drained ones") {
    const auto in = shuffled(20000);
    for (const std::uint64_t budget :
         {std::uint64_t{1} << 20, std::uint64_t{64 * sizeof(Rec) * 16}})
        for (const std::size_t block : {1U, 7U, 20000U, 30000U}) {
            CAPTURE(budget);
            CAPTURE(block);
            dftracer::utils::common::ExternalSorter<Rec, Less> s(Less{},
                                                                 budget);
            for (const Rec& r : in) REQUIRE(s.add(r).has_value());
            dstd::Vector<Rec> out, part(block);
            for (;;) {
                const auto got = s.next(part);
                REQUIRE(got.has_value());
                out.insert(out.end(), part.begin(),
                           part.begin() + static_cast<std::ptrdiff_t>(*got));
                if (*got < block) break;
            }
            CHECK((s.runs() > 0) == (budget < in.size() * sizeof(Rec)));
            REQUIRE(s.next(part).has_value());
            CHECK(*s.next(part) == 0);
            check_sorted_of(out, in);
        }
}

TEST_CASE("a merge that is done holds no buffer") {
    constexpr std::size_t BUDGET = 1 << 20;
    const auto in = shuffled(4 * BUDGET / sizeof(Rec));
    const memory::Pool& all = memory::detail::Manager::get().root();
    dstd::Vector<Rec> out(in.size() + 1);
    for (const bool pulled : {false, true}) {
        CAPTURE(pulled);
        const std::size_t before = all.live();
        common::ExternalSorter<Rec, Less> s(Less{}, BUDGET);
        for (const Rec& r : in) REQUIRE(s.add(r).has_value());
        std::size_t n = 0;
        if (pulled)
            n = s.next(out).value();
        else
            REQUIRE(s.drain([&](const Rec& r) { out[n++] = r; }).has_value());
        CHECK(n == in.size());
        CHECK(s.runs() == 4);
        CHECK(all.live() - before < BUDGET / 16);
    }
}

TEST_CASE("a pull of an empty block takes no record") {
    const auto in = shuffled(1000);
    for (const std::uint64_t budget :
         {std::uint64_t{1} << 20, std::uint64_t{100 * sizeof(Rec)}}) {
        CAPTURE(budget);
        dftracer::utils::common::ExternalSorter<Rec, Less> s(Less{}, budget);
        for (const Rec& r : in) REQUIRE(s.add(r).has_value());
        const auto none = s.next({});
        REQUIRE(none.has_value());
        CHECK(*none == 0);
        dstd::Vector<Rec> out(in.size());
        const auto got = s.next(out);
        REQUIRE(got.has_value());
        CHECK(*got == in.size());
        check_sorted_of(out, in);
    }
}

TEST_CASE("a pull from a spill file that was cut short is an error") {
    const auto in = shuffled(4096);
    // The spill file takes the lowest free descriptor.
    const int fd = ::open("/dev/null", O_RDONLY);
    REQUIRE(fd >= 0);
    REQUIRE(::close(fd) == 0);
    dftracer::utils::common::ExternalSorter<Rec, Less> s(Less{},
                                                         1024 * sizeof(Rec));
    for (const Rec& r : in) REQUIRE(s.add(r).has_value());
    REQUIRE(s.runs() == 4);
    struct stat st{};
    REQUIRE(::fstat(fd, &st) == 0);
    REQUIRE(static_cast<std::size_t>(st.st_size) == in.size() * sizeof(Rec));
    dstd::Vector<Rec> part(100);
    const auto first = s.next(part);
    REQUIRE(first.has_value());
    REQUIRE(*first == part.size());
    REQUIRE(::ftruncate(fd, 0) == 0);
    auto got = s.next(part);
    while (got && *got == part.size()) got = s.next(part);
    REQUIRE_FALSE(got.has_value());
    CHECK(common::errorcode_of(got.error()) == common::ErrorCode::Io);
}

namespace {

// A record that compares by its key alone, so `run` tells where it came from.
struct Tagged {
    std::int64_t key;
    std::int64_t run;
};
struct ByKey {
    bool operator()(const Tagged& a, const Tagged& b) const {
        return a.key < b.key;
    }
};
using TaggedSorter = common::ExternalSorter<Tagged, ByKey>;

constexpr std::int64_t RUNS = 300;

// Run `r` has 1 to 200 records, and most keys are in many runs.
std::uint64_t add_tagged(TaggedSorter& s, std::int64_t runs) {
    std::uint64_t count = 0;
    dstd::Vector<Tagged> run;
    for (std::int64_t r = 0; r < runs; ++r) {
        const std::int64_t n = 1 + r * 37 % 200;
        for (std::int64_t i = 0; i < n; ++i)
            run.push_back({(r * 31 + i * 7919) % 97, r});
        count += run.size();
        REQUIRE(s.add_run(run).has_value());
    }
    return count;
}

// Keys rise, and equal ones come in the order of their runs.
bool comes_before(const Tagged& a, const Tagged& b) {
    return a.key != b.key ? a.key < b.key : a.run <= b.run;
}

std::uint64_t live_spill() { return common::spill_bytes().live; }

}  // namespace

TEST_CASE("runs past one merge go through passes and keep their order") {
    struct Shape {
        std::uint64_t budget;
        // The least and the most times that the records are written again.
        double least, most;
    };
    // Beside the list of 300 runs the first has four ways, so 75, 19 and 5 runs
    // are left, and two of those become one. The others have two ways.
    for (const Shape& shape :
         {Shape{14 << 10, 3.0, 4.0},
          Shape{TaggedSorter::least_bytes(), 7.0, 8.0}, Shape{1, 7.0, 8.0}}) {
        CAPTURE(shape.budget);
        const memory::Pool& heap = memory::detail::Manager::get().root();
        const std::uint64_t disk = live_spill();
        const std::size_t before = heap.live();
        std::size_t peak = 0;
        std::uint64_t peak_disk = 0;
        std::size_t held = 0;
        std::size_t blocks = 0;
        {
            const TaggedSorter* self = nullptr;
            TaggedSorter s({}, shape.budget, [&]() -> dstd::Result<void> {
                ++blocks;
                peak = std::max(peak, heap.live() - before);
                peak_disk = std::max(peak_disk, live_spill() - disk);
                held = std::max<std::size_t>(held, self->held_bytes());
                return {};
            });
            self = &s;
            const std::uint64_t count = add_tagged(s, RUNS);
            const std::uint64_t bytes = count * sizeof(Tagged);
            CHECK(blocks == 0);
            const std::uint64_t written = common::spill_bytes().written;
            Tagged last{-1, 0};
            std::uint64_t seen = 0;
            std::uint64_t wrong = 0;
            REQUIRE(s.drain([&](const Tagged& r) {
                         wrong += !comes_before(last, r);
                         last = r;
                         ++seen;
                     }).has_value());
            CHECK(seen == count);
            CHECK(wrong == 0);
            CHECK(s.runs() == RUNS);
            const double again =
                static_cast<double>(common::spill_bytes().written - written) /
                static_cast<double>(bytes);
            CHECK(again >= shape.least);
            CHECK(again <= shape.most);
            // A whole pass has the old file beside the new one.
            CHECK(peak_disk <= 2 * bytes);
            CHECK(blocks > 2 * static_cast<std::size_t>(RUNS));
            const std::uint64_t most = std::max(
                shape.budget, s.list_bytes() + TaggedSorter::least_bytes());
            CHECK(held <= most);
            CHECK(held > TaggedSorter::least_bytes() / 2);
            // The files have a few small objects beside what the sorter holds.
            CHECK(peak <= held + (4 << 10));
            CHECK(s.held_bytes() == s.list_bytes());
        }
        CHECK(live_spill() == disk);
    }
}

TEST_CASE("runs that fit one merge are written one time") {
    // Four runs of 256 records and the 64 records of each in a merge.
    constexpr std::uint64_t BUDGET = 256 * sizeof(Rec);
    common::ExternalSorter<Rec, Less> s(Less{}, BUDGET);
    const auto in = shuffled(4 * 256);
    const std::uint64_t before = common::spill_bytes().written;
    for (const Rec& r : in) REQUIRE(s.add(r).has_value());
    CHECK(s.runs() == 4);
    dstd::Vector<Rec> out;
    REQUIRE(s.drain([&](const Rec& r) { out.push_back(r); }).has_value());
    check_sorted_of(out, in);
    // The list of runs leaves room for three, so two of them become one.
    CHECK(common::spill_bytes().written - before == 6 * 256 * sizeof(Rec));

    const std::uint64_t again = common::spill_bytes().written;
    TaggedSorter one({}, 1);
    const std::uint64_t count = add_tagged(one, 1);
    const std::uint64_t two = add_tagged(one, 1);
    std::uint64_t seen = 0;
    REQUIRE(one.drain([&](const Tagged&) { ++seen; }).has_value());
    CHECK(seen == count + two);
    CHECK(common::spill_bytes().written - again == seen * sizeof(Tagged));
}

TEST_CASE("a stop in a pass or in a flush ends the sort with its error") {
    const auto stopped = [] {
        return dstd::Unexpected(dstd::Error::from_format<"stopped {}">(
            dstd::Condition::Cancelled, "here"));
    };
    std::size_t asks = 0;
    std::size_t all = 0;
    for (const std::size_t stop_at : {std::size_t{0}, std::size_t{1},
                                      std::size_t{700}, std::size_t{2000}}) {
        CAPTURE(stop_at);
        asks = 0;
        const std::uint64_t disk = live_spill();
        {
            TaggedSorter s({}, 1, [&]() -> dstd::Result<void> {
                if (++asks == stop_at) return stopped();
                return {};
            });
            add_tagged(s, RUNS);
            dstd::Vector<Tagged> out(1);
            if (stop_at == 0) {
                // The first block comes after all the passes.
                REQUIRE(s.next(out).has_value());
                all = asks;
                continue;
            }
            REQUIRE(stop_at < all);
            for (int i = 0; i < 2; ++i) {
                const auto got = s.next(out);
                REQUIRE_FALSE(got.has_value());
                CHECK(got.error().is(dstd::Condition::Cancelled));
            }
            CHECK(asks == stop_at);
            CHECK(live_spill() > disk);
        }
        CHECK(live_spill() == disk);
    }
    asks = 0;
    TaggedSorter s({}, 1, [&]() -> dstd::Result<void> {
        ++asks;
        return stopped();
    });
    dstd::Result<void> added;
    std::int64_t n = 0;
    for (; added; ++n) added = s.add({n, 0});
    CHECK(added.error().is(dstd::Condition::Cancelled));
    CHECK(asks == 1);
    CHECK(n == TaggedSorter::least_bytes() / sizeof(Tagged));
}

namespace {

struct Change {
    std::int64_t key;
    std::int64_t sum;
};
struct ByChangeKey {
    bool operator()(const Change& a, const Change& b) const {
        return a.key < b.key;
    }
};
struct AddChange {
    void operator()(Change& into, const Change& next) const {
        into.sum += next.sum;
    }
};
using ChangeSorter = common::ExternalSorter<Change, ByChangeKey, AddChange>;

constexpr std::int64_t CHANGE_KEYS = 700;

}  // namespace

TEST_CASE("records equal in order are joined in memory, runs and passes") {
    // Each third key adds to 0 and still has to come out.
    dstd::Vector<Change> in;
    std::mt19937_64 rng(11);
    for (std::int64_t i = 0; i < 40 * CHANGE_KEYS; ++i) {
        const std::int64_t key = i % CHANGE_KEYS;
        const std::int64_t round = i / CHANGE_KEYS;
        in.push_back({key, key % 3 != 0 ? key + round : round % 2 * 2 - 1});
    }
    std::shuffle(in.begin(), in.end(), rng);
    dstd::Vector<std::int64_t> want(CHANGE_KEYS);
    for (const Change& c : in) want[static_cast<std::size_t>(c.key)] += c.sum;
    struct Shape {
        std::uint64_t budget;
        bool on_disk;
    };
    for (const Shape& shape :
         {Shape{1 << 20, false}, Shape{64 << 10, true}, Shape{1, true}})
        for (const std::size_t block :
             {std::size_t{0}, std::size_t{1}, std::size_t{7},
              std::size_t{CHANGE_KEYS}, std::size_t{1000}}) {
            CAPTURE(shape.budget);
            CAPTURE(block);
            const std::uint64_t disk = live_spill();
            std::uint64_t held = 0;
            const ChangeSorter* self = nullptr;
            {
                ChangeSorter s({}, shape.budget, [&]() -> dstd::Result<void> {
                    held = std::max(held, self->held_bytes());
                    return {};
                });
                self = &s;
                for (const Change& c : in) REQUIRE(s.add(c).has_value());
                dstd::Vector<Change> out;
                if (block == 0) {
                    REQUIRE(s.drain([&](const Change& c) {
                                 out.push_back(c);
                             }).has_value());
                } else {
                    dstd::Vector<Change> part(block);
                    for (;;) {
                        const auto got = s.next(part);
                        REQUIRE(got.has_value());
                        out.insert(
                            out.end(), part.begin(),
                            part.begin() + static_cast<std::ptrdiff_t>(*got));
                        if (*got < block) break;
                    }
                    CHECK(*s.next(part) == 0);
                }
                CHECK((s.runs() > 0) == shape.on_disk);
                REQUIRE(out.size() == want.size());
                std::int64_t wrong = 0;
                for (std::size_t i = 0; i < out.size(); ++i)
                    wrong += out[i].key != static_cast<std::int64_t>(i) ||
                             out[i].sum != want[i];
                CHECK(wrong == 0);
                CHECK(held <=
                      s.list_bytes() +
                          std::max(shape.budget, ChangeSorter::least_bytes()));
                if (shape.on_disk) CHECK(s.held_bytes() == s.list_bytes());
            }
            CHECK(live_spill() == disk);
        }
}

TEST_CASE("joined records are not written again") {
    // Each buffer holds all 64 keys many times, so a run is 64 records.
    constexpr std::int64_t KEYS = 64;
    ChangeSorter s({}, 64 << 10);
    const std::uint64_t before = common::spill_bytes().written;
    for (std::int64_t i = 0; i < 16 * 4096; ++i)
        REQUIRE(s.add({i % KEYS, 1}).has_value());
    std::int64_t seen = 0;
    REQUIRE(s.drain([&](const Change& c) {
                 seen += c.sum == 16 * 4096 / KEYS;
             }).has_value());
    CHECK(seen == KEYS);
    CHECK(s.runs() == 16);
    CHECK(common::spill_bytes().written - before == 16 * KEYS * sizeof(Change));
}

TEST_CASE("a run of its own is joined and the floor holds one record more") {
    ChangeSorter s({}, 1);
    dstd::Vector<Change> run;
    for (std::int64_t i = 0; i < 10; ++i) run.push_back({i % 2, 1});
    const std::uint64_t before = common::spill_bytes().written;
    REQUIRE(s.add_run(run).has_value());
    CHECK(common::spill_bytes().written - before == 2 * sizeof(Change));
    dstd::Vector<Change> out(4);
    REQUIRE(s.next(out).value() == 2);
    CHECK(out[0].sum == 5);
    CHECK(out[1].sum == 5);
    CHECK(ChangeSorter::least_bytes() ==
          common::ExternalSorter<Change, ByChangeKey>::least_bytes() +
              sizeof(Change));
}

namespace {

// A record with a text. Those of an odd key are a set of texts.
struct Word {
    std::uint64_t key;
    std::uint64_t text_bytes;
};
using WordItem = common::Texted<Word>;
struct WordOrder {
    bool operator()(const WordItem& a, const WordItem& b) const {
        return a.record.key != b.record.key ? a.record.key < b.record.key
                                            : a.text() < b.text();
    }
};
struct DropEqual {
    bool operator()(const WordItem&, const WordItem& next) const {
        return next.record.key % 2 == 1;
    }
};
using WordSorter = common::ExternalSorter<Word, WordOrder, DropEqual>;

using Words = dstd::Vector<dstd::Pair<std::uint64_t, dstd::String>>;

// Texts of 0 to 40 bytes, many of them equal, some that differ only after a
// zero byte, and each `long_each`-th one of `long_bytes` bytes.
Words some_words(std::size_t n, std::size_t long_each, std::size_t long_bytes) {
    std::mt19937_64 rng(5);
    Words out;
    for (std::size_t i = 0; i < n; ++i) {
        const std::uint64_t key = rng() % 4;
        dstd::String text(rng() % 40, static_cast<char>('a' + rng() % 3));
        if (rng() % 8 == 0) text += '\0';
        if (i % long_each == long_each - 1)
            text.assign(long_bytes, static_cast<char>('a' + rng() % 3));
        out.emplace_back(key, std::move(text));
    }
    return out;
}

// What a sorter gives for them.
Words in_word_order(Words in) {
    std::sort(in.begin(), in.end());
    const auto joins = [](const auto& a, const auto& b) {
        return a == b && a.first % 2 == 1;
    };
    in.erase(std::unique(in.begin(), in.end(), joins), in.end());
    return in;
}

void add_words(WordSorter& s, const Words& in) {
    for (const auto& [key, text] : in)
        REQUIRE(s.add({key, 0}, text).has_value());
}

}  // namespace

TEST_CASE("texts are sorted behind their records in memory, runs and passes") {
    struct Shape {
        std::uint64_t budget;
        std::size_t long_bytes;
        bool on_disk;
    };
    for (const Shape& shape :
         {Shape{8 << 20, 5000, false}, Shape{64 << 10, 5000, true},
          Shape{64 << 10, 0, true}, Shape{1, 50, true},
          // One text is longer than the buffer, and than the budget.
          Shape{1, 9000, true}, Shape{16 << 10, 40000, true}}) {
        CAPTURE(shape.budget);
        CAPTURE(shape.long_bytes);
        const Words in = some_words(20000, 5000, shape.long_bytes);
        const Words want = in_word_order(in);
        REQUIRE(want.size() < in.size());
        const memory::Pool& heap = memory::detail::Manager::get().root();
        const std::uint64_t disk = live_spill();
        for (const std::size_t block : {std::size_t{1}, std::size_t{30000}}) {
            CAPTURE(block);
            const std::size_t before = heap.live();
            std::size_t peak = 0;
            std::uint64_t held = 0;
            const WordSorter* self = nullptr;
            const auto look = [&]() -> dstd::Result<void> {
                peak = std::max(peak, heap.live() - before);
                held = std::max(held, self->held_bytes() - self->list_bytes());
                return {};
            };
            {
                WordSorter s({}, shape.budget, look);
                self = &s;
                add_words(s, in);
                CHECK((s.runs() > 0) == shape.on_disk);
                std::size_t wrong = 0;
                std::size_t at = 0;
                for (std::size_t last = 1; last != at;) {
                    last = at;
                    std::size_t left = block;
                    REQUIRE(s.read_while([&](const WordItem& item) {
                                 if (at == want.size()) {
                                     ++wrong;
                                 } else {
                                     wrong +=
                                         item.record.key != want[at].first ||
                                         item.text() != want[at].second;
                                     ++at;
                                 }
                                 return --left != 0;
                             }).has_value());
                }
                CHECK(at == want.size());
                CHECK(wrong == 0);
                const std::uint64_t most = std::max(
                    {shape.budget, s.floor_bytes(), WordSorter::least_bytes()});
                CHECK(held <= most);
                // The heap gives a large block in whole pages.
                CHECK(peak <= most + s.list_bytes() +
                                  memory::detail::HEAP_PAGE_SIZE + (4 << 10));
                if (shape.on_disk) CHECK(held > most / 3);
                if (shape.on_disk) CHECK(s.held_bytes() == s.list_bytes());
            }
            CHECK(live_spill() == disk);
        }
    }
}

TEST_CASE("equal texts that join are not written again") {
    WordSorter s({}, 128 << 10);
    const std::uint64_t before = common::spill_bytes().written;
    for (std::uint64_t i = 0; i < 40000; ++i)
        REQUIRE(s.add({1, 0}, dstd::to_string(i % 10)).has_value());
    CHECK(s.runs() >= 8);
    std::size_t seen = 0;
    REQUIRE(s.drain([&](const WordItem& item) {
                 CHECK(item.text() == dstd::to_string(seen++));
             }).has_value());
    CHECK(seen == 10);
    CHECK(common::spill_bytes().written - before ==
          s.runs() * 10 * (sizeof(Word) + 1));
}

TEST_CASE("a cut file or a stop ends a sort of texts") {
    const Words in = some_words(4096, 1000, 100);
    const int fd = ::open("/dev/null", O_RDONLY);
    REQUIRE(fd >= 0);
    REQUIRE(::close(fd) == 0);
    WordSorter s({}, 32 << 10);
    add_words(s, in);
    std::size_t seen = 0;
    REQUIRE(
        s.read_while([&](const WordItem&) { return ++seen < 10; }).has_value());
    REQUIRE(::ftruncate(fd, 0) == 0);
    for (int i = 0; i < 2; ++i) {
        const auto cut = s.drain([](const WordItem&) {});
        REQUIRE_FALSE(cut.has_value());
        CHECK(common::errorcode_of(cut.error()) == common::ErrorCode::Io);
    }

    const std::uint64_t disk = live_spill();
    {
        std::size_t asks = 0;
        WordSorter stopped({}, 1, [&]() -> dstd::Result<void> {
            if (++asks < 100) return {};
            return dstd::Unexpected(dstd::Error::from_format<"stopped {}">(
                dstd::Condition::Cancelled, "here"));
        });
        add_words(stopped, in);
        const auto got = stopped.drain([](const WordItem&) {});
        REQUIRE_FALSE(got.has_value());
        CHECK(got.error().is(dstd::Condition::Cancelled));
        CHECK(asks == 100);
        CHECK(live_spill() > disk);
    }
    CHECK(live_spill() == disk);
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
