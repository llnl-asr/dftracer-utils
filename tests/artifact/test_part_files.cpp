// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <artifact/partitions.h>
#include <dftracer/utils/artifact/change.h>
#include <dftracer/utils/artifact/item_list.h>
#include <dftracer/utils/artifact/part_file.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/pair.h>
#include <sys/stat.h>
#include <unistd.h>

#include <utility>

// Which artifact a part file belongs to, and when it goes.
using namespace dftracer::utils;
using namespace dftracer::utils::artifact::test_files;
using artifact::Writer;
using artifact::detail::DroppedFile;
using artifact::detail::IoStep;

namespace {

void copy(const dstd::Path& from, const dstd::Path& to) {
    write_bytes(to, read_bytes(from));
}

dstd::Vector<dstd::String> files_in(const dstd::Path& folder) {
    if (!*dstd::fs::exists(folder)) return {};
    return others_in(folder, {});
}

/// Whether the table `t` of @p path has large partitions of these numbers.
bool reads_as(const dstd::Path& path,
              std::initializer_list<std::uint64_t> numbers) {
    dstd::Vector<DataFrame> all;
    for (const std::uint64_t n : numbers) all.push_back(rows_of(n, LARGE));
    const auto got = load(path, "t");
    if (!got) MESSAGE(got.error().message());
    return got && same_frame(*got, joined(all));
}

void save_large(const dstd::Path& path, std::uint64_t number,
                std::uint64_t rows) {
    require_ok(save_part(path, rows_of(rows, LARGE), number), "save");
}

/// Writes the list of @p path again with what @p change does to it.
template <class Change>
void change_list(const dstd::Path& path, Change change) {
    auto target = artifact::detail::open_target(path, true);
    require_ok(target, "open_target");
    auto& state = (*target)->state;
    change(state.list);
    artifact::detail::Output out((*target)->file, state.page.end);
    const auto page = artifact::detail::write_list(out, state.list, state.page);
    require_ok(page, "write_list");
    require_ok(artifact::detail::write_page(
                   (*target)->file, *page,
                   state.page_offset == artifact::detail::PAGE_A
                       ? artifact::detail::PAGE_B
                       : artifact::detail::PAGE_A),
               "write_page");
}

}  // namespace

// First, because a child of a process with the threads of a runtime can hang.
TEST_CASE("a crash before the last names leaves only files that go") {
    ScopedTestDir dir("artifact_parts_crash");
    // It ends before the first file gets its last name, or while the other
    // bytes are copied to a file that is there.
    const auto start = [&](const dstd::Path& path, bool is_there) {
        return start_child([&]() -> int {
            if (is_there) add_note(path, "n", "1");
            Writer writer = open_writer(path);
            Random random(1);
            Bytes bytes(2 * artifact::detail::Output::WRITE_BYTES);
            for (std::uint8_t& b : bytes)
                b = static_cast<std::uint8_t>(random());
            if (!writer.add_blob("b", bytes, "x/y")) return 1;
            for (const std::uint64_t n : {0, 1})
                if (!writer.add_table("t", rows_of(n, LARGE), {.partition = n}))
                    return 1;
            int links = 0;
            // The first one is that of the lock.
            const ChangeHook hook([&](IoStep step) -> dstd::Result<void> {
                if (is_there ? step == IoStep::Write
                             : step == IoStep::Link && ++links == 2)
                    ::_exit(0);
                return {};
            });
            static_cast<void>(writer.commit().has_value());
            return 2;
        });
    };
    const pid_t children[] = {start(dir.file("new.dfa"), false),
                              start(dir.file("old.dfa"), true)};
    for (const pid_t child : children) REQUIRE(code_of(child) == 0);
    for (const bool is_there : {false, true}) {
        CAPTURE(is_there);
        const dstd::Path path = dir.file(is_there ? "old.dfa" : "new.dfa");
        const dstd::Path folder =
            dir.file(is_there ? "old.dfa.parts" : "new.dfa.parts");
        const auto left = files_in(folder);
        REQUIRE(left.size() == 2);
        for (const dstd::String& name : left) CHECK(name.ends_with(".dfa.new"));
        CHECK(*dstd::fs::exists(path) == is_there);
        save_large(path, 0, 5);
        CHECK(files_in(folder).size() == 3);
        {
            const ShiftedClock clock(8 * 24);
            require_ok(artifact::compact(path), "compact");
            CHECK(files_in(folder).size() == 1);
        }
        CHECK(reads_as(path, {5}));
    }
    CHECK(others_in(dir.path(),
                    {"new.dfa", "new.dfa.parts", "old.dfa", "old.dfa.parts"})
              .empty());
}

TEST_CASE("a copy and its original share the part files") {
    ScopedTestDir dir("artifact_parts_copy");
    const dstd::Path a = dir.file("a.dfa");
    const dstd::Path b = dir.file("b.dfa");
    save_large(a, 0, 0);
    save_large(a, 1, 1);
    copy(a, b);
    SUBCASE("the copy compacts") {
        require_ok(artifact::compact(b), "compact");
        const ShiftedClock clock(25);
        add_note(b, "n", "1");
        CHECK(reads_as(a, {0, 1}));
        CHECK(reads_as(b, {0, 1}));
        CHECK(state_of(b).list.dropped.empty());
        require_ok(artifact::compact(a), "compact");
        CHECK(reads_as(a, {0, 1}));
    }
    SUBCASE("the original compacts, and the copy has a part of its own") {
        save_large(b, 2, 2);
        CHECK(files_in(dir.file("b.dfa.parts")).size() == 1);
        require_ok(artifact::compact(a), "compact");
        {
            const ShiftedClock clock(25);
            add_note(a, "n", "1");
            require_ok(artifact::compact(a), "compact");
        }
        CHECK(reads_as(a, {0, 1}));
        CHECK(reads_as(b, {0, 1, 2}));
        // The last one that uses them takes them along.
        require_ok(artifact::compact(b), "compact");
        CHECK(files_in(dir.file("a.dfa.parts")).size() == 2);
        const ShiftedClock clock(25);
        add_note(b, "n", "1");
        CHECK(!*dstd::fs::exists(dir.file("a.dfa.parts")));
        CHECK(!*dstd::fs::exists(dir.file("b.dfa.parts")));
        CHECK(reads_as(b, {0, 1, 2}));
    }
    SUBCASE("a reader has the copy open when the copy drops them") {
        require_ok(artifact::compact(a), "compact");
        {
            const ShiftedClock clock(25);
            const auto plan = plan_of(b, "t");
            REQUIRE(plan.has_value());
            require_ok(artifact::compact(b), "compact");
            add_note(a, "n", "1");
            CHECK(state_of(a).list.dropped.empty());
            const auto got = collect(*plan);
            require_ok(got, "collect");
            CHECK(
                same_frame(*got, joined(rows_of(0, LARGE), rows_of(1, LARGE))));
        }
        const ShiftedClock clock(50);
        add_note(b, "n", "1");
        CHECK(!*dstd::fs::exists(dir.file("a.dfa.parts")));
    }
    SUBCASE("both have dropped them for long") {
        require_ok(artifact::compact(a), "compact");
        require_ok(artifact::compact(b), "compact");
        const ShiftedClock clock(25);
        add_note(a, "n", "1");
        CHECK(!*dstd::fs::exists(dir.file("a.dfa.parts")));
        add_note(b, "n", "1");
        CHECK(state_of(b).list.dropped.empty());
    }
    SUBCASE("the copy gets another name, and then there is a second copy") {
        const dstd::Path c = dir.file("c.dfa");
        save_large(b, 2, 2);
        require_ok(dstd::fs::rename(b, c), "rename");
        copy(a, b);
        save_large(b, 2, 7);
        require_ok(artifact::compact(b), "compact");
        const ShiftedClock clock(25);
        add_note(b, "n", "1");
        CHECK(reads_as(a, {0, 1}));
        CHECK(reads_as(b, {0, 1, 7}));
        CHECK(reads_as(c, {0, 1, 2}));
    }
    SUBCASE("the original is the copy of the one that has its name") {
        require_ok(dstd::fs::rename(a, b), "rename");
        copy(b, a);
        require_ok(artifact::compact(a), "compact");
        {
            const ShiftedClock clock(25);
            add_note(a, "n", "1");
            CHECK(reads_as(b, {0, 1}));
        }
        require_ok(artifact::compact(b), "compact");
        CHECK(files_in(dir.file("a.dfa.parts")).size() == 2);
        const ShiftedClock clock(25);
        add_note(b, "n", "1");
        CHECK(!*dstd::fs::exists(dir.file("a.dfa.parts")));
        CHECK(reads_as(a, {0, 1}));
        CHECK(reads_as(b, {0, 1}));
    }
}

// Makes each change of the folder before each read of the clean-up in turn.
TEST_CASE("a part file stays while the files that use it move") {
    ScopedTestDir dir("artifact_parts_moving");
    const dstd::Path a = dir.file("a.dfa");
    const dstd::Path folder = dir.file("a.dfa.parts");
    const dstd::Path away = dir.file("away");
    save_large(a, 0, 0);
    save_large(a, 1, 1);
    const Bytes user = read_bytes(a);
    // Each uses one of the files.
    Bytes half[2];
    for (const std::uint64_t n : {0, 1}) {
        const dstd::Path path = dir.file(dstd::fmt<"half{}">(n));
        copy(a, path);
        save_large(path, 1 - n, 5);
        half[n] = read_bytes(path);
    }
    add_note(dir.file("other"), "n", "1");
    const Bytes other = read_bytes(dir.file("other"));
    require_ok(artifact::compact(a), "compact");
    const Bytes own = read_bytes(a);
    const auto list = state_of(a).list;
    REQUIRE(list.dropped.size() == 2);
    const auto files = files_in(folder);
    REQUIRE(files.size() == 2);
    const auto now_us =
        static_cast<std::int64_t>(dstd::system_now_ns() / 1000) +
        26 * artifact::detail::HOUR_US;

    // The order of the names in a folder differs between file systems.
    dstd::Path b = dir.file("b.dfa");
    dstd::Path c = dir.file("c.dfa");
    const auto move = [](const dstd::Path& from, const dstd::Path& to) {
        require_ok(dstd::fs::rename(from, to), "rename");
    };
    dstd::Vector<dstd::Pair<dstd::Path, Bytes>> start;
    dstd::Vector<dstd::Function<void()>> steps;
    // The file that is cleaned up.
    dstd::Path cleaned = a;
    // How many reads can come between two steps.
    int most_between = 0;
    const auto choose = [&] {
        SUBCASE("to a new name") {
            start.emplace_back(b, user);
            steps.push_back([&] { move(b, c); });
        }
        SUBCASE("over another file") {
            start.emplace_back(b, user);
            start.emplace_back(c, other);
            steps.push_back([&] { move(b, c); });
        }
        SUBCASE("there and back") {
            start.emplace_back(b, user);
            steps.push_back([&] { move(b, c); });
            steps.push_back([&] { move(c, b); });
            most_between = 16;
        }
        SUBCASE("over the file that is cleaned up") {
            start.emplace_back(b, user);
            steps.push_back([&] { move(b, cleaned); });
            const auto replace = [&] {
                SUBCASE("and the old name goes") {}
                SUBCASE("as a copy into the same file") {
                    steps.clear();
                    steps.push_back([&] { write_bytes(cleaned, user); });
                    steps.push_back([&] { write_bytes(b, other); });
                    most_between = 12;
                }
                SUBCASE("and another file gets the old name") {
                    steps.push_back([&] { write_bytes(b, other); });
                }
            };
            SUBCASE("which has its first name") { replace(); }
            SUBCASE("which has a name of another form") {
                cleaned = dir.file("run");
                replace();
            }
        }
        SUBCASE("and another file gets the old name") {
            start.emplace_back(b, user);
            start.emplace_back(c, other);
            steps.push_back([&] {
                move(b, c);
                write_bytes(away, other);
                move(away, b);
            });
        }
        SUBCASE("as a copy, and the first one goes") {
            start.emplace_back(b, user);
            start.emplace_back(c, other);
            steps.push_back([&] { write_bytes(c, user); });
            steps.push_back([&] { require_ok(dstd::fs::remove(b), "remove"); });
            most_between = 12;
        }
        SUBCASE("as a copy, and the first one gets other bytes") {
            start.emplace_back(b, user);
            start.emplace_back(c, other);
            steps.push_back([&] { write_bytes(c, user); });
            steps.push_back([&] { write_bytes(b, other); });
            most_between = 12;
        }
        SUBCASE("as a copy that has no bytes yet") {
            start.emplace_back(b, user);
            steps.push_back([&] {
                write_bytes(c, {});
                require_ok(dstd::fs::set_mtime_ns(
                               c, static_cast<std::uint64_t>(now_us) * 1000),
                           "set_mtime_ns");
                write_bytes(b, other);
            });
        }
        SUBCASE("while one of two gets the same bytes again") {
            start.emplace_back(b, user);
            start.emplace_back(c, user);
            steps.push_back([&] { write_bytes(c, {}); });
            steps.push_back([&] {
                write_bytes(c, user);
                write_bytes(b, other);
            });
            most_between = 12;
        }
        SUBCASE("away and back") {
            start.emplace_back(b, user);
            steps.push_back([&] {
                move(b, away);
                write_bytes(b, other);
            });
            steps.push_back([&] { move(away, b); });
            most_between = 2;
        }
        SUBCASE("two at once") {
            start.emplace_back(b, half[0]);
            start.emplace_back(c, half[1]);
            steps.push_back([&] {
                move(b, dir.file("d.dfa"));
                move(c, dir.file("0.dfa"));
            });
        }
    };
    SUBCASE("one order") { choose(); }
    SUBCASE("the other order") {
        std::swap(b, c);
        choose();
    }

    const auto clear = [&] {
        for (const auto& path : {a, dir.file("b.dfa"), dir.file("c.dfa"), away,
                                 dir.file("d.dfa"), dir.file("0.dfa")})
            require_ok(dstd::fs::remove(path), "remove");
        write_bytes(cleaned, own);
    };
    std::size_t done = 0;
    int first = 0;
    do {
        for (int between = 0; between <= most_between;
             between += 1 + between / 3) {
            clear();
            for (const auto& [path, bytes] : start) write_bytes(path, bytes);
            done = 0;
            int reads = 0;
            dstd::Function<void()> before_read = [&] {
                while (done < steps.size() &&
                       reads >= first + static_cast<int>(done) * between)
                    steps[done++]();
                ++reads;
                if (done < steps.size())
                    artifact::detail::call_before_read(&before_read);
            };
            artifact::detail::call_before_read(&before_read);
            auto left = list;
            artifact::detail::settle_dropped(cleaned, left, left.dropped.size(),
                                             now_us);
            artifact::detail::call_before_read(nullptr);
            CAPTURE(first);
            CAPTURE(between);
            REQUIRE(files_in(folder) == files);
            CHECK((left.dropped.empty() || left.dropped.size() == 2));
            if (done == 0) break;
        }
        ++first;
    } while (done > 0);
    CHECK(first > 3);

    clear();
    auto left = list;
    artifact::detail::settle_dropped(cleaned, left, left.dropped.size(),
                                     now_us);
    CHECK(left.dropped.empty());
    CHECK(!*dstd::fs::exists(folder));
}

TEST_CASE("an artifact of any name keeps the parts in its folder") {
    ScopedTestDir dir("artifact_parts_no_suffix");
    dstd::StringView name;
    SUBCASE("with no suffix") { name = "run"; }
    SUBCASE("which can be that of a lock") { name = "run.lock"; }
    const dstd::Path original = dir.file(name);
    const dstd::Path copied = dir.file("copy.dfa");
    save_large(original, 0, 0);
    copy(original, copied);
    require_ok(artifact::compact(copied), "compact");
    {
        const ShiftedClock clock(25);
        add_note(copied, "n", "1");
    }
    CHECK(reads_as(original, {0}));
    CHECK(state_of(copied).list.dropped.empty());
}

TEST_CASE("a part file stays for the readers of a copy that moved away") {
    ScopedTestDir dir("artifact_parts_moved");
    const dstd::Path a = dir.file("a.dfa");
    const dstd::Path b = dir.file("b.dfa");
    const dstd::Path folder = dir.file("a.dfa.parts");
    dstd::Path file;
    {
        const ShiftedClock clock(-26);
        save_large(a, 0, 0);
        copy(a, b);
        require_ok(artifact::compact(a), "compact");
        file = folder / files_in(folder).front();
    }
    // The drop gave it the time of now, and its owner may not write to it.
    age(file, 26 * 3600);
    REQUIRE(::chmod(file.c_str(), 0444) == 0);
    const auto plan = plan_of(b, "t");
    REQUIRE(plan.has_value());
    require_ok(artifact::compact(b), "compact");
    require_ok(dstd::fs::create_directory(dir.file("away")), "create");
    require_ok(dstd::fs::rename(b, dir.file("away") / "b.dfa"), "rename");
    add_note(a, "n", "1");
    auto list = state_of(a).list;
    REQUIRE(list.dropped.size() == 1);
    const auto dropped_us = list.dropped[0].dropped_us;
    const auto now_ns = dstd::system_now_ns();
    const auto settle = [&] {
        artifact::detail::settle_dropped(
            a, list, 1, static_cast<std::int64_t>(now_ns / 1000));
    };
    // Nobody has to be asked about it.
    const auto reads = artifact::detail::io_counters().reads;
    settle();
    CHECK(list.dropped.size() == 1);
    CHECK(artifact::detail::io_counters().reads == reads);
    // The copy drops it and moves away while the others are asked.
    age(file, 26 * 3600);
    bool is_dropped = false;
    dstd::Function<void()> drop = [&] {
        is_dropped = true;
        require_ok(dstd::fs::set_mtime_ns(file, now_ns), "set_mtime_ns");
    };
    artifact::detail::call_before_read(&drop);
    settle();
    artifact::detail::call_before_read(nullptr);
    CHECK(is_dropped);
    REQUIRE(list.dropped.size() == 1);
    CHECK(list.dropped[0].dropped_us == dropped_us);
    const auto got = collect(*plan);
    require_ok(got, "collect");
    CHECK(same_frame(*got, rows_of(0, LARGE)));
    // The file has the time of the system, which is a little later than that
    // of the file system.
    const ShiftedClock clock(26);
    add_note(a, "n", "2");
    CHECK(!*dstd::fs::exists(folder));
    CHECK(state_of(a).list.dropped.empty());
}

TEST_CASE("a copy that begins during the clean-up leaves the list as it is") {
    bool is_begun = true;
    for (int first = 0; is_begun; ++first) {
        ScopedTestDir dir("artifact_parts_begun");
        const dstd::Path a = dir.file("a.dfa");
        const dstd::Path x = dir.file("x.dfa");
        save_large(a, 0, 0);
        const Bytes user = read_bytes(a);
        require_ok(artifact::compact(a), "compact");
        add_note(x, "n", "1");
        auto list = state_of(a).list;
        const auto now_ns =
            dstd::system_now_ns() + std::uint64_t{26} * 3600 * 1'000'000'000;
        is_begun = false;
        int reads = 0;
        dstd::Function<void()> begin = [&] {
            if (reads++ < first) {
                artifact::detail::call_before_read(&begin);
                return;
            }
            is_begun = true;
            write_bytes(x, Bytes(user.begin(), user.end() - 1));
            require_ok(dstd::fs::set_mtime_ns(x, now_ns), "set_mtime_ns");
        };
        artifact::detail::call_before_read(&begin);
        artifact::detail::settle_dropped(
            a, list, list.dropped.size(),
            static_cast<std::int64_t>(now_ns / 1000));
        artifact::detail::call_before_read(nullptr);
        CAPTURE(first);
        CHECK(list.dropped.empty() ==
              !*dstd::fs::exists(dir.file("a.dfa.parts")));
    }
}

TEST_CASE("a drop gives no new time to what a link names") {
    ScopedTestDir dir("artifact_parts_drop_link");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path folder = dir.file("a.dfa.parts");
    const dstd::Path elsewhere = dir.file("elsewhere");
    save_large(path, 0, 0);
    dstd::Path file = folder / files_in(folder).front();
    bool is_link = true;
    SUBCASE("the folder is a link") {
        const dstd::Path moved = elsewhere / file.view().filename();
        require_ok(dstd::fs::rename(folder, elsewhere), "rename");
        REQUIRE(::symlink(elsewhere.c_str(), folder.c_str()) == 0);
        file = moved;
    }
    SUBCASE("the file is a link") {
        require_ok(dstd::fs::rename(file, elsewhere), "rename");
        REQUIRE(::symlink(elsewhere.c_str(), file.c_str()) == 0);
        file = elsewhere;
    }
    SUBCASE("there is no link") { is_link = false; }
    age(file, 3600);
    const std::uint64_t old = dstd::fs::stat(file)->mtime_ns;
    save_large(path, 0, 1);
    CHECK((dstd::fs::stat(file)->mtime_ns == old) == is_link);
}

TEST_CASE("a file beside that can use the parts keeps them") {
    ScopedTestDir dir("artifact_parts_beside");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path beside = dir.file("old.dfa.bak");
    save_large(path, 0, 0);
    copy(path, beside);
    save_large(path, 0, 1);
    const ShiftedClock clock(25);
    const dstd::Path folder = dir.file("a.dfa.parts");
    bool is_kept = true;
    bool is_known = true;
    std::uint64_t hours_later = 0;
    const auto change_later = [&] {
        SUBCASE("since long ago") {}
        SUBCASE("and somebody writes it now") {
            // On a host with a clock that is ahead.
            hours_later = 26;
            is_known = false;
            is_kept = true;
        }
        SUBCASE("and its time is years from now") {
            hours_later = 10 * 365 * 24;
        }
    };
    SUBCASE("it uses them") {}
    SUBCASE("it is cut short") {
        require_ok(
            dstd::fs::resize_file(beside, dstd::fs::stat(beside)->size - 1),
            "resize_file");
        change_later();
    }
    SUBCASE("only its first bytes are there") {
        require_ok(dstd::fs::resize_file(beside, 100), "resize_file");
    }
    SUBCASE("a later version wrote it") {
        change_page(beside, [](auto& page) { page.major = 2; });
    }
    SUBCASE("it is no artifact") {
        require_ok(dstd::fs::write_file(beside, "text"), "write_file");
        is_kept = false;
    }
    SUBCASE("it is a private file") {
        require_ok(
            dstd::fs::rename(beside, dir.file("x.dfa.0123456789abcdef.new")),
            "rename");
        is_kept = false;
    }
    SUBCASE("it is empty") {
        write_bytes(beside, {});
        is_kept = false;
        change_later();
    }
    SUBCASE("only its second start page is good") {
        add_note(beside, "n", "1");
        Bytes bytes = read_bytes(beside);
        bytes[0] = 'x';
        write_bytes(beside, bytes);
    }
    SUBCASE("it has a part of its first bytes") {
        write_bytes(beside, {'D', 'F', 'T'});
        is_kept = false;
        change_later();
    }
    SUBCASE("it is a short text of now") {
        write_bytes(beside, {'o', 'k', 0});
        is_kept = false;
        hours_later = 25;
    }
    SUBCASE("it has its size but no bytes yet") {
        write_bytes(beside, Bytes(100'000));
        is_kept = false;
        change_later();
    }
    SUBCASE("nobody may read it now") {
        if (::getuid() == 0) return;
        REQUIRE(::chmod(beside.c_str(), 0) == 0);
        is_known = false;
    }
    if (hours_later > 0)
        require_ok(dstd::fs::set_mtime_ns(
                       beside, dstd::fs::stat(beside)->mtime_ns +
                                   hours_later * 3600 * 1'000'000'000),
                   "set_mtime_ns");
    add_note(path, "n", "1");
    CHECK(files_in(folder).size() == (is_kept ? 2 : 1));
    CHECK(state_of(path).list.dropped.size() == (is_known ? 0 : 1));
    CHECK(reads_as(path, {1}));
}

TEST_CASE("a list that names the files of another artifact") {
    ScopedTestDir dir("artifact_parts_hostile");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path hostile = dir.file("x.dfa");
    save_large(path, 0, 0);
    const auto files = files_in(dir.file("a.dfa.parts"));
    REQUIRE(files.size() == 1);
    save(hostile, "whole", rows_of(1));
    const auto good = state_of(path).list;
    const dstd::String file = dstd::fmt<"a.dfa.parts/{}">(files[0]);
    SUBCASE("as dropped") {
        change_list(hostile, [&](artifact::detail::ItemList& list) {
            list.id = good.id;
            DroppedFile dropped;
            dropped.file = file;
            dropped.dropped_us = 1;
            list.dropped.push_back(std::move(dropped));
        });
    }
    SUBCASE("as its own partition") {
        change_list(hostile,
                    [&](artifact::detail::ItemList& list) { list = good; });
        require_ok(artifact::compact(hostile), "compact");
    }
    for (const int hours : {25, 60}) {
        const ShiftedClock clock(hours);
        add_note(hostile, "n", "1");
        require_ok(artifact::compact(hostile), "compact");
        CHECK(files_in(dir.file("a.dfa.parts")) == files);
    }
    CHECK(reads_as(path, {0}));
}

TEST_CASE("a parts folder that is a link is read and never cleaned") {
    ScopedTestDir dir("artifact_parts_link");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path folder = dir.file("a.dfa.parts");
    const dstd::Path elsewhere = dir.file("elsewhere");
    save_large(path, 0, 0);
    save_large(path, 0, 1);
    require_ok(dstd::fs::rename(folder, elsewhere), "rename");
    const auto check = [&] {
        CHECK(state_of(path).list.dropped.size() == 1);
        const ShiftedClock clock(25);
        add_note(path, "n", "1");
        CHECK(state_of(path).list.dropped.empty());
        CHECK(files_in(elsewhere).size() == 2);
    };
    SUBCASE("a link") {
        REQUIRE(::symlink("elsewhere", folder.c_str()) == 0);
        check();
        CHECK(reads_as(path, {1}));
        const ShiftedClock clock(9 * 24);
        const dstd::String left =
            dstd::fmt<"{}.new">(files_in(elsewhere).front());
        require_ok(dstd::fs::write_file(elsewhere / left, "x"), "write_file");
        require_ok(artifact::compact(path), "compact");
        CHECK(files_in(elsewhere).size() == 3);
        CHECK(*dstd::fs::exists(folder));
    }
    SUBCASE("no folder") { check(); }
}

TEST_CASE("a folder that is there gets its sync too") {
    ScopedTestDir dir("artifact_parts_sync");
    const dstd::Path path = dir.file("a.dfa");
    {
        const ChangeHook hook([](IoStep step) -> dstd::Result<void> {
            if (step == IoStep::SyncFolder)
                return dstd::Error{dstd::Condition::Io, "no"};
            return {};
        });
        CHECK(!save_part(path, rows_of(0, LARGE), 0).has_value());
    }
    REQUIRE(*dstd::fs::exists(dir.file("a.dfa.parts")));
    Writer writer = open_writer(path);
    int syncs = 0;
    const ChangeHook hook([&](IoStep step) -> dstd::Result<void> {
        if (step == IoStep::SyncFolder) ++syncs;
        return {};
    });
    require_ok(writer.add_table("t", rows_of(0, LARGE), {.partition = 0}),
               "add_table");
    CHECK(syncs == 1);
}

TEST_CASE("a writer that packs for days keeps its files") {
    ScopedTestDir dir("artifact_parts_days");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "n", "0");
    const dstd::Path folder = dir.file("a.dfa.parts");
    Writer writer = open_writer(path);
    for (const std::uint64_t n : {0, 1})
        require_ok(writer.add_table("t", rows_of(n, LARGE), {.partition = n}),
                   "add_table");
    const auto files = files_in(folder);
    REQUIRE(files.size() == 2);
    constexpr std::uint64_t SECOND_NS = 1'000'000'000;
    constexpr std::uint64_t HOUR_NS = 3600 * SECOND_NS;
    // Every file system can keep whole seconds.
    const std::uint64_t now = dstd::system_now_ns() / SECOND_NS * SECOND_NS;
    std::uint64_t mtime = now - 8 * 24 * HOUR_NS;
    SUBCASE("the times are old") {}
    SUBCASE("the clock of the file system is ahead") {
        mtime = now + 8 * 24 * HOUR_NS;
    }
    for (const dstd::String& name : files)
        require_ok(dstd::fs::set_mtime_ns(folder / name, mtime),
                   "set_mtime_ns");
    // The time since the last sign counts, and not what the files say.
    require_ok(writer.add_note("n", "1"), "add_note");
    for (const dstd::String& name : files)
        CHECK(dstd::fs::stat(folder / name)->mtime_ns == mtime);
    {
        const ShiftedClock clock(2);
        require_ok(writer.add_note("n", "2"), "add_note");
    }
    for (const dstd::String& name : files) {
        const std::uint64_t touched = dstd::fs::stat(folder / name)->mtime_ns;
        CHECK(touched > now - HOUR_NS);
        CHECK(touched < now + HOUR_NS);
    }
    require_ok(artifact::compact(path), "compact");
    CHECK(files_in(folder) == files);
    require_ok(writer.commit(), "commit");
    CHECK(reads_as(path, {0, 1}));
}

TEST_CASE("a drop counts from the end of the change") {
    ScopedTestDir dir("artifact_parts_time");
    const dstd::Path path = dir.file("a.dfa");
    // The first bytes of so many are written before the last ones are read.
    constexpr std::uint64_t COUNT = 5;
    for (std::uint64_t n = 0; n < COUNT; ++n) save_large(path, n, n);
    const std::uint64_t start = dstd::system_now_ns() / 1000;
    // The copy of the bytes and the last names take two hours from here on.
    int created = 0;
    bool is_shifted = false;
    const auto drop = [&](auto change, auto is_slow) {
        const ChangeHook hook([&](IoStep step) -> dstd::Result<void> {
            if (!is_shifted && is_slow(step)) {
                is_shifted = true;
                artifact::detail::shift_clock_for_test(
                    2 * artifact::detail::HOUR_US);
            }
            return {};
        });
        const auto done = change();
        artifact::detail::shift_clock_for_test(0);
        require_ok(done, "change");
    };
    std::size_t want = 1;
    SUBCASE("a commit") {
        Writer writer = open_writer(path);
        require_ok(writer.add_table("t", rows_of(9, LARGE), {.partition = 0}),
                   "add_table");
        drop([&] { return writer.commit(); },
             [](IoStep step) { return step == IoStep::SyncFolder; });
    }
    SUBCASE("a compact") {
        want = COUNT;
        // The first write goes to the new artifact, after the lock has its
        // files.
        drop([&] { return artifact::compact(path); },
             [&](IoStep step) {
                 created += step == IoStep::Create ? 1 : 0;
                 return created >= 2 && step == IoStep::Write;
             });
    }
    CHECK(is_shifted);
    const auto dropped = state_of(path).list.dropped;
    REQUIRE(dropped.size() == want);
    for (const DroppedFile& d : dropped)
        CHECK(d.dropped_us >= static_cast<std::int64_t>(start) +
                                  2 * artifact::detail::HOUR_US - 60'000'000);
}
