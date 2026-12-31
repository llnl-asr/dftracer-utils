// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/fs_internal.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <file_faults.h>
#include <small_files.h>
#include <sys/stat.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unix_process.h>
#ifndef _WIN32
#include <sys/resource.h>
#endif

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <fstream>
#include <iterator>

using namespace dftracer::utils;

namespace {

using dftu_utils_test::FileCall;
using dftu_utils_test::FileFault;
#if DFTRACER_UTILS_TEST_PROBES
using dftu_utils_test::PlannedFault;
#endif

dstd::Path in(const dftu_utils_test::ScopedTestDir& dir,
              dstd::StringView name) {
    return dstd::Path(dir.file(name));
}

dstd::String read_text(const dstd::Path& path) {
    std::ifstream stream(path.c_str(), std::ios::binary);
    return dstd::String(std::istreambuf_iterator<char>(stream),
                        std::istreambuf_iterator<char>());
}

dstd::Expected<void, dstd::Error> copy_in(
    const dftu_utils_test::ScopedTestDir& dir, dstd::StringView from,
    dstd::StringView to, dstd::fs::CopyMode mode) {
    return dstd::fs::copy_file(in(dir, from).view(), in(dir, to).view(), mode);
}

[[maybe_unused]] dstd::Expected<void, dstd::Error> copy_tree_in(
    const dftu_utils_test::ScopedTestDir& dir, dstd::StringView from,
    dstd::StringView to, dstd::fs::CopyMode mode) {
    return dstd::fs::copy_tree(in(dir, from).view(), in(dir, to).view(), mode);
}

bool running_as_root() { return ::geteuid() == 0; }

#ifdef _WIN32
// Windows finds nothing under a name that it cannot hold, keeps one bit of a
// mode, counts the time of a file in steps of 100 ns and copies by itself.
constexpr auto NAME_TOO_LONG = dstd::Condition::NotFound;
constexpr std::uint32_t KEPT_MODE = 0200;
constexpr std::uint64_t MTIME_STEP_NS = 100;
[[maybe_unused]] constexpr std::uint32_t SHORT_WRITES = 2;
#else
constexpr auto NAME_TOO_LONG = dstd::Condition::InvalidArgument;
constexpr std::uint32_t KEPT_MODE = 07777;
constexpr std::uint64_t MTIME_STEP_NS = 1;
[[maybe_unused]] constexpr std::uint32_t SHORT_WRITES = 9;
#endif

bool contains(dstd::StringView text, dstd::StringView part) {
    return text.find(part) != dstd::StringView::npos;
}

}  // namespace

TEST_CASE("stat reports size, kind and mtime") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_stat");
    dir.create_file("a.txt", "hello");
    dir.create_dir("sub");

    const dstd::Path file = in(dir, "a.txt");
    const auto info = dstd::fs::stat(file.view());
    REQUIRE(info.has_value());
    CHECK(info->size == 5);
    CHECK(info->kind == dstd::fs::FileKind::File);
    CHECK(info->mtime_ns > 0);
    CHECK(info->id.ino != 0);
    CHECK(info->id.dev != 0);
    CHECK(dstd::fs::file_size(file.view()).value() == 5);
    CHECK(dstd::fs::mtime_ns(file.view()).value() == info->mtime_ns);

    const auto sub = dstd::fs::stat(in(dir, "sub").view());
    REQUIRE(sub.has_value());
    CHECK(sub->kind == dstd::fs::FileKind::Directory);

    const dstd::Path link = dir.file("link");
    if (!dftu_utils_test::has_symlink(dstd::PathView("a.txt"), link)) return;
    const auto via_lstat = dstd::fs::lstat(dstd::Path(link).view());
    REQUIRE(via_lstat.has_value());
    CHECK(via_lstat->kind == dstd::fs::FileKind::Symlink);
    const auto via_stat = dstd::fs::stat(dstd::Path(link).view());
    REQUIRE(via_stat.has_value());
    CHECK(via_stat->kind == dstd::fs::FileKind::File);
    CHECK(via_stat->size == 5);
}

TEST_CASE("stat of a path and of the open file agree") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_stat_agree");
    dir.create_file("a.txt", "hello");
    const dstd::Path path = in(dir, "a.txt");
    auto file =
        dstd::File::open(path.view(), {.access = dstd::Access::ReadWrite});
    REQUIRE(file.has_value());
    REQUIRE(file->write_all_at(5, dstd::StringView("abc")).has_value());

    const auto by_path = dstd::fs::stat(path.view());
    const auto by_file = file->stat();
    REQUIRE(by_path.has_value());
    REQUIRE(by_file.has_value());
    CHECK(by_path->size == 8);
    CHECK(by_path->size == by_file->size);
    CHECK(by_path->mtime_ns == by_file->mtime_ns);
    CHECK(by_path->kind == by_file->kind);
    CHECK(by_path->mode == by_file->mode);
    CHECK(by_path->id == by_file->id);
}

TEST_CASE("a failure carries the errno text and its condition") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_errors");

    const auto missing = dstd::fs::stat(in(dir, "nope").view());
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);
    CHECK(contains(missing.error().message(), "nope"));
    CHECK(contains(missing.error().message(), "No such file"));

    const auto too_long =
        dstd::fs::stat(in(dir, dstd::String(300, 'a')).view());
    dftu_utils_test::expect_condition(too_long, NAME_TOO_LONG);

    const auto over_path_max =
        dstd::fs::stat(in(dir, dstd::String(5000, 'b')).view());
    dftu_utils_test::expect_condition(over_path_max, NAME_TOO_LONG);

    const auto on_file = dstd::Dir::open(in(dir, "nope").view());
    dftu_utils_test::expect_condition(on_file, dstd::Condition::NotFound);
}

TEST_CASE("exists is false only for a missing entry") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_exists");
    dir.create_file("a.txt", "x");

    CHECK(dstd::fs::exists(in(dir, "a.txt").view()).value());
    CHECK(dstd::fs::exists(in(dir, ".").view()).value());
    CHECK_FALSE(dstd::fs::exists(in(dir, "nope").view()).value());
    CHECK_FALSE(dstd::fs::exists(in(dir, "a.txt/child").view()).value());

    if (running_as_root()) return;
    dir.create_file("locked/inner.txt", "x");
    const dstd::Path locked = in(dir, "locked");
    REQUIRE(::chmod(locked.c_str(), 0) == 0);
    const auto denied = dstd::fs::exists(in(dir, "locked/inner.txt").view());
    ::chmod(locked.c_str(), 0700);
    dftu_utils_test::expect_condition(denied, dstd::Condition::Io);
    CHECK(contains(denied.error().message(), "Permission denied"));
}

TEST_CASE("create_directory and create_directories") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_mkdir");

    const dstd::Path nested = in(dir, "a/b/c");
    const auto made = dstd::fs::create_directories(nested.view());
    CHECK(dftu_utils_test::ok(made));
    CHECK(dstd::fs::stat(nested.view()).value().kind ==
          dstd::fs::FileKind::Directory);

    const auto again = dstd::fs::create_directories(nested.view());
    CHECK_FALSE(dftu_utils_test::ok(again));

    const auto single = dstd::fs::create_directory(in(dir, "d").view());
    CHECK(dftu_utils_test::ok(single));
    const auto single_again = dstd::fs::create_directory(in(dir, "d").view());
    CHECK_FALSE(dftu_utils_test::ok(single_again));

    dir.create_file("a/file.txt", "x");
    const auto over_file =
        dstd::fs::create_directories(in(dir, "a/file.txt/under").view());
    dftu_utils_test::expect_condition(over_file, dstd::Condition::Io);

    const auto file_target =
        dstd::fs::create_directory(in(dir, "a/file.txt").view());
    dftu_utils_test::expect_condition(file_target, dstd::Condition::Io);
}

TEST_CASE("remove takes a file, a link or an empty directory") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_remove");
    dir.create_file("a.txt", "x");
    dir.create_dir("emptydir");
    dir.create_file("full/b.txt", "x");

    CHECK(*dstd::fs::remove(in(dir, "a.txt").view()));
    CHECK_FALSE(dstd::fs::exists(in(dir, "a.txt").view()).value());
    CHECK_FALSE(*dstd::fs::remove(in(dir, "a.txt").view()));
    CHECK(*dstd::fs::remove(in(dir, "emptydir").view()));

    const auto busy = dstd::fs::remove(in(dir, "full").view());
    dftu_utils_test::expect_condition(busy, dstd::Condition::Io);
    CHECK(dstd::fs::exists(in(dir, "full/b.txt").view()).value());
}

TEST_CASE("rename") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_rename");
    dir.create_file("a.txt", "hello");

    REQUIRE(dstd::fs::rename(in(dir, "a.txt").view(), in(dir, "b.txt").view())
                .has_value());
    CHECK_FALSE(dstd::fs::exists(in(dir, "a.txt").view()).value());
    CHECK(read_text(in(dir, "b.txt")) == "hello");

    const auto missing =
        dstd::fs::rename(in(dir, "nope").view(), in(dir, "c.txt").view());
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);
}

TEST_CASE("rename_no_replace never replaces") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_rename_no_replace");
    dir.create_file("a.txt", "new");
    dir.create_file("b.txt", "old");

    auto refused = dstd::fs::rename_no_replace(in(dir, "a.txt").view(),
                                               in(dir, "b.txt").view());
    CHECK_FALSE(dftu_utils_test::ok(refused));
    CHECK(read_text(in(dir, "a.txt")) == "new");
    CHECK(read_text(in(dir, "b.txt")) == "old");

    auto moved = dstd::fs::rename_no_replace(in(dir, "a.txt").view(),
                                             in(dir, "c.txt").view());
    CHECK(dftu_utils_test::ok(moved));
    CHECK_FALSE(dstd::fs::exists(in(dir, "a.txt").view()).value());
    CHECK(read_text(in(dir, "c.txt")) == "new");

    auto missing = dstd::fs::rename_no_replace(in(dir, "nope").view(),
                                               in(dir, "d.txt").view());
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);
}

TEST_CASE("copy_file honours the mode") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_copy");
    dir.create_file("from.txt", "hello");
    dir.create_file("target.txt", "old");

    REQUIRE(copy_in(dir, "from.txt", "copy", dstd::fs::CopyMode::FailIfExists)
                .has_value());
    CHECK(read_text(in(dir, "copy")) == "hello");

    const auto twice =
        copy_in(dir, "from.txt", "copy", dstd::fs::CopyMode::FailIfExists);
    dftu_utils_test::expect_condition(twice, dstd::Condition::Io);
    CHECK(read_text(in(dir, "copy")) == "hello");

    REQUIRE(
        copy_in(dir, "from.txt", "target.txt", dstd::fs::CopyMode::Overwrite)
            .has_value());
    CHECK(read_text(in(dir, "target.txt")) == "hello");

    const auto from_missing =
        copy_in(dir, "nope", "other", dstd::fs::CopyMode::FailIfExists);
    dftu_utils_test::expect_condition(from_missing, dstd::Condition::NotFound);
}

TEST_CASE("walk honours SkipDir and Stop") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_walk_actions");
    dir.create_file("root/a.txt", "x");
    dir.create_file("root/sub/b.txt", "x");

    dstd::Vector<dstd::String> visited;
    const auto skipped = dstd::fs::walk(
        in(dir, "root").view(),
        [&](dstd::PathView path, dstd::fs::FileKind kind) {
            visited.emplace_back(path.str());
            const bool is_sub = kind == dstd::fs::FileKind::Directory &&
                                dstd::PathView(path).filename() == "sub";
            return is_sub ? dstd::fs::WalkAction::SkipDir
                          : dstd::fs::WalkAction::Continue;
        });
    REQUIRE(skipped.has_value());
    CHECK(*skipped == 3);
    CHECK(std::find(visited.begin(), visited.end(), dir.file("root/a.txt")) !=
          visited.end());
    CHECK(std::find(visited.begin(), visited.end(),
                    dir.file("root/sub/b.txt")) == visited.end());

    int visits = 0;
    const auto stopped = dstd::fs::walk(
        in(dir, "root").view(), [&](dstd::PathView, dstd::fs::FileKind) {
            ++visits;
            return visits == 2 ? dstd::fs::WalkAction::Stop
                               : dstd::fs::WalkAction::Continue;
        });
    REQUIRE(stopped.has_value());
    CHECK(*stopped == 2);
}

TEST_CASE("walk reports a file and refuses a missing root") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_walk_root");
    dir.create_file("a.txt", "x");

    dstd::Vector<dstd::fs::FileKind> kinds;
    const auto walked = dstd::fs::walk(
        in(dir, "a.txt").view(), [&](dstd::PathView, dstd::fs::FileKind kind) {
            kinds.push_back(kind);
            return dstd::fs::WalkAction::Continue;
        });
    REQUIRE(walked.has_value());
    CHECK(*walked == 1);
    REQUIRE(kinds.size() == 1);
    CHECK(kinds.front() == dstd::fs::FileKind::File);

    const auto missing = dstd::fs::walk(
        in(dir, "nope").view(), [](dstd::PathView, dstd::fs::FileKind) {
            return dstd::fs::WalkAction::Continue;
        });
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);
}

TEST_CASE("absolute and canonical") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_abs");
    dir.create_file("target.txt", "x");
    if (!dftu_utils_test::has_symlink(dstd::PathView("target.txt"),
                                      dir.file("link.txt")))
        return;

    const dstd::Path expected = dstd::fs::current_path().value() / "child";
    const auto relative_to_cwd = dstd::fs::absolute(dstd::PathView("child"));
    REQUIRE(relative_to_cwd.has_value());
    CHECK(relative_to_cwd->str() == expected.str());

    const auto absolute_path = dstd::fs::absolute(in(dir, "target.txt").view());
    REQUIRE(absolute_path.has_value());
    CHECK(absolute_path->str() == dir.file("target.txt"));

    const auto resolved = dstd::fs::canonical(in(dir, "link.txt").view());
    REQUIRE(resolved.has_value());
    CHECK(resolved->str() ==
          dstd::fs::canonical(dir.file("target.txt")).value().str());

    const auto dot = dstd::fs::canonical(in(dir, ".").view());
    REQUIRE(dot.has_value());
    CHECK(dot->str() == dstd::fs::canonical(dir.path()).value().str());

    const auto missing = dstd::fs::canonical(in(dir, "nope").view());
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);
}

TEST_CASE("space and temp_directory") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_space");

    const auto info = dstd::fs::space(in(dir, ".").view());
    REQUIRE(info.has_value());
    CHECK(info->capacity > 0);
    CHECK(info->free <= info->capacity);
    CHECK(info->available <= info->free);

    const dstd::Path temp = dstd::fs::temp_directory();
    CHECK_FALSE(temp.empty());
    CHECK(temp.view().is_absolute());
    CHECK(dstd::fs::exists(temp.view()).value());
    if (const auto given = common::Env::get("TMPDIR")) {
        CHECK(temp.str() == *given);
    }
}

TEST_CASE("copy_file refuses to copy a file onto itself") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_copy_self");
    dir.create_file("f", "hello");
    if (!dftu_utils_test::has_symlink(dir.file("f"), dir.file("sl"))) return;
    REQUIRE(::link(dir.file("f").c_str(), dir.file("hard").c_str()) == 0);

    const auto same = copy_in(dir, "f", "f", dstd::fs::CopyMode::Overwrite);
    dftu_utils_test::expect_condition(same, dstd::Condition::InvalidArgument);
    CHECK(read_text(in(dir, "f")) == "hello");

    const auto via_link =
        copy_in(dir, "f", "sl", dstd::fs::CopyMode::Overwrite);
    dftu_utils_test::expect_condition(via_link,
                                      dstd::Condition::InvalidArgument);
    CHECK(read_text(in(dir, "f")) == "hello");

    const auto via_hard =
        copy_in(dir, "hard", "f", dstd::fs::CopyMode::Overwrite);
    dftu_utils_test::expect_condition(via_hard,
                                      dstd::Condition::InvalidArgument);
    CHECK(read_text(in(dir, "f")) == "hello");
}

TEST_CASE("a failed copy leaves no target this call created") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_copy_cleanup");
    dir.create_dir("srcdir");
    const auto failed =
        copy_in(dir, "srcdir", "target", dstd::fs::CopyMode::FailIfExists);
    CHECK_FALSE(failed.has_value());
    CHECK(::access(dir.file("target").c_str(), F_OK) != 0);

    const auto failed_overwrite =
        copy_in(dir, "srcdir", "target2", dstd::fs::CopyMode::Overwrite);
    CHECK_FALSE(failed_overwrite.has_value());
    CHECK(::access(dir.file("target2").c_str(), F_OK) != 0);
}

#ifndef _WIN32
TEST_CASE("walk and remove_all hold one descriptor per level") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_deep");
    dstd::Path relative("root");
    for (int level = 0; level < 200; ++level) relative /= "d";
    REQUIRE(dstd::fs::create_directories(in(dir, relative.str()).view())
                .has_value());

    struct rlimit saved;
    if (::getrlimit(RLIMIT_NOFILE, &saved) != 0) return;
    struct rlimit lowered = saved;
    lowered.rlim_cur = 256;
    if (::setrlimit(RLIMIT_NOFILE, &lowered) != 0) return;

    const auto walked = dstd::fs::walk(
        in(dir, "root").view(), [](dstd::PathView, dstd::fs::FileKind) {
            return dstd::fs::WalkAction::Continue;
        });
    const auto removed = dstd::fs::remove_all(in(dir, "root").view());
    ::setrlimit(RLIMIT_NOFILE, &saved);

    REQUIRE(walked.has_value());
    CHECK(*walked == 201);
    REQUIRE(removed.has_value());
    CHECK(*removed == 201);
    CHECK(::access(dir.file("root").c_str(), F_OK) != 0);
}
#endif

TEST_CASE("is_directory and is_regular_file are false for a missing entry") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_kinds");
    dir.create_file("a.txt", "x");
    dir.create_dir("sub");
    if (!dftu_utils_test::has_symlink(dstd::PathView("sub"), dir.file("dlink")))
        return;
    if (!dftu_utils_test::has_symlink(dstd::PathView("a.txt"),
                                      dir.file("flink")))
        return;

    CHECK(dstd::fs::is_directory(in(dir, "sub").view()).value());
    CHECK_FALSE(dstd::fs::is_directory(in(dir, "a.txt").view()).value());
    CHECK(dstd::fs::is_directory(in(dir, "dlink").view()).value());
    CHECK_FALSE(dstd::fs::is_directory(in(dir, "nope").view()).value());
    CHECK_FALSE(dstd::fs::is_directory(in(dir, "a.txt/x").view()).value());

    CHECK(dstd::fs::is_regular_file(in(dir, "a.txt").view()).value());
    CHECK(dstd::fs::is_regular_file(in(dir, "flink").view()).value());
    CHECK_FALSE(dstd::fs::is_regular_file(in(dir, "sub").view()).value());
    CHECK_FALSE(dstd::fs::is_regular_file(in(dir, "nope").view()).value());

    if (!running_as_root()) {
        dir.create_dir("locked");
        dir.create_file("locked/inner", "x");
        REQUIRE(::chmod(dir.file("locked").c_str(), 0) == 0);
        const auto denied =
            dstd::fs::is_directory(in(dir, "locked/inner").view());
        ::chmod(dir.file("locked").c_str(), 0700);
        dftu_utils_test::expect_condition(denied, dstd::Condition::Io);
    }
}

TEST_CASE(
    "weakly_canonical resolves the existing prefix and appends the rest") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_weak");
    dir.create_dir("real");
    if (!dftu_utils_test::has_symlink(dstd::PathView("real"), dir.file("link")))
        return;
    const dstd::Path base = dstd::fs::canonical(dir.path()).value();

    const auto existing = dstd::fs::weakly_canonical(in(dir, "link").view());
    REQUIRE(existing.has_value());
    CHECK(existing->str() == (base / "real").str());

    const auto partial = dstd::fs::weakly_canonical(in(dir, "link/a/b").view());
    REQUIRE(partial.has_value());
    CHECK(partial->str() == (base / "real" / "a" / "b").str());

    const auto dotdot =
        dstd::fs::weakly_canonical(in(dir, "link/a/../b").view());
    REQUIRE(dotdot.has_value());
    CHECK(dotdot->str() == (base / "real" / "b").str());

    const auto trailing = dstd::fs::weakly_canonical(in(dir, "link/a/").view());
    REQUIRE(trailing.has_value());
    CHECK(trailing->str() == (base / "real" / "a").str());

    const auto relative =
        dstd::fs::weakly_canonical(dstd::PathView("no_such_dir/x"));
    REQUIRE(relative.has_value());
    CHECK(relative->str() ==
          (dstd::fs::canonical(".").value() / "no_such_dir" / "x").str());

    const auto empty = dstd::fs::weakly_canonical(dstd::PathView());
    REQUIRE(empty.has_value());
    CHECK(empty->empty());
}

TEST_CASE("read_file returns the whole file") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_read_file");
    dir.create_file("a.txt", "hello\nworld\n");
    dir.create_file("empty.txt", "");
    dstd::String big(200000, 'x');
    dir.create_file("big.txt", big);

    const auto text = dstd::fs::read_file(in(dir, "a.txt").view());
    REQUIRE(text.has_value());
    CHECK(*text == "hello\nworld\n");

    const auto empty = dstd::fs::read_file(in(dir, "empty.txt").view());
    REQUIRE(empty.has_value());
    CHECK(empty->empty());

    const auto large = dstd::fs::read_file(in(dir, "big.txt").view());
    REQUIRE(large.has_value());
    CHECK(large->size() == big.size());

    const auto missing = dstd::fs::read_file(in(dir, "nope").view());
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);

    const auto directory = dstd::fs::read_file(in(dir, ".").view());
    CHECK_FALSE(directory.has_value());
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("interrupted and short calls of fs lose no byte") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_cut");
    dstd::String text;
    while (text.size() < 400000) dstd::fmt_append<"{};">(text, text.size());
    {
        dftu_utils_test::CutWrites cut;
        CHECK(dstd::fs::write_file(in(dir, "from"), text).has_value());
        CHECK(dstd::fs::append_file(in(dir, "from"), text).has_value());
        CHECK(copy_in(dir, "from", "to", dstd::fs::CopyMode::FailIfExists)
                  .has_value());
        CHECK(copy_in(dir, "from", "to", dstd::fs::CopyMode::Overwrite)
                  .has_value());
        CHECK(cut.end() >= SHORT_WRITES);
    }
    CHECK((read_text(in(dir, "from")) == text + text));
    CHECK((read_text(in(dir, "to")) == text + text));
}

#ifndef _WIN32  // nothing interrupts an open or a close there
TEST_CASE("an interrupted open or close of fs is no error") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_eintr");
    dir.create_file("from", "hello");
    using Mode = dstd::fs::CopyMode;
    const dstd::Function<bool()> calls[] = {
        [&] { return dstd::fs::write_file(in(dir, "a"), "x").has_value(); },
        [&] { return dstd::fs::append_file(in(dir, "a"), "y").has_value(); },
        [&] { return copy_in(dir, "from", "b", Mode::Overwrite).has_value(); },
        [&] {
            return copy_in(dir, "from", "c", Mode::FailIfExists).has_value();
        },
        [&] {
            const auto text = dstd::fs::read_file(in(dir, "from"));
            return text && *text == "hello";
        },
    };
    for (std::size_t i = 0; i < std::size(calls); ++i) {
        CAPTURE(i);
        {
            PlannedFault open(FileCall::Open, FileFault::Interrupted);
            PlannedFault close(FileCall::Close, FileFault::Interrupted);
            CHECK(calls[i]());
            CHECK(open.was_taken());
            // read_file closes a file that it only read.
            CHECK(close.was_taken() == (i != 4));
        }
        dstd::fs::remove(in(dir, "c")).discard();
    }
    // The second open of a copy is the one of its target.
    PlannedFault open(FileCall::Open, FileFault::Interrupted, 1);
    CHECK(copy_in(dir, "from", "b", Mode::Overwrite).has_value());
    CHECK(open.was_taken());
    CHECK(read_text(in(dir, "a")) == "xy");
    CHECK(read_text(in(dir, "b")) == "hello");
}
#endif

TEST_CASE("fs reports a write of no byte and a failed write or close") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_faults");
    dir.create_file("from", "hello");
    struct Case {
        FileCall call;
        FileFault fault;
    };
    for (const Case& c : {Case{FileCall::Write, FileFault::Zero},
                          Case{FileCall::Write, FileFault::Failed},
                          Case{FileCall::Close, FileFault::Failed}}) {
        CAPTURE(static_cast<int>(c.call));
        CAPTURE(static_cast<int>(c.fault));
        const auto check = [&](dstd::StringView name, const auto& call) {
            PlannedFault fault(c.call, c.fault);
            const dstd::Expected<void, dstd::Error> done = call();
            CHECK(fault.was_taken());
            REQUIRE_FALSE(done.has_value());
            CHECK(done.error().is(dstd::Condition::Io));
            CHECK(contains(done.error().message(), in(dir, name).str()));
        };
        check("text",
              [&] { return dstd::fs::write_file(in(dir, "text"), "x"); });
#ifndef _WIN32  // the system itself writes a copy there
        check("copy", [&] {
            return copy_in(dir, "from", "copy", dstd::fs::CopyMode::Overwrite);
        });
        CHECK_FALSE(dstd::fs::exists(in(dir, "copy")).value());
#endif
    }
}
#endif

TEST_CASE("a failed write_file is an error and the next one is whole") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_write_full");
    const dstd::Path path = in(dir, "text");
    const dstd::String text(10000, 'x');
    {
        const dftu_utils_test::SmallFiles guard(4096);
        const auto wrote = dstd::fs::write_file(path, text);
        REQUIRE_FALSE(wrote.has_value());
        CHECK(contains(wrote.error().message(), path.str()));
    }
    REQUIRE(dstd::fs::write_file(path, text).has_value());
    CHECK((read_text(path) == text));
}

TEST_CASE("absolute only joins the current directory") {
    char cwd[4096];
    REQUIRE(::getcwd(cwd, sizeof cwd) != nullptr);
    const dstd::Path base(cwd);

    const auto dotted = dstd::fs::absolute(dstd::PathView("a/../b"));
    REQUIRE(dotted.has_value());
    CHECK(dotted->str() == (base / "a/../b").str());

    const auto trailing = dstd::fs::absolute(dstd::PathView("x/"));
    REQUIRE(trailing.has_value());
    CHECK(trailing->str() == (base / "x/").str());

    const dstd::Path rooted = dstd::PathView(base.view().root()) / "p/./q/../r";
    const auto kept = dstd::fs::absolute(rooted);
    REQUIRE(kept.has_value());
    CHECK(kept->str() == rooted.str());
}

TEST_CASE("canonical gives the name of a file that is replaced meanwhile") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_canonical_race");
    dir.create_file("a.txt", "x");
    const auto want = dstd::fs::canonical(in(dir, "a.txt").view());
    REQUIRE(want.has_value());
    std::atomic<bool> is_done{false};
    int refused = 0;
    dstd::Thread writer([&] {
        for (int i = 0; i < 2000; ++i) {
            const bool is_moved =
                dstd::fs::write_file(in(dir, "new"), "y").has_value() &&
                dstd::fs::rename(in(dir, "new"), in(dir, "a.txt")).has_value();
            refused += !is_moved;
        }
        is_done.store(true);
    });
    dstd::String wrong;
    while (!is_done.load()) {
        const auto got = dstd::fs::canonical(in(dir, "a.txt").view());
        // Windows can have no file of that name while it replaces it.
        if (!got && !got.error().is(dstd::Condition::NotFound))
            wrong = got.error().message();
        if (got && got->str() != want->str()) wrong = got->str();
    }
    writer.join();
    CHECK(refused == 0);
    CHECK(wrong == "");
}

#ifndef _WIN32
TEST_CASE("weakly_canonical ends when the current directory is gone") {
    const pid_t child = ::fork();
    REQUIRE(child >= 0);
    if (child == 0) {
        char templ[] = "/tmp/dstd_fs_gone_XXXXXX";
        if (::mkdtemp(templ) == nullptr) ::_exit(2);
        if (::chdir(templ) != 0) ::_exit(3);
        if (::rmdir(templ) != 0) ::_exit(4);
        const auto result = dstd::fs::weakly_canonical(dstd::PathView("x/y"));
        ::_exit(result.has_value() ? 5 : 0);
    }
    int status = 0;
    bool done = false;
    for (int waited = 0; waited < 600; ++waited) {
        if (::waitpid(child, &status, WNOHANG) == child) {
            done = true;
            break;
        }
        ::usleep(100000);
    }
    if (!done) {
        ::kill(child, SIGKILL);
        ::waitpid(child, &status, 0);
    }
    REQUIRE(done);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
}
#endif

TEST_CASE("set_permissions replaces the mode bits it is given") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_permissions");
    dir.create_file("a.txt", "x");
    const dstd::Path file = in(dir, "a.txt");

    REQUIRE(dstd::fs::set_permissions(file.view(), 0600).has_value());
    const auto first = dstd::fs::stat(file.view());
    REQUIRE(first.has_value());
    CHECK((first->mode & KEPT_MODE) == (0600 & KEPT_MODE));

    REQUIRE(dstd::fs::set_permissions(file.view(), 0755).has_value());
    const auto second = dstd::fs::stat(file.view());
    REQUIRE(second.has_value());
    CHECK((second->mode & KEPT_MODE) == (0755 & KEPT_MODE));

    REQUIRE(dstd::fs::set_permissions(file.view(), 0444).has_value());
    const auto third = dstd::fs::stat(file.view());
    REQUIRE(dstd::fs::set_permissions(file.view(), 0600).has_value());
    REQUIRE(third.has_value());
    CHECK((third->mode & KEPT_MODE) == (0444 & KEPT_MODE));

    if (!running_as_root()) {
        REQUIRE(dstd::fs::set_permissions(file.view(), 0).has_value());
        const auto denied = dstd::fs::read_file(file.view());
        REQUIRE(dstd::fs::set_permissions(file.view(), 0600).has_value());
        dftu_utils_test::expect_condition(denied, dstd::Condition::Io);
    }

    const auto missing =
        dstd::fs::set_permissions(in(dir, "nope").view(), 0600);
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);

    const auto too_wide = dstd::fs::set_permissions(file.view(), 0100000);
    dftu_utils_test::expect_condition(too_wide,
                                      dstd::Condition::InvalidArgument);
}

TEST_CASE("resize_file truncates and extends a file") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_resize");
    dir.create_file("a.txt", "hello");
    const dstd::Path file = in(dir, "a.txt");

    REQUIRE(dstd::fs::resize_file(file.view(), 2).has_value());
    CHECK(dstd::fs::file_size(file.view()).value() == 2);
    CHECK(read_text(file) == "he");

    REQUIRE(dstd::fs::resize_file(file.view(), 6).has_value());
    CHECK(dstd::fs::file_size(file.view()).value() == 6);
    CHECK(read_text(file) == dstd::String("he\0\0\0\0", 6));

    REQUIRE(dstd::fs::resize_file(file.view(), 0).has_value());
    CHECK(read_text(file).empty());

    const auto missing = dstd::fs::resize_file(in(dir, "nope").view(), 1);
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);

    const auto directory = dstd::fs::resize_file(in(dir, ".").view(), 1);
    dftu_utils_test::expect_condition(directory, dstd::Condition::Io);
}

TEST_CASE("current_path names the working directory") {
    char cwd[4096];
    REQUIRE(::getcwd(cwd, sizeof cwd) != nullptr);
    const dstd::Path base(cwd);

    const auto current = dstd::fs::current_path();
    REQUIRE(current.has_value());
    CHECK(current->str() == base.str());
    CHECK(current->view().is_absolute());
    CHECK(dstd::fs::is_directory(current->view()).value());

    dftu_utils_test::ScopedTestDir dir("dstd_fs_current_path");
    const auto resolved = dstd::fs::canonical(in(dir, ".").view());
    REQUIRE(resolved.has_value());
    REQUIRE(::chdir(resolved->c_str()) == 0);
    const auto moved = dstd::fs::current_path();
    REQUIRE(::chdir(base.c_str()) == 0);
    REQUIRE(moved.has_value());
    CHECK(moved->str() == resolved->str());
}

TEST_CASE("set_mtime_ns sets the time that mtime_ns reports") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_mtime");
    dir.create_file("a.txt", "x");
    const dstd::Path file = in(dir, "a.txt");
    dir.create_dir("sub");

    struct stat before;
    REQUIRE(::stat(file.c_str(), &before) == 0);
    const std::uint64_t target =
        dstd::fs::mtime_ns(file.view()).value() + 90 * 1000000000ULL;
    REQUIRE(dstd::fs::set_mtime_ns(file.view(), target).has_value());
    CHECK(dstd::fs::mtime_ns(file.view()).value() == target);
    struct stat after;
    REQUIRE(::stat(file.c_str(), &after) == 0);
    CHECK(after.st_atime == before.st_atime);

    constexpr std::uint64_t EARLY = 123456789 / MTIME_STEP_NS * MTIME_STEP_NS;
    REQUIRE(dstd::fs::set_mtime_ns(in(dir, "sub").view(), EARLY).has_value());
    CHECK(dstd::fs::mtime_ns(in(dir, "sub").view()).value() == EARLY);

    const auto missing = dstd::fs::set_mtime_ns(in(dir, "nope").view(), target);
    dftu_utils_test::expect_condition(missing, dstd::Condition::NotFound);
}

TEST_CASE("create_symlink makes a link to a target that need not exist") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_symlink");
    dir.create_file("a.txt", "x");
    const dstd::Path link = in(dir, "link");

    if (!dftu_utils_test::has_symlink(dstd::PathView("a.txt"), link)) return;
    const auto info = dstd::fs::lstat(link.view());
    REQUIRE(info.has_value());
    CHECK(info->kind == dstd::fs::FileKind::Symlink);
    CHECK(dstd::fs::file_size(link.view()).value() == 1);
    CHECK(dstd::internal::read_symlink(link.view()).value().target == "a.txt");

    if (!dftu_utils_test::has_symlink(dstd::PathView("nope"),
                                      in(dir, "dangling")))
        return;
    CHECK_FALSE(dstd::fs::exists(in(dir, "dangling").view()).value());
    const auto dangling = dstd::fs::lstat(in(dir, "dangling").view());
    REQUIRE(dangling.has_value());
    CHECK(dangling->kind == dstd::fs::FileKind::Symlink);

    REQUIRE(
        dstd::fs::create_symlink(in(dir, ".").view(), in(dir, "dirlink").view())
            .has_value());
    CHECK(dstd::fs::is_directory(in(dir, "dirlink").view()).value());

    const auto again =
        dstd::fs::create_symlink(dstd::PathView("a.txt"), link.view());
    dftu_utils_test::expect_condition(again, dstd::Condition::Io);
}

#ifndef _WIN32
TEST_CASE("a temporary directory needs no right to list its parent") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_temp_parent");
    dir.create_dir("parent");
    const dstd::Path parent = in(dir, "parent");
    REQUIRE(::chmod(parent.c_str(), 0300) == 0);
    {
        const auto made = dstd::TempDir::create("t-", parent);
        REQUIRE(made.has_value());
        CHECK((dstd::fs::stat(made->path())->mode & 07777) == 0700);
    }
    REQUIRE(::chmod(parent.c_str(), 0700) == 0);
}

TEST_CASE("copy_tree keeps file and directory modes") {
    dftu_utils_test::ScopedTestDir dir("dstd_fs_copy_modes");
    dir.create_dir("src");
    dir.create_dir("src/private");
    dir.create_file("src/secret.txt", "s");
    dir.create_file("src/private/inner.txt", "i");
    REQUIRE(::chmod(dir.file("src/secret.txt").c_str(), 0600) == 0);
    REQUIRE(::chmod(dir.file("src/private").c_str(), 0700) == 0);
    REQUIRE(::chmod(dir.file("src/private/inner.txt").c_str(), 0640) == 0);

    REQUIRE(copy_tree_in(dir, "src", "dst", dstd::fs::CopyMode::FailIfExists)
                .has_value());
    const auto mode_of = [&](dstd::StringView name) {
        return dstd::fs::stat(in(dir, name).view())->mode & 07777;
    };
    CHECK(mode_of("dst/secret.txt") == 0600);
    CHECK(mode_of("dst/private") == 0700);
    CHECK(mode_of("dst/private/inner.txt") == 0640);
}
#endif

TEST_CASE("match_name") {
    using dstd::fs::match_name;
    CHECK(match_name("*.gz", "a.pfw.gz"));
    CHECK_FALSE(match_name("*.gz", "a.pfw"));
    CHECK_FALSE(match_name("*.gz", "gz"));
    CHECK(match_name("*.gz", ".gz"));
    CHECK(match_name("*", ""));
    CHECK(match_name("", ""));
    CHECK_FALSE(match_name("", "a"));
    CHECK_FALSE(match_name("?", ""));
    CHECK(match_name("?", "a"));
    CHECK(match_name("a?c", "abc"));
    CHECK_FALSE(match_name("a?c", "ac"));
    CHECK(match_name(".dftindex*", ".dftindex"));
    CHECK(match_name(".dftindex*", ".dftindex-cache"));
    CHECK_FALSE(match_name(".dftindex*", "x.dftindex"));
    CHECK(match_name("split", "split"));
    CHECK_FALSE(match_name("split", "splits"));
    CHECK(match_name("a*b*c", "aXbYbZc"));
    CHECK_FALSE(match_name("a*b*c", "aXbYbZ"));
    CHECK(match_name("**", "abc"));
    CHECK_FALSE(match_name("*", "a/b"));
    CHECK_FALSE(match_name("a?b", "a/b"));
    CHECK(match_name("a/b", "a/b"));
    CHECK(match_name("*/b", "/b"));
}

TEST_CASE("glob_match_name classes") {
    using dstd::fs::glob_match_name;
    CHECK(glob_match_name("[abc]", "a"));
    CHECK(glob_match_name("[abc]", "c"));
    CHECK_FALSE(glob_match_name("[abc]", "d"));
    CHECK_FALSE(glob_match_name("[abc]", ""));
    CHECK_FALSE(glob_match_name("[abc]", "ab"));
    CHECK(glob_match_name("t[0-9].gz", "t7.gz"));
    CHECK_FALSE(glob_match_name("t[0-9].gz", "tx.gz"));
    CHECK(glob_match_name("[a-cx-z]", "y"));
    CHECK_FALSE(glob_match_name("[a-cx-z]", "m"));
    CHECK(glob_match_name("[!a-c]", "d"));
    CHECK_FALSE(glob_match_name("[!a-c]", "b"));
    CHECK(glob_match_name("[^a-c]", "d"));
    CHECK_FALSE(glob_match_name("[^a-c]", "b"));
    // A ']' first in the class, and a '-' first or last, are literal.
    CHECK(glob_match_name("[]a]", "]"));
    CHECK(glob_match_name("[]a]", "a"));
    CHECK(glob_match_name("[!]a]", "b"));
    CHECK_FALSE(glob_match_name("[!]a]", "]"));
    CHECK(glob_match_name("[-a]", "-"));
    CHECK(glob_match_name("[a-]", "-"));
    CHECK_FALSE(glob_match_name("[a-]", "b"));
    // An unterminated class is the text '['.
    CHECK(glob_match_name("[abc", "[abc"));
    CHECK_FALSE(glob_match_name("[abc", "a"));
    CHECK(glob_match_name("a[", "a["));
    // The pattern ends at the view, not at the text behind it.
    CHECK_FALSE(glob_match_name(dstd::StringView("a?", 1), "ab"));
    CHECK(glob_match_name("[]", "[]"));
    // A class is one character, so it never matches '/'.
    CHECK_FALSE(glob_match_name("a[!x]b", "a/b"));
    // Wildcards mix with classes and star runs.
    CHECK(glob_match_name("*[0-9]?.gz", "run3x.gz"));
    CHECK(glob_match_name("**.gz", "a.gz"));
    CHECK(glob_match_name("*", ".hidden"));
    CHECK(glob_match_name("?*", ".hidden"));
    // No escaping: a backslash is itself.
    CHECK(glob_match_name("a\\*", "a\\xyz"));
    CHECK_FALSE(glob_match_name("a\\*", "a*"));
    CHECK(glob_match_name("a\\*", "a\\*"));
}

TEST_CASE("sync_directory takes a folder and keeps the cause of an error") {
    dftu_utils_test::ScopedTestDir dir("fs_sync_directory");
    CHECK(dstd::fs::sync_directory(dir.path()).has_value());
    const auto none = dstd::fs::sync_directory(in(dir, "none"));
    REQUIRE(!none.has_value());
    CHECK(none.error().is(dstd::Condition::NotFound));
}

TEST_CASE("has_glob_chars") {
    using dstd::fs::has_glob_chars;
    CHECK(has_glob_chars("a/*.gz"));
    CHECK(has_glob_chars("a?"));
    CHECK(has_glob_chars("a/[x]"));
    CHECK(has_glob_chars("**"));
    CHECK_FALSE(has_glob_chars("a/b.gz"));
    CHECK_FALSE(has_glob_chars(""));
    CHECK_FALSE(has_glob_chars("a\\b"));
}
