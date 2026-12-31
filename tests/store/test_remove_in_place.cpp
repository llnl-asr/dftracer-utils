// SPDX-License-Identifier: MIT
// Removals of a root at its path, the way of a system that renames no
// directory in use. Every system runs them, since a probe turns the way on.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/open_dirs.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/removal_mark.h>
#include <dftracer/utils/store/snapshot.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/store/transaction.h>
#include <doctest/doctest.h>
#include <store/fence_process.h>
#include <sys/stat.h>
#include <testing_utilities.h>
#include <unix_process.h>

#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::store;
using dftu_fence_test::condition_of;
using dftu_fence_test::Helper;
using dftu_fence_test::value_of;

#if DFTRACER_UTILS_TEST_PROBES

namespace {

constexpr int NOT_FOUND = static_cast<int>(dstd::Condition::NotFound);

/// Every removal of this process deletes at the path while this lives.
struct InPlace {
    InPlace() { dstd::detail::refuse_open_dir_moves(true); }
    ~InPlace() { dstd::detail::refuse_open_dir_moves(false); }
    InPlace(const InPlace&) = delete;
    InPlace& operator=(const InPlace&) = delete;
};

/// A store process that removes at the path too, also in its first open.
struct Process : Helper {
    explicit Process(dstd::PathView dir)
        : Helper(dstd::Path(dstd::fmt<"{}.start">(dir.str()))) {
        ok("inplace 1");
        ok(dstd::fmt<"open {}">(dir.str()));
    }
};

bool exists(const dstd::Path& path) {
    const auto found = dstd::fs::exists(path);
    REQUIRE(found.has_value());
    return *found;
}

bool is_marked(const dstd::Path& root) {
    return exists(root / store::detail::REMOVAL_MARK);
}

dstd::Expected<void, dstd::Error> open_view(const dstd::Path& root) {
    auto view = engine::Snapshot::open(root);
    if (!view) return dstd::Unexpected<dstd::Error>(view.error());
    return {};
}

/// Leaves the root `root` as a process that ended at `point` of its removal
/// leaves it.
void crash_at(dstd::StringView point, const dstd::Path& root,
              const dstd::Path& other) {
    Process remover(other);
    REQUIRE(remover.call(dstd::fmt<"pause {} removeroot {}">(
                point, root.str())) == "PAUSED");
    remover.send("crash");
}

}  // namespace

TEST_SUITE("store remove in place") {
    TEST_CASE("a root in use goes and its path is free for a new one") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_live");
        const dstd::Path dir = root.file("store");
        Process writer(dir);
        writer.ok("put raw /a k old");
        writer.ok("flush");
        auto old = Store::open(dir);
        REQUIRE(old.has_value());
        auto view = old->snapshot();
        REQUIRE(view.has_value());

        auto removed = internal::remove_root(dir);
        REQUIRE_MESSAGE(removed.has_value(), removed.error().format());
        CHECK(*removed);
        CHECK_FALSE(exists(dir));
        CHECK(condition_of(writer.call("put raw /a k late")) == NOT_FOUND);
        CHECK(condition_of(writer.call("get raw /a k")) == NOT_FOUND);

        Process next(dir);
        CHECK(value_of(next, "raw", "/a", "k") == "-");
        next.ok("put raw /a k new");
        next.ok("close");
        CHECK(value_of(next, "raw", "/a", "k") == "new");
        CHECK_FALSE(is_marked(dir));
        CHECK(condition_of(writer.call("put raw /a k late")) == NOT_FOUND);
    }

    TEST_CASE("a root that is being removed is gone for every reader") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_reader");
        const dstd::Path dir = root.file("store");
        Process reader(dir);
        reader.ok("put raw /a k v");
        reader.ok("close");
        CHECK(value_of(reader, "raw", "/a", "k") == "v");
        for (const dstd::StringView point :
             {"retiremoved", "deleteread", "deletecleared"}) {
            CAPTURE(point);
            Process remover(root.file("other"));
            reader.ok(dstd::fmt<"open {}">(dir.str()));
            REQUIRE(remover.call(dstd::fmt<"pause {} removeroot {}">(
                        point, dir.str())) == "PAUSED");
            const auto seen = open_view(dir);
            REQUIRE_FALSE(seen.has_value());
            CHECK(seen.error().is(dstd::Condition::NotFound));
            CHECK(condition_of(reader.call("get raw /a k")) == NOT_FOUND);
            CHECK(remover.call("GO") == "OK removed");
            CHECK_FALSE(exists(dir));
        }
    }

    TEST_CASE("an open ends the removal of a process that ended") {
        const InPlace mode;
        for (const dstd::StringView point :
             {"retiremoved", "deleteread", "deletecleared"}) {
            CAPTURE(point);
            dftu_utils_test::ScopedTestDir root("in_place_crash_open");
            const dstd::Path dir = root.file("store");
            Process old(dir);
            old.ok("put raw /a k v");
            old.ok("close");
            crash_at(point, dir, root.file("other"));
            REQUIRE(is_marked(dir));
            CHECK_FALSE(open_view(dir).has_value());
            CHECK(condition_of(old.call("put raw /a k late")) == NOT_FOUND);
            CHECK(condition_of(old.call("get raw /a k")) == NOT_FOUND);

            Process next(dir);
            CHECK(value_of(next, "raw", "/a", "k") == "-");
            next.ok("put raw /a k new");
            next.ok("close");
            CHECK_FALSE(is_marked(dir));
            CHECK(open_view(dir).has_value());
        }
    }

    TEST_CASE("a writer is refused after a removal that left an empty folder") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_crash_empty");
        const dstd::Path dir = root.file("store");
        Process first(dir);
        first.ok("put raw /a k v");
        Process second(dir);
        second.ok("put raw /b k v");
        crash_at("deleteunmarked", dir, root.file("other"));
        REQUIRE(exists(dir));
        REQUIRE_FALSE(is_marked(dir));
        CHECK(condition_of(first.call("put raw /a k late")) == NOT_FOUND);
        Process next(dir);
        next.ok("put raw /a k new");
        next.ok("close");
        // This one first looks when a new store is in the folder.
        CHECK(condition_of(second.call("put raw /b k late")) == NOT_FOUND);
        CHECK(value_of(next, "raw", "/a", "k") == "new");
        CHECK(value_of(next, "raw", "/b", "k") == "-");
    }

    TEST_CASE("a store below a root that was being removed outlives it") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_crash_parent");
        const dstd::Path dir = root.file("store");
        const dstd::Path inner = dir / dstd::StringView("deep/inner");
        {
            Process old(dir);
            old.ok("put raw /a k v");
            old.ok("close");
        }
        crash_at("retiremoved", dir, root.file("other"));
        REQUIRE(is_marked(dir));
        Process below(inner);
        below.ok("put raw /a k v");
        below.ok("close");
        CHECK_FALSE(is_marked(dir));
        Process above(dir);
        CHECK(value_of(above, "raw", "/a", "k") == "-");
        CHECK(value_of(below, "raw", "/a", "k") == "v");
    }

    TEST_CASE("a store refuses rows once its parent is being removed") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_parent_live");
        const dstd::Path dir = root.file("store");
        const dstd::Path inner = dir / dstd::StringView("inner");
        {
            Process old(dir);
            old.ok("put raw /a k v");
            old.ok("close");
        }
        Process below(inner);
        below.ok("put raw /a k old");
        const auto kept = [&inner] {
            // The kept state must hold nothing of the pool of its opener.
            const auto pool = memory::detail::Manager::get().root().child(
                "opener", memory::PoolKind::Scratch);
            const memory::detail::Scope in_pool(*pool);
            return Store::open(inner);
        }();
        REQUIRE(kept.has_value());
        CHECK(kept->is_current());
        crash_at("retiremoved", dir, root.file("other"));
        REQUIRE(is_marked(dir));
        CHECK_FALSE(kept->is_current());
        CHECK(condition_of(below.call("put raw /a k late")) == NOT_FOUND);
        // The same process opens a new store, which the removal then leaves.
        below.ok(dstd::fmt<"open {}">(inner.str()));
        below.ok("put raw /a k new");
        below.ok("close");
        CHECK_FALSE(is_marked(dir));
        Process above(dir);
        CHECK(value_of(below, "raw", "/a", "k") == "new");
    }

    TEST_CASE("a file with the name of the mark removes nothing") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_foreign_mark");
        const dstd::Path work = root.file("work");
        REQUIRE(dstd::fs::create_directories(work).has_value());
        const dstd::Path mark = work / store::detail::REMOVAL_MARK;
        const dstd::Path mine = work / dstd::StringView("mine.txt");
        REQUIRE(dstd::fs::write_file(mine, "keep").has_value());
        for (const dstd::StringView text :
             {"", "todo\n", "dftracer-utils: a removal of"}) {
            CAPTURE(text);
            REQUIRE(dstd::fs::write_file(mark, text).has_value());
            const dstd::Path dir = work / dstd::StringView("store");
            Process below(dir);
            below.ok("put raw /a k v");
            below.ok("close");
            CHECK(exists(mine));
            CHECK(exists(mark));
            Process at(work);
            at.ok("put raw /a k v");
            at.ok("close");
            CHECK(value_of(at, "raw", "/a", "k") == "v");
            CHECK(exists(mine));
        }
        REQUIRE(internal::remove_root(work).has_value());
        CHECK_FALSE(exists(work));
    }

    TEST_CASE("a removal writes into no file outside its root") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_linked_mark");
        const dstd::Path outside = root.file("outside");
        REQUIRE(dstd::fs::write_file(outside, "keep").has_value());
        for (const bool is_hard : {true, false}) {
            CAPTURE(is_hard);
            const dstd::Path dir = root.file("store");
            {
                Process old(dir);
                old.ok("put raw /a k v");
                old.ok("close");
            }
            const dstd::Path mark = dir / store::detail::REMOVAL_MARK;
            if (is_hard) {
                REQUIRE(::link(outside.c_str(), mark.c_str()) == 0);
            } else if (!dftu_utils_test::has_symlink(outside, mark)) {
                return;
            }
            CHECK(internal::remove_root(dir).has_value());
            CHECK_FALSE(exists(dir));
            const auto kept = dstd::fs::read_file(outside);
            REQUIRE(kept.has_value());
            CHECK(*kept == "keep");
        }
    }

    TEST_CASE("a plain folder with a file named as the mark goes too") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_mark_below");
        const dstd::Path dir = root.file("store");
        {
            Process old(dir);
            old.ok("put raw /a k v");
            old.ok("close");
        }
        const dstd::Path plain = dir / dstd::StringView("plain");
        REQUIRE(dstd::fs::create_directories(plain).has_value());
        REQUIRE(
            dstd::fs::write_file(plain / store::detail::REMOVAL_MARK, "mine")
                .has_value());
        CHECK(internal::remove_root(dir).has_value());
        CHECK_FALSE(exists(dir));
    }

    TEST_CASE("a mark that cannot be read stops the writes and opens below") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_mark_hidden");
        const dstd::Path dir = root.file("store");
        const dstd::Path inner = dir / dstd::StringView("inner");
        {
            Process old(dir);
            old.ok("put raw /a k v");
            old.ok("close");
        }
        Process below(inner);
        below.ok("put raw /a k old");
        const auto cached = Store::open(inner);
        REQUIRE(cached.has_value());
        crash_at("retiremoved", dir, root.file("other"));
        const dstd::Path mark = dir / store::detail::REMOVAL_MARK;
        REQUIRE(::chmod(mark.c_str(), 0) == 0);
        if (dstd::File::open(mark, {})) return;  // root reads each file
        CHECK_FALSE(Store::open(inner).has_value());
        CHECK_FALSE(below.call("put raw /a k late").starts_with("OK"));
        CHECK_FALSE(Store::open(dir).has_value());
        CHECK_FALSE(Store::open(inner / dstd::StringView("new")).has_value());
        REQUIRE(::chmod(mark.c_str(), 0600) == 0);
        CHECK(internal::remove_root(dir).has_value());
        CHECK_FALSE(exists(dir));
    }

    TEST_CASE("an adopt takes no rows out of a root that was being removed") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_adopt_below");
        const dstd::Path dir = root.file("store");
        const dstd::Path inner = dir / dstd::StringView("inner");
        for (const dstd::Path& each : {dir, inner}) {
            Process old(each);
            old.ok("put raw /a k v");
            old.ok("close");
        }
        const dstd::Path target = root.file("target");
        crash_at("retiremoved", dir, root.file("other"));
        REQUIRE(is_marked(dir));
        CHECK_FALSE(Store::adopt(inner, target).has_value());
        // Nothing of it is left either that blocks an install there, also after
        // another try.
        CHECK_FALSE(exists(dir));
        CHECK_FALSE(Store::adopt(inner, target).has_value());
        CHECK_FALSE(exists(dir));
        Process at(target);
        CHECK(value_of(at, "raw", "/a", "k") == "-");
    }

    TEST_CASE("an install goes below a root that was being removed") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_install_below");
        const dstd::Path dir = root.file("store");
        const dstd::Path inner = dir / dstd::StringView("inner");
        const dstd::Path built = root.file("built");
        for (const auto& [path, value] :
             {dstd::make_pair(dir, "old"), dstd::make_pair(built, "new")}) {
            Process maker(path);
            maker.ok(dstd::fmt<"put raw /a k {}">(value));
            maker.ok("close");
        }
        crash_at("retiremoved", dir, root.file("other"));
        REQUIRE(is_marked(dir));
        const auto won = internal::install_dir(built, inner);
        REQUIRE_MESSAGE(won.has_value(), won.error().format());
        CHECK(*won);
        Process above(dir);
        CHECK(value_of(above, "raw", "/a", "k") == "-");
        Process below(inner);
        CHECK(value_of(below, "raw", "/a", "k") == "new");
    }

    TEST_CASE("a folder that cannot go gets its mark back") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_mark_again");
        const dstd::Path up = root.file("up");
        const dstd::Path dir = up / dstd::StringView("store");
        {
            Process old(dir);
            old.ok("put raw /a k v");
            old.ok("close");
        }
        Process remover(root.file("other"));
        REQUIRE(remover.call(dstd::fmt<"pause deleteunmarked removeroot {}">(
                    dir.str())) == "PAUSED");
        REQUIRE(::chmod(up.c_str(), 0500) == 0);
        const auto answer = remover.call("GO");
        REQUIRE(::chmod(up.c_str(), 0700) == 0);
        if (exists(dir)) {
            CHECK(answer != "OK removed");
            CHECK(is_marked(dir));
        }
        Process next(dir);
        CHECK(value_of(next, "raw", "/a", "k") == "-");
    }

    TEST_CASE("a mark that cannot be read is not made again") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_mark_unread");
        auto dir = dstd::Dir::open(root.path());
        REQUIRE(dir.has_value());
        REQUIRE(store::detail::make_removal_mark(*dir).has_value());
        const dstd::Path mark = root.path() / store::detail::REMOVAL_MARK;
        REQUIRE(::chmod(mark.c_str(), 0) == 0);
        if (dstd::File::open(mark, {})) return;  // root reads each file
        CHECK_FALSE(store::detail::make_removal_mark(*dir).has_value());
        CHECK_FALSE(store::detail::RemovalWatch(*dir).is_removed().has_value());
        REQUIRE(::chmod(mark.c_str(), 0600) == 0);
        CHECK(store::detail::has_removal_mark(*dir).value_or(false));
    }

    TEST_CASE("a mark that cannot be written again stays") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_mark_stays");
        auto dir = dstd::Dir::open(root.path());
        REQUIRE(dir.has_value());
        REQUIRE(store::detail::make_removal_mark(*dir).has_value());
        const dstd::Path mark = root.path() / store::detail::REMOVAL_MARK;
        REQUIRE(::chmod(mark.c_str(), 0400) == 0);
        CHECK(store::detail::make_removal_mark(*dir).has_value());
        CHECK(is_marked(root.path()));
    }

    TEST_CASE("an install takes the place of an empty folder") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_install_empty");
        const dstd::Path dir = root.file("store");
        const dstd::Path built = root.file("built");
        Process maker(built);
        maker.ok("put raw /a k new");
        maker.ok("close");
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        const auto won = internal::install_dir(built, dir);
        REQUIRE(won.has_value());
        CHECK(*won);
        Process reader(dir);
        CHECK(value_of(reader, "raw", "/a", "k") == "new");
    }

    TEST_CASE("an install takes the place of a root that was being removed") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_crash_install");
        const dstd::Path dir = root.file("store");
        const dstd::Path built = root.file("built");
        {
            Process old(dir);
            old.ok("put raw /a k old");
            old.ok("close");
            Process builder(built);
            builder.ok("put raw /a k built");
            builder.ok("close");
        }
        crash_at("deleteread", dir, root.file("other"));
        auto won = internal::install_dir(built, dir);
        REQUIRE_MESSAGE(won.has_value(), won.error().format());
        CHECK(*won);
        Process next(dir);
        CHECK(value_of(next, "raw", "/a", "k") == "built");
    }

    TEST_CASE("an adopt retires a source in use at its path") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_adopt");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        Process source(from);
        source.ok("put raw /a k v");
        source.ok("close");
        auto moved = internal::adopt_retire(from, into);
        REQUIRE_MESSAGE(moved.has_value(), moved.error().format());
        CHECK(*moved == 1);
        CHECK_FALSE(exists(from));
        CHECK(condition_of(source.call("put raw /a k late")) == NOT_FOUND);
        Process target(into);
        CHECK(value_of(target, "raw", "/a", "k") == "v");
    }

    TEST_CASE("an adopt ends the retire that a crash left in its source") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_adopt_crash");
        const dstd::Path from = root.file("from");
        const dstd::Path into = root.file("into");
        {
            Process source(from);
            source.ok("put raw /a k v");
            source.ok("close");
        }
        {
            Process adopter(root.file("other"));
            REQUIRE(
                adopter.call(dstd::fmt<"pause deleteread adoptretire {} {}">(
                    from.str(), into.str())) == "PAUSED");
            adopter.send("crash");
        }
        REQUIRE(is_marked(from));
        auto again = internal::adopt_retire(from, into);
        REQUIRE_MESSAGE(again.has_value(), again.error().format());
        CHECK(*again == 0);
        CHECK_FALSE(exists(from));
        Process target(into);
        CHECK(value_of(target, "raw", "/a", "k") == "v");
    }

    TEST_CASE("a mark that cannot be made leaves the root live") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_refused");
        const dstd::Path dir = root.file("store");
        Process holder(dir);
        holder.ok("put raw /a k v");
        internal::fail_next_retire_rename();
        CHECK_FALSE(internal::remove_root(dir).has_value());
        CHECK_FALSE(is_marked(dir));
        holder.ok("put raw /a k2 v2");
        holder.ok("close");
        CHECK(value_of(holder, "raw", "/a", "k2") == "v2");
    }

    TEST_CASE("a removal through a link removes the root and keeps the link") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_link");
        const dstd::Path dir = root.file("store");
        const dstd::Path alias = root.file("alias");
        {
            Process old(dir);
            old.ok("put raw /a k v");
            old.ok("close");
        }
        if (!dftu_utils_test::has_symlink(dir, alias)) return;
        CHECK(internal::remove_root(alias).has_value());
        CHECK_FALSE(exists(dir));
        CHECK(dstd::fs::lstat(alias).has_value());
        CHECK_FALSE(exists(root.file(".alias.root.lock")));
    }

    TEST_CASE("a root stays while a store inside it is busy") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_busy_inside");
        const dstd::Path dir = root.file("store");
        const dstd::Path inner = dir / dstd::StringView("inner");
        {
            Process old(dir);
            old.ok("put raw /a k v");
            old.ok("close");
        }
        Process busy(inner);
        busy.ok("put shared /s a 1");
        REQUIRE(busy.call("pause held put shared /s b 2") == "PAUSED");
        CHECK_FALSE(internal::remove_root(dir).has_value());
        CHECK_FALSE(internal::remove_root(dir).has_value());
        CHECK(is_marked(dir));
        CHECK(busy.call("GO") == "OK");
        // The removal around it has begun, so the store takes no more rows.
        CHECK_FALSE(busy.call("put shared /s c 3").starts_with("OK"));
        CHECK(internal::remove_root(dir).has_value());
        CHECK_FALSE(exists(dir));
    }

    TEST_CASE("a tree goes with the roots inside it that are in use") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_tree");
        const dstd::Path tree = root.file("tree");
        const dstd::Path outer = tree / dstd::StringView("outer");
        const dstd::Path inner = outer / dstd::StringView("inner");
        Process first(outer);
        first.ok("put raw /a k v");
        Process second(inner);
        second.ok("put raw /a k v");
        REQUIRE(dstd::fs::write_file(tree / dstd::StringView("note"), "x")
                    .has_value());
        auto removed = internal::remove_tree(tree, {});
        REQUIRE_MESSAGE(removed.has_value(), removed.error().format());
        CHECK_FALSE(exists(tree));
        CHECK(condition_of(first.call("put raw /a k late")) == NOT_FOUND);
        CHECK(condition_of(second.call("put raw /a k late")) == NOT_FOUND);
    }

    TEST_CASE("a removal holds the fence of its root while it deletes") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_fence_held");
        const dstd::Path dir = root.file("tree") / dstd::StringView("store");
        {
            Process old(dir);
            old.ok("put shared /s a 1");
            old.ok("close");
        }
        for (const dstd::StringView command : {"removetree", "removeroot"}) {
            CAPTURE(command);
            Process other(dir);
            Process remover(root.file("other"));
            REQUIRE(remover.call(dstd::fmt<"pause deleteread {} {}">(
                        command, command == "removetree" ? dir.view().parent()
                                                         : dir.view())) ==
                    "PAUSED");
            auto fence = dstd::File::open(
                dir / common::constants::store::STORE_PUBLISH_LOCK_NAME,
                dstd::OpenOptions{});
            REQUIRE(fence.has_value());
            const auto free = fence->try_lock();
            REQUIRE(free.has_value());
            CHECK_FALSE(*free);
            other.send("put shared /s b 2");
            CHECK_FALSE(other.line_within(200).has_value());
            CHECK(remover.call("GO").starts_with("OK"));
            CHECK(condition_of(other.reply()) == NOT_FOUND);
        }
    }

    TEST_CASE("a tree removal meets a store made after it read the folder") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_tree_late");
        const dstd::Path tree = root.file("tree");
        const dstd::Path sub = tree / dstd::StringView("sub");
        root.create_file("tree/sub/plain", "x");
        Process remover(root.file("other"));
        // It read the tree and then the folder.
        REQUIRE(remover.call(dstd::fmt<"pause deleteread#2 removetree {}">(
                    tree.str())) == "PAUSED");
        Process late(sub);
        late.ok("put shared /s a 1");
        REQUIRE(late.call("pause held put shared /s b 2") == "PAUSED");
        CHECK(remover.call("GO").starts_with("ERR"));
        CHECK(late.call("GO") == "OK");
        CHECK(value_of(late, "shared", "/s", "b") == "2");
        CHECK(remover.call(dstd::fmt<"removetree {}">(tree.str())) == "OK");
        CHECK_FALSE(exists(tree));
    }

    TEST_CASE("two removals that each hold a root the other meets both end") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_tree_cross");
        const dstd::Path one = root.file("one");
        const dstd::Path two = root.file("two");
        const dstd::Path in_one = one / dstd::StringView("b");
        const dstd::Path in_two = two / dstd::StringView("a");
        root.create_file("one/b/x", "x");
        root.create_file("two/a/x", "x");
        Process a(root.file("first"));
        Process b(root.file("second"));
        REQUIRE(a.call(dstd::fmt<"pause rootslocked removetree {} {}">(
                    one.str(), in_two.str())) == "PAUSED");
        REQUIRE(b.call(dstd::fmt<"pause rootslocked removetree {} {}">(
                    two.str(), in_one.str())) == "PAUSED");
        a.send("GO");
        b.send("GO");
        const dstd::String first = a.reply();
        const dstd::String second = b.reply();
        INFO(first << " / " << second);
        // One that met a held lock removes the rest when it runs again.
        CHECK(internal::remove_tree(one, {}).has_value());
        CHECK(internal::remove_tree(two, {}).has_value());
        CHECK_FALSE(exists(one));
        CHECK_FALSE(exists(two));
    }

    TEST_CASE("a tree removal goes on where a process that ended stopped") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_tree_crash");
        const dstd::Path tree = root.file("tree");
        const dstd::Path one = tree / dstd::StringView("one");
        const dstd::Path two = tree / dstd::StringView("two");
        {
            Process builder(one);
            builder.ok("put raw /a k v");
            builder.ok("close");
            Process other(two);
            other.ok("put raw /a k v");
            other.ok("close");
        }
        {
            Process remover(root.file("other"));
            REQUIRE(remover.call(dstd::fmt<"pause deletecleared removetree {}">(
                        tree.str())) == "PAUSED");
            remover.send("crash");
        }
        REQUIRE(is_marked(one));
        // The removal did not reach this one, so it is a store as before.
        CHECK(open_view(two).has_value());
        auto removed = internal::remove_tree(tree, {});
        REQUIRE_MESSAGE(removed.has_value(), removed.error().format());
        CHECK_FALSE(exists(tree));
    }

    TEST_CASE("a tree keeps the lock file that another operation holds") {
        const InPlace mode;
        dftu_utils_test::ScopedTestDir root("in_place_tree_busy");
        const dstd::Path tree = root.file("tree");
        REQUIRE(dstd::fs::create_directories(tree).has_value());
        const dstd::Path name = tree / dstd::StringView(".store.root.lock");
        auto lock =
            dstd::File::open(name, {.access = dstd::Access::ReadWrite,
                                    .creation = dstd::Creation::OnlyIfNew});
        REQUIRE(lock.has_value());
        REQUIRE(lock->lock().has_value());
        CHECK_FALSE(internal::remove_tree(tree, {}).has_value());
        CHECK(exists(name));
        REQUIRE(lock->unlock().has_value());
        CHECK(internal::remove_tree(tree, {}).has_value());
        CHECK_FALSE(exists(tree));
    }
}

#endif
