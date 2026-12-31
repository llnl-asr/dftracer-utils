// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/dir_internal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <utility>

using namespace dftracer::utils;

namespace {

/// A temporary folder to make files and folders in.
class Folder {
   public:
    explicit Folder(dstd::StringView prefix) {
        auto made = dstd::TempDir::create(prefix);
        REQUIRE(made.has_value());
        dir_.emplace(std::move(*made));
    }
    /// With the separators of this system, as a walk shows them.
    dstd::Path file(dstd::StringView name) const {
        dstd::Path path = dir_->path();
        for (std::size_t end = 0; end != dstd::StringView::npos;) {
            end = name.find('/');
            path /= name.substr(0, end);
            if (end != dstd::StringView::npos) name.remove_prefix(end + 1);
        }
        return path;
    }
    void create_dir(dstd::StringView name) const {
        REQUIRE(dstd::fs::create_directories(file(name)).has_value());
    }
    void create_file(dstd::StringView name, dstd::StringView text) const {
        const dstd::Path path = file(name);
        REQUIRE(dstd::fs::create_directories(path.view().parent()).has_value());
        REQUIRE(dstd::fs::write_file(path, text).has_value());
    }

   private:
    dstd::Optional<dstd::TempDir> dir_;
};

dstd::Path in(const Folder& dir, dstd::StringView name) {
    return dir.file(name);
}

dstd::String read_text(const dstd::Path& path) {
    auto text = dstd::fs::read_file(path);
    REQUIRE(text.has_value());
    return std::move(*text);
}

bool exists(const dstd::Path& path) {
    return dstd::fs::exists(path).value_or(false);
}

/// Makes a symlink. False where the user may not make one, as on Windows
/// without the developer mode.
bool has_symlink(dstd::PathView target, dstd::PathView link) {
    const auto made = dstd::fs::create_symlink(target, link);
#ifdef _WIN32
    if (!made && made.error().message().find("Windows error 1314") !=
                     dstd::StringView::npos) {
        MESSAGE("this user may not make a symlink");
        return false;
    }
#endif
    REQUIRE(made.has_value());
    return true;
}

dstd::Expected<void, dstd::Error> copy_tree_in(const Folder& dir,
                                               dstd::StringView from,
                                               dstd::StringView to,
                                               dstd::fs::CopyMode mode) {
    return dstd::fs::copy_tree(in(dir, from).view(), in(dir, to).view(), mode);
}

}  // namespace

TEST_CASE("remove_all counts what it removed and never follows a link") {
    const Folder dir("dstd_fs_remove_all");
    dir.create_file("root/sub/a.txt", "x");
    dir.create_file("root/b.txt", "x");
    dir.create_file("root/sub/nested/c.txt", "x");
    dir.create_file("keep/d.txt", "x");
    const dstd::Path link = dir.file("root/link");
    if (!has_symlink(dir.file("keep"), link)) return;

    const auto removed = dstd::fs::remove_all(in(dir, "root").view());
    REQUIRE(removed.has_value());
    CHECK(*removed == 7);
    CHECK_FALSE(dstd::fs::exists(in(dir, "root").view()).value());
    CHECK(dstd::fs::exists(in(dir, "keep/d.txt").view()).value());

    const auto missing = dstd::fs::remove_all(in(dir, "root").view());
    REQUIRE(missing.has_value());
    CHECK(*missing == 0);

    dir.create_file("one.txt", "x");
    const auto single = dstd::fs::remove_all(in(dir, "one.txt").view());
    REQUIRE(single.has_value());
    CHECK(*single == 1);
}

TEST_CASE("Dir lists names and kinds without a stat") {
    const Folder dir("dstd_fs_dir");
    dir.create_file("root/a.txt", "hello");
    dir.create_file("root/b.txt", "x");
    dir.create_dir("root/sub");
    if (!has_symlink("a.txt", dir.file("root/link"))) return;

    auto handle = dstd::Dir::open(in(dir, "root").view());
    REQUIRE(handle.has_value());
    CHECK(handle->is_open());

    auto entries = handle->entries();
    REQUIRE(entries.has_value());
    dstd::Map<dstd::String, dstd::fs::FileKind> seen;
    for (const dstd::DirEntry& entry : *entries) {
        seen.emplace(dstd::String(entry.name), entry.kind);
    }
    CHECK(entries->error() == 0);
    REQUIRE(seen.size() == 4);
    CHECK(seen.count(".") == 0);
    CHECK(seen.count("..") == 0);
    CHECK(seen["a.txt"] == dstd::fs::FileKind::File);
    CHECK(seen["b.txt"] == dstd::fs::FileKind::File);
    CHECK(seen["sub"] == dstd::fs::FileKind::Directory);
    CHECK(seen["link"] == dstd::fs::FileKind::Symlink);

    const auto info = handle->stat("a.txt");
    REQUIRE(info.has_value());
    CHECK(info->size == 5);
    CHECK(info->kind == dstd::fs::FileKind::File);

    const auto link_info = handle->lstat("link");
    REQUIRE(link_info.has_value());
    CHECK(link_info->kind == dstd::fs::FileKind::Symlink);
    const auto followed = handle->stat("link");
    REQUIRE(followed.has_value());
    CHECK(followed->kind == dstd::fs::FileKind::File);

    auto sub = handle->open_dir("sub");
    REQUIRE(sub.has_value());
    CHECK(sub->is_open());
    auto nested = sub->entries();
    REQUIRE(nested.has_value());
    CHECK(nested->begin() == nested->end());

    auto opened = handle->open_file("a.txt", {});
    REQUIRE(opened.has_value());
    std::uint8_t buffer[8] = {};
    CHECK(opened->read_at(0, buffer).value_or(0) == 5);
    CHECK(dstd::StringView(reinterpret_cast<const char*>(buffer), 5) ==
          "hello");

    const auto on_file = dstd::Dir::open(in(dir, "root/a.txt").view());
    REQUIRE_FALSE(on_file.has_value());
    CHECK(on_file.error().is(dstd::Condition::NotFound));
}

TEST_CASE("Dir makes directories, a unique one at mode 0700") {
    const Folder dir("dstd_fs_dir_make");
    dir.create_dir("root");
    auto handle = dstd::Dir::open(in(dir, "root").view());
    REQUIRE(handle.has_value());

    const auto made = handle->make_dir("sub", 0755);
    REQUIRE(made.has_value());
    CHECK(*made);
    const auto again = handle->make_dir("sub", 0755);
    REQUIRE(again.has_value());
    CHECK_FALSE(*again);
    CHECK(dstd::fs::is_directory(in(dir, "root/sub").view()).value_or(false));

    const auto one = handle->make_unique_dir(".t.stage.");
    const auto two = handle->make_unique_dir(".t.stage.");
    REQUIRE(one.has_value());
    REQUIRE(two.has_value());
    CHECK(*one != *two);
    REQUIRE(one->size() == dstd::StringView(".t.stage.").size() + 6);
    CHECK(dstd::StringView(*one).starts_with(".t.stage."));
    for (const char c : dstd::StringView(*one).substr(9)) {
        CHECK(dstd::is_ascii_alnum(c));
    }
    const auto info = handle->stat(*one);
    REQUIRE(info.has_value());
    CHECK(info->kind == dstd::fs::FileKind::Directory);
#ifndef _WIN32
    CHECK((info->mode & 0777) == 0700);
#endif
}

TEST_CASE("Dir removes a directory only when it is empty, in one step") {
    const Folder dir("dstd_fs_dir_remove");
    dir.create_file("root/full/a.txt", "a");
    dir.create_dir("root/empty");
    auto handle = dstd::Dir::open(in(dir, "root").view());
    REQUIRE(handle.has_value());

    const auto full = handle->remove_dir("full");
    REQUIRE(full.has_value());
    CHECK_FALSE(*full);
    CHECK(dstd::fs::exists(in(dir, "root/full/a.txt").view()).value_or(false));
    const auto empty = handle->remove_dir("empty");
    REQUIRE(empty.has_value());
    CHECK(*empty);
    CHECK_FALSE(dstd::fs::exists(in(dir, "root/empty").view()).value_or(true));
    const auto missing = handle->remove_dir("empty");
    REQUIRE_FALSE(missing.has_value());
    CHECK(missing.error().is(dstd::Condition::NotFound));
}

TEST_CASE("Dir opens its own handle and refuses a symlink when asked") {
    const Folder dir("dstd_fs_dir_nofollow");
    dir.create_file("root/real/a.txt", "a");
    if (!has_symlink("real", in(dir, "root/alias"))) return;
    auto handle = dstd::Dir::open(in(dir, "root").view());
    REQUIRE(handle.has_value());

    auto copy = dstd::Dir::open_handle(handle->native_handle());
    REQUIRE(copy.has_value());
    CHECK(copy->native_handle() != handle->native_handle());
    const auto seen = copy->lstat("real");
    REQUIRE(seen.has_value());
    CHECK(seen->kind == dstd::fs::FileKind::Directory);

    auto real = handle->open_dir_nofollow("real");
    REQUIRE(real.has_value());
    CHECK(real->lstat("a.txt").has_value());
    CHECK_FALSE(handle->open_dir_nofollow("alias").has_value());
    CHECK(handle->open_dir("alias").has_value());

    REQUIRE(has_symlink("a.txt", in(dir, "root/real/link")));
    const auto file = dstd::internal::open_file_nofollow(*real, "a.txt");
    REQUIRE(file.has_value());
    CHECK(file->size().value_or(0) == 1);
    CHECK_FALSE(dstd::internal::open_file_nofollow(*real, "link").has_value());
}

TEST_CASE("Dir renames and links by handle without replacing an entry") {
    const Folder dir("dstd_fs_dir_move");
    dir.create_file("from/a.txt", "a");
    dir.create_file("from/b.txt", "b");
    dir.create_file("to/b.txt", "old");
    const bool has_dangling = has_symlink("nowhere", dir.file("to/dangling"));
    auto from = dstd::Dir::open(in(dir, "from").view());
    auto to = dstd::Dir::open(in(dir, "to").view());
    REQUIRE(from.has_value());
    REQUIRE(to.has_value());

    const auto moved = from->rename_no_replace("a.txt", *to, "a.txt");
    if (moved.has_value()) {
        CHECK(*moved);
        CHECK(read_text(in(dir, "to/a.txt")) == "a");
        CHECK_FALSE(
            dstd::fs::exists(in(dir, "from/a.txt").view()).value_or(true));
        const auto kept = from->rename_no_replace("b.txt", *to, "b.txt");
        REQUIRE(kept.has_value());
        CHECK_FALSE(*kept);
        CHECK(read_text(in(dir, "to/b.txt")) == "old");
        CHECK(read_text(in(dir, "from/b.txt")) == "b");
    } else {
        CHECK(moved.error().is(dstd::Condition::Unsupported));
        REQUIRE(from->rename("a.txt", *to, "a.txt").has_value());
    }

    // A link refuses any entry at its name, a dangling symlink too.
    const auto linked = from->link("b.txt", *to, "b.txt");
    if (linked.has_value()) {
        CHECK_FALSE(*linked);
        if (has_dangling) {
            CHECK_FALSE(from->link("b.txt", *to, "dangling").value_or(true));
            const auto still = to->lstat("dangling");
            REQUIRE(still.has_value());
            CHECK(still->kind == dstd::fs::FileKind::Symlink);
        }
        const auto fresh = from->link("b.txt", *to, "c.txt");
        REQUIRE(fresh.has_value());
        CHECK(*fresh);
        CHECK(read_text(in(dir, "to/c.txt")) == "b");
        REQUIRE(to->unlink("c.txt").has_value());
        CHECK_FALSE(
            dstd::fs::exists(in(dir, "to/c.txt").view()).value_or(true));
    } else {
        CHECK(linked.error().is(dstd::Condition::Unsupported));
    }

    // A plain rename replaces the entry at its name.
    REQUIRE(from->rename("b.txt", *to, "b.txt").has_value());
    CHECK(read_text(in(dir, "to/b.txt")) == "b");
    CHECK_FALSE(to->unlink("nope").has_value());
}

TEST_CASE("walk_strict works below an open directory") {
    const Folder dir("dstd_fs_dir_walk_at");
    dir.create_file("root/tree/a.txt", "a");
    dir.create_file("root/tree/sub/b.txt", "b");
    auto root = dstd::Dir::open(in(dir, "root").view());
    REQUIRE(root.has_value());
    auto tree = root->open_dir("tree");
    REQUIRE(tree.has_value());

    dstd::Vector<dstd::String> seen;
    const auto walked =
        dstd::fs::walk_strict(*tree, dstd::PathView("shown"),
                              [&](dstd::PathView path, dstd::fs::FileKind) {
                                  seen.emplace_back(path.str());
                                  return dstd::fs::WalkAction::Continue;
                              });
    REQUIRE(walked.has_value());
    CHECK(*walked == 3);
    std::sort(seen.begin(), seen.end());
    REQUIRE(seen.size() == 3);
    const dstd::Path shown("shown");
    CHECK(seen[0] == (shown / "a.txt").str());
    CHECK(seen[1] == (shown / "sub").str());
    CHECK(seen[2] == (shown / "sub" / "b.txt").str());
}

TEST_CASE("walk is depth first and visits a parent before its children") {
    const Folder dir("dstd_fs_walk");
    dir.create_file("root/a.txt", "x");
    dir.create_file("root/sub/b.txt", "x");
    dir.create_file("root/sub/nested/c.txt", "x");

    dstd::Vector<dstd::Path> visited;
    dstd::Map<dstd::Path, dstd::fs::FileKind> kinds;
    const auto walked =
        dstd::fs::walk(in(dir, "root").view(),
                       [&](dstd::PathView path, dstd::fs::FileKind kind) {
                           visited.emplace_back(path.str());
                           kinds[dstd::Path(path)] = kind;
                           return dstd::fs::WalkAction::Continue;
                       });
    REQUIRE(walked.has_value());
    CHECK(*walked == 6);
    CHECK(visited.size() == 6);
    REQUIRE_FALSE(visited.empty());
    CHECK(visited.front() == dir.file("root"));
    CHECK(dstd::Set<dstd::Path>(visited.begin(), visited.end()).size() == 6);
    CHECK(kinds[dir.file("root/sub/nested/c.txt")] == dstd::fs::FileKind::File);
    CHECK(kinds[dir.file("root/sub")] == dstd::fs::FileKind::Directory);

    dstd::Map<dstd::Path, std::size_t> position;
    for (std::size_t at = 0; at < visited.size(); ++at) {
        position[visited[at]] = at;
    }
    for (const dstd::Path& path : visited) {
        const dstd::Path parent(path.view().parent());
        if (position.count(parent) != 0) {
            CHECK(position[parent] < position[path]);
        }
    }
}

TEST_CASE("walk does not follow a symlinked directory") {
    const Folder dir("dstd_fs_walk_link");
    dir.create_file("root/sub/b.txt", "x");
    if (!has_symlink(dir.file("root/sub"), dir.file("root/link"))) return;

    dstd::Vector<dstd::String> visited;
    const auto walked = dstd::fs::walk(
        in(dir, "root").view(), [&](dstd::PathView path, dstd::fs::FileKind) {
            visited.emplace_back(path.str());
            return dstd::fs::WalkAction::Continue;
        });
    REQUIRE(walked.has_value());
    CHECK(*walked == 4);
    CHECK(std::find(visited.begin(), visited.end(), dir.file("root/link")) !=
          visited.end());
    const auto twice =
        std::count(visited.begin(), visited.end(), dir.file("root/sub/b.txt"));
    CHECK(twice == 1);
}

TEST_CASE("a trailing separator never follows a symlinked directory") {
    const Folder dir("dstd_fs_trailing_sep");
    dir.create_file("victim/keep", "x");
    dir.create_file("victim/sub/deep", "x");
    if (!has_symlink(dir.file("victim"), dir.file("lnk"))) return;
    const dstd::Path link(dstd::fmt<"{}/">(dir.file("lnk")));

    dstd::Vector<dstd::String> visited;
    const auto walked = dstd::fs::walk(
        link.view(), [&](dstd::PathView path, dstd::fs::FileKind kind) {
            visited.emplace_back(path.str());
            CHECK(kind == dstd::fs::FileKind::Symlink);
            return dstd::fs::WalkAction::Continue;
        });
    REQUIRE(walked.has_value());
    CHECK(*walked == 1);
    CHECK(visited.size() == 1);

    const auto removed = dstd::fs::remove_all(link.view());
    REQUIRE(removed.has_value());
    CHECK(*removed == 1);
    CHECK(!exists(dir.file("lnk")));
    CHECK(exists(dir.file("victim/keep")));
    CHECK(exists(dir.file("victim/sub/deep")));

    if (!has_symlink(dir.file("victim"), dir.file("lnk2"))) return;
    dstd::fs::remove(dstd::Path(dstd::fmt<"{}/">(dir.file("lnk2"))).view())
        .discard();
    CHECK(exists(dir.file("victim/keep")));
}

TEST_CASE("Dir::entries can be listed again and listings do not interfere") {
    const Folder dir("dstd_fs_entries_twice");
    dir.create_file("root/a", "x");
    dir.create_file("root/b", "x");
    dir.create_file("root/c", "x");
    auto handle = dstd::Dir::open(in(dir, "root").view());
    REQUIRE(handle.has_value());

    const auto count = [](dstd::DirEntries& listing) {
        std::size_t seen = 0;
        for (const dstd::DirEntry& entry : listing) {
            (void)entry;
            ++seen;
        }
        return seen;
    };
    auto first = handle->entries();
    REQUIRE(first.has_value());
    CHECK(count(*first) == 3);
    auto second = handle->entries();
    REQUIRE(second.has_value());
    CHECK(count(*second) == 3);

    auto left = handle->entries();
    auto right = handle->entries();
    REQUIRE(left.has_value());
    REQUIRE(right.has_value());
    std::size_t left_seen = 0;
    std::size_t right_seen = 0;
    auto li = left->begin();
    auto ri = right->begin();
    while (li != left->end() || ri != right->end()) {
        if (li != left->end()) {
            ++left_seen;
            ++li;
        }
        if (ri != right->end()) {
            ++right_seen;
            ++ri;
        }
    }
    CHECK(left_seen == 3);
    CHECK(right_seen == 3);
}

TEST_CASE("copy_tree copies files, directories and symlinks") {
    const Folder dir("dstd_fs_copy_tree");
    dir.create_dir("src");
    dir.create_dir("src/sub");
    dir.create_file("src/a.txt", "alpha");
    dir.create_file("src/sub/b.txt", "beta");
    if (!has_symlink("a.txt", dir.file("src/ln"))) return;

    REQUIRE(copy_tree_in(dir, "src", "dst", dstd::fs::CopyMode::FailIfExists)
                .has_value());
    CHECK(read_text(in(dir, "dst/a.txt")) == "alpha");
    CHECK(read_text(in(dir, "dst/sub/b.txt")) == "beta");
    const auto link = dstd::fs::lstat(in(dir, "dst/ln").view());
    REQUIRE(link.has_value());
    CHECK(link->kind == dstd::fs::FileKind::Symlink);
    // The copy names the file beside it, as the link it was made from does.
    REQUIRE(dstd::fs::write_file(in(dir, "dst/a.txt"), "beside").has_value());
    CHECK(read_text(in(dir, "dst/ln")) == "beside");

    const auto again =
        copy_tree_in(dir, "src", "dst", dstd::fs::CopyMode::FailIfExists);
    CHECK_FALSE(again.has_value());
    const auto over_file =
        copy_tree_in(dir, "src", "dst/a.txt", dstd::fs::CopyMode::FailIfExists);
    REQUIRE_FALSE(over_file.has_value());
    CHECK(over_file.error().message().find("File exists") !=
          dstd::StringView::npos);

    dir.create_file("src/a.txt", "changed");
    REQUIRE(copy_tree_in(dir, "src", "dst", dstd::fs::CopyMode::Overwrite)
                .has_value());
    CHECK(read_text(in(dir, "dst/a.txt")) == "changed");
    CHECK(read_text(in(dir, "dst/sub/b.txt")) == "beta");

    REQUIRE(copy_tree_in(dir, "src/a.txt", "single",
                         dstd::fs::CopyMode::FailIfExists)
                .has_value());
    CHECK(read_text(in(dir, "single")) == "changed");

    const auto link_over_file =
        copy_tree_in(dir, "src/ln", "single", dstd::fs::CopyMode::FailIfExists);
    CHECK_FALSE(link_over_file.has_value());
    CHECK(dstd::fs::lstat(in(dir, "single").view())->kind ==
          dstd::fs::FileKind::File);

    const auto missing =
        copy_tree_in(dir, "nope", "out", dstd::fs::CopyMode::FailIfExists);
    REQUIRE_FALSE(missing.has_value());
    CHECK(missing.error().is(dstd::Condition::NotFound));
}

TEST_CASE("copy_tree copies a link to a folder that comes later") {
    const Folder dir("dstd_fs_copy_links");
    dir.create_dir("src/z");
    dir.create_file("src/z/inner", "x");
    if (!has_symlink("z", dir.file("src/a"))) return;
    if (!has_symlink("gone", dir.file("src/b"))) return;

    REQUIRE(copy_tree_in(dir, "src", "dst", dstd::fs::CopyMode::FailIfExists)
                .has_value());
    CHECK(read_text(in(dir, "dst/a/inner")) == "x");
    const auto dangling = dstd::fs::lstat(in(dir, "dst/b"));
    REQUIRE(dangling.has_value());
    CHECK(dangling->kind == dstd::fs::FileKind::Symlink);

    // Overwrite takes the place of a link, but not of a folder.
    REQUIRE(copy_tree_in(dir, "src", "dst", dstd::fs::CopyMode::Overwrite)
                .has_value());
    // A link that is copied onto itself stays.
    REQUIRE(copy_tree_in(dir, "src/a", "src/a", dstd::fs::CopyMode::Overwrite)
                .has_value());
    CHECK(read_text(in(dir, "src/a/inner")) == "x");
    dir.create_dir("other/a");
    CHECK_FALSE(copy_tree_in(dir, "src", "other", dstd::fs::CopyMode::Overwrite)
                    .has_value());
    CHECK(dstd::fs::lstat(in(dir, "other/a"))->kind ==
          dstd::fs::FileKind::Directory);
}

TEST_CASE("an open directory that was removed has no entry and takes none") {
    const Folder dir("gone");
    const dstd::Path path = dir.file("d");
    REQUIRE(dstd::fs::create_directories(path).has_value());
    const auto held = dstd::Dir::open(path);
    REQUIRE(held.has_value());
    REQUIRE(dstd::fs::remove_all(path).has_value());
    const auto found = held->lstat("x");
    REQUIRE_FALSE(found.has_value());
    CHECK(found.error().is(dstd::Condition::NotFound));
    const auto made =
        held->open_file("x", {.access = dstd::Access::ReadWrite,
                              .creation = dstd::Creation::IfNeeded});
    REQUIRE_FALSE(made.has_value());
    CHECK(made.error().is(dstd::Condition::NotFound));
}

TEST_CASE("a directory of many entries is listed whole and removed") {
    const Folder dir("dstd_fs_many");
    constexpr int FILES = 3000;
    dir.create_dir("root");
    auto root = dstd::Dir::open(in(dir, "root"));
    REQUIRE(root.has_value());
    dstd::Set<dstd::String> left;
    for (int i = 0; i < FILES; ++i) {
        auto name = dstd::fmt<"a file with a name of some length {}">(i);
        const auto made =
            root->open_file(name, {.access = dstd::Access::Write,
                                   .creation = dstd::Creation::OnlyIfNew});
        REQUIRE(made.has_value());
        left.insert(std::move(name));
    }
    auto entries = root->entries();
    REQUIRE(entries.has_value());
    int seen = 0;
    for (const dstd::DirEntry& entry : *entries) {
        ++seen;
        left.erase(dstd::String(entry.name));
    }
    CHECK(entries->error() == 0);
    CHECK(seen == FILES);
    CHECK(left.empty());
    CHECK(dstd::fs::remove_all(in(dir, "root")).value_or(0) == FILES + 1);
}

#ifdef _WIN32
TEST_CASE("a junction is a link that no walk or removal follows") {
    const Folder dir("dstd_fs_junction");
    dir.create_file("keep/a.txt", "a");
    dir.create_dir("root");
    const dstd::String make = dstd::fmt<"cmd /c mklink /J \"{}\" \"{}\" >nul">(
        in(dir, "root\\link").str(), in(dir, "keep").str());
    REQUIRE(std::system(make.c_str()) == 0);

    auto root = dstd::Dir::open(in(dir, "root"));
    REQUIRE(root.has_value());
    CHECK(root->lstat("link")->kind == dstd::fs::FileKind::Symlink);
    CHECK(root->stat("link")->kind == dstd::fs::FileKind::Directory);
    CHECK(root->open_dir("link").has_value());
    CHECK_FALSE(root->open_dir_nofollow("link").has_value());
    CHECK_FALSE(root->remove_dir("link").has_value());
    auto entries = root->entries();
    REQUIRE(entries.has_value());
    CHECK(entries->begin()->kind == dstd::fs::FileKind::Symlink);

    CHECK(dstd::fs::remove_all(in(dir, "root")).value_or(0) == 2);
    CHECK(read_text(in(dir, "keep/a.txt")) == "a");
}
#endif
