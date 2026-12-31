// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/fs/fs_probes.h>
#include <dftracer/utils/runtime/fs/inputs.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <few_files.h>
#include <sys/stat.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unix_process.h>

#include <algorithm>
#include <initializer_list>

using namespace dftracer::utils;
using namespace dftracer::utils::runtime::fs;

namespace {

using Names = dstd::Vector<dstd::String>;

ExpandedInputs expand(const Names& names, InputOptions options = {}) {
    Runtime rt;
    ExpandedInputs out;
    const dstd::Vector<dstd::Path> inputs(names.begin(), names.end());
    dftu_utils_test::ok(rt.block_on(coro::named(
        "inputs test", coro::with_scope([&](coro::Scope& scope) {
            return [](coro::Scope& s, dstd::Span<const dstd::Path> in,
                      InputOptions how,
                      ExpandedInputs& result) -> coro::CoroTask<void> {
                auto expanding = expand_inputs(s, in, std::move(how));
                auto done = co_await std::move(expanding);
                REQUIRE(done.has_value());
                result = std::move(*done);
            }(scope, inputs, options, out);
        }))));
    return out;
}

void write_file_at(const dstd::Path& path) {
    REQUIRE(dstd::fs::create_directories(path.view().parent()).has_value());
    REQUIRE(dstd::fs::write_file(path.view(), "x").has_value());
}

// root/a.pfw.gz b.txt x1.pfw.gz x[1].pfw.gz sub/c.pfw.gz sub/deep/d.pfw.gz
// other/g.pfw.gz .hid/h.pfw.gz split/e.pfw.gz .dftindex/f.pfw.gz
// with links: link -> sub, alias.pfw.gz -> a.pfw.gz, hard.pfw.gz = a.pfw.gz
struct Tree {
    dftu_utils_test::ScopedTestDir dir;
    dstd::Path root;

    explicit Tree(bool links = false) : dir("dftu_test_fs_inputs") {
        const dstd::Path base = dir.path() / "tree";
        for (const char* name :
             {"a.pfw.gz", "b.txt", "x1.pfw.gz", "x[1].pfw.gz", "sub/c.pfw.gz",
              "sub/deep/d.pfw.gz", "other/g.pfw.gz", ".hid/h.pfw.gz",
              "split/e.pfw.gz", ".dftindex/f.pfw.gz", ".out.tmp-1/s.pfw.gz",
              ".out.old-2/o.pfw.gz", ".z.pfw.gz.tmp-3"})
            write_file_at(base / name);
        if (links) {
            const dstd::String from((base / "a.pfw.gz").str());
            const dstd::String to((base / "hard.pfw.gz").str());
            REQUIRE(::link(from.c_str(), to.c_str()) == 0);
            if (!dftu_utils_test::has_symlink(dstd::PathView("sub"),
                                              base / "link"))
                return;
            if (!dftu_utils_test::has_symlink(dstd::PathView("a.pfw.gz"),
                                              base / "alias.pfw.gz"))
                return;
        }
        root = base;
    }

    dstd::Path at(dstd::StringView rel) const {
        return dstd::PathView(root) / rel;
    }

    Names rel(const ExpandedInputs& result) const {
        Names out;
        for (const FoundFile& f : result.files) {
            dstd::StringView v = f.path.str();
            if (v.size() > root.str().size() && v.starts_with(root.str()))
                v.remove_prefix(root.str().size() + 1);
            out.push_back(dftu_utils_test::with_slashes(v));
        }
        return out;
    }

    /// `rels` as paths inside the tree.
    Names paths(std::initializer_list<dstd::StringView> rels) const {
        Names in;
        for (dstd::StringView rel : rels)
            in.push_back(dstd::String(at(rel).str()));
        return in;
    }

    Names expand_rel(std::initializer_list<dstd::StringView> inputs) const {
        return rel(expand(paths(inputs)));
    }
};

Names names(std::initializer_list<const char*> list) {
    Names out;
    for (const char* n : list) out.push_back(dstd::String(n));
    return out;
}

}  // namespace

TEST_CASE("a directory is scanned recursively, sorted, trace files only") {
    Tree t;
    Names in;
    in.push_back(dstd::String(t.root.str()));
    CHECK(t.rel(expand(in)) ==
          names({".hid/h.pfw.gz", "a.pfw.gz", "other/g.pfw.gz", "sub/c.pfw.gz",
                 "sub/deep/d.pfw.gz", "x1.pfw.gz", "x[1].pfw.gz"}));
}

TEST_CASE("files keep the order of the inputs and any name is taken") {
    Tree t;
    CHECK(t.expand_rel({"sub/c.pfw.gz", "b.txt", "a.pfw.gz"}) ==
          names({"sub/c.pfw.gz", "b.txt", "a.pfw.gz"}));
}

TEST_CASE("a missing path with no wildcard stays and is reported") {
    Tree t;
    const auto out =
        expand(t.paths({"nope.pfw.gz", "a.pfw.gz", "nope.pfw.gz"}));
    CHECK(t.rel(out) == names({"nope.pfw.gz", "a.pfw.gz"}));
    REQUIRE(out.missing.size() == 1);
    CHECK(out.missing[0] == t.at("nope.pfw.gz").str());
}

TEST_CASE("a list of directories and a mixed list") {
    Tree t;
    CHECK(t.expand_rel({"other", "sub"}) ==
          names({"other/g.pfw.gz", "sub/c.pfw.gz", "sub/deep/d.pfw.gz"}));
    CHECK(t.expand_rel({"b.txt", "other", "sub/c.pfw.gz", "sub"}) ==
          names({"b.txt", "other/g.pfw.gz", "sub/c.pfw.gz",
                 "sub/deep/d.pfw.gz"}));
}

TEST_CASE("overlapping inputs and symlinks name a file once") {
    Tree t(true);
    CHECK(t.expand_rel({"sub", "sub/deep", "sub/c.pfw.gz", "sub"}) ==
          names({"sub/c.pfw.gz", "sub/deep/d.pfw.gz"}));
    // link is sub through a symlink: the same real files.
    CHECK(t.expand_rel({"sub", "link"}) ==
          names({"sub/c.pfw.gz", "sub/deep/d.pfw.gz"}));
    CHECK(t.expand_rel({"link", "sub/c.pfw.gz"}) ==
          names({"link/c.pfw.gz", "link/deep/d.pfw.gz"}));
    // A symlink to a file the user names is that file.
    CHECK(t.expand_rel({"a.pfw.gz", "alias.pfw.gz"}) == names({"a.pfw.gz"}));
    CHECK(t.expand_rel({"alias.pfw.gz", "a.pfw.gz"}) ==
          names({"alias.pfw.gz"}));
}

TEST_CASE("glob with * ? and classes") {
    Tree t;
    CHECK(t.expand_rel({"*.pfw.gz"}) ==
          names({"a.pfw.gz", "x1.pfw.gz", "x[1].pfw.gz"}));
    CHECK(t.expand_rel({"[ab]*"}) == names({"a.pfw.gz", "b.txt"}));
    CHECK(t.expand_rel({"[!a]*.txt"}) == names({"b.txt"}));
    CHECK(t.expand_rel({"x?.pfw.gz"}) == names({"x1.pfw.gz"}));
    CHECK(t.expand_rel({"?ub/c.pfw.gz"}) == names({"sub/c.pfw.gz"}));
    CHECK(t.expand_rel({"*/*.pfw.gz"}) ==
          names({".hid/h.pfw.gz", "other/g.pfw.gz", "split/e.pfw.gz",
                 "sub/c.pfw.gz"}));
}

TEST_CASE("a glob that matches a directory scans it") {
    Tree t;
    CHECK(t.expand_rel({"s*"}) ==
          names({"split/e.pfw.gz", "sub/c.pfw.gz", "sub/deep/d.pfw.gz"}));
}

TEST_CASE("a single input lists a link as often as it names it") {
    Tree t(true);
    Names in;
    in.push_back(dstd::String(t.root.str()));
    const Names once = t.rel(expand(in));
    CHECK(std::count(once.begin(), once.end(), dstd::String("a.pfw.gz")) == 1);
    CHECK(std::count(once.begin(), once.end(), dstd::String("hard.pfw.gz")) ==
          1);
    CHECK(std::count(once.begin(), once.end(), dstd::String("alias.pfw.gz")) ==
          1);
}

TEST_CASE("files have their stat when asked, and with several inputs") {
    Tree t(true);
    const auto size_of = [](const ExpandedInputs& out) {
        dstd::Vector<std::uint64_t> sizes;
        for (const FoundFile& f : out.files) sizes.push_back(f.size);
        return sizes;
    };
    using Sizes = dstd::Vector<std::uint64_t>;
    REQUIRE(dstd::fs::write_file(t.at("sub/c.pfw.gz"), "four").has_value());
    const InputOptions with_stat{.with_stat = true};
    CHECK(size_of(expand(t.paths({"sub"}))) == Sizes{0, 0});
    CHECK(size_of(expand(t.paths({"sub"}), with_stat)) == Sizes{4, 1});
    CHECK(size_of(expand(t.paths({"sub/*.gz"}), with_stat)) == Sizes{4});
    CHECK(size_of(expand(t.paths({"b.txt", "sub", "gone"}))) ==
          Sizes{1, 4, 1, 0});
}

TEST_CASE("each input counts its files and its repeats") {
    Tree t(true);
    const auto counts = [&](std::initializer_list<dstd::StringView> inputs) {
        dstd::Vector<dstd::Pair<std::size_t, std::size_t>> out;
        for (const auto& source : expand(t.paths(inputs)).sources)
            out.push_back({source.file_count, source.repeat_count});
        return out;
    };
    using Counts = dstd::Vector<dstd::Pair<std::size_t, std::size_t>>;
    CHECK(counts({"sub"}) == Counts{{2, 0}});
    CHECK(counts({"sub/c.pfw.gz", "sub", "sub/c.pfw.gz", "gone", "no*"}) ==
          Counts{{1, 0}, {1, 1}, {0, 1}, {1, 0}, {0, 0}});
}

TEST_CASE("a scan can take other names and stay in its folder") {
    Tree t;
    const InputOptions text{.patterns = {"*.txt"}, .recursive = false};
    write_file_at(t.at("sub/c.txt"));
    CHECK(t.rel(expand({dstd::String(t.root.str())}, text)) ==
          names({"b.txt"}));
}

TEST_CASE("a path that is gone is no glob without globs") {
    Tree t;
    const auto out = expand(t.paths({"x?.pfw.gz"}), {.globs = false});
    CHECK(t.rel(out) == names({"x?.pfw.gz"}));
    CHECK(out.missing.size() == 1);
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("only several inputs stat the files of a folder, each once") {
    Tree t;
    const Names folder = t.paths({"sub"});
    const Names both = t.paths({"sub", "b.txt"});
    const auto batches_of = [](const Names& in, InputOptions options) {
        const auto before = stat_batch_count();
        expand(in, options);
        return stat_batch_count() - before;
    };
    // The kind of a named path is one batch, and a scan has one per folder.
    CHECK(batches_of(folder, {}) == 1);
    CHECK(batches_of(folder, {.with_stat = true}) == 3);
    CHECK(batches_of(both, {}) == 3);
    const common::InputStatScope kept_for_this_run;
    for (const dstd::String& path : both) {
        common::InputFileStat stat;
        REQUIRE(common::stat_input(path, stat));
    }
    CHECK(batches_of(folder, {}) == 0);
    CHECK(batches_of(both, {}) == 2);
}
#endif

TEST_CASE("several ** in one pattern") {
    Tree t;
    CHECK(t.expand_rel({"**/sub/**/*.pfw.gz"}) ==
          names({"sub/c.pfw.gz", "sub/deep/d.pfw.gz"}));
    CHECK(t.expand_rel({"**/**/d.pfw.gz"}) == names({"sub/deep/d.pfw.gz"}));
    CHECK(t.expand_rel({"**/sub/**/deep/**/d.pfw.gz"}) ==
          names({"sub/deep/d.pfw.gz"}));
    CHECK(t.expand_rel({"**/**"}) == t.expand_rel({"**"}));
    CHECK(t.expand_rel({"**/nothing/**/*.gz"}).empty());
}

namespace {

// Removes the permissions of a folder and gives them back on scope exit.
struct Locked {
    dstd::Path path;
    explicit Locked(dstd::String p) : path(std::move(p)) {
        REQUIRE(::chmod(path.c_str(), 0) == 0);
    }
    ~Locked() { ::chmod(path.c_str(), 0755); }
};

}  // namespace

TEST_CASE("an unreadable folder is left out by a scan and by every glob form") {
    if (::geteuid() == 0) return;
    Tree t;
    write_file_at(dstd::Path(t.at("locked/z.pfw.gz")));
    Locked locked(dstd::String(t.at("locked").str()));
    const Names expected = t.expand_rel({"sub/**"});
    CHECK(!expected.empty());
    for (const char* spec : {"", "**/*.gz", "*/*.gz", "**", "lock*/*.gz",
                             "locked/**", "locked/*.gz"}) {
        Names in;
        in.push_back(dstd::String(*spec ? t.at(spec).str() : t.root.str()));
        for (const dstd::String& f : t.rel(expand(in))) {
            INFO(spec);
            CHECK(f.find("locked/") == dstd::String::npos);
        }
    }
}

TEST_CASE("glob with ** at the start, middle and end") {
    Tree t;
    CHECK(t.expand_rel({"**/*.pfw.gz"}) ==
          names({".hid/h.pfw.gz", "a.pfw.gz", "other/g.pfw.gz", "sub/c.pfw.gz",
                 "sub/deep/d.pfw.gz", "x1.pfw.gz", "x[1].pfw.gz"}));
    CHECK(t.expand_rel({"**/d.pfw.gz"}) == names({"sub/deep/d.pfw.gz"}));
    CHECK(t.expand_rel({"sub/**/*.pfw.gz"}) ==
          names({"sub/c.pfw.gz", "sub/deep/d.pfw.gz"}));
    CHECK(t.expand_rel({"sub/**/d.pfw.gz"}) == names({"sub/deep/d.pfw.gz"}));
    // At the end it is every file, whatever its name, below the directory.
    CHECK(t.expand_rel({"**"}) ==
          names({".hid/h.pfw.gz", "a.pfw.gz", "b.txt", "other/g.pfw.gz",
                 "sub/c.pfw.gz", "sub/deep/d.pfw.gz", "x1.pfw.gz",
                 "x[1].pfw.gz"}));
    CHECK(t.expand_rel({"sub/**"}) ==
          names({"sub/c.pfw.gz", "sub/deep/d.pfw.gz"}));
}

TEST_CASE("** does not enter a skipped folder or a symlinked folder") {
    Tree t;
    for (const dstd::String& f :
         t.rel(expand(Names{dstd::String(t.at("**/*.pfw.gz").str())}))) {
        CHECK(f.find("split/") == dstd::String::npos);
        CHECK(f.find(".dftindex") == dstd::String::npos);
        CHECK(f.find("link/") == dstd::String::npos);
    }
}

TEST_CASE("glob results are mixed with other inputs in order, once") {
    Tree t;
    CHECK(t.expand_rel({"x1.pfw.gz", "*.pfw.gz", "sub"}) ==
          names({"x1.pfw.gz", "a.pfw.gz", "x[1].pfw.gz", "sub/c.pfw.gz",
                 "sub/deep/d.pfw.gz"}));
}

TEST_CASE("an existing file whose name has a wildcard is taken literally") {
    Tree t;
    CHECK(t.expand_rel({"x[1].pfw.gz"}) == names({"x[1].pfw.gz"}));
    CHECK(t.expand_rel({"x[1]*"}) == names({"x1.pfw.gz"}));
}

#ifndef _WIN32
TEST_CASE("a lack of open files at the first of two globs is an error") {
    Tree t;
    const dstd::Vector<dstd::Path> in{t.at("*.pfw.gz"), t.at("sub/*.pfw.gz")};
    dstd::Optional<dstd::Error> failure;
    Runtime rt;
    dftu_utils_test::ok(rt.block_on(coro::named(
        "inputs test",
        coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
            const dftu_utils_test::FewFiles few(0);
            auto expanding = expand_inputs(scope, in, {});
            auto done = co_await std::move(expanding);
            REQUIRE_FALSE(done.has_value());
            failure = done.error();
        }))));
    CHECK(dstd::is_out_of_resources(*failure));
}
#endif

TEST_CASE("a glob that matches nothing adds nothing and is not missing") {
    Tree t;
    const auto out = expand(t.paths({"*.nothing", "nodir/**/*.gz", "b.txt/*"}));
    CHECK(out.files.empty());
    CHECK(out.missing.empty());
}

TEST_CASE("a relative glob keeps relative paths") {
    Tree t;
    char cwd[4096];
    REQUIRE(::getcwd(cwd, sizeof cwd) != nullptr);
    REQUIRE(::chdir(t.root.c_str()) == 0);
    Names in;
    in.push_back(dstd::String("sub/*.pfw.gz"));
    in.push_back(dstd::String("**/d.pfw.gz"));
    const auto out = expand(in);
    REQUIRE(::chdir(cwd) == 0);
    CHECK(t.rel(out) == names({"sub/c.pfw.gz", "sub/deep/d.pfw.gz"}));
}

TEST_CASE("an empty directory and no inputs are no files") {
    Tree t;
    REQUIRE(dstd::fs::create_directories(dstd::PathView(t.at("empty")))
                .has_value());
    CHECK(t.expand_rel({"empty"}).empty());
    CHECK(expand(Names{}).files.empty());
}

TEST_CASE("a hard link and the file it links name one file") {
    Tree t(true);
    CHECK(t.expand_rel({"hard.pfw.gz", "a.pfw.gz"}) == names({"hard.pfw.gz"}));
    CHECK(t.expand_rel({"a.pfw.gz", "hard.pfw.gz", "alias.pfw.gz"}) ==
          names({"a.pfw.gz"}));
    // Scanned beside another input: a.pfw.gz sorts first, alias and hard
    // are the same inode.
    Names in;
    in.push_back(dstd::String(t.root.str()));
    in.push_back(dstd::String(t.at("b.txt").str()));
    for (const dstd::String& f : t.rel(expand(in))) {
        CHECK(f != "hard.pfw.gz");
        CHECK(f != "alias.pfw.gz");
    }
}

TEST_CASE("files of a file system that numbers no file stay apart") {
    Tree t;
    const common::InputStatScope kept;
    common::InputFileStat stat;
    stat.id.dev = 7;
    stat.is_regular_file = true;
    for (const char* name : {"a.pfw.gz", "b.txt"})
        common::remember_input(t.at(name).view(), stat);
    CHECK(t.expand_rel({"a.pfw.gz", "b.txt", "a.pfw.gz"}) ==
          names({"a.pfw.gz", "b.txt"}));
}

TEST_CASE("staging names are skipped by scans and globs, not by name") {
    Tree t;
    Names in;
    in.push_back(dstd::String(t.root.str()));
    for (const dstd::String& f : t.rel(expand(in))) {
        CHECK(f.find(".tmp-") == dstd::String::npos);
        CHECK(f.find(".old-") == dstd::String::npos);
    }
    for (const char* pattern : {"*/*.pfw.gz", "**/*.pfw.gz", "**", ".*"})
        for (const dstd::String& f : t.expand_rel({pattern})) {
            CHECK(f.find(".tmp-") == dstd::String::npos);
            CHECK(f.find(".old-") == dstd::String::npos);
        }
    // A user who names a staging file gets it.
    CHECK(t.expand_rel({".z.pfw.gz.tmp-3"}) == names({".z.pfw.gz.tmp-3"}));
}
