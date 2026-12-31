// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/path_list.h>
#include <dftracer/utils/dstd/path_parts.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <doctest/doctest.h>

#include <filesystem>

using namespace dftracer::utils;

namespace {

/// Inputs whose filename, parent, stem and extension are the same here as in
/// std::filesystem. A trailing separator and a leading "//" are not, and the
/// cases below CHECK them on their own.
const dstd::Vector<dstd::String> SAME_AS_STD = {
    "",         "/",        "/a",      "a",      "a/b", "/a/b",
    "a.tar.gz", ".bashrc",  "foo.txt", ".",      "..",  "a/.",
    "a/..",     "/..",      "../a",    "a..b",   "..a", "...",
    "a/b/c",    "/a/b/./c", "x.txt",   "a b.txt"};

}  // namespace

static_assert(dstd::path_detail::filename("/a/b.txt", dstd::PathStyle::Posix) ==
              "b.txt");
static_assert(dstd::path_detail::parent("/a/b.txt", dstd::PathStyle::Posix) ==
              "/a");
static_assert(dstd::path_detail::extension("/a/b.txt",
                                           dstd::PathStyle::Posix) == ".txt");

TEST_CASE("PathView queries match std::filesystem without a trailing slash") {
    for (const dstd::String& input : SAME_AS_STD) {
        CAPTURE(input);
        const dstd::PathView path(input);
        const dstd::Path reference(input);
        CHECK(path.filename() == reference.view().filename());
        CHECK(path.parent().str() == reference.view().parent().str());
        CHECK(path.stem() == reference.view().stem());
        CHECK(path.extension() == reference.view().extension());
        CHECK(path.is_absolute() == reference.view().is_absolute());
        CHECK(path.str() == input);
    }
}

TEST_CASE("a trailing separator is dropped before the last component") {
    CHECK(dstd::PathView("a/").filename() == "a");
    CHECK(dstd::PathView("a//").filename() == "a");
    CHECK(dstd::PathView("a/").parent().str() == "");
    CHECK(dstd::PathView("a/b/").filename() == "b");
    CHECK(dstd::PathView("a/b/").parent().str() == "a");
    CHECK(dstd::PathView("/a/b/").filename() == "b");
    CHECK(dstd::PathView("/a/b/").parent().str() == "/a");
    CHECK(dstd::PathView("/a/b/").stem() == "b");
    CHECK(dstd::PathView("/a/b/").extension() == "");
    CHECK(dstd::PathView("a.tar.gz/").extension() == ".gz");
}

TEST_CASE("the root keeps its own parent") {
    CHECK(dstd::PathView("/").root() == "/");
    CHECK(dstd::PathView("/").filename() == "");
    CHECK(dstd::PathView("/").parent().str() == "/");
    CHECK(dstd::PathView("/a").root() == "/");
    CHECK(dstd::PathView("/a").parent().str() == "/");
    CHECK(dstd::PathView("a").root() == "");
    CHECK(dstd::PathView("a").parent().str() == "");
    CHECK(dstd::PathView("").parent().str() == "");
    CHECK(dstd::PathView("").filename() == "");
    CHECK(dstd::PathView("").root() == "");
    CHECK(dstd::PathView("/").is_absolute());
    CHECK(dstd::PathView("/a/b").is_absolute());
    CHECK_FALSE(dstd::PathView("a/b").is_absolute());
    CHECK_FALSE(dstd::PathView("").is_absolute());
}

#ifndef _WIN32  // "//" starts the name of a network share there
TEST_CASE("a doubled leading separator collapses to one root") {
    CHECK(dstd::PathView("//").root() == "/");
    CHECK(dstd::PathView("//").filename() == "");
    CHECK(dstd::PathView("//").parent().str() == "/");
    CHECK(dstd::PathView("//a").root() == "/");
    CHECK(dstd::PathView("//a").filename() == "a");
    CHECK(dstd::PathView("//a").parent().str() == "/");
}
#endif

TEST_CASE("a dotfile and a multi-dot name") {
    CHECK(dstd::PathView(".bashrc").extension() == "");
    CHECK(dstd::PathView(".bashrc").stem() == ".bashrc");
    CHECK(dstd::PathView("a.tar.gz").extension() == ".gz");
    CHECK(dstd::PathView("a.tar.gz").stem() == "a.tar");
    CHECK(dstd::PathView("dir/.bashrc").parent().str() == "dir");
    CHECK(dstd::PathView("a..b").extension() == ".b");
    CHECK(dstd::PathView("a..b").stem() == "a.");
    CHECK(dstd::PathView("a.").extension() == ".");
    CHECK(dstd::PathView("a.").stem() == "a");
}

TEST_CASE("a name of dots only has no extension") {
    CHECK(dstd::PathView("..").extension() == "");
    CHECK(dstd::PathView("..").stem() == "..");
    CHECK(dstd::PathView("a/..").extension() == "");
    CHECK(dstd::PathView("...").extension() == ".");
    CHECK(dstd::PathView("...").stem() == "..");
}

TEST_CASE("Path joins with the host separator") {
    const dstd::String both = dstd::String("/a") + dstd::PATH_SEPARATOR + "b";
    dstd::Path joined("/a");
    joined /= "b";
    CHECK(joined.str() == both);
    joined /= "";
    CHECK(joined.str() == both);
    joined /= "/c";
    CHECK(joined.str() == "/c");
    CHECK(joined.view().filename() == "c");
    CHECK(joined.c_str()[joined.str().size()] == '\0');

    dstd::Path from_empty;
    from_empty /= "b";
    CHECK(from_empty.str() == "b");

    dstd::Path trailing("a/");
    trailing /= "b";
    CHECK(trailing.str() == "a/b");
    CHECK((dstd::PathView("/a") / "b").str() == both);
    CHECK((dstd::PathView("/a") / "/b").str() == "/b");
    CHECK((dstd::PathView("") / "b").str() == "b");
}

TEST_CASE("a join, normalize and relative each allocate once") {
    // Long enough that no string keeps its bytes inline. Built with the host
    // separator, since a join and normalize write that one.
    const dstd::String sep(1, dstd::PATH_SEPARATOR);
    dstd::String base = sep + "data";
    dstd::String child;
    for (int i = 0; i < 16; ++i) {
        base += sep + "dir";
        child += "file" + sep;
    }
    child += "name.pfw";
    const dstd::String messy =
        base + sep + "." + sep + "x" + sep + ".." + sep + child;
    // One ".." for each of the 16 dirs, 16 files and the name below /data.
    dstd::String up = "..";
    for (int i = 1; i < 33; ++i) up += sep + "..";
    const auto count = [] { return memory::detail::debug_allocation_count(); };
    REQUIRE(count() > 0);

    auto before = count();
    const dstd::Path joined = dstd::PathView(base) / child;
    CHECK(count() - before == 1);
    CHECK(joined.str() == base + sep + child);

    before = count();
    const dstd::Path normal = dstd::normalize(dstd::PathView(messy));
    CHECK(count() - before == 1);
    CHECK(normal.str() == joined.str());

    before = count();
    const dstd::Path rel = dstd::relative(joined, dstd::PathView(base));
    CHECK(count() - before == 1);
    CHECK(rel.str() == child);

    before = count();
    const dstd::Path back =
        dstd::relative(dstd::PathView(sep + "data"), joined.view());
    CHECK(count() - before == 1);
    CHECK(back.str() == up);

    before = count();
    const dstd::Path same = dstd::PathView(base) / "";
    CHECK(count() - before == 1);
    CHECK(same.str() == base);
}

TEST_CASE("Path converts to CStringView") {
    const dstd::Path path("/a/b.txt");
    const dstd::CStringView view = path;
    CHECK(view.c_str()[view.size()] == '\0');
    CHECK(view.size() == 8);
    CHECK(view.view() == "/a/b.txt");
}

TEST_CASE("a path compares to text by bytes") {
    CHECK(dstd::Path("/a/b") == "/a/b");
    CHECK_FALSE(dstd::Path("/a/b") == "/a//b");
}

TEST_CASE("paths compare by bytes") {
    CHECK(dstd::Path("/a/b") == dstd::Path("/a/b"));
    CHECK_FALSE(dstd::Path("/a/b") == dstd::Path("/a//b"));
    CHECK(dstd::Path("/a") < dstd::Path("/b"));
    CHECK_FALSE(dstd::Path("/b") < dstd::Path("/a"));
}

TEST_CASE("replace_extension") {
    struct Case {
        dstd::PathView path;
        dstd::StringView extension;
        dstd::StringView want;
    };
    const Case cases[] = {{"a/b.tar.gz", ".x", "a/b.tar.x"},
                          {"a/b", "x", "a/b.x"},
                          {"a/b.tar.gz", "", "a/b.tar"},
                          {".bashrc", ".x", ".bashrc.x"},
                          {"", ".x", ".x"},
                          {"/a/b", ".x", "/a/b.x"},
                          {"a/b/", ".x", "a/b.x"}};
    for (const Case& one : cases) {
        CAPTURE(one.path);
        CAPTURE(one.extension);
        dstd::Path path(one.path);
        path.replace_extension(one.extension);
        CHECK(path.str() == one.want);
    }
}

TEST_CASE("normalize resolves dots and keeps what has nothing to cancel") {
    struct Case {
        dstd::PathView path;
        dstd::StringView want;
    };
    const Case cases[] = {{"a/./b/../c", "a/c"}, {"../a", "../a"},
                          {"/..", "/"},          {"/a/../..", "/"},
                          {"a/../../b", "../b"}, {".", "."},
                          {"a/..", "."},         {"/", "/"},
                          {"//a", "/a"},         {"", ""},
                          {"a//b//c", "a/b/c"}};
    for (const Case& one : cases) {
        CAPTURE(one.path);
        CHECK(dstd::normalize(dstd::PathView(one.path), dstd::PathStyle::Posix)
                  .str() == one.want);
    }
}

TEST_CASE("relative is lexical") {
    struct Case {
        dstd::PathView path;
        dstd::StringView base;
        dstd::StringView want;
    };
    const Case cases[] = {{"/a/b/c", "/a", "b/c"}, {"/a/b", "/a/b", "."},
                          {"/a", "/a/b", ".."},    {"a/b", "c", "../a/b"},
                          {"a/b", "a", "b"},       {"/a/b", "a/b", ""}};
    for (const Case& one : cases) {
        CAPTURE(one.path);
        CAPTURE(one.base);
        CHECK(dstd::relative(dstd::PathView(one.path), dstd::PathView(one.base),
                             dstd::PathStyle::Posix)
                  .str() == one.want);
    }
}

TEST_CASE("the Windows style rules run on any platform") {
    CHECK(dstd::path_detail::root_size("C:\\a\\b.txt",
                                       dstd::PathStyle::Windows) == 3);
    CHECK(dstd::path_detail::root("C:\\a\\b.txt", dstd::PathStyle::Windows) ==
          "C:\\");
    CHECK(dstd::path_detail::root("C:", dstd::PathStyle::Windows) == "C:");
    CHECK(dstd::path_detail::parent("C:\\a\\b.txt", dstd::PathStyle::Windows) ==
          "C:\\a");
    CHECK(dstd::path_detail::filename("C:\\a\\b.txt",
                                      dstd::PathStyle::Windows) == "b.txt");
    CHECK(dstd::path_detail::stem("C:\\a\\b.txt", dstd::PathStyle::Windows) ==
          "b");
    CHECK(dstd::path_detail::extension("C:\\a\\b.txt",
                                       dstd::PathStyle::Windows) == ".txt");
    CHECK(dstd::path_detail::parent("C:/a/b.txt", dstd::PathStyle::Windows) ==
          "C:/a");
    CHECK(dstd::path_detail::filename("C:/a/b.txt", dstd::PathStyle::Windows) ==
          "b.txt");

    CHECK(dstd::path_detail::root("\\\\srv\\share\\x",
                                  dstd::PathStyle::Windows) ==
          "\\\\srv\\share");
    CHECK(dstd::path_detail::filename("\\\\srv\\share\\x",
                                      dstd::PathStyle::Windows) == "x");
    CHECK(dstd::path_detail::parent("\\\\srv\\share\\x",
                                    dstd::PathStyle::Windows) ==
          "\\\\srv\\share");

    CHECK(dstd::path_detail::is_absolute("C:\\a", dstd::PathStyle::Windows));
    CHECK(dstd::path_detail::is_absolute("C:/a", dstd::PathStyle::Windows));
    CHECK(dstd::path_detail::is_absolute("\\\\srv\\share",
                                         dstd::PathStyle::Windows));
    CHECK(dstd::path_detail::is_absolute("\\a", dstd::PathStyle::Windows));
    CHECK_FALSE(
        dstd::path_detail::is_absolute("C:a", dstd::PathStyle::Windows));
    CHECK_FALSE(dstd::path_detail::is_absolute("a", dstd::PathStyle::Windows));
    CHECK_FALSE(
        dstd::path_detail::is_absolute("C:\\a", dstd::PathStyle::Posix));

    CHECK(dstd::PathView("C:\\a\\b.txt").filename(dstd::PathStyle::Windows) ==
          "b.txt");
    CHECK(
        dstd::PathView("C:\\a\\b.txt").parent(dstd::PathStyle::Windows).str() ==
        "C:\\a");
    CHECK(dstd::PathView("\\\\srv\\share\\x").root(dstd::PathStyle::Windows) ==
          "\\\\srv\\share");

    CHECK(dstd::normalize(dstd::PathView("C:\\a\\..\\b"),
                          dstd::PathStyle::Windows)
              .str() == "C:\\b");
    CHECK(dstd::relative(dstd::PathView("C:\\a\\b"), dstd::PathView("C:\\a"),
                         dstd::PathStyle::Windows)
              .str() == "b");
    CHECK(dstd::relative(dstd::PathView("C:\\a"), dstd::PathView("D:\\a"),
                         dstd::PathStyle::Windows)
              .str() == "");

    CHECK(dstd::normalize(dstd::PathView("C:a"), dstd::PathStyle::Windows)
              .str() == "C:a");
    CHECK(dstd::normalize(dstd::PathView("C:a\\..\\..\\b"),
                          dstd::PathStyle::Windows)
              .str() == "C:..\\b");
    CHECK(dstd::normalize(dstd::PathView("\\\\srv\\share\\a\\..\\x"),
                          dstd::PathStyle::Windows)
              .str() == "\\\\srv\\share\\x");
    CHECK(dstd::normalize(dstd::PathView("C:/a/b"), dstd::PathStyle::Windows)
              .str() == "C:\\a\\b");
    CHECK(dstd::relative(dstd::PathView("C:\\a\\b"), dstd::PathView("C:/a"),
                         dstd::PathStyle::Windows)
              .str() == "b");
}

TEST_CASE("the host style is the one the platform uses") {
#if defined(_WIN32)
    CHECK(dstd::HOST_PATH_STYLE == dstd::PathStyle::Windows);
    CHECK(dstd::PATH_SEPARATOR == '\\');
#else
    CHECK(dstd::HOST_PATH_STYLE == dstd::PathStyle::Posix);
    CHECK(dstd::PATH_SEPARATOR == '/');
#endif
}

TEST_CASE("a list of paths splits as PATH does") {
#if defined(_WIN32)
    const auto paths = dstd::split_path_list(";C:\\a;;D:/b c;");
    REQUIRE(paths.size() == 2);
    CHECK(paths[0] == "C:\\a");
    CHECK(paths[1] == "D:/b c");
#else
    const auto paths = dstd::split_path_list(":/a;b::c d:");
    REQUIRE(paths.size() == 2);
    CHECK(paths[0] == "/a;b");
    CHECK(paths[1] == "c d");
#endif
    CHECK(dstd::split_path_list("").empty());
}

TEST_CASE("the components of a path come one by one") {
    dstd::StringView rest = "//a/b.c//d/";
    CHECK(dstd::internal::take_component(rest) == "a");
    CHECK(dstd::internal::take_component(rest) == "b.c");
    CHECK(dstd::internal::take_component(rest) == "d");
    CHECK(dstd::internal::take_component(rest).empty());
}

TEST_CASE("the part below a folder") {
    using dstd::internal::part_below;
    CHECK(part_below("/a/b/c", "/a") == "b/c");
    CHECK(part_below("/a/b", "/a/") == "b");
    CHECK(part_below("/a", "/") == "a");
    CHECK(part_below("a/b", "a") == "b");
    CHECK(part_below("/a", "/a").empty());
    CHECK(part_below("/a/", "/a").empty());
    CHECK(part_below("/ab/c", "/a").empty());
    CHECK(part_below("/b/c", "/a").empty());
    CHECK(part_below("/a/b", "").empty());
}

#ifdef _WIN32
TEST_CASE("each separator of Windows cuts a path") {
    dstd::StringView rest = "a\\b/c";
    CHECK(dstd::internal::take_component(rest) == "a");
    CHECK(dstd::internal::take_component(rest) == "b");
    CHECK(rest == "/c");
    CHECK(dstd::internal::part_below("C:\\x\\y", "C:\\x") == "y");
    CHECK(dstd::internal::part_below("C:\\x", "C:\\") == "x");
}
#endif
