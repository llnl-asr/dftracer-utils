// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/external_sort.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/common/spill_dir_internal.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <few_files.h>
#include <scoped_env.h>
#include <small_files.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unistd.h>
#if DFTRACER_UTILS_TEST_PROBES
#include <spill_folders.h>
#endif

#include <algorithm>
#include <cstdint>
#include <mutex>
#include <utility>

using namespace dftracer::utils;
using common::SpillFile;
using Name = common::SpillFile::Name;

namespace {

constexpr std::size_t BLOCK = 1000;

struct SpillRoot {
    dstd::TempDir dir = dftu_utils_test::make_temp_dir(
        "dftu_spill_file_", dstd::fs::temp_directory());
    dftu_utils_test::ScopedEnv var{common::constants::SPILL_DIR_ENV,
                                   dir.path()};
};

// Text that tells its block and its place in it.
dstd::String block(std::size_t id, std::size_t bytes = BLOCK) {
    dstd::String out;
    while (out.size() < bytes) dstd::fmt_append<"{}.{};">(out, id, out.size());
    out.resize(bytes);
    return out;
}

dstd::Result<std::uint64_t> add(SpillFile& file, std::size_t id) {
    const dstd::String text = block(id);
    return file.append(text.data(), text.size());
}

dstd::String read(const SpillFile& file, std::uint64_t at, std::size_t n) {
    dstd::String out(n, '\0');
    const auto got = file.read(at, out.data(), n);
    INFO("error " << (got ? dstd::String()
                          : dstd::String(got.error().message())));
    REQUIRE(got.has_value());
    return out;
}

std::uint64_t live() { return common::spill_bytes().live; }

std::size_t files_below(dstd::PathView dir) {
    std::size_t files = 0;
    for (const auto& entry : dftu_utils_test::walk_dir(dir))
        files += !dstd::fs::is_directory(entry.path).value();
    return files;
}

// What a forked child gives back, 0 when all went as it should.
template <class Child>
int in_child(Child child) {
    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);
    if (pid == 0) {
        ::alarm(60);
        ::_exit(child());
    }
    int status = 0;
    REQUIRE(::waitpid(pid, &status, 0) == pid);
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

}  // namespace

TEST_CASE("blocks of one append lie side by side at a multiple of align") {
    const SpillRoot root;
    const auto file = SpillFile::create().value();
    REQUIRE(add(*file, 0).has_value());
    const dstd::ByteView blocks[] = {
        dstd::StringView("ab"), {}, dstd::StringView("cde")};
    const std::uint64_t before = live();
    const std::uint64_t at = file->append_blocks(blocks, 64).value();
    CHECK(at == 1024);
    CHECK(file->size() == 1029);
    CHECK(live() - before == 29);
    CHECK(read(*file, at, 5) == "abcde");
    CHECK(file->append_blocks(blocks).value() == 1029);
    CHECK(file->append(nullptr, 0).value() == file->size());
}

TEST_CASE("rewind drops the bytes after a mark and their charge") {
    const SpillRoot root;
    for (const Name name : {Name::None, Name::Kept}) {
        const auto file = SpillFile::create(name).value();
        REQUIRE(add(*file, 0).has_value());
        const std::uint64_t mark = file->size();
        const std::uint64_t held = live();
        REQUIRE(add(*file, 1).has_value());
        REQUIRE(add(*file, 2).has_value());
        file->rewind(mark);
        CHECK(file->size() == mark);
        CHECK(live() == held);
        CHECK(file->place(0).part->file.size().value() == mark);
        CHECK(add(*file, 3).value() == mark);
        CHECK(read(*file, 0, 2 * BLOCK) == block(0) + block(3));
        file->rewind(0);
        CHECK(add(*file, 4).value() == 0);
        CHECK(read(*file, 0, BLOCK) == block(4));
    }
}

TEST_CASE("a kept file is named, reads after close and goes with its object") {
    const SpillRoot root;
    const std::uint64_t before = live();
    {
        const dstd::SharedPtr<SpillFile> file =
            dstd::to_shared_ptr(SpillFile::create(Name::Kept).value());
        REQUIRE(add(*file, 0).has_value());
        auto early = SpillFile::Reader::open(file).value();
        REQUIRE(add(*file, 1).has_value());
        CHECK(early.end() == BLOCK);
        dstd::String text(BLOCK, '\0');
        CHECK(early.read(0, text.data(), BLOCK).has_value());
        CHECK(text == block(0));
        CHECK_FALSE(early.read(1, text.data(), BLOCK).has_value());
        CHECK(files_below(root.dir.path()) == 1);
        REQUIRE(file->close().has_value());
        CHECK_FALSE(file->place(0).part->file.is_open());
        // An append after the close goes on at the end.
        CHECK(add(*file, 2).value() == 2 * BLOCK);
        CHECK(file->place(0).part->file.is_open());
        CHECK(read(*file, 2 * BLOCK, BLOCK) == block(2));
        REQUIRE(file->close().has_value());
        CHECK(early.read(0, text.data(), BLOCK).has_value());
        CHECK(read(*file, 500, BLOCK) ==
              block(0).substr(500) + block(1).substr(0, 500));
    }
    CHECK(live() == before);
    CHECK(dftu_utils_test::list_dir(root.dir.path()).empty());
}

TEST_CASE("many kept files that are closed need few open files") {
    const SpillRoot root;
    rlimit before{};
    REQUIRE(::getrlimit(RLIMIT_NOFILE, &before) == 0);
    rlimit few = before;
    few.rlim_cur = 64;
    REQUIRE(::setrlimit(RLIMIT_NOFILE, &few) == 0);
    dstd::Vector<dstd::UniquePtr<SpillFile>> files;
    std::size_t good = 0;
    for (std::size_t i = 0; i < 300; ++i) {
        auto file = SpillFile::create(Name::Kept);
        if (!file || !add(**file, i) || !(*file)->close()) break;
        files.push_back(std::move(*file));
    }
    for (std::size_t i = 0; i < files.size(); ++i)
        good += read(*files[i], 0, BLOCK) == block(i);
    CHECK(::setrlimit(RLIMIT_NOFILE, &before) == 0);
    CHECK(good == 300);
}

TEST_CASE("a kept file that something cut is an error and not an end") {
    const SpillRoot root;
    const auto file = SpillFile::create(Name::Kept).value();
    REQUIRE(add(*file, 0).has_value());
    REQUIRE(file->close().has_value());
    REQUIRE(dstd::fs::resize_file(file->place(0).part->path, 10).has_value());
    char byte = 0;
    const auto got = file->read(0, &byte, 1);
    REQUIRE_FALSE(got.has_value());
    CHECK(common::errorcode_of(got.error()) == common::ErrorCode::Io);
    CHECK(got.error().message().find("was cut from 1000 to 10 bytes") !=
          dstd::StringView::npos);
}

TEST_CASE("a private folder that something removed is made again") {
    const SpillRoot root;
    const auto lost = SpillFile::create(Name::Kept).value();
    REQUIRE(
        dstd::fs::remove_all(lost->place(0).part->home->path()).has_value());
    const auto file = SpillFile::create(Name::Kept).value();
    REQUIRE(add(*file, 0).has_value());
    CHECK(read(*file, 0, BLOCK) == block(0));
}

TEST_CASE("a file size limit gives more files in the same folder") {
    const SpillRoot root;
    for (const Name name : {Name::None, Name::Kept}) {
        const auto file = SpillFile::create(name).value();
        const std::uint64_t before = live();
        const dftu_utils_test::SmallFiles small(2 * BLOCK + 1);
        // The limit is read when a part is made.
        const auto limited = SpillFile::create(name).value();
        for (std::size_t i = 0; i < 100; ++i)
            REQUIRE(add(*limited, i).value() == i * BLOCK);
        for (std::size_t i = 0; i < 100; ++i)
            REQUIRE(read(*limited, i * BLOCK, BLOCK) == block(i));
        CHECK(read(*limited, 2 * BLOCK - 1, 2).size() == 2);
        CHECK(limited->place(2 * BLOCK).at == 0);
        const dstd::String large = block(0, 2 * BLOCK + 2);
        const auto past = limited->append(large.data(), large.size());
        REQUIRE_FALSE(past.has_value());
        CHECK(common::errorcode_of(past.error()) == common::ErrorCode::Io);
        CHECK(past.error().message().find("raise it with ulimit -f") !=
              dstd::StringView::npos);
        CHECK(limited->size() == 100 * BLOCK);
        CHECK(live() - before == 100 * BLOCK);
    }
}

TEST_CASE("a file with no name has a bound on its open parts") {
    const SpillRoot root;
    const dftu_utils_test::SmallFiles small(BLOCK);
    const auto file = SpillFile::create().value();
    std::size_t done = 0;
    while (done < 1000 && add(*file, done).has_value()) ++done;
    CHECK(done == 64);
    CHECK(file->size() == 64 * BLOCK);
    CHECK(read(*file, 63 * BLOCK, BLOCK) == block(63));
}

TEST_CASE("a forked child neither uses nor removes the file of its parent") {
    const SpillRoot root;
    for (const Name name : {Name::None, Name::Kept}) {
        auto file = SpillFile::create(name).value();
        REQUIRE(add(*file, 0).has_value());
        const std::size_t names = files_below(root.dir.path());
        CHECK(in_child([&] {
                  const auto wrote = add(*file, 1);
                  if (wrote || !wrote.error().is(dstd::Condition::ForkedHandle))
                      return 1;
                  char byte = 0;
                  if (file->read(0, &byte, 1)) return 2;
                  file->rewind(0);
                  if (file->size() != BLOCK) return 3;
                  auto own = SpillFile::create(name);
                  if (!own || !add(**own, 2)) return 4;
                  own->reset();
                  file.reset();
                  return 0;
              }) == 0);
        CHECK(files_below(root.dir.path()) == names);
        CHECK(add(*file, 1).value() == BLOCK);
        CHECK(read(*file, 0, 2 * BLOCK) == block(0) + block(1));
    }
}

TEST_CASE("one bad folder of two is passed over and two are one error") {
    const dstd::TempDir dir = dftu_utils_test::make_temp_dir(
        "dftu_spill_bad_", dstd::fs::temp_directory());
    const dstd::Path file = dir.path() / "file";
    dftu_utils_test::FileOut(file) << "x";
    const dstd::Path good = dir.path() / "good";
    const dstd::Path bad = file / "one";
    const dstd::Path worse = file / "two";
    {
        const dftu_utils_test::ScopedEnv var(
            common::constants::SPILL_DIR_ENV,
            dstd::fmt<"{}:{}">(bad.str(), good.str()));
        const auto made = SpillFile::create().value();
        CHECK(made->place(0).part->dir == good);
    }
    const dftu_utils_test::ScopedEnv var(
        common::constants::SPILL_DIR_ENV,
        dstd::fmt<"{}:{}">(bad.str(), worse.str()));
    const auto none = SpillFile::create();
    REQUIRE_FALSE(none.has_value());
    CHECK(common::errorcode_of(none.error()) == common::ErrorCode::Io);
    const dstd::String text(none.error().message());
    INFO("error " << dstd::StringView(text));
    for (const dstd::Path& each : {bad, worse})
        CHECK(text.find(dstd::fmt<"'{}' (">(each.str())) != dstd::String::npos);
    CHECK(text.find("is not a directory") != dstd::String::npos);
    CHECK(text.find("DFTRACER_UTILS_SPILL_DIR") != dstd::String::npos);
}

#if DFTRACER_UTILS_TEST_PROBES
using dftu_utils_test::SpillFolders;

TEST_CASE("a file goes on in the next folder when one is full") {
    for (const Name name : {Name::None, Name::Kept}) {
        SpillFolders folders;
        folders.first.room = 3 * BLOCK + 10;
        const std::uint64_t before = live();
        {
            const auto file = SpillFile::create(name).value();
            for (std::size_t i = 0; i < 8; ++i)
                REQUIRE(add(*file, i).value() == i * BLOCK);
            CHECK(folders.first.refused == 1);
            const auto old = file->place(0);
            CHECK(old.part->dir == folders.first.path);
            CHECK(old.part->charge->bytes() == 3 * BLOCK);
            // The failed block left nothing behind.
            if (name == Name::None)
                CHECK(old.part->file.size().value() == 3 * BLOCK);
            else
                CHECK(dstd::fs::file_size(old.part->path).value() == 3 * BLOCK);
            // A holder of a part keeps its charge.
            {
                const auto next = file->place(3 * BLOCK);
                CHECK(next.part->dir == folders.second.path);
                CHECK(next.at == 0);
            }
            CHECK(live() - before == 8 * BLOCK);
            dstd::String all;
            for (std::size_t i = 0; i < 8; ++i) all += block(i);
            CHECK(read(*file, 0, 8 * BLOCK) == all);
            CHECK(read(*file, 3 * BLOCK - 7, 20) ==
                  all.substr(3 * BLOCK - 7, 20));
            // The mark is in the first part, and the full folder is asked
            // again after it.
            file->rewind(2 * BLOCK);
            CHECK(live() - before == 2 * BLOCK);
            CHECK(add(*file, 9).value() == 2 * BLOCK);
            CHECK(file->place(2 * BLOCK).part == old.part);
            CHECK(read(*file, BLOCK, 2 * BLOCK) == block(1) + block(9));
        }
        CHECK(live() == before);
        CHECK(files_below(folders.first.path) == 0);
        CHECK(files_below(folders.second.path) == 0);
        CHECK(dftu_utils_test::list_dir(folders.first.path).empty());
    }
}

TEST_CASE("a reader goes over the border of two parts") {
    SpillFolders folders;
    folders.first.room = 3 * BLOCK;
    const dstd::SharedPtr<SpillFile> file =
        dstd::to_shared_ptr(SpillFile::create(Name::Kept).value());
    dstd::String all;
    for (std::size_t i = 0; i < 6; ++i) {
        REQUIRE(add(*file, i).has_value());
        all += block(i);
    }
    REQUIRE(file->close().has_value());
    // It lets the handle of a part go before it opens the next one.
    dftu_utils_test::FewFiles few;
    few.leave(1);
    auto reader = SpillFile::Reader::open(file).value();
    dstd::String got(all.size(), '\0');
    constexpr std::size_t WINDOW = 700;
    for (std::size_t at = 0; at < all.size(); at += WINDOW)
        REQUIRE(
            reader.read(at, got.data() + at, std::min(WINDOW, all.size() - at))
                .has_value());
    CHECK(got == all);
}

TEST_CASE("the taken share of one disk sends the file to the next") {
    SpillFolders folders;
    const dftu_utils_test::ScopedEnv limit(common::constants::SPILL_LIMIT_ENV,
                                           "80%");
    folders.first.free = 10 * BLOCK;
    const auto file = SpillFile::create().value();
    // The free space stays as it is, so each write takes its own 8000 bytes.
    const dstd::String large = block(0, 8 * BLOCK + 1);
    CHECK(file->append(large.data(), large.size()).value() == 0);
    CHECK(file->place(0).part->dir == folders.second.path);
    CHECK(folders.first.writes == 0);
}

TEST_CASE("bytes on their way to a disk are not free for another writer") {
    SpillFolders folders;
    const dftu_utils_test::ScopedEnv limit(common::constants::SPILL_LIMIT_ENV,
                                           "80%");
    folders.first.free = 10000;
    common::SpillCharge one(common::spill_dir().value());
    common::SpillCharge two(common::spill_dir().value());
    REQUIRE_FALSE(one.take(5000, 5000).has_value());
    const auto refused = two.take(5000, 5000);
    REQUIRE(refused.has_value());
    CHECK(refused->stop == common::SpillStop::Share);
    // The disk shows them now.
    folders.first.free = 5000;
    one.written(5000);
    CHECK_FALSE(two.take(3000, 3000).has_value());
    two.written(3000);
}

TEST_CASE("a full disk is not tried again under another folder") {
    SpillFolders folders;
    folders.second.disk = folders.first.disk;
    folders.first.room = BLOCK;
    const auto file = SpillFile::create().value();
    REQUIRE(add(*file, 0).has_value());
    const std::uint64_t before = live();
    const auto past = add(*file, 1);
    REQUIRE_FALSE(past.has_value());
    CHECK(past.error().is(dstd::Condition::NoSpace));
    CHECK(folders.second.writes == 0);
    CHECK(live() == before);
    CHECK(file->size() == BLOCK);
    SUBCASE("but a quota counts for its folder only") {
        folders.first.error = EDQUOT;
        CHECK(add(*file, 1).value() == BLOCK);
        CHECK(file->place(BLOCK).part->dir == folders.second.path);
    }
}

TEST_CASE("with every folder full one error tells of each") {
    SpillFolders folders;
    folders.first.room = 2 * BLOCK;
    folders.second.room = BLOCK;
    folders.first.free = 3 << 20;
    folders.second.free = 5 << 20;
    const auto file = SpillFile::create().value();
    for (std::size_t i = 0; i < 3; ++i) REQUIRE(add(*file, i).has_value());
    folders.first.room = 0;
    const std::uint64_t before = live();
    const auto past = add(*file, 3);
    REQUIRE_FALSE(past.has_value());
    CHECK(past.error().is(dstd::Condition::NoSpace));
    const dstd::String text(past.error().message());
    INFO("error " << dstd::StringView(text));
    CHECK(text.find(dstd::fmt<"'{}' (">(folders.first.path.str())) !=
          dstd::String::npos);
    CHECK(text.find(dstd::fmt<"'{}' (">(folders.second.path.str())) !=
          dstd::String::npos);
    CHECK(text.find("No space left on device; 3.0 MB free, 2.0 KB of our spill "
                    "files there") != dstd::String::npos);
    CHECK(text.find("5.0 MB free") != dstd::String::npos);
    CHECK(text.find("DFTRACER_UTILS_SPILL_DIR") != dstd::String::npos);
    // It changed nothing, so the file goes on when there is room.
    CHECK(live() == before);
    CHECK(file->size() == 3 * BLOCK);
    CHECK(read(*file, 2 * BLOCK, BLOCK) == block(2));
    folders.first.room = -1;
    CHECK(add(*file, 3).value() == 3 * BLOCK);
    CHECK(file->place(3 * BLOCK).part->dir == folders.first.path);
}

TEST_CASE("a failed write or a limit in bytes is an error at once") {
    SpillFolders folders;
    SUBCASE("a disk that fails") {
        folders.first.room = 0;
        folders.first.error = EIO;
        const auto file = SpillFile::create().value();
        const auto failed = add(*file, 0);
        REQUIRE_FALSE(failed.has_value());
        CHECK(common::errorcode_of(failed.error()) == common::ErrorCode::Io);
        CHECK(live() == 0);
    }
    SUBCASE("a limit") {
        const dftu_utils_test::ScopedEnv limit(
            common::constants::SPILL_LIMIT_ENV, "1500");
        const auto file = SpillFile::create().value();
        REQUIRE(add(*file, 0).has_value());
        const auto past = add(*file, 1);
        REQUIRE_FALSE(past.has_value());
        CHECK(past.error().is(dstd::Condition::NoSpace));
        CHECK(file->size() == BLOCK);
    }
    CHECK(folders.second.writes == 0);
}

TEST_CASE("a full folder comes last until no spill byte is held") {
    SpillFolders folders;
    folders.first.room = 0;
    const auto dir_of = [](const SpillFile& file) {
        return file.place(0).part->dir;
    };
    {
        const auto file = SpillFile::create().value();
        REQUIRE(add(*file, 0).has_value());
        CHECK(folders.first.refused == 1);
        const auto next = SpillFile::create().value();
        CHECK(dir_of(*next) == folders.second.path);
        CHECK(common::spill_dir().value() == folders.second.path);
        // It is asked again when the others are full too.
        folders.first.room = -1;
        folders.second.room = 0;
        REQUIRE(add(*next, 1).has_value());
        CHECK(dir_of(*next) == folders.first.path);
        CHECK(common::spill_dir().value() == folders.first.path);
        folders.first.room = 0;
        const auto last = SpillFile::create().value();
        CHECK_FALSE(add(*last, 2).has_value());
    }
    const auto fresh = SpillFile::create().value();
    CHECK(dir_of(*fresh) == folders.first.path);
}

TEST_CASE("threads that append while a folder fills up lose nothing") {
    constexpr std::size_t THREADS = 16;
    constexpr std::size_t EACH = 50;
    for (const Name name : {Name::None, Name::Kept}) {
        SpillFolders folders;
        folders.first.room = THREADS * EACH / 3 * BLOCK;
        const std::uint64_t before = live();
        const auto file = SpillFile::create(name).value();
        std::mutex mu;
        dstd::Vector<dstd::Pair<std::uint64_t, std::size_t>> places;
        std::size_t bad = 0;
        dstd::Vector<dstd::Thread> threads;
        for (std::size_t t = 0; t < THREADS; ++t)
            threads.emplace_back([&, t] {
                for (std::size_t i = 0; i < EACH; ++i) {
                    const std::size_t id = t * EACH + i;
                    const auto at = add(*file, id);
                    dstd::String back(BLOCK, '\0');
                    const bool is_good = at &&
                                         file->read(*at, back.data(), BLOCK) &&
                                         back == block(id);
                    const std::lock_guard lock(mu);
                    bad += !is_good;
                    if (at) places.emplace_back(*at, id);
                }
            });
        for (auto& thread : threads) thread.join();
        CHECK(bad == 0);
        REQUIRE(places.size() == THREADS * EACH);
        CHECK(folders.first.refused == 1);
        CHECK(file->size() == THREADS * EACH * BLOCK);
        CHECK(live() - before == file->size());
        std::sort(places.begin(), places.end());
        for (std::size_t i = 0; i < places.size(); ++i) {
            REQUIRE(places[i].first == i * BLOCK);
            REQUIRE(read(*file, i * BLOCK, BLOCK) == block(places[i].second));
        }
    }
}

TEST_CASE("a sort goes on in the second folder") {
    struct Less {
        bool operator()(std::uint64_t a, std::uint64_t b) const {
            return a < b;
        }
    };
    constexpr std::uint64_t COUNT = 20000;
    SpillFolders folders;
    folders.first.room = 30000;
    common::ExternalSorter<std::uint64_t, Less> sorter(Less{}, 16 << 10);
    for (std::uint64_t i = 0; i < COUNT; ++i)
        REQUIRE(sorter.add(i * 7919 % COUNT).has_value());
    std::uint64_t next = 0;
    std::uint64_t bad = 0;
    REQUIRE(
        sorter.drain([&](std::uint64_t v) { bad += v != next++; }).has_value());
    CHECK(next == COUNT);
    CHECK(bad == 0);
    CHECK(folders.first.refused == 1);
    CHECK(folders.second.writes > 0);
}

TEST_CASE(
    "a pass of a sort goes on in the second folder or ends with an error") {
    struct Less {
        bool operator()(std::uint64_t a, std::uint64_t b) const {
            return a < b;
        }
    };
    constexpr std::uint64_t COUNT = 80 * 256;
    // Full runs, so the first write of the merge is that of a pass, and a pass
    // passes the room of its file.
    for (const bool has_second : {true, false}) {
        CAPTURE(has_second);
        const std::uint64_t before = live();
        SpillFolders folders;
        {
            common::ExternalSorter<std::uint64_t, Less> sorter(Less{}, 2 << 10);
            for (std::uint64_t i = 0; i < COUNT; ++i)
                REQUIRE(sorter.add(i * 7919 % COUNT).has_value());
            const int writes = folders.first.writes;
            REQUIRE(folders.first.refused == 0);
            folders.first.room = COUNT * sizeof(std::uint64_t) / 2;
            if (!has_second) folders.first.error = EIO;
            std::uint64_t next = 0;
            std::uint64_t bad = 0;
            const auto drained =
                sorter.drain([&](std::uint64_t v) { bad += v != next++; });
            CHECK(folders.first.writes > writes + 1);
            CHECK(folders.first.refused >= 1);
            CHECK(bad == 0);
            if (has_second) {
                REQUIRE(drained.has_value());
                CHECK(next == COUNT);
                CHECK(folders.second.writes > 0);
            } else {
                dftu_utils_test::expect_error(drained, common::ErrorCode::Io);
                CHECK(next == 0);
                CHECK(folders.second.writes == 0);
                std::uint64_t one = 0;
                CHECK_FALSE(sorter.next({&one, 1}).has_value());
                CHECK(folders.first.refused == 1);
            }
        }
        CHECK(live() == before);
    }
}

TEST_CASE("old folders of dead processes go from each spill folder") {
    SpillFolders folders;
    const dstd::String own = common::detail::owned_prefix("dftu_spill");
    const dstd::StringView host = dstd::StringView(own).substr(
        0, own.size() - dstd::fmt<"{}_">(::getpid()).size());
    const dstd::String dead = dstd::fmt<"{}2147483646_0">(host);
    for (const auto* folder : {&folders.first, &folders.second})
        REQUIRE(dstd::fs::create_directories(folder->path / dead).has_value());
    folders.first.room = 0;
    const auto file = SpillFile::create(Name::Kept).value();
    REQUIRE(add(*file, 0).has_value());
    for (const auto* folder : {&folders.first, &folders.second})
        CHECK_FALSE(dstd::fs::exists(folder->path / dead).value());
}

TEST_CASE("a cut that fails keeps the charge of the bytes on the disk") {
    for (const Name name : {Name::None, Name::Kept}) {
        SpillFolders folders;
        folders.first.cut_error = EIO;
        folders.first.room = BLOCK;
        const std::uint64_t before = live();
        const auto file = SpillFile::create(name).value();
        REQUIRE(add(*file, 0).has_value());
        REQUIRE(add(*file, 1).has_value());
        const auto first = file->place(0).part;
        CHECK(first->charge->bytes() == 2 * BLOCK);
        CHECK(live() - before == 3 * BLOCK);
        // The next block takes the place of the bytes that stayed.
        folders.first.room = -1;
        file->rewind(BLOCK);
        REQUIRE(add(*file, 2).value() == BLOCK);
        CHECK(file->place(BLOCK).part == first);
        CHECK(first->charge->bytes() == 2 * BLOCK);
        CHECK(read(*file, 0, 2 * BLOCK) == block(0) + block(2));
        file->rewind(BLOCK);
        CHECK(first->charge->bytes() == 2 * BLOCK);
        folders.first.cut_error = 0;
        file->rewind(0);
        CHECK(live() == before);
    }
}

TEST_CASE("a rewind to the end of a part does not hide that it was cut") {
    SpillFolders folders;
    folders.first.room = BLOCK;
    const auto file = SpillFile::create(Name::Kept).value();
    REQUIRE(add(*file, 0).has_value());
    REQUIRE(add(*file, 1).has_value());
    REQUIRE(dstd::fs::resize_file(file->place(0).part->path, 10).has_value());
    file->rewind(BLOCK);
    char byte = 0;
    const auto got = file->read(500, &byte, 1);
    REQUIRE_FALSE(got.has_value());
    CHECK(got.error().message().find("was cut from 1000 to 10 bytes") !=
          dstd::StringView::npos);
}

TEST_CASE("an append to a closed file that something cut is an error") {
    const SpillRoot root;
    const auto file = SpillFile::create(Name::Kept).value();
    REQUIRE(add(*file, 0).has_value());
    REQUIRE(add(*file, 1).has_value());
    REQUIRE(file->close().has_value());
    const dstd::Path path = file->place(0).part->path;
    REQUIRE(dstd::fs::resize_file(path, 10).has_value());
    const auto got = add(*file, 2);
    REQUIRE_FALSE(got.has_value());
    CHECK(got.error().message().find("was cut from 2000 to 10 bytes") !=
          dstd::StringView::npos);
    file->rewind(BLOCK);
    CHECK(dstd::fs::file_size(path).value() == 10);
}

TEST_CASE("a close that failed fails again until a rewind") {
    SpillFolders folders;
    const auto file = SpillFile::create(Name::Kept).value();
    REQUIRE(add(*file, 0).has_value());
    REQUIRE(file->close().has_value());
    REQUIRE(add(*file, 1).has_value());
    folders.first.close_error = EIO;
    REQUIRE_FALSE(file->close().has_value());
    folders.first.close_error = 0;
    CHECK_FALSE(file->close().has_value());
    file->rewind(BLOCK);
    REQUIRE(file->close().has_value());
    REQUIRE(add(*file, 2).value() == BLOCK);
    REQUIRE(file->close().has_value());
    CHECK(read(*file, 0, 2 * BLOCK) == block(0) + block(2));
    // The next folder needs the close of the one before.
    folders.first.room = 0;
    folders.first.close_error = EIO;
    REQUIRE_FALSE(add(*file, 3).has_value());
    folders.first.close_error = 0;
    file->rewind(2 * BLOCK);
    REQUIRE(add(*file, 3).value() == 2 * BLOCK);
    REQUIRE(file->close().has_value());
    CHECK(read(*file, 2 * BLOCK, BLOCK) == block(3));
}

TEST_CASE("past the file size limit a full folder sends the file to the next") {
    for (const int error : {ENOSPC, EDQUOT}) {
        SpillFolders folders;
        const dftu_utils_test::SmallFiles small(BLOCK);
        const auto file = SpillFile::create(Name::Kept).value();
        REQUIRE(add(*file, 0).has_value());
        folders.first.create_error = error;
        REQUIRE(add(*file, 1).value() == BLOCK);
        CHECK(file->place(0).part->dir == folders.first.path);
        CHECK(file->place(BLOCK).part->dir == folders.second.path);
        // No file is made for a block that no file can hold.
        const int made = folders.first.creates + folders.second.creates;
        const dstd::String large = block(0, BLOCK + 1);
        CHECK_FALSE(file->append(large.data(), large.size()).has_value());
        CHECK(folders.first.creates + folders.second.creates == made);
    }
}

TEST_CASE("the close of a file with no bytes does not fail the next one") {
    SpillFolders folders;
    folders.first.room = 0;
    folders.first.close_error = EIO;
    const auto file = SpillFile::create(Name::Kept).value();
    REQUIRE(add(*file, 0).has_value());
    CHECK(read(*file, 0, BLOCK) == block(0));
    // One with bytes lost some of them.
    folders.second.room = BLOCK;
    folders.second.close_error = EIO;
    folders.first.room = -1;
    const auto lost = add(*file, 1);
    REQUIRE_FALSE(lost.has_value());
    CHECK(common::errorcode_of(lost.error()) == common::ErrorCode::Io);
    CHECK(file->size() == BLOCK);
}

TEST_CASE("a reader that could not open its file can try again") {
    SpillFolders folders;
    folders.first.room = BLOCK;
    const dstd::SharedPtr<SpillFile> file =
        dstd::to_shared_ptr(SpillFile::create(Name::Kept).value());
    REQUIRE(add(*file, 0).has_value());
    REQUIRE(add(*file, 1).has_value());
    REQUIRE(file->close().has_value());
    const dstd::Path away = folders.second.path / "away";
    dstd::String text(BLOCK, '\0');
    {
        const dstd::Path& path = file->place(0).part->path;
        REQUIRE(dstd::fs::rename(path, away).has_value());
        CHECK_FALSE(SpillFile::Reader::open(file).has_value());
        REQUIRE(dstd::fs::rename(away, path).has_value());
    }
    auto reader = SpillFile::Reader::open(file).value();
    const dstd::Path& path = file->place(BLOCK).part->path;
    REQUIRE(dstd::fs::rename(path, away).has_value());
    CHECK_FALSE(reader.read(BLOCK, text.data(), BLOCK).has_value());
    REQUIRE(dstd::fs::rename(away, path).has_value());
    CHECK(reader.read(BLOCK, text.data(), BLOCK).has_value());
    CHECK(text == block(1));
    CHECK(reader.read(0, text.data(), BLOCK).has_value());
    CHECK(text == block(0));
}

TEST_CASE("a reader leaves no memory in its pool") {
    const SpillRoot root;
    const dstd::SharedPtr<SpillFile> file =
        dstd::to_shared_ptr(SpillFile::create(Name::Kept).value());
    REQUIRE(add(*file, 0).has_value());
    auto pool = memory::detail::current_pool().child("reader");
    REQUIRE(pool);
    {
        const memory::detail::Scope scope{*pool};
        const auto reader = SpillFile::Reader::open(file).value();
        CHECK(pool->live() > 0);
    }
    CHECK(pool->live() == 0);
}

TEST_CASE("the first file of a folder leaves no memory in its pool") {
    const SpillRoot root;
    auto pool = memory::detail::current_pool().child("first file");
    REQUIRE(pool);
    {
        const memory::detail::Scope scope{*pool};
        const auto file = SpillFile::create(Name::Kept).value();
        REQUIRE(add(*file, 0).has_value());
        CHECK(pool->live() > 0);
    }
    CHECK(pool->live() == 0);
}

TEST_CASE("the copies of a reader need one handle for a part") {
    const SpillRoot root;
    const dstd::SharedPtr<SpillFile> file =
        dstd::to_shared_ptr(SpillFile::create(Name::Kept).value());
    REQUIRE(add(*file, 0).has_value());
    REQUIRE(file->close().has_value());
    dftu_utils_test::FewFiles few;
    few.leave(1);
    const auto first = SpillFile::Reader::open(file).value();
    dstd::Vector<SpillFile::Reader> readers(10, first);
    readers.push_back(SpillFile::Reader::open(file).value());
    dstd::String text(BLOCK, '\0');
    std::size_t good = 0;
    for (SpillFile::Reader& reader : readers)
        good +=
            reader.read(0, text.data(), BLOCK).has_value() && text == block(0);
    CHECK(good == readers.size());
}

TEST_CASE("every folder on a full disk tells its free space") {
    SpillFolders folders;
    folders.second.disk = folders.first.disk;
    folders.first.room = 0;
    folders.second.free = 5 << 20;
    const auto file = SpillFile::create().value();
    const auto past = add(*file, 0);
    REQUIRE_FALSE(past.has_value());
    const dstd::String text(past.error().message());
    INFO("error " << dstd::StringView(text));
    CHECK(text.find(dstd::fmt<"on the same full disk as '{}'; 5.0 MB free">(
              folders.first.path.str())) != dstd::String::npos);
}
#endif
