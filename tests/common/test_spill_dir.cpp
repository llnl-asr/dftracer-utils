// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <capture_log.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/scratch.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/common/spill_dir_internal.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_file.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <scoped_env.h>
#include <sys/stat.h>
#include <testing_utilities.h>
#include <unix_process.h>
#include <working_directory.h>
#if DFTRACER_UTILS_TEST_PROBES
#include <disk_room.h>
#include <spill_folders.h>
#endif

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <thread>
#include <utility>

using namespace dftracer::utils;

namespace {

// A test directory under the working directory, which ctest puts in the build
// tree on disk. The system temp directory may be tmpfs, which the spill
// directory refuses as a fallback and warns about.
class DiskDir {
   public:
    explicit DiskDir(dstd::StringView tag)
        : path_(dstd::fs::current_path().value() /
                (dstd::fmt<"{}_{}_{}">(tag, ::getpid(), next_id()))) {
        REQUIRE(dstd::fs::remove_all(path_).has_value());
        REQUIRE(dstd::fs::create_directories(path_).has_value());
    }
    DiskDir(const DiskDir&) = delete;
    DiskDir& operator=(const DiskDir&) = delete;
    ~DiskDir() { dstd::fs::remove_all(path_).discard(); }
    const dstd::Path& path() const { return path_; }

   private:
    static unsigned next_id() {
        static unsigned id = 0;
        return id++;
    }
    dstd::Path path_;
};

// The first usable one of `dirs`, none of them named by the variable.
dstd::Result<dstd::Path> first_of(dstd::Span<const dstd::Path> dirs,
                                  dstd::PathView work = {}) {
    common::detail::SpillDirs all;
    all.dirs.assign(dirs.begin(), dirs.end());
    all.work = dstd::Path(work);
    dstd::Vector<common::detail::SpillTry> tried;
    dstd::Path first;
    auto made = common::detail::make_in_spill_dirs(
        all, tried, "use", [&](dstd::PathView at) {
            first = dstd::Path(at);
            return dstd::Result<void>();
        });
    if (!made) return made.error();
    return first;
}

common::logger::Config warnings() {
    common::logger::Config config;
    config.level = common::logger::Level::Warn;
    return config;
}

// Takes `folder` away under an open spill file. A network disk keeps the open
// file in it, so only a rename works there. Windows refuses that rename.
void take_away(const dstd::Path& folder) {
    const dstd::Path aside(dstd::fmt<"{}.gone">(folder.str()));
    REQUIRE((dstd::fs::rename(folder, aside).has_value() ||
             ::rmdir(folder.c_str()) == 0));
}

// Whether `charge` takes `bytes` for a file of that size.
bool admit(common::SpillCharge& charge, std::uint64_t bytes) {
    if (charge.take(bytes, bytes)) return false;
    charge.written(bytes);
    return true;
}

std::size_t count_of(dstd::StringView text, dstd::StringView what) {
    std::size_t n = 0;
    for (std::size_t at = text.find(what); at != dstd::StringView::npos;
         at = text.find(what, at + 1))
        ++n;
    return n;
}

}  // namespace

TEST_CASE("a list names each folder once and in its order") {
    const auto names = [](dstd::StringView env) {
        dstd::String out;
        for (const auto& dir : common::detail::named_spill_dirs(env).dirs)
            dstd::fmt_append<"{} ">(out, dir.str());
        return out;
    };
    const dstd::Path root = dftu_utils_test::root_directory();
    const dstd::String a((root / "a").str());
    const dstd::String b((root / "b").str());
    const dstd::String both = dstd::fmt<"{} {} ">(b, a);
    CHECK(names(dftu_utils_test::path_list({b, a})) == both);
    CHECK(names(dftu_utils_test::path_list({"", b, "", a, b, ""})) == both);
    CHECK(names(b) == dstd::fmt<"{} ">(b));
    CHECK(names(dftu_utils_test::path_list({"", "", ""})) == "");
    CHECK(names("") == "");
}

TEST_CASE("an unset variable gives every folder that today's search finds") {
    const DiskDir d("spill_dirs_found");
    const dftu_utils_test::ScopedEnv unset(common::constants::SPILL_DIR_ENV);
    const dftu_utils_test::ScopedEnv no_flux("FLUX_JOB_TMPDIR");
    const dftu_utils_test::ScopedEnv tmp("TMPDIR", d.path());
    const auto all = common::detail::spill_dirs().value();
    CHECK_FALSE(all.is_named);
    REQUIRE(all.dirs.size() >= 2);
    CHECK(all.dirs[0].str() == d.path().str());
    const auto& roots = common::local_spill_roots();
    for (std::size_t i = 0; i < roots.size(); ++i)
        CHECK(all.dirs[1 + i].str() == roots[i].str());
    // So does one that names none.
    const dftu_utils_test::ScopedEnv empty(
        common::constants::SPILL_DIR_ENV, dftu_utils_test::path_list({"", ""}));
    CHECK_FALSE(common::detail::spill_dirs().value().is_named);
}

TEST_CASE("a set variable is the spill directory and is created") {
    DiskDir d("spill_dir_env");
    const dstd::Path want = d.path() / "nested" / "spill";
    dftu_utils_test::ScopedEnv env(common::constants::SPILL_DIR_ENV, want);
    auto dir = dftracer::utils::common::spill_dir();
    REQUIRE(dir.has_value());
    CHECK(dir->str() == want);
    CHECK(dstd::fs::is_directory(want).value());
}

TEST_CASE("a spill directory given by a relative path stays where it is") {
    const DiskDir d("spill_dir_relative");
    REQUIRE(dstd::fs::create_directories(d.path() / "job").has_value());
    const dftu_utils_test::ScopedEnv no_flux("FLUX_JOB_TMPDIR");
    const dftu_utils_test::ScopedEnv tmp("TMPDIR", "job");
    const dftu_utils_test::ScopedEnv limit(common::constants::SPILL_LIMIT_ENV,
                                           "0.00000000001%");
    const dftu_utils_test::WorkingDirectory in_dir(d.path());
    const dstd::Path here = dstd::fs::current_path().value();
    {
        const dftu_utils_test::ScopedEnv unset(
            common::constants::SPILL_DIR_ENV);
        CHECK(common::spill_dir().value().str() == (here / "job").str());
    }
    const dftu_utils_test::ScopedEnv env(common::constants::SPILL_DIR_ENV,
                                         "spill");
    CHECK(common::spill_dir().value().str() == (here / "spill").str());
    // It has a parent to ask when it is gone.
    auto file = common::SpillFile::create().value();
    take_away(dstd::Path("spill"));
    const dstd::Vector<char> bytes(std::size_t{1} << 20, 'x');
    CHECK_FALSE(file->append(bytes.data(), bytes.size()).has_value());
}

TEST_CASE("a set variable that cannot be used is an error naming it") {
    DiskDir d("spill_dir_bad");
    const dstd::Path file = d.path() / "file";
    dftu_utils_test::FileOut(file) << "x";
    dftu_utils_test::ScopedEnv env(common::constants::SPILL_DIR_ENV, file);
    auto dir = dftracer::utils::common::spill_dir();
    REQUIRE_FALSE(dir.has_value());
    CHECK(dir.error().message().find("DFTRACER_UTILS_SPILL_DIR") !=
          dstd::String::npos);
}

TEST_CASE("an unset variable gives a writable directory that is not RAM") {
    dftu_utils_test::ScopedEnv env(common::constants::SPILL_DIR_ENV);
    auto dir = dftracer::utils::common::spill_dir();
    REQUIRE(dir.has_value());
    CHECK(dstd::fs::is_directory(dir->c_str()).value());
    CHECK_FALSE(dftracer::utils::common::is_memory_filesystem(
        dftracer::utils::common::filesystem_kind(*dir)));
    const dstd::Path probe = dstd::Path(dir->c_str()) / "dftu_probe";
    dftu_utils_test::FileOut out(probe);
    CHECK(out.good());
    out.close();
    dstd::fs::remove(probe).discard();
}

TEST_CASE("the temp folder of the job comes before the local disk") {
    const DiskDir d("spill_dir_job");
    const dstd::Path flux = d.path() / "flux";
    const dstd::Path tmp = d.path() / "tmp";
    REQUIRE(dstd::fs::create_directories(flux).has_value());
    REQUIRE(dstd::fs::create_directories(tmp).has_value());
    const dftu_utils_test::ScopedEnv unset(common::constants::SPILL_DIR_ENV);
    const dftu_utils_test::ScopedEnv tmp_var("TMPDIR", tmp);
    {
        const dftu_utils_test::ScopedEnv var("FLUX_JOB_TMPDIR", flux);
        CHECK(common::spill_dir().value().str() == flux.str());
        const dftu_utils_test::ScopedEnv set(common::constants::SPILL_DIR_ENV,
                                             d.path());
        CHECK(common::spill_dir().value().str() == d.path().str());
    }
    {
        const dftu_utils_test::ScopedEnv var("FLUX_JOB_TMPDIR",
                                             d.path() / "gone");
        CHECK(common::spill_dir().value().str() == tmp.str());
        CHECK_FALSE(dstd::fs::exists(d.path() / "gone").value());
    }
    const dftu_utils_test::ScopedEnv no_flux("FLUX_JOB_TMPDIR");
    CHECK(common::spill_dir().value().str() == tmp.str());
#if defined(__APPLE__)
    char system[1024];
    REQUIRE(::confstr(_CS_DARWIN_USER_TEMP_DIR, system, sizeof(system)) > 0);
    const dftu_utils_test::ScopedEnv system_var("TMPDIR", system);
    CHECK(common::spill_dir().value().str() != system);
#endif
}

#ifndef _WIN32
TEST_CASE("a TMPDIR that is only /tmp is nobody's choice") {
    const DiskDir d("spill_dir_tmp");
    const dftu_utils_test::ScopedEnv unset(common::constants::SPILL_DIR_ENV);
    const dftu_utils_test::ScopedEnv no_flux("FLUX_JOB_TMPDIR");
    const auto without = [] {
        const dftu_utils_test::ScopedEnv no_tmp("TMPDIR");
        return common::spill_dir().value();
    }();
    const dstd::Path link = d.path() / "link";
    if (!dftu_utils_test::has_symlink(dstd::PathView("/tmp"), link)) return;
    for (const char* same : {"/tmp", "/tmp/", link.c_str()}) {
        CAPTURE(same);
        const dftu_utils_test::ScopedEnv tmp_var("TMPDIR", same);
        CHECK(common::spill_dir().value().str() == without.str());
    }
    if (common::is_memory_filesystem(common::filesystem_kind("/tmp"))) return;
    const dftu_utils_test::ScopedEnv flux("FLUX_JOB_TMPDIR", "/tmp");
    CHECK(common::spill_dir().value().str() == "/tmp");
}
#endif

TEST_CASE("the working directory on a network disk comes before the home") {
    using common::FilesystemKind;
    using common::detail::spill_fallbacks;
    const dstd::Path home =
        dstd::PathView("/h") / ".cache" / "dftracer-utils" / "spill";
    for (const auto kind : {FilesystemKind::Lustre, FilesystemKind::Nfs}) {
        const auto dirs = spill_fallbacks("/tmp", "/p/lustre/run", kind, "/h");
        REQUIRE(dirs.size() == 3);
        CHECK(dirs[0].str() == "/tmp");
        CHECK(dirs[1] ==
              dstd::PathView("/p/lustre/run") / ".dftracer-utils-spill");
        CHECK(dirs[2] == home);
    }
    const auto local =
        spill_fallbacks("", "/work", FilesystemKind::Local, "/h");
    REQUIRE(local.size() == 1);
    CHECK(local[0] == home);
}

TEST_CASE("child: spill and exit" * doctest::skip()) {
    fresh_process::announce();
    const auto file = common::SpillFile::create();
    REQUIRE(file.has_value());
    REQUIRE((*file)->append("0123456789", 10).has_value());
    const auto kept = common::SpillFile::create(common::SpillFile::Name::Kept);
    REQUIRE(kept.has_value());
    CHECK((*kept)->append("0123456789", 10).has_value());
}

TEST_CASE("child: spill in the working directory and exit" * doctest::skip()) {
    fresh_process::announce();
    const dstd::Path work(common::Env::get("DFTU_TEST_WORK").value());
    const dstd::Path hidden = work / common::detail::WORK_SPILL_DIR;
    const auto dir = first_of(common::detail::spill_fallbacks(
                                  "", work, common::FilesystemKind::Lustre, ""),
                              hidden);
    REQUIRE(dir.has_value());
    CHECK(dir->str() == hidden.str());
    common::SpillCharge charge(*dir);
    CHECK(admit(charge, 10));
}

TEST_CASE("child: a kept file outlives the shutdown" * doctest::skip()) {
    fresh_process::announce();
    const dstd::Path work(common::Env::get("DFTU_TEST_WORK").value());
    const dstd::Path hidden = work / common::detail::WORK_SPILL_DIR;
    const dstd::Path dir =
        first_of(dstd::Span<const dstd::Path>(&hidden, 1), hidden).value();
    auto part = dstd::make_shared<common::SpillPart>();
    part->charge = dstd::make_shared<common::SpillCharge>(dir);
    part->home = common::detail::private_dir(dir).value();
    dstd::shutdown();
    CHECK(dstd::fs::exists(part->home->path()).value());
    part.reset();
    CHECK_FALSE(dstd::fs::exists(hidden).value());
}

TEST_CASE("an empty spill folder of the working directory goes at the end") {
    const DiskDir d("spill_dir_work");
    const dstd::Path hidden = d.path() / common::detail::WORK_SPILL_DIR;
    const dftu_utils_test::ScopedEnv work("DFTU_TEST_WORK", d.path());
    const auto run = [] {
        return fresh_process::run("child: spill in the working directory*",
                                  300000)
            .ok();
    };
    REQUIRE(run());
    CHECK_FALSE(dstd::fs::exists(hidden).value());
    CHECK(dstd::fs::exists(d.path()).value());
    REQUIRE(fresh_process::run("child: a kept file outlives*", 300000).ok());
    CHECK_FALSE(dstd::fs::exists(hidden).value());
    // Another process still has a query there.
    REQUIRE(dstd::fs::create_directories(hidden / "query").has_value());
    REQUIRE(run());
    CHECK(dstd::fs::exists(hidden / "query").value());
    REQUIRE(dstd::fs::remove_all(hidden).has_value());
    // A link of the user stays, and what it names.
    const dstd::Path target = d.path() / "target";
    REQUIRE(dstd::fs::create_directories(target).has_value());
    if (!dftu_utils_test::has_symlink(target, hidden)) return;
    REQUIRE(run());
    CHECK(dstd::fs::lstat(hidden).has_value());
    CHECK(dstd::fs::exists(target).value());
    REQUIRE(dstd::fs::remove(hidden).has_value());
    // So does a folder that the variable names.
    const dftu_utils_test::ScopedEnv env(common::constants::SPILL_DIR_ENV,
                                         hidden);
    REQUIRE(fresh_process::run("child: spill and exit", 300000).ok());
    CHECK(dstd::fs::exists(hidden).value());
}

TEST_CASE("a spill folder that another process removes is made again") {
    const DiskDir d("spill_dir_race");
    const dstd::Path dir = d.path() / "spill";
    const dftu_utils_test::ScopedEnv env(common::constants::SPILL_DIR_ENV, dir);
    const auto all = common::detail::named_spill_dirs(dir.str());
    int calls = 0;
    const auto make_after = [&](int removals) {
        calls = 0;
        dstd::Vector<common::detail::SpillTry> tried;
        return common::detail::make_in_spill_dirs(
            all, tried, "create a file in",
            [&](dstd::PathView at) -> dstd::Result<void> {
                CHECK(at.str() == dir.str());
                if (++calls <= removals)
                    REQUIRE(::rmdir(dstd::Path(at).c_str()) == 0);
                auto file = dstd::TempFile::create(at);
                if (!file) return file.error();
                return {};
            });
    };
    CHECK(make_after(3).has_value());
    CHECK(calls == 4);
    const auto never = make_after(1000);
    REQUIRE_FALSE(never.has_value());
    CHECK(calls < 20);
    CHECK(never.error().message().find(dir.str()) != dstd::String::npos);
    // Also for a caller that only asks which folder it is.
    CHECK(common::spill_dir().value() == dir);
    REQUIRE(::rmdir(dir.c_str()) == 0);
    CHECK(common::spill_dir().value() == dir);
    CHECK(dstd::fs::exists(dir).value());
}

TEST_CASE("without a variable or a local disk the first usable fallback wins") {
    DiskDir d("spill_dir_fallback");
    const dstd::Path file = d.path() / "file";
    dftu_utils_test::FileOut(file) << "x";
    const dstd::Path good = d.path() / "cache" / "spill";
    const dstd::Path fallbacks[] = {dstd::Path(file / "sub"), dstd::Path(good)};
    const auto dir = first_of(fallbacks);
    REQUIRE(dir.has_value());
    CHECK(dir->str() == good);
    CHECK(dstd::fs::is_directory(good).value());
}

TEST_CASE("an existing folder that cannot be written is passed over") {
    if (::geteuid() == 0) return;
    DiskDir d("spill_dir_read_only");
    const dstd::Path locked = d.path() / "locked";
    const dstd::Path good = d.path() / "good";
    REQUIRE(dstd::fs::create_directories(locked).has_value());
    REQUIRE(::chmod(locked.c_str(), 0500) == 0);
    const dstd::Path as_fallback[] = {dstd::Path(locked), dstd::Path(good)};
    const auto second = first_of(as_fallback);
    ::chmod(locked.c_str(), 0700);
    REQUIRE(second.has_value());
    CHECK(second->str() == good);
}

TEST_CASE("a folder in use that can no longer be written is passed over") {
    if (::geteuid() == 0) return;
    DiskDir d("spill_dir_locked_later");
    const dstd::Path first = d.path() / "first";
    const dstd::Path good = d.path() / "good";
    const dstd::String both = dstd::fmt<"{}:{}">(first.str(), good.str());
    dftu_utils_test::ScopedEnv env(common::constants::SPILL_DIR_ENV, both);
    REQUIRE(common::spill_dir().value().str() == first);
    REQUIRE(::chmod(first.c_str(), 0500) == 0);
    const auto dir = common::spill_dir();
    ::chmod(first.c_str(), 0700);
    REQUIRE(dir.has_value());
    CHECK(dir->str() == good);
}

TEST_CASE("a small writable mount does not win over a large per-user disk") {
    using dftracer::utils::common::detail::SpillBase;
    SpillBase bases[] = {{dstd::Path("/small"), 30ULL << 20},
                         {dstd::Path("/var/tmp"), 41ULL << 30},
                         {dstd::Path("/home/u/.cache"), 41ULL << 30}};
    common::detail::sort_spill_bases(bases);
    CHECK(bases[0].dir.str() == "/var/tmp");
    CHECK(bases[1].dir.str() == "/home/u/.cache");
    CHECK(bases[2].dir.str() == "/small");
}

TEST_CASE("a RAM-backed fallback is never the spill directory") {
    if (dftracer::utils::common::filesystem_kind("/dev/shm") !=
        dftracer::utils::common::FilesystemKind::Tmpfs) {
        MESSAGE("/dev/shm is not tmpfs here; nothing RAM-backed to refuse");
        return;
    }
    DiskDir d("spill_dir_ram");
    const dstd::Path disk = d.path() / "spill";
    const dstd::String ram = "/dev/shm/dftu_spill_dir_test";
    const dstd::Path both[] = {dstd::Path(ram), dstd::Path(disk)};
    const auto dir = first_of(both);
    REQUIRE(dir.has_value());
    CHECK(dir->str() == disk);
    const dstd::Path only_ram[] = {dstd::Path(ram)};
    const auto none = first_of(only_ram);
    REQUIRE_FALSE(none.has_value());
    CHECK(none.error().message().find("DFTRACER_UTILS_SPILL_DIR") !=
          dstd::String::npos);
    CHECK_FALSE(dstd::fs::exists(ram).value());
}

TEST_CASE("no usable spill directory is an error naming the variable") {
    DiskDir d("spill_dir_none");
    const dstd::Path file = d.path() / "file";
    dftu_utils_test::FileOut(file) << "x";
    const dstd::Path unusable[] = {dstd::Path(file / "sub")};
    const auto dir = first_of(unusable);
    REQUIRE_FALSE(dir.has_value());
    CHECK(dir.error().message().find("DFTRACER_UTILS_SPILL_DIR") !=
          dstd::String::npos);
}

TEST_CASE(
    "a failed spill operation tells the reason, the place and the way out") {
    using common::ErrorCode;
    const auto error = [](dstd::Condition condition, dstd::StringView text) {
        return common::spill_error("write a file in", dstd::PathView("/tmp/x"),
                                   dstd::Error(condition, text))
            .error();
    };
    const auto full =
        error(dstd::Condition::NoSpace, "No space left on device");
    CHECK(full.is(dstd::Condition::NoSpace));
    CHECK(full.message() ==
          "spill: cannot write a file in '/tmp/x' (No space left on device); "
          "free space there or set DFTRACER_UTILS_SPILL_DIR to a directory "
          "with more space");
    const auto refused = error(dstd::Condition::Io, "Permission denied");
    CHECK(common::errorcode_of(refused) == ErrorCode::Io);
    CHECK(refused.message() ==
          "spill: cannot write a file in '/tmp/x' (Permission denied); set "
          "DFTRACER_UTILS_SPILL_DIR to another writable directory");
    // No argument of the caller is missing or wrong.
    CHECK(common::errorcode_of(error(dstd::Condition::NotFound, "gone")) ==
          ErrorCode::Io);
    CHECK(error(dstd::Condition::OutOfMemory, "no memory")
              .is(dstd::Condition::OutOfMemory));
}

TEST_CASE("a temporary file shorter than what went to it is an error") {
    const dstd::PathView path("/tmp/x/run0");
    CHECK(common::check_spill_size(path, 0, 0).has_value());
    CHECK(common::check_spill_size(path, 10, 10).has_value());
    // Another writer may add to the file while it is read.
    CHECK(common::check_spill_size(path, 10, 11).has_value());
    const auto cut = common::check_spill_size(path, 10, 9);
    REQUIRE_FALSE(cut.has_value());
    CHECK(common::errorcode_of(cut.error()) == common::ErrorCode::Io);
    CHECK(cut.error().message() ==
          "spill: the temporary file '/tmp/x/run0' was cut from 10 to 9 bytes "
          "while a query used it");
}

TEST_CASE("a spill limit is a share, a byte size or none") {
    using common::detail::parse_spill_limit;
    const auto share = parse_spill_limit(" 62.5 % ");
    REQUIRE(share.has_value());
    CHECK(share->percent == 62.5);
    CHECK(share->bytes == 0);
    const auto size = parse_spill_limit("500GB");
    REQUIRE(size.has_value());
    CHECK(size->percent == 0);
    CHECK(size->bytes == std::uint64_t{500} << 30);
    const auto none = parse_spill_limit("None");
    REQUIRE(none.has_value());
    CHECK(none->percent == 0);
    CHECK(none->bytes == 0);
    {
        const dftu_utils_test::ScopedEnv unset(
            common::constants::SPILL_LIMIT_ENV);
        CHECK(common::spill_limit().value().percent == 80);
    }
    for (const char* bad :
         {"0%", "101%", "-5%", "%", "0", "0.5", "-1GB", "lots", "80 percent"}) {
        CAPTURE(bad);
        const dftu_utils_test::ScopedEnv var(common::constants::SPILL_LIMIT_ENV,
                                             bad);
        const auto dir = common::spill_dir();
        REQUIRE_FALSE(dir.has_value());
        CHECK(common::errorcode_of(dir.error()) ==
              common::ErrorCode::InvalidArgument);
        CHECK(dir.error().message().find(common::constants::SPILL_LIMIT_ENV) !=
              dstd::String::npos);
        CHECK(dir.error().message().find(bad) != dstd::String::npos);
    }
}

TEST_CASE("the room of a share ends where the rest of the free space starts") {
    using common::detail::spill_room;
    CHECK(spill_room(1000, 1000, 80) == 800);
    CHECK(spill_room(1000, 201, 80) == 1);
    CHECK(spill_room(1000, 200, 80) == 0);
    CHECK(spill_room(1000, 10, 80) == 0);
    // Space that something else gave back may be used too.
    CHECK(spill_room(1000, 5000, 80) == 4800);
    CHECK(spill_room(1000, 7, 100) == 7);
}

TEST_CASE("a byte limit counts the live bytes of all spill files") {
    const DiskDir d("spill_limit_bytes");
    const dftu_utils_test::ScopedEnv dir(common::constants::SPILL_DIR_ENV,
                                         d.path());
    const dftu_utils_test::ScopedEnv limit(common::constants::SPILL_LIMIT_ENV,
                                           "10000");
    const dstd::Vector<char> bytes(4000, 'x');
    auto one = common::SpillFile::create().value();
    auto two = common::SpillFile::create(common::SpillFile::Name::Kept).value();
    REQUIRE(one->append(bytes.data(), bytes.size()).has_value());
    REQUIRE(two->append(bytes.data(), bytes.size()).has_value());
    const auto past = one->append(bytes.data(), bytes.size());
    REQUIRE_FALSE(past.has_value());
    CHECK(past.error().is(dstd::Condition::NoSpace));
    const dstd::String text(past.error().message());
    INFO("error " << dstd::StringView(text));
    CHECK(text.find("DFTRACER_UTILS_SPILL_LIMIT=10000 is reached: 3.9 KB more "
                    "asked, 7.8 KB of spill files held") != dstd::String::npos);
    CHECK(text.find(d.path().str()) != dstd::String::npos);
    CHECK(text.find("DFTRACER_UTILS_SPILL_DIR") != dstd::String::npos);
    CHECK(two->size() == 4000);
    two.reset();
    CHECK(one->append(bytes.data(), bytes.size()).has_value());
}

TEST_CASE("threads that write at once do not pass a byte limit together") {
    const DiskDir d("spill_limit_threads");
    const dftu_utils_test::ScopedEnv dir(common::constants::SPILL_DIR_ENV,
                                         d.path());
    constexpr std::uint64_t LIMIT = 20000;
    const dftu_utils_test::ScopedEnv limit(common::constants::SPILL_LIMIT_ENV,
                                           "20000");
    const std::uint64_t before = common::spill_bytes().live;
    {
        common::SpillCharge charge(d.path());
        std::atomic<std::uint64_t> admitted{0};
        dstd::Vector<dstd::Thread> threads;
        for (int t = 0; t < 8; ++t)
            threads.emplace_back([&] {
                for (int i = 0; i < 5000; ++i)
                    if (admit(charge, 1)) ++admitted;
            });
        for (auto& thread : threads) thread.join();
        CHECK(before + admitted.load() == LIMIT);
        CHECK(charge.bytes() == admitted.load());
        CHECK(common::spill_bytes().live == LIMIT);
    }
    CHECK(common::spill_bytes().live == before);
}

TEST_CASE("a refused append leaves no hole in the file") {
    const DiskDir d("spill_refused");
    const dftu_utils_test::ScopedEnv dir(common::constants::SPILL_DIR_ENV,
                                         d.path());
    const dftu_utils_test::ScopedEnv limit(common::constants::SPILL_LIMIT_ENV,
                                           "5000");
    const dstd::Vector<char> bytes(4000, 'x');
    auto file = common::SpillFile::create().value();
    CHECK(file->append(bytes.data(), 4000).value() == 0);
    CHECK_FALSE(file->append(bytes.data(), 4000).has_value());
    const dstd::ByteView block(bytes.data(), 1000);
    const dstd::Span<const dstd::ByteView> one(&block, 1);
    CHECK_FALSE(file->append_blocks(one, 4096).has_value());
    CHECK(file->size() == 4000);
    CHECK(file->append(bytes.data(), 1000).value() == 4000);
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("a failed append gives its room back") {
    const DiskDir d("spill_failed");
    const dftu_utils_test::ScopedEnv dir(common::constants::SPILL_DIR_ENV,
                                         d.path());
    const dstd::Vector<char> bytes(4000, 'x');
    auto file = common::SpillFile::create().value();
    CHECK(file->append(bytes.data(), 4000).value() == 0);
    const std::uint64_t live = common::spill_bytes().live;
    {
        const dftu_utils_test::DiskRoom none(0);
        CHECK_FALSE(file->append(bytes.data(), 4000).has_value());
    }
    CHECK(common::spill_bytes().live == live);
    CHECK(file->append(bytes.data(), 1000).value() == 4000);
}
#endif

TEST_CASE("a spill folder that is gone is asked for its space by its parent") {
    const DiskDir d("spill_gone");
    const dstd::Path spill = d.path() / "spill";
    const dftu_utils_test::ScopedEnv dir(common::constants::SPILL_DIR_ENV,
                                         spill);
    // So little that no disk has the bytes of this append.
    const dftu_utils_test::ScopedEnv limit(common::constants::SPILL_LIMIT_ENV,
                                           "0.00000000001%");
    auto file = common::SpillFile::create().value();
    take_away(spill);
    const dstd::Vector<char> bytes(std::size_t{1} << 20, 'x');
    const auto past = file->append(bytes.data(), bytes.size());
    REQUIRE_FALSE(past.has_value());
    CHECK(past.error().is(dstd::Condition::NoSpace));
}

#ifndef _WIN32
TEST_CASE("a forked child spills and counts from zero") {
    const DiskDir d("spill_fork");
    const dftu_utils_test::ScopedEnv dir(common::constants::SPILL_DIR_ENV,
                                         d.path());
    auto file = common::SpillFile::create().value();
    REQUIRE(file->append("0123456789", 10).has_value());
    REQUIRE(common::spill_bytes().written >= 10);
    const std::uint64_t live = common::spill_bytes().live;
    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);
    if (pid == 0) {
        ::alarm(60);
        const bool is_fresh = common::spill_bytes().written == 0 &&
                              common::spill_bytes().live == live;
        auto own = common::SpillFile::create();
        const bool is_written = own && (*own)->append("0123", 4).has_value() &&
                                common::spill_bytes().written == 4;
        ::_exit(is_fresh && is_written ? 0 : 1);
    }
    int status = 0;
    REQUIRE(::waitpid(pid, &status, 0) == pid);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
}

TEST_CASE("a forked child leaves the directory of its parent") {
    const DiskDir d("spill_fork_dir");
    const dftu_utils_test::ScopedEnv dir(common::constants::SPILL_DIR_ENV,
                                         d.path());
    dstd::Optional<common::ScopedSpillSubdir> sub(
        common::ScopedSpillSubdir::create_in(d.path(), "dftu_fork").value());
    const dstd::Path made = sub->path();
    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);
    if (pid == 0) {
        ::alarm(60);
        common::ScopedSpillSubdir moved = std::move(*sub);
        {
            const common::ScopedSpillSubdir gone = std::move(moved);
        }
        // The child has its own.
        dstd::Path own;
        {
            const auto fresh =
                common::ScopedSpillSubdir::create_in(d.path(), "dftu_fork");
            if (!fresh) ::_exit(2);
            own = fresh->path();
        }
        ::_exit(dstd::fs::exists(own).value_or(true) ? 3 : 0);
    }
    int status = 0;
    REQUIRE(::waitpid(pid, &status, 0) == pid);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
    CHECK(dstd::fs::exists(made).value());
    sub.reset();
    CHECK_FALSE(dstd::fs::exists(made).value());
}

TEST_CASE("a forked child leaves the spill folder that its parent made") {
    const DiskDir d("spill_fork_work");
    const dstd::Path hidden = d.path() / common::detail::WORK_SPILL_DIR;
    REQUIRE(dstd::fs::create_directories(hidden).has_value());
    dstd::Optional<common::SpillFolder> folder;
    folder.emplace(hidden, dstd::make_shared<common::detail::SpillDisk>(
                               dstd::Optional<std::uint64_t>()));
    folder->is_ours = true;
    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);
    if (pid == 0) {
        ::alarm(20);
        folder.reset();
        ::_exit(0);
    }
    int status = 0;
    REQUIRE(::waitpid(pid, &status, 0) == pid);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
    CHECK(dstd::fs::exists(hidden).value());
    folder.reset();
    CHECK_FALSE(dstd::fs::exists(hidden).value());
}
#endif

TEST_CASE("the written spill bytes stay when the files are gone") {
    const DiskDir d("spill_written");
    const dftu_utils_test::ScopedEnv dir(common::constants::SPILL_DIR_ENV,
                                         d.path());
    const common::SpillBytes before = common::spill_bytes();
    const dstd::Vector<char> bytes(4000, 'x');
    {
        auto file = common::SpillFile::create().value();
        REQUIRE(file->append(bytes.data(), bytes.size()).has_value());
        common::SpillCharge charge(d.path());
        REQUIRE(admit(charge, 500));
        charge.release(500);
        CHECK(common::spill_bytes().live == before.live + 4000);
    }
    CHECK(common::spill_bytes().live == before.live);
    CHECK(common::spill_bytes().written == before.written + 4500);
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("a named folder that takes no new file is told once") {
    if (!DFTRACER_UTILS_LOGGER_WARN_ENABLED) {
        MESSAGE("warnings are compiled out; test not run");
        return;
    }
    const DiskDir disk("spill_create_error");
    dftu_utils_test::SpillFolders folders(disk.path());
    folders.first.create_error = EIO;
    dftu_utils_test::LogText log(warnings());
    for (int i = 0; i < 2; ++i) {
        const auto file = common::SpillFile::create().value();
        REQUIRE(file->append("0123", 4).has_value());
        CHECK(file->place(0).part->dir == folders.second.path);
    }
    const dstd::String text = log.take();
    INFO("log " << dstd::StringView(text));
    CHECK(count_of(text, "cannot be used") == 1);
    CHECK(text.find(folders.first.path.str()) != dstd::String::npos);
}

TEST_CASE("a share stops the writes once other programs took the space") {
    const auto set_free = [](std::int64_t bytes) {
        common::detail::g_spill_free.store(bytes);
    };
    const auto reads = [] { return common::detail::g_spill_free_reads.load(); };
    constexpr std::int64_t GIB = std::int64_t{1} << 30;
    constexpr std::uint64_t MIB = std::uint64_t{1} << 20;
    const DiskDir d("spill_limit_share");
    const dftu_utils_test::ScopedEnv dir(common::constants::SPILL_DIR_ENV,
                                         d.path());
    set_free(100 * GIB);
    common::SpillCharge half = [] {
        const dftu_utils_test::ScopedEnv limit(
            common::constants::SPILL_LIMIT_ENV, "50%");
        return common::SpillCharge(common::spill_dir().value());
    }();
    const auto ask = [&](std::uint64_t bytes) { return admit(half, bytes); };
    // Far from the floor one read is enough for 64 MiB.
    auto before = reads();
    for (int i = 0; i < 65; ++i) REQUIRE(ask(MIB));
    CHECK(reads() - before == 1);
    set_free(50 * GIB + 8 * static_cast<std::int64_t>(MIB));
    REQUIRE(ask(MIB));
    // 7 MiB are left, so the next read comes within an eighth of them.
    set_free(50 * GIB);
    CHECK_FALSE(ask(MIB));
    CHECK(half.bytes() == 66 * MIB);
    {
        const dftu_utils_test::ScopedEnv limit(
            common::constants::SPILL_LIMIT_ENV, "none");
        common::SpillCharge free_of_limit(common::spill_dir().value());
        before = reads();
        CHECK(admit(free_of_limit, 200 * MIB));
        CHECK(reads() == before);
    }
    // A disk with no free byte has no room, and one that cannot be read is no
    // limit.
    set_free(0);
    CHECK_FALSE(ask(MIB));
    set_free(-2);
    CHECK(ask(MIB));
    set_free(-1);
}

TEST_CASE("a share starts again when no spill byte is held") {
    const auto set_free = [](std::int64_t bytes) {
        common::detail::g_spill_free.store(bytes);
    };
    constexpr std::int64_t GIB = std::int64_t{1} << 30;
    const DiskDir d("spill_limit_again");
    const dftu_utils_test::ScopedEnv dir(common::constants::SPILL_DIR_ENV,
                                         d.path());
    const dftu_utils_test::ScopedEnv limit(common::constants::SPILL_LIMIT_ENV,
                                           "80%");
    REQUIRE(common::spill_bytes().live == 0);
    set_free(100 * GIB);
    common::SpillCharge charge(common::spill_dir().value());
    const auto ask = [&](std::int64_t bytes) {
        return admit(charge, static_cast<std::uint64_t>(bytes));
    };
    REQUIRE(ask(GIB));
    // Another program takes the space during the query.
    set_free(10 * GIB);
    CHECK_FALSE(ask(GIB));
    charge.release(charge.bytes());
    // The next query has 80% of what is left.
    CHECK_FALSE(ask(9 * GIB));
    CHECK(ask(7 * GIB));
    CHECK_FALSE(ask(9 * GIB));
    // A disk that is full before the first byte.
    charge.release(charge.bytes());
    set_free(0);
    CHECK_FALSE(ask(1));
    set_free(-1);
}

namespace {

constexpr std::int64_t GIB = std::int64_t{1} << 30;
constexpr std::int64_t MIB = std::int64_t{1} << 20;

// The free space the test sets, under a share of 80%.
class FreeSpace {
   public:
    explicit FreeSpace(std::int64_t bytes)
        : limit_(common::constants::SPILL_LIMIT_ENV, "80%") {
        set(bytes);
    }
    FreeSpace(const FreeSpace&) = delete;
    FreeSpace& operator=(const FreeSpace&) = delete;
    ~FreeSpace() {
        common::detail::g_spill_hook.store(nullptr);
        set(-1);
    }
    void set(std::int64_t bytes) { common::detail::g_spill_free.store(bytes); }

   private:
    dftu_utils_test::ScopedEnv limit_;
};

std::atomic<bool> g_in_read{false};
std::atomic<bool> g_go_on{false};

// The first reader stops in the read until g_go_on.
void stop_first_read(common::detail::SpillPoint point) {
    if (point != common::detail::SpillPoint::FreeRead) return;
    if (g_in_read.exchange(true)) return;
    while (!g_go_on.load()) std::this_thread::yield();
}

// What two threads get, the second one while the first reads the free space.
template <class First, class Second>
dstd::Pair<bool, bool> at_once(First ask_first, Second ask_second) {
    g_in_read = false;
    g_go_on = false;
    common::detail::g_spill_hook.store(&stop_first_read);
    bool first = false;
    bool second = false;
    std::atomic<bool> is_second_done{false};
    dstd::Thread one([&] { first = ask_first(); });
    while (!g_in_read.load()) std::this_thread::yield();
    dstd::Thread two([&] {
        second = ask_second();
        is_second_done = true;
    });
    // A second one that waits for the first is not done before it goes on.
    // Timed, as one yield can take milliseconds on a busy machine.
    const auto end = dstd::steady_now() + std::chrono::milliseconds(20);
    while (!is_second_done.load() && dstd::steady_now() < end)
        std::this_thread::yield();
    g_go_on = true;
    one.join();
    two.join();
    common::detail::g_spill_hook.store(nullptr);
    return {first, second};
}

dstd::Pair<bool, bool> admit_both(common::SpillCharge& charge,
                                  std::int64_t bytes) {
    const auto ask = [&] { return admit(charge, bytes); };
    return at_once(ask, ask);
}

}  // namespace

TEST_CASE("a start that could not be read is read later") {
    const DiskDir d("spill_start_later");
    FreeSpace space(-2);
    common::SpillCharge charge(d.path());
    CHECK(admit(charge, 1));
    space.set(10 * MIB);
    CHECK_FALSE(admit(charge, 65 * MIB));
    CHECK(admit(charge, 7 * MIB));
}

TEST_CASE("each disk has its own start, which its folders share") {
    const DiskDir disk("dftu_spill_disks");
    dftu_utils_test::SpillFolders folders(disk.path());
    const auto set_free = [&](std::int64_t bytes) {
        folders.first.free = bytes;
        folders.second.free = bytes;
    };
    const dftu_utils_test::ScopedEnv limit(common::constants::SPILL_LIMIT_ENV,
                                           "80%");
    bool is_shared = false;
    SUBCASE("two disks") {}
    SUBCASE("one disk") {
        is_shared = true;
        folders.second.disk = folders.first.disk;
    }
    set_free(100 * GIB);
    for (const auto* folder : {&folders.first, &folders.second})
        REQUIRE(dstd::fs::create_directories(folder->path).has_value());
    common::SpillCharge first(folders.first.path);
    common::SpillCharge second(folders.second.path);
    REQUIRE(admit(second, 1));
    second.release(1);
    REQUIRE(admit(first, 1));
    set_free(10 * GIB);
    CHECK(admit(second, GIB) == !is_shared);
    CHECK_FALSE(admit(first, GIB));
}

TEST_CASE("a refused write leaves the next one to be checked") {
    const DiskDir d("spill_refused_check");
    FreeSpace space(100 * GIB);
    common::SpillCharge charge(d.path());
    REQUIRE(admit(charge, 1));
    space.set(0);
    CHECK_FALSE(admit(charge, 100 * MIB));
    CHECK_FALSE(admit(charge, 1));
}

TEST_CASE("the second writer of a query waits for the start of the first") {
    const DiskDir d("spill_start_race");
    FreeSpace space(100 * GIB);
    common::SpillCharge charge(d.path());
    REQUIRE(admit(charge, 1));
    charge.release(1);
    SUBCASE("on a disk that is full now") {
        space.set(0);
        CHECK(admit_both(charge, 1) == dstd::Pair<bool, bool>(false, false));
        CHECK(charge.bytes() == 0);
    }
    SUBCASE("on a disk that has room under a new start") {
        space.set(10 * GIB);
        CHECK(admit_both(charge, GIB) == dstd::Pair<bool, bool>(true, true));
    }
    CHECK(common::spill_bytes().live == charge.bytes());
}

TEST_CASE("bytes let in while the free space is read take their part of it") {
    const DiskDir d("spill_limit_race");
    FreeSpace space(10000);
    common::SpillCharge one(d.path());
    common::SpillCharge two(d.path());
    REQUIRE(admit(one, 1000));
    space.set(9000);
    // 7000 are left, and 500 of them need no look at the free space.
    const auto got = at_once([&] { return !one.take(7000, 7000).has_value(); },
                             [&] { return !two.take(500, 500).has_value(); });
    CHECK(got.first);
    CHECK_FALSE(got.second);
    one.written(one.bytes() - 1000);
    two.written(two.bytes());
}

#ifndef _WIN32
TEST_CASE("a child forked while the free space is read can spill") {
    const DiskDir d("spill_fork_lock");
    const dftu_utils_test::ScopedEnv dir(common::constants::SPILL_DIR_ENV,
                                         d.path());
    FreeSpace space(100 * GIB);
    common::SpillCharge charge(d.path());
    g_in_read = false;
    g_go_on = false;
    common::detail::g_spill_hook.store(&stop_first_read);
    const std::uint64_t live = common::spill_bytes().live;
    dstd::Thread reader([&] { admit(charge, 1); });
    while (!g_in_read.load()) std::this_thread::yield();
    const pid_t pid = ::fork();
    if (pid == 0) {
        ::alarm(60);
        // The reader owns no byte yet, so nobody in the child would give it
        // back.
        if (common::spill_bytes().live != live) ::_exit(2);
        auto file = common::SpillFile::create();
        const bool is_written =
            file && (*file)->append("0123", 4).has_value() && admit(charge, 1);
        ::_exit(is_written ? 0 : 1);
    }
    g_go_on = true;
    reader.join();
    REQUIRE(pid > 0);
    int status = 0;
    REQUIRE(::waitpid(pid, &status, 0) == pid);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
}
#endif

TEST_CASE("a folder that goes away before its check is made once more") {
    const DiskDir d("spill_dir_gone");
    static dstd::Path gone;
    static int left = 0;
    gone = d.path() / "spill";
    const auto usable_after = [&](int removals) {
        left = removals;
        common::detail::g_spill_hook.store([](common::detail::SpillPoint at) {
            if (at == common::detail::SpillPoint::DirMade && left-- > 0)
                CHECK(::rmdir(gone.c_str()) == 0);
        });
        const bool is_usable = common::detail::usable_dir(gone);
        common::detail::g_spill_hook.store(nullptr);
        return is_usable;
    };
    CHECK(usable_after(1));
    CHECK(dstd::fs::exists(gone).value());
    CHECK_FALSE(usable_after(2));
}

TEST_CASE("nothing is swept when the pid namespace is not known") {
    const DiskDir root("sweep_no_space");
    common::detail::g_no_pid_space.store(true);
    const dstd::String own = common::detail::owned_prefix("dftu_x");
    const dstd::StringView host = dstd::StringView(own).substr(
        0, own.size() - dstd::fmt<"{}_">(::getpid()).size());
    const dstd::Path dead = root.path() / dstd::fmt<"{}2147483646_0">(host);
    REQUIRE(dstd::fs::create_directories(dead).has_value());
    common::detail::sweep_stale(root.path(), "dftu_x");
    common::detail::g_no_pid_space.store(false);
    CHECK(dstd::fs::exists(dead).value());
}
#endif

TEST_CASE("child: the gauge of the spill bytes" * doctest::skip()) {
    fresh_process::announce();
    const auto gauges = [] {
        std::size_t n = 0;
        for (const auto& slot : memory::detail::external_stats())
            n += slot.name == "spill";
        return n;
    };
    CHECK(gauges() == 0);
    const DiskDir d("spill_gauge");
    common::SpillCharge charge(d.path());
    REQUIRE(admit(charge, 10));
    CHECK(gauges() == 1);
    const common::SpillCharge other(d.path() / "other");
    CHECK(gauges() == 1);
}

// The gauge starts the memory manager, which a program that only loads the
// library must be free to set up first.
TEST_CASE("the gauge of the spill bytes starts with the first spill") {
    CHECK(
        fresh_process::run("child: the gauge of the spill bytes", 300000).ok());
}

TEST_CASE("the sweep removes dead directories of this host only") {
    DiskDir root("sweep_host");
    dftu_utils_test::ScopedEnv env(common::constants::SPILL_DIR_ENV,
                                   root.path());
    const dstd::String own = common::detail::owned_prefix("sweeptest");
    const dstd::StringView host = dstd::StringView(own).substr(
        0, own.size() - dstd::fmt<"{}_">(::getpid()).size());
    const auto dead_pid = "2147483646";
    const auto mine = root.path() / (dstd::fmt<"{}{}_0">(host, dead_pid));
    // Cut to the 32 bits of a pid this is the dead one.
    const auto no_pid = root.path() / (dstd::fmt<"{}6442450942_0">(host));
#ifdef _WIN32
    constexpr std::uint64_t PAST_ANY_PID = 4294967296;
#else
    constexpr std::uint64_t PAST_ANY_PID = 2147483648;
#endif
    const auto too_big =
        root.path() / (dstd::fmt<"{}{}_0">(host, PAST_ANY_PID));
    // The same host name with the pids of another container.
    const dstd::String name = dstd::internal::host_name();
    const auto container =
        root.path() / (dstd::fmt<"sweeptest_{}-1_{}_0">(name, dead_pid));
    const auto other =
        root.path() / (dstd::fmt<"sweeptest_otherhost_{}_0">(dead_pid));
    REQUIRE(dstd::fs::create_directories(mine).has_value());
    for (const auto& kept : {no_pid, too_big, container, other})
        REQUIRE(dstd::fs::create_directories(kept).has_value());
    const auto sub =
        common::ScopedSpillSubdir::create_in(root.path(), "sweeptest");
    REQUIRE(sub);
    CHECK_FALSE(dstd::fs::exists(mine).value());
    for (const auto& kept : {no_pid, too_big, container, other}) {
        CAPTURE(kept.str());
        CHECK(dstd::fs::exists(kept).value());
    }
#if defined(__linux__)
    // Containers can share a host name, so it is not all of the owner.
    CHECK(host != dstd::fmt<"sweeptest_{}_">(name));
#endif
}

TEST_CASE("a spill dir on tmpfs warns once") {
    if (dftracer::utils::common::filesystem_kind("/dev/shm") !=
        dftracer::utils::common::FilesystemKind::Tmpfs) {
        MESSAGE("/dev/shm is not tmpfs here (Linux only); test not run");
        return;
    }
    if (!DFTRACER_UTILS_LOGGER_WARN_ENABLED) {
        MESSAGE("warnings are compiled out; test not run");
        return;
    }
    dftu_utils_test::LogText log(warnings());
    const dstd::String ram =
        dstd::fmt<"/dev/shm/dftu_spill_warn_{}">(::getpid());
    {
        dftu_utils_test::ScopedEnv env(common::constants::SPILL_DIR_ENV, ram);
        REQUIRE(dftracer::utils::common::spill_dir().has_value());
        CHECK(dftracer::utils::common::spill_dir_in_memory(ram.c_str()));
        REQUIRE(dftracer::utils::common::spill_dir().has_value());
        auto file = dftracer::utils::common::SpillFile::create();
        REQUIRE(file.has_value());
        const dstd::Vector<char> bytes(4096, 'x');
        REQUIRE((*file)->append(bytes.data(), bytes.size()).has_value());
        REQUIRE(common::SpillFile::create(common::SpillFile::Name::Kept)
                    .has_value());
    }
    const dstd::String text = log.take();
    dstd::fs::remove_all(ram).discard();

    CHECK(count_of(text, "RAM-backed") == 1);
    CHECK(text.find(ram) != dstd::String::npos);
    CHECK(text.find("DFTRACER_UTILS_SPILL_DIR") != dstd::String::npos);
}
