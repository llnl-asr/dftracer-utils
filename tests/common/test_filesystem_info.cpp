// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <child_process.h>
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/common/scratch.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unix_process.h>
#include <working_directory.h>

#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <utility>

using namespace dftracer::utils;

namespace {
// Force a usable scratch root before anything caches it, so ScratchSession is
// exercisable on any host (including macOS, where no mount root is writable).
const int g_force_scratch = [] {
    setenv("DFTRACER_UTILS_INDEX_SCRATCH", dstd::fs::temp_directory().c_str(),
           1);
    return 0;
}();
}  // namespace

TEST_CASE("filesystem_kind classifies the root filesystem") {
    const common::FilesystemKind k = common::filesystem_kind("/");
    CHECK(k != common::FilesystemKind::Unknown);
    // A not-yet-created path resolves to its parent's filesystem.
    CHECK(common::filesystem_kind(dstd::fs::temp_directory() /
                                  "does/not/exist/yet") !=
          common::FilesystemKind::Unknown);
}

TEST_CASE("kind predicates are mutually consistent") {
    CHECK(common::is_local_filesystem(common::FilesystemKind::Local));
    CHECK(common::is_local_filesystem(common::FilesystemKind::Tmpfs));
    CHECK(common::is_memory_filesystem(common::FilesystemKind::Tmpfs));
    CHECK_FALSE(common::is_memory_filesystem(common::FilesystemKind::Local));
    CHECK(common::is_network_filesystem(common::FilesystemKind::Lustre));
    CHECK(common::is_network_filesystem(common::FilesystemKind::NetworkShare));
    CHECK_FALSE(
        common::is_local_filesystem(common::FilesystemKind::NetworkShare));
    CHECK_FALSE(common::is_network_filesystem(common::FilesystemKind::Local));
    CHECK_FALSE(common::is_network_filesystem(common::FilesystemKind::Tmpfs));
}

TEST_CASE("list_mounts reports the root mount") {
    const auto mounts = common::list_mounts();
    REQUIRE_FALSE(mounts.empty());
    bool has_root = false;
    for (const auto& m : mounts)
        if (m.mountpoint == dftu_utils_test::root_directory()) has_root = true;
    CHECK(has_root);
}

TEST_CASE("only a mount that shares its locks proves a cluster flock") {
#ifndef _WIN32  // the table names folders of Unix
    constexpr dstd::StringView TABLE =
        "srv:/z /early/nolock nfs rw,nolock 0 0\n"
        "rootfs / rootfs rw 0 0\n"
        "/dev/sda1 / ext4 rw,relatime 0 0\n"
        "tmpfs /tmp tmpfs rw 0 0\n"
        "mds@tcp:/a /p/flock lustre rw,flock,lazystatfs 0 0\n"
        "mds@tcp:/b /p/local lustre rw,localflock 0 0\n"
        "mds@tcp:/c /p/none lustre rw,noflock 0 0\n"
        "mds@tcp:/d /p/bare lustre rw,lazystatfs 0 0\n"
        "srv:/a /n/shared nfs4 rw,vers=4.2,local_lock=none 0 0\n"
        "srv:/b /n/nolock nfs rw,nolock,local_lock=none 0 0\n"
        "srv:/c /n/all nfs rw,vers=3,local_lock=all 0 0\n"
        "srv:/d /n/flock nfs rw,vers=3,local_lock=flock 0 0\n"
        "gpfs /g gpfs rw 0 0\n"
        "host:/x /fuse fuse.sshfs rw 0 0\n"
        "srv:/e /n/a\\040b nfs rw,nolock 0 0\n"
        "srv:/f /over nfs rw,nolock 0 0\n"
        "srv:/g /n/bare nfs\n"
        "/dev/sdb1 /over xfs rw 0 0\n";
    const auto mounts = common::parse_mount_table(TABLE);
    for (const char* shared : {"/", "/home/x", "/tmp/x", "/p/flock/run",
                               "/p/flocked", "/n/shared/run", "/over/x"}) {
        CAPTURE(shared);
        CHECK(common::has_cluster_flock(shared, mounts));
    }
    for (const char* hidden :
         {"/p/local/run", "/p/local/", "/p/none/run", "/p/bare/run",
          "/n/nolock/run", "/n/all/run", "/n/bare/run", "/n/flock", "/g/run",
          "/fuse/run", "/n/a b/run", "/early/nolock/run"}) {
        CAPTURE(hidden);
        CHECK_FALSE(common::has_cluster_flock(hidden, mounts));
    }
    CHECK_FALSE(common::has_cluster_flock("/home", {}));
#endif
    const dstd::Path here =
        dftu_utils_test::ok(dstd::fs::canonical(dstd::fs::temp_directory()));
    CHECK(common::has_cluster_flock(here) ==
          common::is_local_filesystem(common::filesystem_kind(here)));
}

TEST_CASE("find_mountpoint returns a mounted ancestor") {
    const dstd::String mp(
        common::find_mountpoint(dstd::fs::temp_directory() / "a/b/c/deep/path")
            .str());
    REQUIRE_FALSE(mp.empty());
    // The result must be a prefix of the queried path and a real directory.
    CHECK(dstd::fs::exists(mp).value());
    // A mount root maps to itself.
    CHECK(common::find_mountpoint("/") == dftu_utils_test::root_directory());
}

TEST_CASE("a new folder in new folders is on the file system above them") {
    const dstd::Path here = common::find_mountpoint(".");
    CHECK(common::find_mountpoint("dftu_none/a/b").str() == here.str());
    dstd::StringView other;
    for (const dstd::StringView mount : {"/dev", "/proc", "/sys"}) {
        if (common::find_mountpoint(mount).str() == mount &&
            here.str() != mount) {
            other = mount;
            break;
        }
    }
    if (other.empty()) {
        MESSAGE("no second mount on this machine");
        return;
    }
    const dstd::Path missing = dstd::Path(other) / "dftu_none/a/b";
    CHECK(common::find_mountpoint(missing).str() == other);
    CHECK(common::filesystem_kind(missing) == common::filesystem_kind(other));

    const auto folder = dftu_utils_test::make_temp_dir("dftu_mount");
    const dstd::Path link = folder.path() / "link";
    if (!dftu_utils_test::has_symlink(other, link)) return;
    CHECK(common::find_mountpoint(link / "dftu_none/a").str() == other);
}

TEST_CASE("ScratchSession creates and cleans up its directory") {
    dstd::Path dir;
    {
        common::ScratchSession s;
        REQUIRE(s.valid());  // /tmp forced above
        dir = s.dir();
        CHECK(dstd::fs::exists(dir).value());
        CHECK(dstd::fs::is_directory(dir).value());
    }
    CHECK_FALSE(dstd::fs::exists(dir).value());  // removed on destruction
}

TEST_CASE("an off word for the scratch root turns scratch off") {
    const dftu_utils_test::ScopedTestDir dir("dftu_scratch_off");
    const dftu_utils_test::WorkingDirectory in_dir(dir.path());
    for (const char* off : {"off", "none", "0", "false", "OFF"}) {
        CAPTURE(off);
        setenv("DFTRACER_UTILS_INDEX_SCRATCH", off, 1);
        const common::ScratchSession session;
        CHECK_FALSE(session.valid());
        CHECK_FALSE(dstd::fs::exists(off).value());
    }
    setenv("DFTRACER_UTILS_INDEX_SCRATCH", dstd::fs::temp_directory().c_str(),
           1);
}

TEST_CASE("ScratchSession release keeps the directory") {
    dstd::Path dir;
    {
        common::ScratchSession s;
        REQUIRE(s.valid());
        dir = s.dir();
        s.release();
    }
    CHECK(dstd::fs::exists(dir).value());
    dstd::fs::remove_all(dir).discard();
}

TEST_CASE("a scratch session removes what dead processes of this host left") {
    const dftu_utils_test::ScopedTestDir dir("dftu_scratch_sweep");
    setenv("DFTRACER_UTILS_INDEX_SCRATCH", dir.path().c_str(), 1);
    const dstd::Path first = common::ScratchSession().dir();
    REQUIRE_FALSE(first.empty());
    // <user folder>/index_<host>_<pid>_<number>
    const dstd::String own = dstd::fmt<"_{}_">(::getpid());
    const dstd::StringView name = first.view().filename();
    const std::size_t at = name.rfind(own);
    REQUIRE(at != dstd::StringView::npos);
    const dstd::StringView host = name.substr(0, at);
    const dstd::PathView mine = first.view().parent();
    const dstd::Path dead = mine / dstd::fmt<"{}_2147483646_0">(host);
    const dstd::Path live =
        mine / dstd::fmt<"{}_{}_0">(host, dftu_utils_test::running_process());
    const dstd::Path other = mine / "index_otherhost_2147483646_0";
    for (const dstd::Path* left : {&dead, &live, &other})
        REQUIRE(dstd::fs::create_directories(*left / "sub").has_value());
    CHECK(common::ScratchSession().valid());
    CHECK_FALSE(dstd::fs::exists(dead).value());
    CHECK(dstd::fs::exists(live).value());
    CHECK(dstd::fs::exists(other).value());
    setenv("DFTRACER_UTILS_INDEX_SCRATCH", dstd::fs::temp_directory().c_str(),
           1);
}

TEST_CASE("a dead build leaves its space to one that needs it") {
    const dftu_utils_test::ScopedTestDir dir("dftu_scratch_full");
    setenv("DFTRACER_UTILS_INDEX_SCRATCH", dir.path().c_str(), 1);
    const dstd::Path first = common::ScratchSession().dir();
    const dstd::String own = dstd::fmt<"_{}_">(::getpid());
    const dstd::StringView name = first.view().filename();
    REQUIRE(name.rfind(own) != dstd::StringView::npos);
    const dstd::Path dead =
        first.view().parent() /
        dstd::fmt<"{}_2147483646_0">(name.substr(0, name.rfind(own)));
    REQUIRE(dstd::fs::create_directories(dead).has_value());
    // More than any disk has free.
    CHECK_FALSE(common::ScratchSession(std::uint64_t{1} << 62).valid());
    CHECK_FALSE(dstd::fs::exists(dead).value());
    setenv("DFTRACER_UTILS_INDEX_SCRATCH", dstd::fs::temp_directory().c_str(),
           1);
}

TEST_CASE("a scratch session is of the process and folder that made it") {
    const dftu_utils_test::ScopedTestDir dir("dftu_scratch_fork");
    const dftu_utils_test::WorkingDirectory in_dir(dir.path());
    setenv("DFTRACER_UTILS_INDEX_SCRATCH", "here", 1);
    dstd::Optional<common::ScratchSession> session(std::in_place);
    REQUIRE(session->valid());
    CHECK(session->dir().view().is_absolute());
    const dstd::Path made = session->dir();
#ifndef _WIN32
    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);
    if (pid == 0) {
        ::alarm(20);
        session.reset();
        ::_exit(0);
    }
    int status = 0;
    REQUIRE(::waitpid(pid, &status, 0) == pid);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
#endif
    CHECK(dstd::fs::exists(made).value());
    session.reset();
    CHECK_FALSE(dstd::fs::exists(made).value());
    setenv("DFTRACER_UTILS_INDEX_SCRATCH", dstd::fs::temp_directory().c_str(),
           1);
}

TEST_CASE("should_stage honors the never override") {
    setenv("DFTRACER_UTILS_INDEX_STAGE", "never", 1);
    CHECK_FALSE(common::should_stage("/tmp/anywhere"));
    unsetenv("DFTRACER_UTILS_INDEX_STAGE");
}

TEST_CASE("should_stage always stages, also on the scratch mount") {
    setenv("DFTRACER_UTILS_INDEX_STAGE", "always", 1);
    CHECK(common::should_stage("/tmp/anywhere"));
    unsetenv("DFTRACER_UTILS_INDEX_STAGE");
}
