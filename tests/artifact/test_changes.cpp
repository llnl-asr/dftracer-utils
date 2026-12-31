// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <artifact/files.h>
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/lock_file.h>
#include <dftracer/utils/common/spill_dir_internal.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/json/writer.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <thread>

using namespace dftracer::utils;
using namespace dftracer::utils::artifact::test_files;
using artifact::ArtifactError;
using artifact::File;
using artifact::Kind;
using artifact::Writer;
using artifact::detail::IoEvent;
using artifact::detail::IoStep;
using artifact::detail::LockFile;

namespace {

/// JSON objects one in another, @p depth of them.
dstd::String nested(int depth) {
    dstd::String out;
    for (int i = 1; i < depth; ++i) out += R"({"a":)";
    out += "{}";
    for (int i = 1; i < depth; ++i) out += '}';
    return out;
}

/// Of each process or thread in a test.
constexpr int NOTES = 8;

/// Works in @p folder until its end.
class WorkingFolder {
   public:
    explicit WorkingFolder(const dstd::Path& folder)
        : before_(*dstd::fs::current_path()) {
        REQUIRE(::chdir(folder.c_str()) == 0);
    }
    WorkingFolder(const WorkingFolder&) = delete;
    WorkingFolder& operator=(const WorkingFolder&) = delete;
    ~WorkingFolder() { CHECK(::chdir(before_.c_str()) == 0); }

   private:
    dstd::Path before_;
};

/// Checks that @p path still has the mode 0640. Windows has no such modes.
void check_mode([[maybe_unused]] const dstd::Path& path) {
#ifndef _WIN32
    CHECK((dstd::fs::stat(path)->mode & 07777) == 0640);
#endif
}

}  // namespace

// These run first: a child of a process with the threads of a runtime can
// hang.
TEST_CASE("child: dies in its first sync" * doctest::skip()) {
    const dstd::Path path = child_path();
    const ChangeHook die([](IoStep step) -> dstd::Result<void> {
        if (step == IoStep::Sync) ::_exit(0);
        return {};
    });
    Writer writer = open_writer(path);
    require_ok(writer.add_note("lost", "x"), "add_note");
    writer.commit().discard();
    FAIL("the commit did no sync");
}

TEST_CASE("child: saves its notes" * doctest::skip()) {
    const dstd::Path path = child_path();
    const int child = child_number();
    for (int n = 0; n < NOTES; ++n)
        add_note(path, dstd::fmt<"{}-{}">(child, n),
                 dstd::fmt<"{}-{}">(child, n));
}

TEST_CASE("the lock of a process that died is taken over") {
    ScopedTestDir dir("artifact_dead");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "one", "1");
    run_children("child: dies in its first sync", path);
    REQUIRE(*dstd::fs::exists(dir.file("a.dfa.lock")));
    add_note(path, "two", "2");
    CHECK(names_in(path) == dstd::Vector<dstd::String>{"one", "two"});
    CHECK(!*dstd::fs::exists(dir.file("a.dfa.lock")));
}

TEST_CASE("writers in many processes lose no item") {
    ScopedTestDir dir("artifact_processes");
    const dstd::Path path = dir.file("a.dfa");
    constexpr int CHILDREN = 4;
    run_children("child: saves its notes", path, CHILDREN);
    auto file = File::open(path);
    REQUIRE(file.has_value());
    CHECK(file->items().size() == CHILDREN * NOTES);
    for (const artifact::Item& item : file->items())
        CHECK(text_of(*file, item.name) == item.name);
}

#ifndef _WIN32  // which has no fork
TEST_CASE("a writer that a child process inherits changes nothing") {
    ScopedTestDir dir("artifact_forked");
    const dstd::Path path = dir.file("a.dfa");
    bool is_new = false;
    SUBCASE("of a file that is there") { add_note(path, "one", "1"); }
    SUBCASE("of a new file") { is_new = true; }
    dstd::Optional<Writer> writer(open_writer(path));
    REQUIRE(writer->add_note("two", "2").has_value());
    int ends[2];
    REQUIRE(::pipe(ends) == 0);
    const pid_t child = start_child([&] {
        char go = 0;
        ::close(ends[1]);
        if (::read(ends[0], &go, 1) != 1) return 1;
        const auto refused = [](const dstd::Result<void>& r) {
            return !r && r.error().is(dstd::Condition::ForkedHandle);
        };
        if (!refused(writer->add_note("three", "3")) ||
            !refused(writer->add_table("t", numbers(0, 3))) ||
            !refused(writer->remove("two")) || !refused(writer->commit()))
            return 2;
        writer.reset();
        return 0;
    });
    // The parent commits first, then the child ends its copy.
    if (!is_new) REQUIRE(writer->commit().has_value());
    REQUIRE(::write(ends[1], "g", 1) == 1);
    CHECK(code_of(child) == 0);
    if (is_new) REQUIRE(writer->commit().has_value());
    ::close(ends[0]);
    ::close(ends[1]);
    auto file = File::open(path);
    REQUIRE(file.has_value());
    CHECK(file->items().size() == (is_new ? 1 : 2));
    CHECK(text_of(*file, "two") == "2");
}
#endif

TEST_CASE("writers in many threads lose no item") {
    ScopedTestDir dir("artifact_threads");
    const dstd::Path path = dir.file("a.dfa");
    constexpr int THREADS = 4;
    dstd::Vector<dstd::Thread> threads;
    for (int t = 0; t < THREADS; ++t)
        threads.emplace_back([&, t] {
            for (int n = 0; n < NOTES; ++n) {
                const dstd::String name = dstd::fmt<"{}-{}">(t, n);
                add_note(path, name, name);
            }
        });
    for (dstd::Thread& t : threads) t.join();
    CHECK(names_in(path).size() == THREADS * NOTES);
}

TEST_CASE("a held lock gives Busy and says who holds it") {
    using std::chrono::milliseconds;
    ScopedTestDir dir("artifact_busy");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path lock_path = dir.file("a.dfa.lock");
    SUBCASE("by a process that runs") {
        auto lock = LockFile::take(path, milliseconds(0));
        REQUIRE(lock.has_value());
        const auto other = LockFile::take(path, milliseconds(30));
        REQUIRE(!other.has_value());
        CHECK(other.error().is_code(ArtifactError::Busy));
        CHECK(other.error().is(dstd::Condition::Timeout));
        CHECK(dstd::StringView(other.error().message())
                  .find(dstd::to_string(dstd::internal::process_id())) !=
              dstd::StringView::npos);
        lock->release();
        CHECK(LockFile::take(path, milliseconds(0)).has_value());
    }
    SUBCASE("by a process of another host, also when none has its number") {
        require_ok(
            dstd::fs::write_file(
                lock_path,
                R"({"host":"far-away","space":"x","process":999999999,"id":"00000000000000aa"})"),
            "write");
        const auto other = LockFile::take(path, milliseconds(30));
        REQUIRE(!other.has_value());
        CHECK(other.error().is_code(ArtifactError::Busy));
        CHECK(dstd::StringView(other.error().message()).find("far-away") !=
              dstd::StringView::npos);
        CHECK(*dstd::fs::exists(lock_path));
    }
    SUBCASE("by a process that this one cannot judge") {
        const dstd::String host = dstd::internal::host_name();
        const dstd::String boot = dstd::internal::boot_id();
        const dstd::String space =
            common::detail::pid_space().value_or("unknown");
        const auto hold = [&](dstd::StringView h, dstd::StringView b,
                              dstd::StringView s) {
            dstd::String text;
            json::Writer json(text);
            json.begin_object();
            json.member("host", h);
            json.member("boot", b);
            json.member("space", s);
            json.member("process", 999'999'999);
            json.member("id", "00000000000000aa");
            json.end_object();
            require_ok(dstd::fs::write_file(lock_path, text), "write");
            return LockFile::take(path, milliseconds(5)).has_value();
        };
        CHECK(!hold(host, "another start", space));
        CHECK(!hold(host, "unknown", space));
        CHECK(!hold(host, boot, "another space"));
        CHECK(!hold(host, boot, "unknown"));
        CHECK(!hold("unknown", boot, space));
#if !defined(__EMSCRIPTEN__)  // which cannot tell that a process is gone
        CHECK(hold(host, boot, space));
#endif
    }
    SUBCASE("by a file with no name in it") {
        require_ok(dstd::fs::write_file(lock_path, ""), "write");
        const auto other = LockFile::take(path, milliseconds(30));
        REQUIRE(!other.has_value());
        CHECK(other.error().is_code(ArtifactError::Busy));
    }
    SUBCASE("and a writer that waits gets it when it is free") {
        auto lock = LockFile::take(path, milliseconds(0));
        REQUIRE(lock.has_value());
        dstd::Thread later([&] {
            std::this_thread::sleep_for(milliseconds(50));
            lock->release();
        });
        CHECK(LockFile::take(path, milliseconds(60'000)).has_value());
        later.join();
    }
}

TEST_CASE("only a lock that is there makes a writer wait") {
    using std::chrono::milliseconds;
    ScopedTestDir dir("artifact_lock_errors");
    const std::uint64_t start = dstd::steady_now_ns();
    const auto none =
        LockFile::take(dir.file("none/a.dfa"), milliseconds(120'000));
    REQUIRE(!none.has_value());
    CHECK(none.error().is(dstd::Condition::NotFound));
    if (::geteuid() != 0) {
        const dstd::Path folder = dir.file("closed");
        require_ok(dstd::fs::create_directories(folder), "create");
        require_ok(dstd::fs::set_permissions(folder, 0500), "chmod");
        const auto refused =
            LockFile::take(dir.file("closed/a.dfa"), milliseconds(120'000));
        require_ok(dstd::fs::set_permissions(folder, 0700), "chmod");
        REQUIRE(!refused.has_value());
        CHECK(!refused.error().is_code(ArtifactError::Busy));
    }
    CHECK(dstd::steady_now_ns() - start < 60'000'000'000U);
}

TEST_CASE("items are added, replaced and removed") {
    ScopedTestDir dir("artifact_items");
    const dstd::Path path = dir.file("a.dfa");
    {
        Writer writer = open_writer(path);
        REQUIRE(writer.add_table("t", numbers(0), {.meta = R"({"a":1})"})
                    .has_value());
        REQUIRE(writer.add_note("note", "hello").has_value());
        const Bytes blob{0, 1, 2, 255};
        REQUIRE(writer.add_blob("blob", blob, "image/png").has_value());
        // Nobody sees it before the commit.
        CHECK(!*dstd::fs::exists(path));
        REQUIRE(writer.commit().has_value());
        CHECK(writer.commit().error().is(dstd::Condition::InvalidArgument));
        CHECK(writer.add_note("x", "").error().is(
            dstd::Condition::InvalidArgument));
    }
    CHECK(others_in(dir.path(), {"a.dfa"}).empty());
    auto file = File::open(path);
    REQUIRE(file.has_value());
    REQUIRE(file->items().size() == 3);
    const artifact::Item& table = file->items()[0];
    CHECK(table.kind == Kind::Table);
    CHECK(table.kind_name == "table");
    CHECK(table.rows == 500);
    CHECK(table.columns == 2);
    CHECK(table.meta == R"({"a":1})");
    CHECK(table.source == "{}");
    CHECK(!table.engine.empty());
    // After 2026-01-01.
    CHECK(table.created_us > 1'767'225'600'000'000);
    CHECK(file->items()[1].kind == Kind::Note);
    CHECK(file->items()[2].kind == Kind::Blob);
    CHECK(file->items()[2].meta == R"({"media_type":"image/png"})");
    CHECK(*file->bytes("blob") == Bytes{0, 1, 2, 255});
    CHECK(file->bytes("t").error().is(dstd::Condition::InvalidArgument));
    CHECK(file->table("note").error().is(dstd::Condition::InvalidArgument));
    CHECK(file->table("none").error().is(dstd::Condition::NotFound));

    auto plan = file->table("t");
    REQUIRE(plan.has_value());
    {
        Writer writer = open_writer(path);
        REQUIRE(writer.add_note("note", "again").has_value());
        REQUIRE(writer.remove("blob").has_value());
        REQUIRE(writer.add_table("t", numbers(7000)).has_value());
        REQUIRE(writer.commit().has_value());
    }
    auto after = File::open(path);
    REQUIRE(after.has_value());
    CHECK(after->items().size() == 2);
    CHECK(text_of(*after, "note") == "again");
    CHECK(same_frame(*load(path, "t"), numbers(7000)));
    // The file that was open shows its own state.
    CHECK(text_of(*file, "note") == "hello");
    auto old = collect(*plan);
    REQUIRE(old.has_value());
    CHECK(same_frame(*old, numbers(0)));

    SUBCASE("compact drops the bytes that no item uses") {
        const std::uint64_t before = dstd::fs::stat(path)->size;
        REQUIRE(dstd::fs::set_permissions(path, 0640).has_value());
        REQUIRE(artifact::compact(path).has_value());
        CHECK(dstd::fs::stat(path)->size < before);
        check_mode(path);
        CHECK(others_in(dir.path(), {"a.dfa"}).empty());
        CHECK(same_frame(*load(path, "t"), numbers(7000)));
        CHECK(text_of(*file, "note") == "hello");
        CHECK(same_frame(*collect(*plan), numbers(0)));
        add_note(path, "more", "m");
        CHECK(names_in(path).size() == 3);
    }
}

TEST_CASE("a writer that ends without a commit leaves the old state") {
    ScopedTestDir dir("artifact_dropped");
    const dstd::Path path = dir.file("a.dfa");
    {
        Writer writer = open_writer(path);
        REQUIRE(writer.add_note("x", "x").has_value());
    }
    CHECK(others_in(dir.path(), {}).empty());
    add_note(path, "one", "1");
    const Bytes before = read_bytes(path);
    {
        Writer writer = open_writer(path);
        REQUIRE(writer.add_table("t", numbers(0, 200'000)).has_value());
    }
    CHECK(read_bytes(path) == before);
    // A change of nothing writes nothing.
    REQUIRE(open_writer(path).commit().has_value());
    CHECK(read_bytes(path) == before);
    CHECK(artifact::compact(dir.file("none.dfa"))
              .error()
              .is(dstd::Condition::NotFound));
}

TEST_CASE("a call that fails adds nothing and the writer goes on") {
    ScopedTestDir dir("artifact_bad_calls");
    const dstd::Path path = dir.file("a.dfa");
    Writer writer = open_writer(path);
    const auto refused = [&](const dstd::Result<void>& r) {
        CHECK(!r.has_value());
        if (!r) CHECK(r.error().is(dstd::Condition::InvalidArgument));
    };
    refused(writer.add_note("", "x"));
    refused(writer.add_note("a\nb", "x"));
    refused(writer.add_note("\xff", "x"));
    refused(writer.add_note(dstd::String(256, 'a'), "x"));
    REQUIRE(writer.add_note(dstd::String(255, 'a'), "x").has_value());
    for (const char* meta : {"", "[]", "{", R"({"a":1,"a":2})",
                             R"({"a":9007199254740992})", "\xef\xbb\xbf{}"}) {
        CAPTURE(meta);
        refused(writer.add_table("t", numbers(0), {.meta = meta}));
        refused(
            writer.add_table("p", numbers(0), {.meta = meta, .partition = 0}));
    }
    REQUIRE(
        writer.add_table("p", numbers(0), {.meta = " \n{}", .partition = 0}));
    REQUIRE(writer.add_table("t", numbers(0),
                             {.meta = R"({"a":9007199254740991})"}));
    REQUIRE(writer.commit().has_value());
    CHECK(names_in(path).size() == 3);
}

TEST_CASE("a compact whose folder gets no sync does not say how it ended") {
    ScopedTestDir dir("artifact_compact_no_sync");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "n", "1");
    dstd::Result<void> done;
    {
        const ChangeHook hook([](IoStep step) -> dstd::Result<void> {
            if (step != IoStep::SyncFolder) return {};
            return dstd::Error{dstd::Condition::Io, "no sync"};
        });
        done = artifact::compact(path);
    }
    REQUIRE(!done.has_value());
    CHECK(done.error().is(dstd::Condition::Io));
    CHECK(done.error().message().find("outcome of the change is not known") !=
          dstd::StringView::npos);
    CHECK(names_in(path).size() == 1);
}

TEST_CASE("a change costs two syncs for any number of items") {
    ScopedTestDir dir("artifact_syncs");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "first", "1");
    const auto before = artifact::detail::io_counters();
    Writer writer = open_writer(path);
    for (int i = 0; i < 50; ++i)
        REQUIRE(writer.add_note(dstd::to_string(i), "text").has_value());
    REQUIRE(writer.commit().has_value());
    const auto after = artifact::detail::io_counters();
    CHECK(after.syncs - before.syncs == 2);
    CHECK(after.writes - before.writes == 2);
    // Nobody can see a new file before it has its name, so its bytes need one
    // sync, and its folder another.
    add_note(dir.file("new.dfa"), "first", "1");
    const auto made = artifact::detail::io_counters();
    CHECK(made.syncs - after.syncs == 2);
    require_ok(artifact::compact(path), "compact");
    const auto compacted = artifact::detail::io_counters();
    CHECK(compacted.syncs - made.syncs == 2);
    // The start pages, the list, then all items at once.
    CHECK(compacted.reads - made.reads == 3);
    CHECK(names_in(path).size() == 51);
}

TEST_CASE("compact copies items of every size and keeps the mode") {
    ScopedTestDir dir("artifact_compact");
    const dstd::Path path = dir.file("a.dfa");
    constexpr std::size_t PIECE = artifact::detail::Output::WRITE_BYTES;
    constexpr std::size_t NEAR_BYTES = artifact::detail::RangeReads::NEAR_BYTES;
    Random random(5);
    dstd::Vector<Bytes> blobs;
    for (const std::size_t size :
         {std::size_t{0}, std::size_t{1}, NEAR_BYTES, PIECE - 100,
          std::size_t{200}, PIECE, PIECE + 1, std::size_t{0}, 2 * PIECE + 77,
          std::size_t{9}, std::size_t{0}}) {
        Bytes bytes(size);
        for (std::uint8_t& b : bytes) b = static_cast<std::uint8_t>(random());
        blobs.push_back(std::move(bytes));
    }
    {
        Writer writer = open_writer(path);
        for (std::size_t i = 0; i < blobs.size(); ++i) {
            const dstd::String name = dstd::to_string(i);
            require_ok(writer.add_blob(name, blobs[i], "a/b"), "add_blob");
            // What is dropped leaves gaps, small ones and large ones.
            Bytes gap(i % 2 != 0 ? 100 : 2 * NEAR_BYTES);
            for (std::uint8_t& b : gap) b = static_cast<std::uint8_t>(random());
            require_ok(writer.add_blob("gap", gap, "a/b"), "add_blob");
        }
        require_ok(writer.remove("gap"), "remove");
        require_ok(writer.commit(), "commit");
    }
    const std::uint64_t before = dstd::fs::stat(path)->size;
    require_ok(dstd::fs::set_permissions(path, 0640), "chmod");
    // What writers left that died now and two days ago.
    const dstd::Path fresh = dir.file("a.dfa.0123456789abcdef.new");
    require_ok(dstd::fs::write_file(fresh, "junk"), "write");
    const std::uint64_t now = dstd::fs::stat(fresh)->mtime_ns;
    for (const char* name :
         {"a.dfa.00000000deadbeef.new", "a.dfa.lock.00000000deadbeef",
          "a.dfa.lock.other", "b.dfa.00000000deadbeef.new"}) {
        require_ok(dstd::fs::write_file(dir.file(name), "junk"), "write");
        require_ok(dstd::fs::set_mtime_ns(dir.file(name),
                                          now - 48ULL * 3600 * 1'000'000'000),
                   "set_mtime_ns");
    }
    require_ok(artifact::compact(path), "compact");
    const auto stat = dstd::fs::stat(path);
    check_mode(path);
    CHECK(stat->size < before - 5 * NEAR_BYTES);
    CHECK(others_in(dir.path(), {"a.dfa"}) ==
          dstd::Vector<dstd::String>{"a.dfa.0123456789abcdef.new",
                                     "a.dfa.lock.other",
                                     "b.dfa.00000000deadbeef.new"});
    const auto file = File::open(path);
    REQUIRE(file.has_value());
    REQUIRE(file->items().size() == blobs.size());
    for (std::size_t i = 0; i < blobs.size(); ++i) {
        const auto got = file->bytes(dstd::to_string(i));
        REQUIRE(got.has_value());
        CHECK(*got == blobs[i]);
    }
}

TEST_CASE("each image that a crash can leave opens as the old or new state") {
    ScopedTestDir dir("artifact_crash");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path crashed = dir.file("c.dfa");
    save(path, "one", numbers(0));
    Random random(5);
    int images = 0;
    for (int round = 0; round < 6; ++round) {
        const Bytes before = read_bytes(path);
        const auto old_names = names_in(path);
        dstd::Vector<IoEvent> log;
        {
            Writer writer = open_writer(path);
            const dstd::String name =
                round % 2 != 0 ? "one" : dstd::fmt<"n{}">(round);
            REQUIRE(writer.add_table(name, numbers(1000 * round)).has_value());
            REQUIRE(writer.add_note("note", dstd::to_string(round)));
            artifact::detail::record_writes(&log);
            const auto done = writer.commit();
            artifact::detail::record_writes(nullptr);
            REQUIRE(done.has_value());
        }
        auto now = File::open(path);
        REQUIRE(now.has_value());
        dstd::Vector<bool> seen(2, false);
        for (std::size_t last = 0; last < log.size(); ++last) {
            if (log[last].is_sync) continue;
            const std::size_t size = log[last].bytes.size();
            for (const std::size_t cut :
                 {std::size_t{0}, std::size_t{1}, std::size_t{7}, size / 2,
                  size - 1, size})
                // A write before the last sync is there. Of the later ones, all
                // or none or some.
                for (int lost = 0; lost < 3; ++lost) {
                    std::size_t safe = 0;
                    for (std::size_t j = 0; j < last; ++j)
                        if (log[j].is_sync) safe = j;
                    Bytes image = before;
                    for (std::size_t j = 0; j <= last; ++j) {
                        if (log[j].is_sync) continue;
                        const bool is_lost =
                            j > safe && j < last &&
                            (lost == 1 || (lost == 2 && below(random, 2) == 0));
                        if (is_lost) continue;
                        Bytes bytes = log[j].bytes;
                        if (j == last) bytes.resize(cut);
                        put(image, log[j].offset, bytes);
                    }
                    write_bytes(crashed, image);
                    ++images;
                    CAPTURE(round);
                    CAPTURE(last);
                    CAPTURE(cut);
                    auto file = File::open(crashed);
                    REQUIRE(file.has_value());
                    const bool is_new =
                        file->items().size() == now->items().size() &&
                        text_of(*file, file->items().back().name) ==
                            dstd::to_string(round);
                    seen[is_new ? 1 : 0] = true;
                    if (!is_new) CHECK(names_in(crashed) == old_names);
                    for (const artifact::Item& item : file->items())
                        if (item.kind == Kind::Table)
                            REQUIRE(load(crashed, item.name).has_value());
                }
        }
        CHECK(seen[0]);
        CHECK(seen[1]);
    }
    MESSAGE(images, " crash images");
    CHECK(images >= 200);
}

TEST_CASE("the next change writes over the bytes that a crash left") {
    ScopedTestDir dir("artifact_leftover");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "one", "1");
    Bytes image = read_bytes(path);
    image.resize(image.size() + 100'000, 0xaa);
    write_bytes(path, image);
    add_note(path, "two", "2");
    CHECK(names_in(path) == dstd::Vector<dstd::String>{"one", "two"});
}

TEST_CASE("a change keeps what this build does not know") {
    ScopedTestDir dir("artifact_unknown");
    const dstd::Path path = dir.file("a.dfa");
    const Bytes item{1, 2, 3};
    write_bytes(
        path,
        file_of(item, R"({"requires":[],"later":[1,{"x":"9"}],"items":[)"
                      R"({"kind":"hologram","name":"h","kind_version":1,)"
                      R"("offset":32768,"size":3,"extra":{"b":[null]}},)"
                      R"({"name":"n","kind":"note","kind_version":2,)"
                      R"("offset":"32768","size":3,"decoded":3,"codec":0,)"
                      R"("crc":1,"plus":"\u0041"}]})"));
    auto file = File::open(path);
    REQUIRE(file.has_value());
    REQUIRE(file->items().size() == 2);
    CHECK(file->items()[0].kind == Kind::Unknown);
    CHECK(file->items()[0].kind_name == "hologram");
    // A later version of a known kind is not known.
    CHECK(file->items()[1].kind == Kind::Unknown);
    CHECK(file->bytes("h").error().is(dstd::Condition::Unsupported));
    add_note(path, "mine", "m");
    REQUIRE(artifact::compact(path).has_value());

    const Bytes after = read_bytes(path);
    auto kept = File::open(path);
    REQUIRE(kept.has_value());
    CHECK(kept->items().size() == 3);
    CHECK(kept->items()[0].size == 3);
    // The items have their bytes, and the list is the last thing in the file.
    const auto state =
        artifact::detail::read_file_state(*dstd::File::open(path, {}));
    REQUIRE(state.has_value());
    CHECK(state->list.unknown == R"(,"later":[1,{"x":"9"}])");
    CHECK(state->list.entries[0].unknown == R"(,"extra":{"b":[null]})");
    CHECK(state->list.entries[1].unknown.find(R"("plus":"\u0041")") !=
          dstd::String::npos);
    CHECK(Bytes(after.begin() +
                    static_cast<std::ptrdiff_t>(state->list.entries[0].offset),
                after.begin() + static_cast<std::ptrdiff_t>(
                                    state->list.entries[0].offset + 3)) ==
          item);
}

TEST_CASE("a change keeps members of a directory and a higher minor") {
    ScopedTestDir dir("artifact_later_minor");
    const dstd::Path path = dir.file("a.dfa");
    RawTable raw;
    raw.directory.add_node(Field{"c", dataframe::scalar(TypeId::Int8), true},
                           false);
    raw.directory.parts.push_back(3);
    raw.piece(3, 0, 1, {1, 2, 3});
    raw.directory_extra = R"(,"seal":{"by":["x",1]})";
    write_bytes(path, raw.file());
    change_page(path, [](auto& page) { page.minor = 7; });
    const auto check = [&] {
        const auto state = state_of(path);
        CHECK(state.page.minor == 7);
        const auto file = dstd::File::open(path, {});
        Bytes list(state.page.list.stored);
        REQUIRE(file->read_exact_at(state.page.list.offset, list));
        Bytes text(state.page.list.decoded);
        REQUIRE(artifact::detail::unpack(state.page.list, dstd::ByteView(list),
                                         text, "list"));
        CHECK(dstd::StringView(reinterpret_cast<const char*>(text.data()),
                               text.size())
                  .find(R"("seal":{"by":["x",1]}})") != dstd::StringView::npos);
        CHECK(load(path, "t")->num_rows() == 3);
    };
    add_note(path, "note", "n");
    check();
    REQUIRE(artifact::compact(path).has_value());
    check();
}

TEST_CASE("a meta may be as deep as the list can hold") {
    ScopedTestDir dir("artifact_deep_meta");
    const dstd::Path path = dir.file("a.dfa");
    for (const int depth : {60, 61, 62}) {
        CAPTURE(depth);
        Writer writer = open_writer(path);
        const auto added = writer.add_table(
            dstd::to_string(depth), numbers(0, 3), {.meta = nested(depth)});
        CHECK(added.has_value() == (depth < 62));
        if (!added) CHECK(added.error().is(dstd::Condition::InvalidArgument));
        REQUIRE(writer.commit().has_value());
        auto file = File::open(path);
        REQUIRE(file.has_value());
        CHECK(file->items().back().meta == nested(std::min(depth, 61)));
    }
}

TEST_CASE("a file with two names cannot change") {
    ScopedTestDir dir("artifact_hard_links");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path other = dir.file("b.dfa");
    add_note(path, "one", "1");
    const Bytes before = read_bytes(path);
    REQUIRE(::link(path.c_str(), other.c_str()) == 0);
    for (const dstd::Path& name : {path, other}) {
        const auto writer = Writer::open(name);
        REQUIRE(!writer.has_value());
        CHECK(writer.error().is(dstd::Condition::InvalidArgument));
        CHECK(dstd::StringView(writer.error().message()).find("link") !=
              dstd::StringView::npos);
        const auto done = artifact::compact(name);
        REQUIRE(!done.has_value());
        CHECK(done.error().is(dstd::Condition::InvalidArgument));
        CHECK(!*dstd::fs::exists(dstd::Path(dstd::fmt<"{}.lock">(name.str()))));
    }
    CHECK(read_bytes(path) == before);
    require_ok(dstd::fs::remove(other), "remove");
    add_note(path, "two", "2");
    CHECK(names_in(path).size() == 2);
}

TEST_CASE("a change stays with the file that it was opened for") {
    ScopedTestDir dir("artifact_paths");
    const dstd::Path path = dir.file("a.dfa");
    SUBCASE("when the working folder changes") {
        for (const char* note : {"one", "two"}) {
            dstd::Optional<Writer> writer;
            {
                const WorkingFolder here(dir.path());
                writer.emplace(open_writer(dstd::Path("a.dfa")));
            }
            REQUIRE(writer->add_note(note, note).has_value());
            REQUIRE(writer->commit().has_value());
        }
        CHECK(names_in(path).size() == 2);
        CHECK(!*dstd::fs::exists(dir.file("a.dfa.lock")));
    }
    SUBCASE("when a symlink names it") {
        const dstd::Path link = dir.file("link.dfa");
        add_note(path, "one", "1");
        if (!dftu_utils_test::has_symlink("a.dfa", link)) return;
        {
            // Both names have one lock.
            const ChangeHook look([&](IoStep step) -> dstd::Result<void> {
                if (step == IoStep::Sync)
                    CHECK(*dstd::fs::exists(dir.file("a.dfa.lock")));
                return {};
            });
            add_note(link, "one", "2");
        }
        const std::uint64_t before = dstd::fs::stat(path)->size;
        REQUIRE(artifact::compact(link).has_value());
        CHECK(dstd::fs::lstat(link)->kind == dstd::fs::FileKind::Symlink);
        CHECK(dstd::fs::stat(path)->size < before);
        CHECK(text_of(*File::open(path), "one") == "2");
    }
}

TEST_CASE("a file opens at any time while a writer changes it") {
    ScopedTestDir dir("artifact_race");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "n", "0");
    // The change comes after the reader asked for the size of the file.
    dstd::Function<void()> change = [&] {
        add_note(path, "n", dstd::String(5000, 'x'));
    };
    const auto handle = dstd::File::open(path, {});
    REQUIRE(handle.has_value());
    artifact::detail::call_before_read(&change);
    const auto state = artifact::detail::read_file_state(*handle);
    INFO((state ? dstd::String() : dstd::String(state.error().message())));
    REQUIRE(state.has_value());
    CHECK(state->page.generation == 2);

    std::atomic<bool> is_done{false};
    std::atomic<int> failures{0};
    dstd::Thread reader([&] {
        while (!is_done.load())
            if (!File::open(path).has_value()) ++failures;
    });
    for (int i = 0; i < 100; ++i) add_note(path, "n", dstd::String(5000, 'x'));
    is_done.store(true);
    reader.join();
    CHECK(failures.load() == 0);
}

TEST_CASE("the count of the changes ends before its last number") {
    ScopedTestDir dir("artifact_generations");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "one", "1");
    const auto set = [&](std::uint64_t generation) {
        change_page(path, [&](auto& page) { page.generation = generation; });
    };
    set(UINT64_MAX);
    CHECK(File::open(path).error().is(dstd::Condition::Parse));
    CHECK(Writer::open(path).error().is(dstd::Condition::Parse));
    CHECK(artifact::compact(path).error().is(dstd::Condition::Parse));

    write_bytes(path, {});
    require_ok(dstd::fs::remove(path), "remove");
    add_note(path, "one", "1");
    set(UINT64_MAX - 2);
    add_note(path, "two", "2");
    CHECK(state_of(path).page.generation == UINT64_MAX - 1);
    const auto refused = Writer::open(path);
    REQUIRE(!refused.has_value());
    CHECK(refused.error().is(dstd::Condition::InvalidArgument));
    CHECK(names_in(path).size() == 2);
    REQUIRE(artifact::compact(path).has_value());
    CHECK(state_of(path).page.generation == 1);
    add_note(path, "three", "3");
    CHECK(names_in(path).size() == 3);
}
