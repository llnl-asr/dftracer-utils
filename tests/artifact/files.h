// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_ARTIFACT_FILES_H
#define DFTRACER_UTILS_TESTS_ARTIFACT_FILES_H

// Saves and loads of artifact files, and files made by hand that the writer
// would never make.

#include <artifact/frames.h>
#include <child_process.h>
#include <dftracer/utils/artifact/artifact.h>
#include <dftracer/utils/artifact/codec.h>
#include <dftracer/utils/artifact/directory.h>
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/format.h>
#include <dftracer/utils/artifact/lock_file.h>
#include <dftracer/utils/artifact/start_page.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <scoped_env.h>
#include <testing_utilities.h>
#include <unix_process.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <utility>

namespace dftracer::utils::artifact::test_files {

using dftu_utils_test::require_ok;
using dftu_utils_test::ScopedEnv;
using dftu_utils_test::ScopedTestDir;
using Bytes = dstd::Vector<std::uint8_t>;

inline void save(dstd::PathView path, dstd::StringView name,
                 const DataFrame& frame) {
    auto writer = artifact::Writer::open(path);
    require_ok(writer, "open");
    require_ok(writer->add_table(name, frame), "add_table");
    require_ok(writer->commit(), "commit");
}

inline dstd::Result<dataframe::LazyFrame> plan_of(dstd::PathView path,
                                                  dstd::StringView name,
                                                  bool is_trusted = false) {
    DFTRACER_UTILS_TRY(const artifact::File file,
                       artifact::File::open(path, {.is_trusted = is_trusted}));
    return file.table(name);
}

inline dstd::Result<DataFrame> load(dstd::PathView path, dstd::StringView name,
                                    bool is_trusted = false) {
    DFTRACER_UTILS_TRY(const dataframe::LazyFrame plan,
                       plan_of(path, name, is_trusted));
    return collect(plan);
}

inline Bytes read_bytes(dstd::PathView path) {
    auto text = dstd::fs::read_file(path);
    require_ok(text, "read_file");
    return Bytes(text->begin(), text->end());
}

inline void write_bytes(dstd::PathView path, Bytes bytes) {
    require_ok(
        dstd::fs::write_file(
            path, dstd::StringView(reinterpret_cast<const char*>(bytes.data()),
                                   bytes.size())),
        "write_file");
}

inline void put(Bytes& to, std::size_t at, Bytes bytes) {
    if (to.size() < at + bytes.size()) to.resize(at + bytes.size());
    if (!bytes.empty()) std::memcpy(to.data() + at, bytes.data(), bytes.size());
}

inline artifact::Writer open_writer(const dstd::Path& path) {
    auto writer = artifact::Writer::open(path);
    require_ok(writer, "open");
    return std::move(*writer);
}

inline dstd::Vector<dstd::String> names_in(const dstd::Path& path) {
    auto file = artifact::File::open(path);
    require_ok(file, "open");
    dstd::Vector<dstd::String> out;
    for (const artifact::Item& item : file->items()) out.push_back(item.name);
    return out;
}

inline dstd::String text_of(const artifact::File& file, dstd::StringView name) {
    auto bytes = file.bytes(name);
    require_ok(bytes, "bytes");
    return dstd::String(bytes->begin(), bytes->end());
}

inline void add_note(const dstd::Path& path, dstd::StringView name,
                     dstd::StringView text) {
    artifact::Writer writer = open_writer(path);
    require_ok(writer.add_note(name, text), "add_note");
    require_ok(writer.commit(), "commit");
}

inline DataFrame numbers(std::int64_t first, std::int64_t rows = 500) {
    dstd::Vector<std::int64_t> ids;
    dstd::Vector<dstd::String> texts;
    for (std::int64_t i = 0; i < rows; ++i) {
        ids.push_back(first + i);
        texts.push_back(dstd::fmt<"v{}">(first + i));
    }
    DataFrame out;
    out.names = {dstd::SharedString("id"), dstd::SharedString("s")};
    out.columns.push_back(Series::flat_i64(ids.data(), rows));
    out.columns.push_back(
        Series::strings(dstd::Span<const dstd::String>(texts)));
    return out;
}

inline constexpr const char* CHILD_PATH_ENV = "DFTU_TEST_ARTIFACT_PATH";
inline constexpr const char* CHILD_NUMBERS_ENV = "DFTU_TEST_ARTIFACT_NUMBERS";

/// The path that @ref run_children gives. A child test case asks for it first.
inline dstd::Path child_path() {
    fresh_process::announce();
    return dstd::Path(
        common::Env::get<dstd::StringView>(CHILD_PATH_ENV).value());
}

/// A folder for the children of one @ref run_children.
inline dstd::Path child_folder() {
    return dstd::Path(
        common::Env::get<dstd::StringView>(CHILD_NUMBERS_ENV).value());
}

/// The number of this child from 0. Each call takes a new one.
inline int child_number() {
    return dftu_utils_test::take_number(child_folder());
}

/// Runs the skipped test case @p test_case for @p path in @p count processes at
/// the same time and checks that each one exits with 0.
inline void run_children(dstd::StringView test_case, const dstd::Path& path,
                         int count = 1) {
    const ScopedTestDir numbers("artifact_children");
    const ScopedEnv in_path(CHILD_PATH_ENV, path);
    const ScopedEnv in_numbers(CHILD_NUMBERS_ENV, numbers.path());
    dftu_utils_test::ChildProcesses(test_case, count, 120'000).join();
}

#ifndef _WIN32
/// Runs @p body in a child process that fork makes and gives its exit code.
template <class Body>
pid_t start_child(Body body) {
    const pid_t child = ::fork();
    if (child == 0) {
        const int code = body();
        dftu_utils_test::exit_forked_child(code);
    }
    REQUIRE(child > 0);
    return child;
}

inline int code_of(pid_t child) {
    int status = 0;
    ::waitpid(child, &status, 0);
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}
#endif

/// The state in the file, as the library reads it.
inline artifact::detail::FileState state_of(const dstd::Path& path) {
    const auto file = dstd::File::open(path, {});
    require_ok(file, "open");
    auto state = artifact::detail::read_file_state(*file);
    require_ok(state, "read_file_state");
    return std::move(*state);
}

/// Writes the start page of @p path again with what @p change does to it.
template <class Change>
void change_page(const dstd::Path& path, Change change) {
    const auto state = state_of(path);
    artifact::detail::StartPage page = state.page;
    change(page);
    std::uint8_t bytes[artifact::detail::PAGE_BYTES];
    artifact::detail::encode_start_page(page, bytes);
    Bytes all = read_bytes(path);
    put(all, state.page_offset, Bytes(bytes, bytes + sizeof bytes));
    write_bytes(path, all);
}

/// Makes the last change of @p path @p seconds older.
inline void age(const dstd::Path& path, std::uint64_t seconds) {
    require_ok(dstd::fs::set_mtime_ns(path, dstd::fs::stat(path)->mtime_ns -
                                                seconds * 1'000'000'000),
               "set_mtime_ns");
}

inline void set_mode(const dstd::Path& path, std::uint32_t mode) {
    require_ok(dstd::fs::set_permissions(path, mode), "set_permissions");
}

/// The names in @p folder that end with none of @p known, sorted.
inline dstd::Vector<dstd::String> others_in(
    dstd::PathView folder, std::initializer_list<dstd::StringView> known) {
    dstd::Vector<dstd::String> out;
    const auto dir = dstd::Dir::open(folder);
    require_ok(dir, "open");
    auto entries = dir->entries();
    require_ok(entries, "entries");
    for (const dstd::DirEntry& e : *entries)
        if (std::find(known.begin(), known.end(), e.name) == known.end())
            out.push_back(dstd::String(e.name));
    std::sort(out.begin(), out.end());
    return out;
}

/// Asks @p body before each change of the disk, until its end.
class ChangeHook {
   public:
    explicit ChangeHook(
        dstd::Function<dstd::Result<void>(artifact::detail::IoStep)> body)
        : body_(std::move(body)) {
        artifact::detail::call_before_change(&body_);
    }
    ChangeHook(const ChangeHook&) = delete;
    ChangeHook& operator=(const ChangeHook&) = delete;
    ~ChangeHook() { artifact::detail::call_before_change(nullptr); }

   private:
    dstd::Function<dstd::Result<void>(artifact::detail::IoStep)> body_;
};

/// Shifts the clock of the file system that the library sees, until its end.
class ShiftedClock {
   public:
    explicit ShiftedClock(std::int64_t hours) {
        artifact::detail::shift_clock_for_test(hours * 3600 * 1'000'000);
    }
    ShiftedClock(const ShiftedClock&) = delete;
    ShiftedClock& operator=(const ShiftedClock&) = delete;
    ~ShiftedClock() { artifact::detail::shift_clock_for_test(0); }
};

/// A file of generation 1 with @p item at the first place and @p list as the
/// text of its list.
inline Bytes file_of(Bytes item, dstd::StringView list) {
    Bytes out(detail::FIRST_SESSION, 0);
    put(out, out.size(), item);
    detail::StartPage page;
    page.generation = 1;
    page.list = detail::extent_of({dstd::ByteView(list), detail::Codec::None},
                                  out.size(), list.size());
    put(out, out.size(), Bytes(list.begin(), list.end()));
    page.end = out.size();
    std::uint8_t bytes[detail::PAGE_BYTES];
    detail::encode_start_page(page, bytes);
    std::memcpy(out.data(), bytes, sizeof bytes);
    return out;
}

/// The list text with the one item @p entry, given without its braces.
inline dstd::String list_of(dstd::StringView entry) {
    return dstd::fmt<R"({"requires":[],"items":[{}{}{}]})">("{", entry, "}");
}

/// One table made block by block.
struct RawTable {
    artifact::detail::DirectoryBuilder directory;
    Bytes item;
    /// More members of the directory object of the list, each after a comma.
    dstd::String directory_extra;

    /// Adds a block and gives its number.
    std::uint32_t block(Bytes raw) {
        Bytes scratch;
        const auto packed =
            artifact::detail::pack(dstd::ByteView(raw), scratch);
        const auto extent =
            artifact::detail::extent_of(packed, item.size(), raw.size());
        directory.blocks.push_back({extent.offset,
                                    static_cast<std::uint32_t>(extent.stored),
                                    static_cast<std::uint32_t>(extent.decoded),
                                    extent.crc, extent.codec});
        const auto* data = packed.bytes.as<std::uint8_t>();
        put(item, item.size(), Bytes(data, data + packed.bytes.size()));
        return static_cast<std::uint32_t>(directory.blocks.size() - 1);
    }

    /// Adds a piece whose bytes are a block of their own.
    void piece(std::uint64_t values, std::uint64_t nulls, int encoding,
               Bytes raw) {
        artifact::detail::PieceRecord r;
        r.values = values;
        r.nulls = nulls;
        r.encoding = static_cast<std::uint16_t>(encoding);
        if (!raw.empty()) {
            r.first_block = block(raw);
            r.block_count = 1;
            r.size = raw.size();
        }
        directory.pieces.push_back(r);
    }

    Bytes file(std::uint64_t columns = 1) const {
        return file_with(directory.encode(), columns);
    }

    /// The file with @p bytes as the directory.
    Bytes file_with(Bytes bytes, std::uint64_t columns = 1) const {
        Bytes all = item;
        const auto extent = artifact::detail::extent_of(
            {dstd::ByteView(bytes), artifact::detail::Codec::None}, all.size(),
            bytes.size());
        put(all, all.size(), bytes);
        std::uint64_t rows = 0;
        for (const std::uint64_t n : directory.parts) rows += n;
        return file_of(
            all,
            list_of(dstd::fmt<
                    R"("name":"t","kind":"table","kind_version":1,"offset":32768,"size":{},"directory":{"offset":{},"stored":{},"decoded":{},"codec":0,"crc":{}{}},"rows":"{}","columns":{})">(
                all.size(), extent.offset, extent.stored, extent.decoded,
                extent.crc, directory_extra, rows, columns)));
    }
};

}  // namespace dftracer::utils::artifact::test_files

#endif  // DFTRACER_UTILS_TESTS_ARTIFACT_FILES_H
