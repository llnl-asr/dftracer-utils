// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/coro/adaptive_gate.h>
#include <dftracer/utils/coro/channel.h>
#include <dftracer/utils/coro/combinators.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/runtime/fs/fs.h>
#include <dftracer/utils/runtime/fs/local_stat.h>
#include <dftracer/utils/runtime/fs/on_io.h>
#include <dftracer/utils/runtime/io/ops.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <type_traits>
#include <utility>

namespace dftracer::utils::runtime::fs {

namespace {

using dstd::fs::FileKind;

constexpr std::size_t STAT_BATCH = 16;
constexpr std::size_t STREAM_SLOTS = 256;
constexpr std::size_t READ_CHUNK = 64 * 1024;

struct Found {
    FoundFile file;
    FileKind kind = FileKind::Unknown;
};

// No Expected: many folders can fail at once, and only the first failure is
// read.
struct Batch {
    dstd::Vector<Found> files;
    dstd::Optional<dstd::Error> failure;
};
using BatchChannel = coro::Channel<Batch>;
using BatchProducer = decltype(std::declval<BatchChannel&>().producer());

bool any_match(dstd::Span<const dstd::String> patterns,
               dstd::StringView name) noexcept {
    return std::any_of(patterns.begin(), patterns.end(),
                       [name](dstd::StringView pattern) {
                           return dstd::fs::match_name(pattern, name);
                       });
}

struct WalkPlan {
    coro::Scope* scope = nullptr;
    dstd::SharedPtr<FileSystem> file_system;
    dstd::SharedPtr<BatchChannel> channel;
    coro::AdaptiveGate gate;
    dstd::Vector<dstd::String> patterns;
    dstd::Vector<dstd::String> skip_dirs;
    bool recursive = true;
    bool with_stat = true;
    bool skip_unreadable = false;
    bool every_entry = false;
    std::atomic<bool> stopped{false};

    WalkPlan(coro::Scope& s, dstd::SharedPtr<FileSystem> file_system_in,
             std::size_t cap)
        : scope(&s),
          file_system(std::move(file_system_in)),
          channel(coro::make_channel<Batch>(STREAM_SLOTS)),
          gate(cap) {}
};

// Owned by the frame of a stream, so that dropping the stream, read or not,
// lets producers parked on a full channel end.
class StreamEnd {
   public:
    explicit StreamEnd(dstd::SharedPtr<WalkPlan> plan)
        : plan_(std::move(plan)) {}
    StreamEnd(StreamEnd&&) noexcept = default;
    StreamEnd(const StreamEnd&) = delete;
    StreamEnd& operator=(const StreamEnd&) = delete;
    StreamEnd& operator=(StreamEnd&&) = delete;
    ~StreamEnd() {
        if (!plan_) return;
        plan_->stopped.store(true, std::memory_order_relaxed);
        plan_->channel->close();
    }
    BatchChannel& channel() const noexcept { return *plan_->channel; }

   private:
    dstd::SharedPtr<WalkPlan> plan_;
};

coro::CoroTask<void> report(const dstd::SharedPtr<WalkPlan>& plan,
                            BatchProducer& out, dstd::Error error) {
    plan->stopped.store(true, std::memory_order_relaxed);
    Batch failed;
    failed.failure = std::move(error);
    co_await out.send(std::move(failed));
}

coro::CoroTask<void> stat_slice(dstd::SharedPtr<WalkPlan> plan,
                                dstd::SharedPtr<dstd::Vector<Found>> items,
                                std::size_t begin, std::size_t stop,
                                BatchProducer out) {
    if (plan->stopped.load(std::memory_order_relaxed)) co_return;
    const std::size_t count = stop - begin;
    dstd::Vector<dstd::PathView> paths;
    paths.reserve(count);
    for (std::size_t i = begin; i < stop; ++i) {
        paths.push_back((*items)[i].file.path.view());
    }
    dstd::Vector<dstd::Expected<dstd::fs::FileStat, dstd::Error>> stats;
    stats.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        stats.push_back(dstd::fs::FileStat{});
    }
    {
        auto admitted = co_await plan->gate.enter(count);
        auto batch = plan->file_system->stat_batch(
            dstd::Span<const dstd::PathView>(paths.data(), paths.size()),
            dstd::Span<dstd::Expected<dstd::fs::FileStat, dstd::Error>>(
                stats.data(), stats.size()));
        co_await std::move(batch);
    }
    dstd::Vector<Found> files;
    files.reserve(count);
    dstd::Optional<dstd::Error> failure;
    for (std::size_t i = 0; i < count && !failure; ++i) {
        Found& item = (*items)[begin + i];
        auto& found = stats[i];
        if (!found) {
            if (found.error().is(dstd::Condition::NotFound)) continue;
            if (!plan->skip_unreadable ||
                dstd::is_out_of_resources(found.error())) {
                failure = found.error();
            } else if (item.kind == FileKind::File) {
                files.push_back(std::move(item));
            }
            continue;
        }
        if (found->kind != FileKind::File) continue;
        item.file.size = found->size;
        item.file.mtime_ns = found->mtime_ns;
        item.file.dev = found->dev;
        item.file.ino = found->ino;
        item.kind = FileKind::File;
        files.push_back(std::move(item));
    }
    // The first error stands for the slice; the stats after it are not read.
    for (const auto& stat : stats) stat.discard();
    if (!files.empty()) {
        Batch batch{std::move(files), {}};
        co_await out.send(std::move(batch));
    }
    if (failure) {
        auto reported = report(plan, out, std::move(*failure));
        co_await std::move(reported);
    }
}

coro::CoroTask<void> walk_dir(dstd::SharedPtr<WalkPlan> plan, dstd::Path dir,
                              BatchProducer out) {
    if (plan->stopped.load(std::memory_order_relaxed)) co_return;
    auto list_call = plan->file_system->list(dir.view());
    auto listed = co_await std::move(list_call);
    if (!listed) {
        if (plan->skip_unreadable && !dstd::is_out_of_resources(listed.error()))
            co_return;
        auto reported = report(plan, out, std::move(listed.error()));
        co_await std::move(reported);
        co_return;
    }

    dstd::Vector<Found> ready;
    auto to_stat = dstd::make_shared<dstd::Vector<Found>>();
    for (Entry& entry : *listed) {
        const dstd::StringView name = entry.path.view().filename();
        if (entry.kind == FileKind::Directory) {
            if (any_match(plan->skip_dirs, name)) continue;
            if (plan->recursive) {
                plan->scope->spawn(
                    walk_dir(plan, entry.path, plan->channel->producer()));
            }
            if (plan->every_entry) {
                ready.push_back(Found{{std::move(entry.path)}, entry.kind});
            }
            continue;
        }
        if (plan->every_entry) {
            ready.push_back(Found{{std::move(entry.path)}, entry.kind});
            continue;
        }
        if (entry.kind != FileKind::File && entry.kind != FileKind::Symlink) {
            continue;
        }
        if (!plan->patterns.empty() && !any_match(plan->patterns, name)) {
            continue;
        }
        if (plan->with_stat || entry.kind == FileKind::Symlink) {
            to_stat->push_back(Found{{std::move(entry.path)}, entry.kind});
        } else {
            ready.push_back(Found{{std::move(entry.path)}, entry.kind});
        }
    }
    if (!ready.empty()) {
        Batch batch{std::move(ready), {}};
        co_await out.send(std::move(batch));
    }
    for (std::size_t begin = 0; begin < to_stat->size(); begin += STAT_BATCH) {
        const std::size_t stop = std::min(begin + STAT_BATCH, to_stat->size());
        plan->scope->spawn(
            stat_slice(plan, to_stat, begin, stop, plan->channel->producer()));
    }
}

coro::CoroTask<void> walk_root(dstd::SharedPtr<WalkPlan> plan, dstd::Path root,
                               BatchProducer out) {
    auto stat_call = plan->file_system->stat(root.view());
    auto found = co_await std::move(stat_call);
    if (!found) {
        auto reported = report(plan, out, std::move(found.error()));
        co_await std::move(reported);
        co_return;
    }
    if (found->kind != FileKind::Directory) {
        dstd::Error error(dstd::Condition::InvalidArgument,
                          dstd::fmt<"Path is not a directory: {}">(root.str()));
        auto reported = report(plan, out, std::move(error));
        co_await std::move(reported);
        co_return;
    }
    auto walked = walk_dir(plan, std::move(root), std::move(out));
    co_await std::move(walked);
}

// A path with no file system gets a plan with none, and that error as the one
// item of the stream.
dstd::SharedPtr<WalkPlan> make_plan(
    coro::Scope& scope,
    const dstd::Expected<dstd::SharedPtr<FileSystem>, dstd::Error>& file_system,
    std::size_t limit) {
    coro::Executor* executor = scope.executor();
    const std::size_t cap =
        limit != 0 ? limit
                   : (executor != nullptr ? executor->concurrency() : 1);
    return dstd::make_shared<WalkPlan>(
        scope, file_system ? *file_system : dstd::SharedPtr<FileSystem>{}, cap);
}

coro::CoroTask<void> report_no_file_system(dstd::SharedPtr<WalkPlan> plan,
                                           dstd::Error error,
                                           BatchProducer out) {
    auto reported = report(plan, out, std::move(error));
    co_await std::move(reported);
}

void start(
    const dstd::SharedPtr<WalkPlan>& plan,
    const dstd::Expected<dstd::SharedPtr<FileSystem>, dstd::Error>& file_system,
    dstd::PathView root) {
    if (!file_system) {
        plan->scope->spawn(report_no_file_system(plan, file_system.error(),
                                                 plan->channel->producer()));
        return;
    }
    plan->scope->spawn(
        walk_root(plan, dstd::Path(root), plan->channel->producer()));
}

dstd::SharedPtr<WalkPlan> start_find(coro::Scope& scope, dstd::PathView root,
                                     FindOptions options) {
    auto file_system = file_system_for(root);
    auto plan = make_plan(scope, file_system, options.limit);
    plan->patterns = std::move(options.patterns);
    plan->skip_dirs = std::move(options.skip_dirs);
    plan->recursive = options.recursive;
    plan->with_stat = options.with_stat;
    plan->skip_unreadable = options.skip_unreadable;
    start(plan, file_system, root);
    return plan;
}

template <typename T, typename Convert>
coro::AsyncGenerator<dstd::Expected<T, dstd::Error>> items_of(StreamEnd stream,
                                                              Convert convert) {
    for (;;) {
        auto item = co_await stream.channel().receive();
        if (!item) co_return;
        if (item->failure) {
            dstd::Expected<T, dstd::Error> failed =
                dstd::Unexpected(std::move(*item->failure));
            co_yield std::move(failed);
            co_return;
        }
        for (Found& found : item->files) {
            dstd::Expected<T, dstd::Error> value(convert(found));
            co_yield std::move(value);
        }
    }
}

coro::AsyncGenerator<dstd::Expected<Entry, dstd::Error>> entries_of(
    StreamEnd stream) {
    return items_of<Entry>(std::move(stream), [](Found& found) {
        Entry entry;
        entry.path = std::move(found.file.path);
        entry.kind = found.kind;
        return entry;
    });
}

FoundFile found_file(Found& found) { return std::move(found.file); }

coro::AsyncGenerator<dstd::Expected<FoundFile, dstd::Error>> files_of(
    StreamEnd stream) {
    return items_of<FoundFile>(std::move(stream), found_file);
}

coro::CoroTask<dstd::Expected<dstd::Vector<FoundFile>, dstd::Error>> drain(
    StreamEnd stream) {
    dstd::Vector<FoundFile> files;
    for (;;) {
        auto item = co_await stream.channel().receive();
        if (!item) break;
        if (item->failure)
            co_return dstd::Unexpected(std::move(*item->failure));
        for (Found& found : item->files) files.push_back(found_file(found));
    }
    std::sort(files.begin(), files.end(),
              [](const FoundFile& a, const FoundFile& b) {
                  return a.path.str() < b.path.str();
              });
    co_return files;
}

template <typename R, typename Op>
coro::CoroTask<R> on_file_system(dstd::Path path, Op op) {
    auto file_system = file_system_for(path.view());
    if (!file_system) co_return dstd::Unexpected(file_system.error());
    auto call = op(**file_system, path.view());
    co_return co_await std::move(call);
}

coro::CoroTask<dstd::Expected<dstd::Vector<Entry>, dstd::Error>> list_owned(
    dstd::Path path) {
    return on_file_system<dstd::Expected<dstd::Vector<Entry>, dstd::Error>>(
        std::move(path), [](FileSystem& file_system, dstd::PathView at) {
            return file_system.list(at);
        });
}

coro::CoroTask<dstd::Expected<dstd::fs::FileStat, dstd::Error>> stat_owned(
    dstd::Path path) {
    return on_file_system<dstd::Expected<dstd::fs::FileStat, dstd::Error>>(
        std::move(path), [](FileSystem& file_system, dstd::PathView at) {
            return file_system.stat(at);
        });
}

coro::CoroTask<dstd::Expected<dstd::String, dstd::Error>> read_owned(
    dstd::Path path) {
    auto file_system = file_system_for(path.view());
    if (!file_system) co_return dstd::Unexpected(file_system.error());
    auto opening = (*file_system)->open(path.view(), dstd::OpenOptions{});
    auto opened = co_await std::move(opening);
    if (!opened) co_return dstd::Unexpected(opened.error());
    FileSystemFile& file = **opened;
    dstd::String out;
    std::size_t size = 0;
    for (;;) {
        out.resize(size + READ_CHUNK);
        auto reading = file.read_at(
            size, dstd::Span<std::uint8_t>(
                      reinterpret_cast<std::uint8_t*>(out.data()) + size,
                      READ_CHUNK));
        auto got = co_await std::move(reading);
        if (!got) co_return dstd::Unexpected(got.error());
        if (*got == 0) break;
        size += *got;
    }
    out.resize(size);
    auto closing = file.close();
    auto closed = co_await std::move(closing);
    if (!closed) co_return dstd::Unexpected(closed.error());
    co_return out;
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> write_owned(
    dstd::Path path, dstd::StringView data) {
    auto file_system = file_system_for(path.view());
    if (!file_system) co_return dstd::Unexpected(file_system.error());
    dstd::OpenOptions options;
    options.access = dstd::Access::Write;
    options.creation = dstd::Creation::AlwaysNew;
    auto opening = (*file_system)->open(path.view(), options);
    auto opened = co_await std::move(opening);
    if (!opened) co_return dstd::Unexpected(opened.error());
    FileSystemFile& file = **opened;
    std::size_t done = 0;
    while (done < data.size()) {
        auto writing = file.write_at(
            done, dstd::ByteView(
                      reinterpret_cast<const std::uint8_t*>(data.data()) + done,
                      data.size() - done));
        auto put = co_await std::move(writing);
        if (!put) co_return dstd::Unexpected(put.error());
        if (*put == 0) {
            co_return dstd::Unexpected(
                dstd::Error::from_format<"Cannot write file: {}">(
                    dstd::Condition::Io, path.str()));
        }
        done += *put;
    }
    auto closing = file.close();
    co_return co_await std::move(closing);
}

#ifdef __linux__

// The path without trailing separators, so lstat names a symlink itself.
dstd::StringView strip_trailing_separators(dstd::StringView path) noexcept {
    const std::size_t root =
        dstd::path_detail::root_size(path, dstd::HOST_PATH_STYLE);
    std::size_t end = path.size();
    while (
        end > root && end > 1 &&
        dstd::path_detail::is_separator(path[end - 1], dstd::HOST_PATH_STYLE)) {
        --end;
    }
    return path.substr(0, end);
}

coro::CoroTask<dstd::Expected<bool, dstd::Error>> exists_owned(
    dstd::Path path) {
    auto stat_call = local_stat(path.view(), true);
    auto found = co_await std::move(stat_call);
    if (found) co_return true;
    if (found.error().is(dstd::Condition::NotFound)) co_return false;
    co_return dstd::Unexpected(found.error());
}

// True when the directory was created, false when it already existed.
coro::CoroTask<dstd::Expected<bool, dstd::Error>> create_directory_owned(
    dstd::StringView prefix) {
    const dstd::internal::PathCString name(prefix);
    runtime::io::IoAwaitable make = runtime::io::mkdir(name.view(), 0777);
    const std::int64_t made = co_await make;
    if (made == 0) co_return true;
    if (made != -EEXIST) {
        co_return dstd::Unexpected(
            dstd::internal::errno_error(static_cast<int>(-made), prefix));
    }
    auto stat_call = local_stat(dstd::PathView(prefix), true);
    auto found = co_await std::move(stat_call);
    if (!found) co_return dstd::Unexpected(found.error());
    if (found->kind != FileKind::Directory) {
        co_return dstd::Unexpected(
            dstd::Error(dstd::Condition::Io,
                        dstd::internal::make_message(
                            prefix, {}, "exists and is not a directory")));
    }
    co_return false;
}

coro::CoroTask<dstd::Expected<bool, dstd::Error>> create_directories_owned(
    dstd::Path path) {
    const dstd::StringView bytes = path.str();
    if (bytes.empty()) {
        co_return dstd::Unexpected(
            dstd::Error(dstd::Condition::InvalidArgument,
                        "empty path, no directory to create"));
    }
    const std::size_t root =
        dstd::path_detail::root_size(bytes, dstd::HOST_PATH_STYLE);
    std::size_t end = bytes.size();
    while (end > root && dstd::path_detail::is_separator(
                             bytes[end - 1], dstd::HOST_PATH_STYLE)) {
        --end;
    }
    bool created = false;
    for (std::size_t at = root + 1; at <= end; ++at) {
        if (at < end && !dstd::path_detail::is_separator(
                            bytes[at], dstd::HOST_PATH_STYLE)) {
            continue;
        }
        const dstd::StringView prefix = bytes.substr(0, at);
        if (prefix.size() <= root) continue;
        auto make_call = create_directory_owned(prefix);
        auto made = co_await std::move(make_call);
        if (!made.has_value()) co_return dstd::Unexpected(made.error());
        created = created || *made;
    }
    co_return created;
}

coro::CoroTask<dstd::Expected<bool, dstd::Error>> remove_owned(
    dstd::Path path) {
    const dstd::StringView bytes = strip_trailing_separators(path.str());
    auto stat_call = local_stat(dstd::PathView(bytes), false);
    auto found = co_await std::move(stat_call);
    if (!found) {
        if (found.error().is(dstd::Condition::NotFound)) co_return false;
        co_return dstd::Unexpected(found.error());
    }
    const dstd::internal::PathCString name(bytes);
    runtime::io::IoAwaitable removal = found->kind == FileKind::Directory
                                           ? runtime::io::rmdir(name.view())
                                           : runtime::io::unlink(name.view());
    const std::int64_t removed = co_await removal;
    if (removed == 0) co_return true;
    if (removed == -ENOENT || removed == -ENOTDIR) co_return false;
    co_return dstd::Unexpected(
        dstd::internal::errno_error(static_cast<int>(-removed), path.str()));
}

#else

template <typename Op>
coro::CoroTask<dstd::Expected<bool, dstd::Error>> path_on_io(dstd::Path path,
                                                             Op op) {
    auto fn = [&path, &op]() noexcept { return op(path.view()); };
    auto call = detail::on_io(fn);
    co_return co_await std::move(call);
}

coro::CoroTask<dstd::Expected<bool, dstd::Error>> exists_owned(
    dstd::Path path) {
    return path_on_io(std::move(path), [](dstd::PathView at) noexcept {
        return dstd::fs::exists(at);
    });
}

coro::CoroTask<dstd::Expected<bool, dstd::Error>> create_directories_owned(
    dstd::Path path) {
    return path_on_io(std::move(path), [](dstd::PathView at) noexcept {
        return dstd::fs::create_directories(at);
    });
}

coro::CoroTask<dstd::Expected<bool, dstd::Error>> remove_owned(
    dstd::Path path) {
    return path_on_io(std::move(path), [](dstd::PathView at) noexcept {
        return dstd::fs::remove(at);
    });
}

#endif

struct StatSlice {
    std::size_t begin = 0;
    std::size_t stop = 0;
};

}  // namespace

coro::CoroTask<dstd::Expected<dstd::Vector<Entry>, dstd::Error>> list_dir(
    dstd::PathView path) {
    return list_owned(dstd::Path(path));
}

coro::CoroTask<dstd::Expected<dstd::fs::FileStat, dstd::Error>> stat(
    dstd::PathView path) {
    return stat_owned(dstd::Path(path));
}

coro::CoroTask<dstd::Expected<dstd::String, dstd::Error>> read_file(
    dstd::PathView path) {
    return read_owned(dstd::Path(path));
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> write_file(
    dstd::PathView path, dstd::StringView data) {
    return write_owned(dstd::Path(path), data);
}

coro::CoroTask<dstd::Expected<bool, dstd::Error>> exists(dstd::PathView path) {
    return exists_owned(dstd::Path(path));
}

coro::CoroTask<dstd::Expected<bool, dstd::Error>> create_directories(
    dstd::PathView path) {
    return create_directories_owned(dstd::Path(path));
}

coro::CoroTask<dstd::Expected<bool, dstd::Error>> remove(dstd::PathView path) {
    return remove_owned(dstd::Path(path));
}

coro::CoroTask<dstd::Vector<dstd::Expected<dstd::fs::FileStat, dstd::Error>>>
stat_many(dstd::Span<const dstd::Path> paths, std::size_t limit) {
    using Result = dstd::Expected<dstd::fs::FileStat, dstd::Error>;
    dstd::Vector<Result> results;
    results.reserve(paths.size());
    for (std::size_t i = 0; i < paths.size(); ++i) {
        results.push_back(dstd::fs::FileStat{});
    }
    dstd::Vector<StatSlice> slices;
    slices.reserve(paths.size() / STAT_BATCH + 1);
    for (std::size_t begin = 0; begin < paths.size(); begin += STAT_BATCH) {
        slices.push_back(
            StatSlice{begin, std::min(begin + STAT_BATCH, paths.size())});
    }
    if (paths.empty()) co_return results;
    auto file_system = file_system_for(paths[0].view());
    if (!file_system) {
        for (Result& result : results) {
            result = dstd::Unexpected(file_system.error());
        }
        co_return results;
    }
    FileSystem* const target = file_system->get();
    Result* const out = results.data();
    auto job = [paths, out, target](StatSlice slice) -> coro::CoroTask<void> {
        dstd::Vector<dstd::PathView> views;
        views.reserve(slice.stop - slice.begin);
        for (std::size_t i = slice.begin; i < slice.stop; ++i) {
            views.push_back(paths[i].view());
        }
        auto batch = target->stat_batch(
            dstd::Span<const dstd::PathView>(views.data(), views.size()),
            dstd::Span<Result>(out + slice.begin, slice.stop - slice.begin));
        co_await std::move(batch);
    };
    coro::ParallelOptions options;
    options.max_in_flight = limit;
    auto all = coro::parallel_map(std::move(slices), job, options);
    co_await std::move(all);
    co_return results;
}

coro::AsyncGenerator<dstd::Expected<Entry, dstd::Error>> walk(
    coro::Scope& scope, dstd::PathView root, WalkOptions options) {
    auto file_system = file_system_for(root);
    auto plan = make_plan(scope, file_system, 0);
    plan->skip_dirs = std::move(options.skip_dirs);
    plan->recursive = options.recursive;
    plan->with_stat = false;
    plan->skip_unreadable = options.skip_unreadable;
    plan->every_entry = true;
    start(plan, file_system, root);
    return entries_of(StreamEnd(std::move(plan)));
}

coro::AsyncGenerator<dstd::Expected<FoundFile, dstd::Error>> find(
    coro::Scope& scope, dstd::PathView root, FindOptions options) {
    return files_of(StreamEnd(start_find(scope, root, std::move(options))));
}

coro::CoroTask<dstd::Expected<dstd::Vector<FoundFile>, dstd::Error>> find_all(
    coro::Scope& scope, dstd::PathView root, FindOptions options) {
    return drain(StreamEnd(start_find(scope, root, std::move(options))));
}

}  // namespace dftracer::utils::runtime::fs
