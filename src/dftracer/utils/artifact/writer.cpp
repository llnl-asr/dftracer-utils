// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/artifact.h>
#include <dftracer/utils/artifact/change.h>
#include <dftracer/utils/artifact/codec.h>
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/format.h>
#include <dftracer/utils/artifact/item_list.h>
#include <dftracer/utils/artifact/list_change.h>
#include <dftracer/utils/artifact/lock_file.h>
#include <dftracer/utils/artifact/part_file.h>
#include <dftracer/utils/artifact/private_file.h>
#include <dftracer/utils/artifact/room.h>
#include <dftracer/utils/artifact/staging.h>
#include <dftracer/utils/artifact/start_page.h>
#include <dftracer/utils/artifact/table_writer.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <dftracer/utils/json/writer.h>
#include <dftracer/utils/runtime/runtime.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::artifact {

using common::ErrorCode;
using detail::ListChange;

namespace {

/// The packed bytes that wait in memory for the commit.
constexpr std::uint64_t HELD_BYTES = std::uint64_t{64} << 20;
constexpr std::uint32_t NEW_FILE_MODE = 0644;
constexpr dstd::StringView ENGINE = DFTRACER_UTILS_PACKAGE_VERSION;

/// How often the part files of a Writer get a new time, which shows that it
/// lives.
constexpr std::uint64_t PART_LIFE_NS =
    static_cast<std::uint64_t>(detail::HOUR_US) * 1000;

/// The part file that the change `change` of a Writer names.
struct MadePart {
    std::size_t change = 0;
    detail::PrivateFile file;
    /// Set by the commit.
    dstd::Path last_name;
};

/// The bytes of one in a vector, which has room for twice as many at most.
template <class T>
constexpr std::size_t PLACE_BYTES = 2 * sizeof(T);

dstd::Result<void> check_partition(const TableOptions& options) {
    if (!options.num_partitions && !options.partition) return {};
    if (!options.partition)
        return common::make_error<
            "num_partitions needs the number of a partition">(
            ErrorCode::InvalidArgument);
    const std::uint64_t most =
        options.num_partitions.value_or(detail::MAX_PARTITIONS);
    if (most == 0 || most > detail::MAX_PARTITIONS)
        return common::make_error<"num_partitions is {} and must be 1 to {}">(
            ErrorCode::InvalidArgument, most, detail::MAX_PARTITIONS);
    if (*options.partition >= most)
        return common::make_error<
            "the partition {} is too high: the numbers go from 0 to {}">(
            ErrorCode::InvalidArgument, *options.partition, most - 1);
    return {};
}

}  // namespace

struct Writer::Impl {
    dstd::Path path;
    /// Of the target, and of the files that this makes.
    std::uint32_t mode = NEW_FILE_MODE;
    /// The id of the artifact as this Writer knows it. The commit finds out
    /// whether another writer gave the artifact one before.
    std::uint64_t id = 0;
    dstd::Vector<ListChange> changes;
    dstd::Vector<MadePart> parts;
    /// Of `changes` and `parts`.
    detail::Room room;
    /// When all of them last had a new time, as @ref detail::steady_ns.
    std::uint64_t touched_ns = 0;
    /// Empty when the change is over.
    dstd::Optional<detail::Staging> staging;
    const std::uint64_t opener = dstd::internal::process_id();

    dstd::Result<void> check_open() const {
        // A child process that fork made leaves the files to its parent.
        if (opener != dstd::internal::process_id())
            return common::make_error<
                "a writer works only in the process that opened it">(
                dstd::Condition::ForkedHandle);
        if (!staging)
            return common::make_error<"the change is over; open a new writer">(
                ErrorCode::InvalidArgument);
        return {};
    }

    dstd::Result<void> check_item(dstd::StringView name,
                                  dstd::StringView meta) const {
        DFTRACER_UTILS_TRY_VOID(check_open());
        if (!detail::is_item_name(name))
            return common::make_error<
                "'{}' cannot name an item: 1 to 255 bytes of UTF-8 with no "
                "control character">(ErrorCode::InvalidArgument, name);
        return detail::check_meta(meta);
    }

    dstd::Result<void> check_table(dstd::StringView name,
                                   const TableOptions& options) const {
        DFTRACER_UTILS_TRY_VOID(check_item(name, options.meta));
        return check_partition(options);
    }

    /// Counts the change that gets the entry too.
    dstd::Result<detail::Entry> make_entry(dstd::StringView name, Kind kind,
                                           dstd::StringView kind_name,
                                           dstd::StringView meta) {
        DFTRACER_UTILS_TRY_VOID(room.need(
            PLACE_BYTES<ListChange> + name.size() + ENGINE.size() + meta.size(),
            name));
        detail::Entry entry;
        Item& item = entry.item;
        item.name = dstd::String(name);
        item.kind = kind;
        item.kind_name = dstd::String(kind_name);
        item.created_us =
            static_cast<std::int64_t>(dstd::system_now_ns() / 1000);
        item.engine = ENGINE;
        item.meta = dstd::String(meta);
        item.source = "{}";
        return entry;
    }

    /// Runs @p run, which adds one item. What a failed one counted, and what it
    /// wrote to the staging, is taken back.
    template <class Run>
    dstd::Result<void> add(Run run) {
        touch_files();
        const std::uint64_t position = staging->position();
        const std::size_t counted = room.bytes();
        dstd::Result<void> done = run();
        if (done) return done;
        staging->rewind(position);
        room.give_back(room.bytes() - counted);
        return done;
    }

    dstd::Result<void> add_bytes(dstd::StringView name, Kind kind,
                                 dstd::StringView kind_name,
                                 dstd::StringView meta, dstd::ByteView bytes) {
        DFTRACER_UTILS_TRY_VOID(check_item(name, meta));
        return add([&]() -> dstd::Result<void> {
            ListChange change;
            DFTRACER_UTILS_TRY(change.entry,
                               make_entry(name, kind, kind_name, meta));
            detail::Room scratch_room;
            DFTRACER_UTILS_TRY_VOID(scratch_room.need(bytes.size(), name));
            dstd::Vector<std::uint8_t> scratch;
            const detail::Packed packed = detail::pack(bytes, scratch);
            DFTRACER_UTILS_TRY_VOID(staging->align_to(detail::ITEM_ALIGN));
            change.entry.offset = staging->position();
            DFTRACER_UTILS_TRY_VOID(staging->append(packed.bytes));
            change.entry.content = detail::extent_of(packed, 0, bytes.size());
            change.entry.item.size = packed.bytes.size();
            changes.push_back(std::move(change));
            return {};
        });
    }

    /// Packs into @p out the table that @p feed writes, and fills the content
    /// of @p entry. Gives the schema of the table for the list.
    template <class Feed>
    static dstd::Result<dstd::Vector<detail::ListNode>> pack_table(
        detail::Staging& out, detail::Entry& entry, dataframe::Schema declared,
        dstd::Span<const dstd::SharedString> index_names, Feed& feed) {
        const std::uint64_t start = out.position();
        detail::TableWriter table(out, std::move(declared), index_names);
        DFTRACER_UTILS_TRY_VOID(feed(table));
        DFTRACER_UTILS_TRY(detail::TableSummary summary, table.finish());
        entry.offset = start;
        entry.content = summary.directory;
        entry.item.rows = summary.rows;
        entry.item.columns = summary.columns;
        entry.item.size = out.position() - start;
        return std::move(summary.schema);
    }

    template <class Feed>
    dstd::Result<void> add_rows(
        dstd::StringView name, const TableOptions& options,
        dataframe::Schema declared,
        dstd::Span<const dstd::SharedString> index_names, Feed feed) {
        return add([&]() -> dstd::Result<void> {
            ListChange change;
            DFTRACER_UTILS_TRY(change.entry, make_entry(name, Kind::Table,
                                                        "table", options.meta));
            if (options.partition)
                return add_partition(std::move(change), options,
                                     std::move(declared), index_names, feed);
            DFTRACER_UTILS_TRY_VOID(staging->align_to(detail::ITEM_ALIGN));
            DFTRACER_UTILS_TRY(
                const auto schema,
                pack_table(*staging, change.entry, std::move(declared),
                           index_names, feed));
            static_cast<void>(schema);
            changes.push_back(std::move(change));
            return {};
        });
    }

    template <class Feed>
    dstd::Result<void> add_partition(
        ListChange change, const TableOptions& options,
        dataframe::Schema declared,
        dstd::Span<const dstd::SharedString> index_names, Feed& feed) {
        DFTRACER_UTILS_TRY(const dstd::String folder,
                           detail::part_folder_of(path));
        const dstd::Path folder_path = path.view().parent() / folder;
        detail::Staging own(detail::MAX_INLINE_PARTITION, [&] {
            return detail::make_part_file(folder_path, id, mode);
        });
        change.act = ListChange::Act::PutPartition;
        Item& item = change.entry.item;
        item.num_partitions = options.num_partitions;
        // The meta and the source stay with the artifact.
        detail::Entry entry;
        entry.item.name = item.name;
        entry.item.kind = item.kind;
        entry.item.kind_name = item.kind_name;
        entry.item.created_us = item.created_us;
        entry.item.engine = item.engine;
        DFTRACER_UTILS_TRY(
            change.schema,
            pack_table(own, entry, std::move(declared), index_names, feed));
        DFTRACER_UTILS_TRY_VOID(
            room.need(detail::schema_size(change.schema), item.name));
        detail::Partition& partition = change.partition;
        partition.number = *options.partition;
        partition.rows = entry.item.rows;
        if (own.position() <= detail::MAX_INLINE_PARTITION) {
            DFTRACER_UTILS_TRY_VOID(staging->align_to(detail::ITEM_ALIGN));
            partition.offset = staging->position();
            partition.size = entry.item.size;
            partition.directory = *entry.content;
            DFTRACER_UTILS_TRY_VOID(own.copy_to(*staging));
            changes.push_back(std::move(change));
            return {};
        }
        DFTRACER_UTILS_TRY_VOID(own.move_to_file());
        DFTRACER_UTILS_TRY(
            detail::PrivateFile file,
            detail::finish_part_file(own, std::move(entry), partition));
        // The path of now, and that of the commit here and in the list.
        DFTRACER_UTILS_TRY_VOID(room.need(
            PLACE_BYTES<MadePart> + 3 * file.path().str().size(), item.name));
        if (parts.empty()) touched_ns = detail::steady_ns();
        parts.push_back({changes.size(), std::move(file), dstd::Path()});
        changes.push_back(std::move(change));
        return {};
    }

    /// Tells the `compact` of others that this Writer lives. Best effort.
    void touch_files() {
        if (staging->is_in_file()) staging->file().file().touch().discard();
        const std::uint64_t now = detail::steady_ns();
        if (parts.empty() || now < touched_ns + PART_LIFE_NS) return;
        touched_ns = now;
        coro::BlockingRegion blocking;
        for (const MadePart& part : parts) {
            const auto file = dstd::File::open(
                part.file.path(), {.access = dstd::Access::ReadWrite});
            if (file) file->touch().discard();
        }
    }

    /// Checks that each part file is there and chooses its last name, which has
    /// the id of @p list. Under the lock.
    dstd::Result<void> name_parts(const detail::ItemList& list) {
        if (parts.empty()) return {};
        DFTRACER_UTILS_TRY(const dstd::String folder,
                           detail::part_folder_of(path));
        coro::BlockingRegion blocking;
        for (MadePart& part : parts) {
            detail::Partition& partition = changes[part.change].partition;
            const dstd::Path& now = part.file.path();
            const auto size = dstd::fs::file_size(now);
            if (!size || *size != partition.size)
                return common::make_error<
                    "the part file {} is gone or was changed; save the "
                    "partition again">(ErrorCode::NotFound, now.str());
            partition.file = dstd::fmt<"{}/{}">(
                folder, detail::PartName{*list.id, detail::new_id()}.text());
            part.last_name = path.view().parent() / partition.file;
        }
        return {};
    }

    /// Plays the changes on @p list. Under the lock.
    dstd::Result<void> change_list(detail::ItemList& list, std::uint64_t base) {
        const bool has_partition = std::any_of(
            changes.begin(), changes.end(), [](const ListChange& c) {
                return c.act == ListChange::Act::PutPartition;
            });
        if (has_partition && !list.id) list.id = id;
        DFTRACER_UTILS_TRY_VOID(name_parts(list));
        DFTRACER_UTILS_TRY(const bool has_new_schema,
                           detail::play(list, changes, base));
        return detail::check_list(list, has_new_schema,
                                  base + staging->position());
    }

    /// Gives the part files their last names and settles what @p list dropped,
    /// with @p dropped_before files before this change. The last step before
    /// the list is written, so that only a crash from here on can leave a file
    /// with a last name that no list has. Under the lock.
    dstd::Result<void> settle_parts(detail::ItemList& list,
                                    std::size_t dropped_before,
                                    const detail::LockFile& lock) {
        for (MadePart& part : parts) {
            DFTRACER_UTILS_TRY(const bool is_done,
                               part.file.rename_new(part.last_name));
            if (!is_done)
                return common::make_error<"another file has the name {}">(
                    ErrorCode::Io, part.last_name.str());
        }
        if (!parts.empty())
            DFTRACER_UTILS_TRY_VOID(
                detail::sync_folder_of(parts.front().last_name));
        if (list.dropped.empty()) return {};
        DFTRACER_UTILS_TRY(const std::int64_t now_us, lock.now_us());
        detail::settle_dropped(path, list, dropped_before, now_us);
        return {};
    }

    /// Makes the change. Sets @p is_begun when a failure from then on can leave
    /// the new state. Under the lock.
    dstd::Result<void> apply(const detail::LockFile& lock, bool& is_begun) {
        DFTRACER_UTILS_TRY(dstd::Optional<detail::Target> target,
                           detail::open_target(path, true));
        if (!target) return make_file(lock, is_begun);
        detail::FileState& state = target->state;
        if (changes.empty()) return {};
        DFTRACER_UTILS_TRY_VOID(check_generation(state.page));
        const std::uint64_t base =
            dstd::bits::align_up(state.page.end, detail::SESSION_ALIGN);
        const std::size_t dropped_before = state.list.dropped.size();
        DFTRACER_UTILS_TRY_VOID(change_list(state.list, base));
        detail::Output out(target->file, base);
        DFTRACER_UTILS_TRY_VOID(staging->copy_to(out));
        DFTRACER_UTILS_TRY_VOID(settle_parts(state.list, dropped_before, lock));
        DFTRACER_UTILS_TRY(const detail::StartPage page,
                           detail::write_list(out, state.list, state.page));
        DFTRACER_UTILS_TRY_VOID(detail::sync_file(target->file));
        is_begun = true;
        return detail::write_page(target->file, page,
                                  state.page_offset == detail::PAGE_A
                                      ? detail::PAGE_B
                                      : detail::PAGE_A);
    }

    /// Makes the private file the artifact.
    dstd::Result<void> make_file(const detail::LockFile& lock, bool& is_begun) {
        detail::ItemList list;
        DFTRACER_UTILS_TRY_VOID(change_list(list, detail::FIRST_SESSION));
        DFTRACER_UTILS_TRY_VOID(staging->move_to_file());
        DFTRACER_UTILS_TRY_VOID(settle_parts(list, 0, lock));
        DFTRACER_UTILS_TRY(
            const detail::StartPage page,
            detail::write_list(staging->out(), list, detail::StartPage{}));
        detail::PrivateFile& file = staging->file();
        DFTRACER_UTILS_TRY_VOID(
            detail::write_page(file.file(), page, detail::PAGE_A));
        // Nobody can see the file before it has its name.
        is_begun = true;
        DFTRACER_UTILS_TRY(const bool is_done, file.rename_new(path));
        if (!is_done) {
            is_begun = false;
            return common::make_error<
                "another file was put at {} during the change">(ErrorCode::Io,
                                                                path.str());
        }
        file.keep();
        return detail::sync_folder_of(path);
    }

    static dstd::Result<void> check_generation(const detail::StartPage& page) {
        if (page.generation < detail::LAST_GENERATION) return {};
        return common::make_error<
            "the file has had all the changes it can have; compact it">(
            ErrorCode::InvalidArgument);
    }
};

Writer::Writer(dstd::UniquePtr<Impl> impl) noexcept : impl_(std::move(impl)) {}
Writer::Writer(Writer&& other) noexcept = default;
Writer& Writer::operator=(Writer&& other) noexcept = default;
Writer::~Writer() = default;

dstd::Result<Writer> Writer::open(dstd::PathView path) {
    auto impl = dstd::make_unique<Impl>();
    DFTRACER_UTILS_TRY(impl->path, detail::resolve(path));
    DFTRACER_UTILS_TRY(const dstd::Optional<detail::Target> target,
                       detail::open_target(impl->path, false));
    if (target) {
        DFTRACER_UTILS_TRY_VOID(Impl::check_generation(target->state.page));
        impl->mode = target->mode;
    } else {
        // The commit would find out late that the folder is not there.
        DFTRACER_UTILS_TRY_VOID(dstd::fs::stat(impl->path.view().parent()));
    }
    impl->id = target && target->state.list.id ? *target->state.list.id
                                               : detail::new_id();
    // An Impl never moves.
    Impl* const self = impl.get();
    impl->staging.emplace(HELD_BYTES, [self] {
        return detail::PrivateFile::make(detail::private_path(self->path),
                                         self->mode);
    });
    return Writer(std::move(impl));
}

dstd::Result<void> Writer::add_table(dstd::StringView name,
                                     const dataframe::DataFrame& frame,
                                     const TableOptions& options) {
    DFTRACER_UTILS_TRY_VOID(impl_->check_table(name, options));
    return impl_->add_rows(
        name, options, {}, frame.index_names(),
        [&](detail::TableWriter& table) {
            const bool has_rows =
                !frame.columns.empty() && frame.columns[0].valid();
            return table.add(frame, has_rows ? frame.num_rows() : 0);
        });
}

namespace {

/// Adds the rows of @p plan to @p table. With @p counts_only the plan has a
/// column that is there only to tell the rows, and the table gets none.
coro::CoroTask<dstd::Result<void>> write_plan(const dataframe::LazyFrame& plan,
                                              bool counts_only,
                                              detail::TableWriter& table) {
    auto frames = dataframe::lazy_internal::stream_typed(plan, 0, true);
    const dataframe::DataFrame none;
    while (true) {
        auto next = co_await frames.settled_next();
        if (next.stopped)
            co_return dstd::Error{dstd::Condition::Cancelled,
                                  "the write of a table was stopped"};
        if (next.error) co_return *next.error;
        if (!next.value || !*next.value) break;
        const dstd::Result<dataframe::DataFrame>& frame = **next.value;
        if (!frame) co_return frame.error();
        dstd::Result<void> added =
            table.add(counts_only ? none : *frame, frame->num_rows());
        if (!added) co_return added.error();
    }
    co_return dstd::Result<void>{};
}

}  // namespace

dstd::Result<void> Writer::add_table(dstd::StringView name,
                                     const dataframe::LazyFrame& plan,
                                     const TableOptions& options) {
    DFTRACER_UTILS_TRY_VOID(impl_->check_table(name, options));
    DFTRACER_UTILS_TRY_VOID(plan.status());
    DFTRACER_UTILS_TRY_VOID(dataframe::detail::load_named(plan, true));
    if (plan.has_undeclared_columns())
        return common::make_error<
            "only the rows of the plan can name its columns: collect it, or "
            "select the columns">(ErrorCode::InvalidArgument);
    const auto index = plan.index_names();
    const dstd::Vector<dstd::SharedString> index_names(index.begin(),
                                                       index.end());
    return impl_->add_rows(
        name, options, plan.output_schema(), index_names,
        [&](detail::TableWriter& table) -> dstd::Result<void> {
            // A frame with no columns cannot tell its rows.
            const bool counts_only = plan.output_schema().fields.empty();
            return default_runtime().block_on(write_plan(
                counts_only
                    ? plan.with_column("rows", dataframe::expr_lit_bool(true))
                    : plan,
                counts_only, table));
        });
}

dstd::Result<void> Writer::add_note(dstd::StringView name,
                                    dstd::StringView text) {
    return impl_->add_bytes(name, Kind::Note, "note", "{}",
                            dstd::ByteView(text));
}

dstd::Result<void> Writer::add_blob(dstd::StringView name,
                                    dstd::Span<const std::uint8_t> bytes,
                                    dstd::StringView media_type) {
    dstd::String meta;
    json::Writer writer(meta);
    writer.begin_object();
    writer.member("media_type", media_type);
    writer.end_object();
    return impl_->add_bytes(name, Kind::Blob, "blob", meta,
                            dstd::ByteView(bytes.data(), bytes.size()));
}

dstd::Result<void> Writer::remove(dstd::StringView name) {
    DFTRACER_UTILS_TRY_VOID(impl_->check_open());
    DFTRACER_UTILS_TRY_VOID(
        impl_->room.need(PLACE_BYTES<ListChange> + name.size(), name));
    ListChange change;
    change.act = ListChange::Act::Remove;
    change.entry.item.name = dstd::String(name);
    impl_->changes.push_back(std::move(change));
    return {};
}

dstd::Result<void> Writer::commit() {
    Impl& w = *impl_;
    DFTRACER_UTILS_TRY_VOID(w.check_open());
    DFTRACER_UTILS_TRY(detail::LockFile lock, detail::LockFile::take(w.path));
    bool is_begun = false;
    dstd::Result<void> done = w.apply(lock, is_begun);
    if (is_begun) {
        for (MadePart& part : w.parts) part.file.keep();
        if (!done && w.staging->is_in_file()) w.staging->file().keep();
    }
    w.staging.reset();
    w.parts = dstd::Vector<MadePart>();
    w.changes = dstd::Vector<ListChange>();
    w.room = detail::Room();
    lock.release();
    if (done || !is_begun) return done;
    return detail::unknown_outcome(done.error());
}

}  // namespace dftracer::utils::artifact
