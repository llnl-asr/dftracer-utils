// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/artifact.h>
#include <dftracer/utils/artifact/change.h>
#include <dftracer/utils/artifact/item_reader.h>
#include <dftracer/utils/artifact/room.h>
#include <dftracer/utils/artifact/start_page.h>
#include <dftracer/utils/artifact/table_source.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/file.h>

#include <utility>

namespace dftracer::utils::artifact {

using common::ErrorCode;

struct File::Impl {
    dstd::SharedPtr<const dstd::File> file;
    /// The folder of the file, which holds the folders of its partitions.
    dstd::Path beside;
    detail::ItemList list;
    dstd::Vector<Item> items;
    /// Of `list` and `items`.
    detail::Room room;
    OpenOptions options;

    dstd::Result<const detail::Entry*> entry(dstd::StringView name) const {
        const detail::Entry* found = list.find(name);
        if (found == nullptr)
            return common::make_error<"the file has no item '{}'">(
                ErrorCode::NotFound, name);
        return found;
    }
};

File::File(dstd::UniquePtr<Impl> impl) noexcept : impl_(std::move(impl)) {}
File::File(File&& other) noexcept = default;
File& File::operator=(File&& other) noexcept = default;
File::~File() = default;

dstd::Result<File> File::open(dstd::PathView path, OpenOptions options) {
    // A symlink on the way can change, so the file and the folder of its
    // partitions come from one look at it.
    DFTRACER_UTILS_TRY(const dstd::Path resolved, detail::resolve(path));
    auto file = dstd::File::open(resolved, {});
    if (!file) return file.error();
    auto state = detail::read_file_state(*file);
    if (!state)
        return common::make_error<"{}: {}">(
            state.error().condition(), path.str(), state.error().message());
    auto impl = dstd::make_unique<Impl>();
    impl->file = dstd::make_shared<const dstd::File>(std::move(*file));
    impl->beside = dstd::Path(resolved.view().parent());
    impl->list = std::move(state->list);
    impl->room = std::move(state->room);
    impl->options = options;
    std::uint64_t item_bytes = 0;
    for (const detail::Entry& e : impl->list.entries)
        item_bytes += detail::item_size(e.item);
    DFTRACER_UTILS_TRY_VOID(impl->room.need(item_bytes, "the list of items"));
    impl->items.reserve(impl->list.entries.size());
    for (const detail::Entry& e : impl->list.entries)
        impl->items.push_back(e.item);
    return File(std::move(impl));
}

dstd::Span<const Item> File::items() const noexcept { return impl_->items; }

dstd::Result<dataframe::LazyFrame> File::table(dstd::StringView name) const {
    DFTRACER_UTILS_TRY(const detail::Entry* entry, impl_->entry(name));
    if (entry->item.kind != Kind::Table)
        return common::make_error<"the item '{}' is a {} and no table">(
            ErrorCode::InvalidArgument, name, entry->item.kind_name);
    return detail::scan_table(impl_->file, impl_->beside, *entry,
                              impl_->options.is_trusted);
}

dstd::Result<dstd::Vector<std::uint8_t>> File::bytes(
    dstd::StringView name) const {
    DFTRACER_UTILS_TRY(const detail::Entry* entry, impl_->entry(name));
    if (entry->item.kind == Kind::Table)
        return common::make_error<"the item '{}' is a table; read it as one">(
            ErrorCode::InvalidArgument, name);
    if (!entry->content)
        return common::make_error<
            "the item '{}' has the kind '{}', which this build cannot read">(
            dstd::Condition::Unsupported, name, entry->item.kind_name);
    return detail::read_content(*impl_->file, *entry);
}

}  // namespace dftracer::utils::artifact
