// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/list_change.h>
#include <dftracer/utils/artifact/room.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/writer.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::artifact::detail {

using common::ErrorCode;

namespace {

/// The members of the JSON object @p meta, and those of @p given in place of a
/// member of the same name or after the last one. Neither may repeat a key.
dstd::Result<dstd::String> merge_meta(dstd::StringView meta,
                                      dstd::StringView given) {
    Room room;
    // Each text again in its document, and all of both in the result.
    DFTRACER_UTILS_TRY_VOID(
        room.need(2 * (meta.size() + given.size()), "the meta"));
    json::Document old_text;
    json::Document new_text;
    DFTRACER_UTILS_TRY(json::Value before, old_text.parse(meta));
    DFTRACER_UTILS_TRY(json::Value now, new_text.parse(given));
    dstd::HashMap<dstd::StringView, dstd::StringView> values;
    now.for_each_member([&](dstd::StringView key, json::Value value) {
        values.emplace(key, value.raw());
    });
    if (values.empty()) return dstd::String(meta);
    dstd::String out;
    json::Writer writer(out);
    const auto put = [&](dstd::StringView key, dstd::StringView value) {
        writer.key(key);
        writer.raw_value(value);
    };
    writer.begin_object();
    before.for_each_member([&](dstd::StringView key, json::Value value) {
        const auto replaced = values.find(key);
        put(key, replaced == values.end() ? value.raw() : replaced->second);
        if (replaced != values.end()) values.erase(replaced);
    });
    now.for_each_member([&](dstd::StringView key, json::Value value) {
        if (values.contains(key)) put(key, value.raw());
    });
    writer.end_object();
    return out;
}

/// The schema of a table that held @p table and gets a partition with @p part,
/// or an error that names the column which does not fit.
dstd::Result<dstd::Vector<ListNode>> join_schemas(
    dstd::Span<const ListNode> table, dstd::Span<const ListNode> part,
    dstd::StringView name, std::uint64_t number) {
    DFTRACER_UTILS_TRY(const NodeTree a, tree_of(table));
    DFTRACER_UTILS_TRY(const NodeTree b, tree_of(part));
    const std::size_t shared = std::min(a.roots.size(), b.roots.size());
    dstd::Vector<ListNode> out;
    for (std::size_t c = 0; c < shared; ++c) {
        const std::uint32_t old_root = a.roots[c];
        const std::uint32_t new_root = b.roots[c];
        const ListNode& before = table[old_root];
        const ListNode& now = part[new_root];
        if (before.name != now.name)
            return common::make_error<
                "the partition {} of the table '{}' has the column '{}' where "
                "the table has '{}'">(ErrorCode::InvalidArgument, number, name,
                                      now.name, before.name);
        if (((before.flags ^ now.flags) & NODE_INDEX) != 0)
            return common::make_error<
                "the column '{}' is an index in the table '{}' or in its "
                "partition {}, and not in both">(ErrorCode::InvalidArgument,
                                                 now.name, name, number);
        const bool is_same = is_same_type(a, old_root, b, new_root);
        if (!is_same && !before.is_empty && !now.is_empty) {
            const char* const old_type =
                dataframe::type_name(a.nodes[old_root].type.id);
            const char* const new_type =
                dataframe::type_name(b.nodes[new_root].type.id);
            if (a.nodes[old_root].type_number == b.nodes[new_root].type_number)
                return common::make_error<
                    "the column '{}' is a {} in the partition {} and in the "
                    "table '{}', with another unit, zone, size or inner type; "
                    "remove the table first to change it">(
                    ErrorCode::InvalidArgument, now.name, new_type, number,
                    name);
            return common::make_error<
                "the column '{}' has the type {} in the partition {} and {} in "
                "the table '{}'; remove the table first to change it">(
                ErrorCode::InvalidArgument, now.name, new_type, number,
                old_type, name);
        }
        // The type of the side that has values.
        const bool takes_new = !is_same && before.is_empty && !now.is_empty;
        const auto source = takes_new ? part : table;
        const std::uint32_t root = takes_new ? new_root : old_root;
        const std::uint32_t end =
            takes_new ? b.nodes[new_root].end : a.nodes[old_root].end;
        for (std::uint32_t n = root; n < end; ++n) {
            ListNode node = source[n];
            const bool is_never_null =
                n == root ? (before.flags & now.flags & NODE_NEVER_NULL) != 0
                          : is_same && (table[n].flags &
                                        part[n - old_root + new_root].flags &
                                        NODE_NEVER_NULL) != 0;
            if (!is_never_null)
                node.flags &= static_cast<std::uint16_t>(~NODE_NEVER_NULL);
            out.push_back(std::move(node));
        }
        out[out.size() - (end - root)].is_empty =
            before.is_empty && now.is_empty;
    }
    if (a.roots.size() != b.roots.size()) {
        const bool is_more = b.roots.size() > shared;
        const ListNode& extra =
            is_more ? part[b.roots[shared]] : table[a.roots[shared]];
        return common::make_error<
            "the partition {} of the table '{}' has {} columns and the table "
            "{}: the column '{}' is only in the {}">(
            ErrorCode::InvalidArgument, number, name, b.roots.size(),
            a.roots.size(), extra.name, is_more ? "partition" : "table");
    }
    return out;
}

/// Puts the part files of @p entry, which leaves the list, among the dropped.
void drop_parts(ItemList& list, const Entry& entry) {
    if (!entry.table) return;
    for (const Partition& p : entry.table->partitions) drop_part(list, p);
}

bool remove_entry(ItemList& list, dstd::StringView name) {
    Entry* found = list.find(name);
    if (found == nullptr) return false;
    drop_parts(list, *found);
    list.entries.erase(list.entries.begin() + (found - list.entries.data()));
    return true;
}

/// Checks the count of partitions that a save gave against the table.
dstd::Result<void> join_counts(Item& item,
                               dstd::Span<const Partition> partitions,
                               const Item& given, std::uint64_t number) {
    if (given.num_partitions) {
        if (item.num_partitions &&
            *item.num_partitions != *given.num_partitions)
            return common::make_error<
                "the table '{}' has {} partitions and not {}; remove the table "
                "first to change that">(ErrorCode::InvalidArgument, item.name,
                                        *item.num_partitions,
                                        *given.num_partitions);
        item.num_partitions = given.num_partitions;
    }
    if (!item.num_partitions) return {};
    std::uint64_t highest = number;
    if (!partitions.empty())
        highest = std::max(highest, partitions.back().number);
    if (highest >= *item.num_partitions)
        return common::make_error<
            "the partition {} of the table '{}' is too high for {} "
            "partitions">(ErrorCode::InvalidArgument, highest, item.name,
                          *item.num_partitions);
    return {};
}

/// Gives whether the table has a new schema.
dstd::Result<bool> put_partition(ItemList& list, ListChange& change) {
    Item& given = change.entry.item;
    Partition& added = change.partition;
    Entry* entry = list.find(given.name);
    bool is_new_schema = entry == nullptr;
    if (entry == nullptr) {
        list.entries.push_back(std::move(change.entry));
        entry = &list.entries.back();
        entry->table.emplace();
        entry->table->schema = std::move(change.schema);
        entry->item.partition_count = 0;
        DFTRACER_UTILS_TRY_VOID(
            join_counts(entry->item, {}, entry->item, added.number));
    } else if (!entry->table) {
        return common::make_error<
            "'{}' is there as a whole {}; remove it first to save partitions">(
            ErrorCode::InvalidArgument, given.name, entry->item.kind_name);
    } else {
        PartitionedTable& table = *entry->table;
        DFTRACER_UTILS_TRY_VOID(
            join_counts(entry->item, table.partitions, given, added.number));
        DFTRACER_UTILS_TRY(dstd::Vector<ListNode> schema,
                           join_schemas(table.schema, change.schema, given.name,
                                        added.number));
        is_new_schema = schema != table.schema;
        table.schema = std::move(schema);
        entry->item.created_us = given.created_us;
        entry->item.engine = std::move(given.engine);
        DFTRACER_UTILS_TRY(entry->item.meta,
                           merge_meta(entry->item.meta, given.meta));
    }
    PartitionedTable& table = *entry->table;
    Item& item = entry->item;
    const auto place = std::lower_bound(
        table.partitions.begin(), table.partitions.end(), added.number,
        [](const Partition& p, std::uint64_t n) { return p.number < n; });
    const bool is_there =
        place != table.partitions.end() && place->number == added.number;
    if (is_there) {
        item.rows -= place->rows;
        item.size -= place->size;
        drop_part(list, *place);
    }
    item.rows = dstd::bits::add_sat(item.rows, added.rows);
    if (item.rows > static_cast<std::uint64_t>(INT64_MAX) ||
        dstd::bits::add_overflow(item.size, added.size, &item.size))
        return common::make_error<"the table '{}' has too many rows or bytes">(
            ErrorCode::InvalidArgument, item.name);
    if (is_there)
        *place = std::move(added);
    else
        table.partitions.insert(place, std::move(added));
    item.partition_count = table.partitions.size();
    return is_new_schema;
}

}  // namespace

void drop_part(ItemList& list, const Partition& partition) {
    if (partition.file.empty()) return;
    DroppedFile dropped;
    dropped.file = partition.file;
    list.dropped.push_back(std::move(dropped));
}

dstd::Result<bool> play(ItemList& list, dstd::Span<ListChange> changes,
                        std::uint64_t base) {
    bool has_new_schema = false;
    for (ListChange& change : changes) {
        switch (change.act) {
            case ListChange::Act::Put:
                remove_entry(list, change.entry.item.name);
                change.entry.offset += base;
                list.entries.push_back(std::move(change.entry));
                break;
            case ListChange::Act::PutPartition: {
                if (change.partition.file.empty())
                    change.partition.offset += base;
                DFTRACER_UTILS_TRY(const bool is_new,
                                   put_partition(list, change));
                has_new_schema = has_new_schema || is_new;
                break;
            }
            case ListChange::Act::Remove:
                if (!remove_entry(list, change.entry.item.name))
                    return common::make_error<"the file has no item '{}'">(
                        ErrorCode::NotFound, change.entry.item.name);
                break;
        }
    }
    return has_new_schema;
}

}  // namespace dftracer::utils::artifact::detail
