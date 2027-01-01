// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_ITEM_LIST_H
#define DFTRACER_UTILS_ARTIFACT_ITEM_LIST_H

#include <dftracer/utils/artifact/artifact.h>
#include <dftracer/utils/artifact/codec.h>
#include <dftracer/utils/artifact/directory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// One node of the schema that the list keeps for a table with partitions.
struct ListNode {
    dstd::String name;
    dstd::String zone;
    std::uint16_t type = 0;
    std::uint16_t flags = 0;
    std::uint32_t child_count = 0;
    std::int32_t size = 0;
    std::int32_t scale = 0;
    std::uint32_t unit = 0;
    /// Of a column: no partition so far had a value in it.
    bool is_empty = false;
    /// As @ref Entry::unknown.
    dstd::String unknown;

    static ListNode of(const NodeRecord& record);
    NodeRecord record() const {
        return {name, type, flags, child_count, size, scale, unit, zone};
    }

    bool operator==(const ListNode&) const = default;
};

/// The nodes as a tree, whose texts belong to @p nodes.
dstd::Result<NodeTree> tree_of(dstd::Span<const ListNode> nodes);

/// One partition of a table, in a part file or, with no `file`, in the artifact
/// itself.
struct Partition {
    std::uint64_t number = 0;
    std::uint64_t rows = 0;
    /// As @ref PartPath reads it.
    dstd::String file;
    /// Of the part file, or of the item.
    std::uint64_t size = 0;
    /// The checksum of the list in the part file.
    std::uint32_t list_crc = 0;
    /// The decoded size of the directory of the table in the part file.
    std::uint64_t directory_size = 0;
    /// Of the item, from the start of the artifact.
    std::uint64_t offset = 0;
    Extent directory;
    /// Both as in @ref Entry.
    dstd::String unknown;
    dstd::String directory_unknown;
};

struct PartitionedTable {
    dstd::Vector<ListNode> schema;
    /// By number.
    dstd::Vector<Partition> partitions;
};

/// One entry of the list: the public @ref Item and where its bytes are.
struct Entry {
    Item item;
    std::uint64_t kind_version = 1;
    /// Of the item, from the start of the file.
    std::uint64_t offset = 0;
    /// The directory of a table, or the whole of another item. Empty for an
    /// unknown kind that does not say it in the way of the known ones, and for
    /// a table with partitions.
    dstd::Optional<Extent> content;
    dstd::Optional<PartitionedTable> table;
    /// The members this build does not know, as `"key":value` with a comma
    /// before each, so that a rewrite keeps them.
    dstd::String unknown;
    /// As `unknown`, for the directory object of a table.
    dstd::String directory_unknown;
};

/// A part file that no partition uses any more. Readers that opened the
/// artifact before still do.
struct DroppedFile {
    /// As @ref PartPath reads it.
    dstd::String file;
    /// Microseconds since 1970 UTC, by the clock of the file system.
    std::int64_t dropped_us = 0;
    /// As @ref Entry::unknown.
    dstd::String unknown;
};

struct ItemList {
    dstd::Vector<Entry> entries;
    /// What the names of the part files start with. Only a file that has had a
    /// partition has one.
    dstd::Optional<std::uint64_t> id;
    dstd::Vector<DroppedFile> dropped;
    /// As @ref Entry::unknown, for the list itself.
    dstd::String unknown;

    /// The entry of that name, or null.
    const Entry* find(dstd::StringView name) const;
    Entry* find(dstd::StringView name);
};

/// The name of a part file: `<id>-<own>.dfa`, both as 16 hex digits.
struct PartName {
    std::uint64_t id = 0;
    std::uint64_t own = 0;

    static dstd::Optional<PartName> parse(dstd::StringView text);
    dstd::String text() const;
};

/// The place of a part file as a list names it, `<folder>/<name>`, where the
/// folder lies beside the artifact.
struct PartPath {
    dstd::StringView folder;
    dstd::StringView file;
    PartName name;

    /// Views of @p text, or nothing when it has another form.
    static dstd::Optional<PartPath> parse(dstd::StringView text);
};

/// The list in the JSON text @p text. Every item must end at or before @p end.
dstd::Result<ItemList> parse_item_list(dstd::StringView text,
                                       std::uint64_t end);

/// The JSON text of @p list.
dstd::String item_list_text(const ItemList& list);
/// About as many bytes as that text has, or more. The list takes no more memory
/// than that either.
std::uint64_t item_list_size(const ItemList& list);
/// The share of one item, of a table with partitions and of its schema.
std::uint64_t item_size(const Item& item);
std::uint64_t table_size(const PartitionedTable& table);
std::uint64_t schema_size(dstd::Span<const ListNode> schema);

/// Whether @p name may name an item.
bool is_item_name(dstd::StringView name);
/// Whether @p name may name the folder of the part files: one component of a
/// path that JSON can hold.
bool is_folder_name(dstd::StringView name);

/// An InvalidArgument error unless @p text is one JSON object in which no key
/// is repeated and no integer needs more than 53 bits. OutOfMemory when the
/// hard limit has no room to read it.
dstd::Result<void> check_meta(dstd::StringView text);

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_ITEM_LIST_H
