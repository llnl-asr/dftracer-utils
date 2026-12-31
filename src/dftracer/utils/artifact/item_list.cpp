// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/format.h>
#include <dftracer/utils/artifact/item_list.h>
#include <dftracer/utils/artifact/room.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/hash/hex64.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/utf8.h>
#include <dftracer/utils/json/dom_value.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/writer.h>

#include <algorithm>
#include <array>
#include <type_traits>

namespace dftracer::utils::artifact::detail {

using common::ErrorCode;

namespace {

constexpr std::uint64_t FIRST_WIDE_INTEGER = std::uint64_t{1} << 53;
constexpr std::uint64_t KIND_VERSION = 1;
constexpr dstd::StringView PARTITIONS = "partitions";
constexpr dstd::StringView PART_SUFFIX = ".dfa";
/// A shorter list text is not worth the question how much memory is free.
constexpr std::size_t SMALL_LIST = std::size_t{1} << 20;
/// The most memory for each byte of the text: two JSON documents of it, or one
/// and the list with the trees of its schemas.
constexpr std::uint64_t LIST_FACTOR = 24;

// Whether every key of `value` is there once and no level is too deep. With
// `narrow`, also whether each integer is exact as a double.
bool is_clean(const json::DomValue& value, std::size_t depth, bool narrow) {
    using Type = json::DomValue::Type;
    if (depth > MAX_DEPTH) return false;
    bool ok = true;
    switch (value.type()) {
        case Type::Object: {
            dstd::Vector<dstd::StringView> keys;
            value.for_each_member([&](dstd::StringView key, json::DomValue v) {
                keys.push_back(key);
                ok = ok && is_clean(v, depth + 1, narrow);
            });
            std::sort(keys.begin(), keys.end());
            return ok &&
                   std::adjacent_find(keys.begin(), keys.end()) == keys.end();
        }
        case Type::Array:
            value.for_each_element([&](json::DomValue v) {
                ok = ok && is_clean(v, depth + 1, narrow);
            });
            return ok;
        case Type::Int: {
            const std::int64_t v = value.as_int();
            const auto limit = static_cast<std::int64_t>(FIRST_WIDE_INTEGER);
            return !narrow || (v > -limit && v < limit);
        }
        case Type::Uint:
            return !narrow;
        case Type::String:
        case Type::Double:
        case Type::Bool:
        case Type::Null:
            return true;
    }
    return false;
}

dstd::Optional<std::uint64_t> as_count(json::Value& value) {
    if (value.type() == json::Value::Type::Int) {
        const auto v = value.as_int();
        if (!v || *v < 0) return dstd::nullopt;
        return static_cast<std::uint64_t>(*v);
    }
    const auto text = value.as_string();
    if (!text || text->empty()) return dstd::nullopt;
    std::uint64_t v = 0;
    const auto [stop, error] = dstd::from_chars(*text, v);
    if (error != std::errc{} || stop != text->data() + text->size())
        return dstd::nullopt;
    return v;
}

// Reads a member that must be a count into `out`; false when it is none.
bool take(json::Value& value, std::uint64_t& out) {
    const auto v = as_count(value);
    if (v) out = *v;
    return v.has_value();
}
bool take(json::Value& value, std::uint32_t& out) {
    const auto v = as_count(value);
    if (!v || *v > UINT32_MAX) return false;
    out = static_cast<std::uint32_t>(*v);
    return true;
}
bool take(json::Value& value, std::uint16_t& out) {
    const auto v = as_count(value);
    if (!v || *v > UINT16_MAX) return false;
    out = static_cast<std::uint16_t>(*v);
    return true;
}
bool take(json::Value& value, std::int32_t& out) {
    const auto v = value.as_int();
    if (!v || *v < INT32_MIN || *v > INT32_MAX) return false;
    out = static_cast<std::int32_t>(*v);
    return true;
}
bool take(json::Value& value, bool& out) {
    const auto v = value.as_bool();
    if (v) out = *v;
    return v.has_value();
}
bool take(json::Value& value, dstd::String& out) {
    const auto v = value.as_string();
    if (v) out = dstd::String(*v);
    return v.has_value();
}
bool take_object(json::Value& value, dstd::String& out) {
    if (value.type() != json::Value::Type::Object) return false;
    out = dstd::String(value.raw());
    return true;
}

// The keys of a table directory, and with `offset` 0 those of an inline body.
struct ExtentKeys {
    Extent extent;
    std::uint32_t seen = 0;

    static constexpr std::uint32_t BODY = 0b0111;
    static constexpr std::uint32_t DIRECTORY = 0b11111;

    // False when `key` is one of the keys and its value is not good. `known`
    // tells whether it is one of them.
    bool member(dstd::StringView key, json::Value& value, bool& known) {
        bool ok = true;
        known = false;
        const auto one = [&](dstd::StringView name, std::uint32_t bit,
                             auto& out) {
            if (key != name) return;
            known = true;
            ok = take(value, out);
            seen |= std::uint32_t{ok} << bit;
        };
        one("decoded", 0, extent.decoded);
        one("codec", 1, extent.codec);
        one("crc", 2, extent.crc);
        one("stored", 3, extent.stored);
        one("offset", 4, extent.offset);
        return ok;
    }
};

struct KnownKind {
    dstd::StringView name;
    Kind kind;
};
// A `trace` has no Kind of its own yet, and its bytes read as those of a blob.
constexpr std::array<KnownKind, 5> KNOWN_KINDS{{{"table", Kind::Table},
                                                {"summary", Kind::Summary},
                                                {"note", Kind::Note},
                                                {"blob", Kind::Blob},
                                                {"trace", Kind::Unknown}}};

const KnownKind* known_kind(dstd::StringView name, std::uint64_t version) {
    if (version != KIND_VERSION) return nullptr;
    for (const KnownKind& k : KNOWN_KINDS)
        if (k.name == name) return &k;
    return nullptr;
}

void keep_member(dstd::String& out, dstd::StringView key, json::Value& value) {
    // The writer spells the key as JSON; a frame of its own would close it.
    dstd::String quoted;
    json::Writer writer(quoted);
    writer.begin_array();
    writer.value(key);
    writer.end_array();
    out += ',';
    out.append(quoted, 1, quoted.size() - 2);
    out += ':';
    out += value.raw();
}

/// Reads the members of `object` that `known` names, each into its place, and
/// keeps the others in `unknown`. `seen` gets a bit for each that was good, in
/// their order. False when one was not.
struct Member {
    dstd::StringView key;
    dstd::FunctionRef<bool(json::Value&)> read;
};
bool read_members(json::Value& object, dstd::Span<const Member> known,
                  std::uint32_t& seen, dstd::String& unknown) {
    if (object.type() != json::Value::Type::Object) return false;
    bool ok = true;
    object.for_each_member([&](dstd::StringView key, json::Value value) {
        for (std::size_t i = 0; i < known.size(); ++i) {
            if (key != known[i].key) continue;
            const bool good = known[i].read(value);
            ok = ok && good;
            seen |= std::uint32_t{good} << i;
            return;
        }
        keep_member(unknown, key, value);
    });
    return ok;
}

bool read_directory(json::Value& value, Extent& out, dstd::String& unknown) {
    if (value.type() != json::Value::Type::Object) return false;
    ExtentKeys keys;
    bool ok = true;
    value.for_each_member([&](dstd::StringView key, json::Value v) {
        bool is_known = false;
        ok = ok && keys.member(key, v, is_known);
        if (!is_known) keep_member(unknown, key, v);
    });
    out = keys.extent;
    return ok && keys.seen == ExtentKeys::DIRECTORY;
}

/// Appends an element to `out` for each object of the array `value`.
template <class T, class Read>
bool read_array(json::Value& value, dstd::Vector<T>& out, std::size_t most,
                Read read) {
    if (value.type() != json::Value::Type::Array) return false;
    bool ok = true;
    value.for_each_element_while([&](json::Value v) {
        out.emplace_back();
        ok = out.size() <= most && read(v, out.back());
        return ok;
    });
    return ok;
}

bool read_node(json::Value& value, ListNode& out) {
    const auto into = [](auto& to) {
        return [&to](json::Value& v) { return take(v, to); };
    };
    const auto name = into(out.name);
    const auto type = into(out.type);
    const auto flags = into(out.flags);
    const auto children = into(out.child_count);
    const auto size = into(out.size);
    const auto scale = into(out.scale);
    const auto unit = into(out.unit);
    const auto zone = into(out.zone);
    const auto is_empty = into(out.is_empty);
    const Member known[] = {
        {"name", name},         {"type", type}, {"flags", flags},
        {"children", children}, {"size", size}, {"scale", scale},
        {"unit", unit},         {"zone", zone}, {"empty", is_empty}};
    std::uint32_t seen = 0;
    return read_members(value, known, seen, out.unknown) &&
           (seen & 0b11) == 0b11;
}

bool read_partition(json::Value& value, Partition& out) {
    const auto into = [](auto& to) {
        return [&to](json::Value& v) { return take(v, to); };
    };
    const auto number = into(out.number);
    const auto rows = into(out.rows);
    const auto size = into(out.size);
    const auto file = into(out.file);
    const auto list_crc = into(out.list_crc);
    const auto directory_size = into(out.directory_size);
    const auto offset = into(out.offset);
    const auto directory = [&](json::Value& v) {
        return read_directory(v, out.directory, out.directory_unknown);
    };
    const Member known[] = {
        {"number", number},     {"rows", rows},
        {"size", size},         {"file", file},
        {"list_crc", list_crc}, {"directory_size", directory_size},
        {"offset", offset},     {"directory", directory}};
    constexpr std::uint32_t IN_FILE = 0b00111111;
    constexpr std::uint32_t IN_ARTIFACT = 0b11000111;
    std::uint32_t seen = 0;
    return read_members(value, known, seen, out.unknown) &&
           (seen == IN_FILE || seen == IN_ARTIFACT);
}

bool read_dropped(json::Value& value, DroppedFile& out) {
    std::uint64_t time = 0;
    const auto file = [&](json::Value& v) { return take(v, out.file); };
    const auto dropped = [&](json::Value& v) {
        return take(v, time) && time <= INT64_MAX;
    };
    const Member known[] = {{"file", file}, {"time", dropped}};
    std::uint32_t seen = 0;
    const bool ok = read_members(value, known, seen, out.unknown);
    out.dropped_us = static_cast<std::int64_t>(time);
    return ok && seen == 0b11;
}

// Reads the kind before the other members, whose meaning depends on it.
struct EntryParser {
    Entry entry;
    const KnownKind* known = nullptr;
    ExtentKeys body;
    Extent directory;
    bool has_directory = false;
    bool has_schema = false;
    bool has_partitions = false;
    PartitionedTable table;
    std::uint32_t seen = 0;
    bool ok = true;

    static constexpr std::uint32_t REQUIRED = 0b11111;
    /// Without `offset` and `size`.
    static constexpr std::uint32_t REQUIRED_OF_PARTITIONS = 0b00111;

    void kind_member(dstd::StringView key, json::Value& value) {
        if (key == "kind") {
            need(0, take(value, entry.item.kind_name));
        } else if (key == "kind_version") {
            need(1, take(value, entry.kind_version));
        }
    }

    void member(dstd::StringView key, json::Value& value) {
        Item& item = entry.item;
        const bool is_table = known != nullptr && known->kind == Kind::Table;
        if (key == "kind" || key == "kind_version") return;
        if (key == "name") {
            need(2, take(value, item.name) && is_item_name(item.name));
        } else if (key == "offset") {
            need(3, take(value, entry.offset));
        } else if (key == "size") {
            need(4, take(value, item.size));
        } else if (key == "created") {
            std::uint64_t created = 0;
            ok = ok && take(value, created) && created <= INT64_MAX;
            item.created_us = static_cast<std::int64_t>(created);
        } else if (key == "engine") {
            ok = ok && take(value, item.engine);
        } else if (key == "meta") {
            ok = ok && take_object(value, item.meta);
        } else if (key == "source") {
            ok = ok && take_object(value, item.source);
        } else if (is_table && key == "rows") {
            ok = ok && take(value, item.rows);
        } else if (is_table && key == "columns") {
            ok = ok && take(value, item.columns) && item.columns <= MAX_NODES;
        } else if (is_table && key == "directory") {
            has_directory = true;
            ok =
                ok && read_directory(value, directory, entry.directory_unknown);
        } else if (is_table && key == "schema") {
            has_schema = true;
            ok = ok && read_array(value, table.schema, MAX_NODES, read_node);
        } else if (is_table && key == "num_partitions") {
            std::uint64_t count = 0;
            ok = ok && take(value, count) && count > 0 &&
                 count <= MAX_PARTITIONS;
            item.num_partitions = count;
        } else if (is_table && key == PARTITIONS) {
            has_partitions = true;
            ok = ok && read_array(value, table.partitions, MAX_PARTITIONS,
                                  read_partition);
        } else if (known != nullptr && !is_table && key != "stored") {
            bool is_known = false;
            ok = ok && body.member(key, value, is_known);
            if (!is_known) keep_member(entry.unknown, key, value);
        } else {
            keep_member(entry.unknown, key, value);
        }
    }

    dstd::Result<Entry> finish(std::uint64_t end) {
        Item& item = entry.item;
        const bool is_partitioned =
            has_partitions || has_schema || item.num_partitions;
        if (table.schema.size() > MAX_NODES)
            return common::make_error<
                "the schema of the table '{}' has more than {} nodes">(
                ErrorCode::Parse, item.name, MAX_NODES);
        if (!ok ||
            seen != (is_partitioned ? REQUIRED_OF_PARTITIONS : REQUIRED) ||
            (is_partitioned &&
             (!has_partitions || !has_schema || has_directory)))
            return common::make_error<
                "the list of items: the entry '{}' misses a member or has a "
                "bad one">(ErrorCode::Parse, item.name);
        if (is_partitioned) {
            item.kind = Kind::Table;
            DFTRACER_UTILS_TRY_VOID(finish_partitions(end));
            return std::move(entry);
        }
        if (entry.offset < FIRST_SESSION || entry.offset > end ||
            item.size > end - entry.offset)
            return common::make_error<"the item '{}' lies outside the file">(
                ErrorCode::Parse, item.name);
        if (known == nullptr) return std::move(entry);
        item.kind = known->kind;
        Extent content;
        if (known->kind == Kind::Table) {
            content = directory;
            if (!has_directory || !lies_in(content, item.size))
                return bad_content();
        } else {
            content = body.extent;
            content.offset = 0;
            content.stored = item.size;
            if (body.seen != ExtentKeys::BODY) return bad_content();
        }
        entry.content = content;
        return std::move(entry);
    }

   private:
    static bool lies_in(const Extent& extent, std::uint64_t size) {
        return extent.offset <= size && extent.stored <= size - extent.offset;
    }

    dstd::Result<void> finish_partitions(std::uint64_t end) {
        Item& item = entry.item;
        DFTRACER_UTILS_TRY(const NodeTree tree, tree_of(table.schema));
        item.columns = tree.roots.size();
        const std::uint64_t declared = item.rows;
        const std::uint64_t most =
            item.num_partitions ? *item.num_partitions : MAX_PARTITIONS;
        std::uint64_t rows = 0;
        std::uint64_t size = 0;
        std::uint64_t least = 0;
        for (const Partition& p : table.partitions) {
            if (p.number < least || p.number >= most)
                return common::make_error<
                    "the partitions of the table '{}' have bad numbers">(
                    ErrorCode::Parse, item.name);
            least = p.number + 1;
            const bool is_good =
                p.file.empty() ? p.offset >= FIRST_SESSION && p.offset <= end &&
                                     p.size <= end - p.offset &&
                                     lies_in(p.directory, p.size)
                               : p.size >= FIRST_SESSION &&
                                     p.directory_size <= MAX_DIRECTORY;
            if (!is_good)
                return common::make_error<
                    "the partition {} of the table '{}' has a bad place">(
                    ErrorCode::Parse, p.number, item.name);
            rows = dstd::bits::add_sat(rows, p.rows);
            if (dstd::bits::add_overflow(size, p.size, &size))
                return common::make_error<
                    "the partitions of the table '{}' have bad sizes">(
                    ErrorCode::Parse, item.name);
        }
        if (table.partitions.empty() || rows != declared ||
            rows > static_cast<std::uint64_t>(INT64_MAX))
            return common::make_error<
                "the table '{}' has not the rows of its partitions">(
                ErrorCode::Parse, item.name);
        item.size = size;
        item.partition_count = table.partitions.size();
        entry.table = std::move(table);
        return {};
    }

    void need(std::uint32_t bit, bool good) {
        ok = ok && good;
        seen |= std::uint32_t{good} << bit;
    }

    dstd::Unexpected<dstd::Error> bad_content() const {
        return common::make_error<
            "the item '{}' does not say where its bytes are">(ErrorCode::Parse,
                                                              entry.item.name);
    }
};

void write_count(json::Writer& writer, dstd::StringView key,
                 std::uint64_t value) {
    if (value < FIRST_WIDE_INTEGER)
        writer.member(key, value);
    else
        writer.member(key, dstd::StringView(dstd::fmt<"{}">(value)));
}

void write_content(json::Writer& writer, const Extent& extent) {
    write_count(writer, "decoded", extent.decoded);
    writer.member("codec", extent.codec);
    writer.member("crc", extent.crc);
}

// Ends the object that `writer` has open in `out` with the members `unknown`.
void end_object_with(json::Writer& writer, dstd::String& out,
                     dstd::StringView unknown) {
    writer.end_object();
    out.pop_back();
    out += unknown;
    out += '}';
}

void write_directory(json::Writer& writer, dstd::String& out,
                     const Extent& extent, dstd::StringView unknown) {
    writer.key("directory");
    writer.begin_object();
    write_count(writer, "offset", extent.offset);
    write_count(writer, "stored", extent.stored);
    write_content(writer, extent);
    end_object_with(writer, out, unknown);
}

void write_node(dstd::String& out, const ListNode& node) {
    json::Writer writer(out);
    const auto unless_zero = [&](dstd::StringView key, auto value) {
        if (value != 0) writer.member(key, value);
    };
    writer.begin_object();
    writer.member("name", node.name);
    writer.member("type", std::uint32_t{node.type});
    unless_zero("flags", std::uint32_t{node.flags});
    unless_zero("children", node.child_count);
    unless_zero("size", node.size);
    unless_zero("scale", node.scale);
    unless_zero("unit", node.unit);
    if (!node.zone.empty()) writer.member("zone", node.zone);
    if (node.is_empty) writer.member("empty", true);
    end_object_with(writer, out, node.unknown);
}

void write_partition(dstd::String& out, const Partition& partition) {
    json::Writer writer(out);
    writer.begin_object();
    writer.member("number", partition.number);
    write_count(writer, "rows", partition.rows);
    if (partition.file.empty())
        write_count(writer, "offset", partition.offset);
    else
        writer.member("file", partition.file);
    write_count(writer, "size", partition.size);
    if (partition.file.empty()) {
        write_directory(writer, out, partition.directory,
                        partition.directory_unknown);
    } else {
        writer.member("list_crc", partition.list_crc);
        writer.member("directory_size", partition.directory_size);
    }
    end_object_with(writer, out, partition.unknown);
}

/// Writes the member `key` with the elements of `values`.
template <class T>
void write_array(dstd::String& out, dstd::StringView key,
                 dstd::Span<const std::type_identity_t<T>> values,
                 void (*write)(dstd::String&, const T&)) {
    dstd::fmt_append<R"(,"{}":[)">(out, key);
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i != 0) out += ',';
        write(out, values[i]);
    }
    out += ']';
}

void write_dropped(dstd::String& out, const DroppedFile& dropped) {
    json::Writer writer(out);
    writer.begin_object();
    writer.member("file", dropped.file);
    write_count(writer, "time", static_cast<std::uint64_t>(dropped.dropped_us));
    end_object_with(writer, out, dropped.unknown);
}

void write_entry(dstd::String& out, const Entry& entry) {
    json::Writer writer(out);
    const Item& item = entry.item;
    writer.begin_object();
    writer.member("name", item.name);
    writer.member("kind", item.kind_name);
    write_count(writer, "kind_version", entry.kind_version);
    if (!entry.table) {
        write_count(writer, "offset", entry.offset);
        write_count(writer, "size", item.size);
    }
    write_count(writer, "created", static_cast<std::uint64_t>(item.created_us));
    writer.member("engine", item.engine);
    const auto unless_empty = [&](dstd::StringView key, dstd::StringView json) {
        if (json.empty()) return;
        writer.key(key);
        writer.raw_value(json);
    };
    unless_empty("meta", item.meta);
    unless_empty("source", item.source);
    if (entry.table) {
        const PartitionedTable& table = *entry.table;
        write_count(writer, "rows", item.rows);
        if (item.num_partitions)
            writer.member("num_partitions", *item.num_partitions);
        write_array(out, "schema", table.schema, write_node);
        write_array(out, PARTITIONS, table.partitions, write_partition);
    } else if (item.kind == Kind::Table) {
        write_directory(writer, out, *entry.content, entry.directory_unknown);
        write_count(writer, "rows", item.rows);
        write_count(writer, "columns", item.columns);
    } else if (entry.content) {
        write_content(writer, *entry.content);
    }
    end_object_with(writer, out, entry.unknown);
}

}  // namespace

ListNode ListNode::of(const NodeRecord& record) {
    ListNode out;
    out.name = dstd::String(record.name);
    out.zone = dstd::String(record.zone);
    out.type = record.type;
    out.flags = record.flags;
    out.child_count = record.child_count;
    out.size = record.size;
    out.scale = record.scale;
    out.unit = record.unit;
    return out;
}

dstd::Result<NodeTree> tree_of(dstd::Span<const ListNode> nodes) {
    NodeTree tree;
    for (const ListNode& node : nodes)
        DFTRACER_UTILS_TRY_VOID(tree.add(node.record()));
    DFTRACER_UTILS_TRY_VOID(tree.finish());
    return tree;
}

const Entry* ItemList::find(dstd::StringView name) const {
    for (const Entry& e : entries)
        if (e.item.name == name) return &e;
    return nullptr;
}

Entry* ItemList::find(dstd::StringView name) {
    return const_cast<Entry*>(std::as_const(*this).find(name));
}

dstd::Optional<PartName> PartName::parse(dstd::StringView text) {
    constexpr std::size_t DIGITS = dstd::hash::HEX64_DIGITS;
    if (text.size() != 2 * DIGITS + 1 + PART_SUFFIX.size() ||
        text[DIGITS] != '-' || text.substr(2 * DIGITS + 1) != PART_SUFFIX)
        return dstd::nullopt;
    const auto id = dstd::hash::parse_hex64(text.substr(0, DIGITS));
    const auto own = dstd::hash::parse_hex64(text.substr(DIGITS + 1, DIGITS));
    if (!id || !own) return dstd::nullopt;
    return PartName{*id, *own};
}

dstd::String PartName::text() const {
    return dstd::fmt<"{:016x}-{:016x}{}">(id, own, PART_SUFFIX);
}

dstd::Optional<PartPath> PartPath::parse(dstd::StringView text) {
    const std::size_t slash = text.find('/');
    if (slash == dstd::StringView::npos) return dstd::nullopt;
    PartPath out;
    out.folder = text.substr(0, slash);
    out.file = text.substr(slash + 1);
    const auto name = PartName::parse(out.file);
    if (!name || !is_folder_name(out.folder)) return dstd::nullopt;
    out.name = *name;
    return out;
}

bool is_folder_name(dstd::StringView name) {
    return is_item_name(name) && name != "." && name != ".." &&
           name.find('/') == dstd::StringView::npos;
}

bool is_item_name(dstd::StringView name) {
    const auto is_control = [](char c) {
        const auto byte = static_cast<unsigned char>(c);
        return byte < 0x20 || byte == 0x7f;
    };
    return !name.empty() && name.size() <= MAX_NAME && dstd::is_utf8(name) &&
           std::none_of(name.begin(), name.end(), is_control);
}

dstd::Result<void> check_meta(dstd::StringView text) {
    Room room;
    DFTRACER_UTILS_TRY_VOID(room.need(LIST_FACTOR * text.size(), "the meta"));
    auto parsed = json::DomDocument::parse(text);
    if (!parsed)
        return common::make_error<"the meta is no JSON text: {}">(
            ErrorCode::InvalidArgument, parsed.error().message());
    // The parser skips a byte order mark, which is no JSON inside the list.
    if (!common::detail::trim_ws(text).starts_with('{'))
        return common::make_error<"the meta does not start as a JSON object">(
            ErrorCode::InvalidArgument);
    // The list, its items and the entry lie above it.
    if (!is_clean(parsed->root(), 4, true))
        return common::make_error<
            "the meta repeats a key, has an integer of 2^53 or more that is "
            "not text, or is too deep">(ErrorCode::InvalidArgument);
    return {};
}

namespace {

/// Whether each part file has a name that this artifact can have made, once.
dstd::Result<void> check_parts(const ItemList& list, bool is_required) {
    dstd::HashSet<dstd::StringView> files;
    const auto is_good = [&](dstd::StringView file) {
        const auto path = PartPath::parse(file);
        return path && list.id && path->name.id == *list.id &&
               files.insert(file).second;
    };
    bool has_partitions = false;
    for (const Entry& e : list.entries) {
        if (!e.table) continue;
        has_partitions = true;
        for (const Partition& p : e.table->partitions)
            if (!p.file.empty() && !is_good(p.file))
                return common::make_error<
                    "the partition {} of the table '{}' has a bad file name">(
                    ErrorCode::Parse, p.number, e.item.name);
    }
    for (const DroppedFile& d : list.dropped)
        if (!is_good(d.file))
            return common::make_error<"a dropped part file has a bad name">(
                ErrorCode::Parse);
    if (has_partitions && !is_required)
        return common::make_error<
            "the list of items does not say that it has partitions">(
            ErrorCode::Parse);
    return {};
}

}  // namespace

dstd::Result<ItemList> parse_item_list(dstd::StringView text,
                                       std::uint64_t end) {
    const auto bad = [](auto reason) {
        return common::make_error(ErrorCode::Parse, dstd::StringView(reason));
    };
    Room room;
    const std::uint64_t bytes = LIST_FACTOR * text.size();
    if (text.size() > SMALL_LIST)
        DFTRACER_UTILS_TRY_VOID(check_room(bytes, "the list of items"));
    DFTRACER_UTILS_TRY_VOID(room.need(bytes, "the list of items"));
    {
        auto whole = json::DomDocument::parse(text);
        if (!whole)
            return common::make_error<"the list of items is no JSON text: {}">(
                ErrorCode::Parse, whole.error().message());
        if (whole->root().type() != json::DomValue::Type::Object ||
            !is_clean(whole->root(), 1, false))
            return bad(
                "the list of items is no object, repeats a key or is too deep");
    }
    json::Document document;
    json::Document parts;
    DFTRACER_UTILS_TRY(json::Value root, document.parse(text));
    ItemList list;
    dstd::Result<void> failed;
    bool has_items = false;
    bool has_requires = false;
    const auto one_item = [&](json::Value value) {
        // The kind can stand anywhere in the entry, so its text is read twice.
        if (value.type() != json::Value::Type::Object) return false;
        auto entry_root = parts.parse(value.raw());
        if (!entry_root) return false;
        EntryParser parser;
        parser.entry.item.meta = "{}";
        parser.entry.item.source = "{}";
        entry_root->for_each_member([&](dstd::StringView k, json::Value v) {
            parser.kind_member(k, v);
        });
        parser.known =
            known_kind(parser.entry.item.kind_name, parser.entry.kind_version);
        entry_root->for_each_member(
            [&](dstd::StringView k, json::Value v) { parser.member(k, v); });
        auto entry = parser.finish(end);
        if (!entry) {
            failed = entry.error();
            return false;
        }
        list.entries.push_back(std::move(*entry));
        return list.entries.size() <= MAX_ITEMS;
    };
    bool ok = true;
    bool has_unknown_need = false;
    bool has_partitions = false;
    root.for_each_member([&](dstd::StringView key, json::Value value) {
        if (key == "requires") {
            has_requires = value.type() == json::Value::Type::Array;
            value.for_each_element([&](json::Value v) {
                dstd::String need;
                if (take(v, need) && need == PARTITIONS)
                    has_partitions = true;
                else
                    has_unknown_need = true;
            });
        } else if (key == "id") {
            dstd::String id;
            ok = ok && take(value, id);
            list.id = dstd::hash::parse_hex64(id);
            ok = ok && list.id;
        } else if (key == "dropped") {
            ok = ok && read_array(value, list.dropped, SIZE_MAX, read_dropped);
        } else if (key == "items") {
            has_items = value.type() == json::Value::Type::Array;
            value.for_each_element_while([&](json::Value v) {
                const bool good = one_item(std::move(v));
                ok = ok && good;
                return good;
            });
        } else {
            keep_member(list.unknown, key, value);
        }
    });
    if (has_unknown_need)
        return common::make_error<
            "the file needs a feature that this build does not have">(
            dstd::Condition::Unsupported);
    if (!failed) return failed.error();
    if (!ok || !has_items || !has_requires)
        return bad("the list of items has a bad shape");
    dstd::HashSet<dstd::StringView> names;
    names.reserve(list.entries.size());
    for (const Entry& e : list.entries)
        if (!names.insert(e.item.name).second)
            return common::make_error<"two items have the name '{}'">(
                ErrorCode::Parse, e.item.name);
    DFTRACER_UTILS_TRY_VOID(check_parts(list, has_partitions));
    return list;
}

dstd::String item_list_text(const ItemList& list) {
    const bool has_partitions =
        std::any_of(list.entries.begin(), list.entries.end(),
                    [](const Entry& e) { return e.table.has_value(); });
    dstd::String out =
        has_partitions ? R"({"requires":["partitions"])" : R"({"requires":[])";
    write_array(out, "items", list.entries, write_entry);
    if (list.id)
        dstd::fmt_append<R"(,"id":"{}")">(out,
                                          dstd::hash::format_hex64(*list.id));
    if (!list.dropped.empty())
        write_array(out, "dropped", list.dropped, write_dropped);
    out += list.unknown;
    out += '}';
    return out;
}

namespace {

/// The keys and numbers of an entry, a partition with its directory, a node or
/// a dropped file.
constexpr std::uint64_t OBJECT = 384;

std::uint64_t text_size(dstd::StringView text) {
    return json::escaped_json_size(text);
}

std::uint64_t entry_size(const Entry& entry) {
    return item_size(entry.item) + entry.unknown.size() +
           entry.directory_unknown.size() +
           (entry.table ? table_size(*entry.table) : 0);
}

}  // namespace

std::uint64_t item_size(const Item& item) {
    return OBJECT + text_size(item.name) + text_size(item.kind_name) +
           text_size(item.engine) + item.meta.size() + item.source.size();
}

std::uint64_t schema_size(dstd::Span<const ListNode> schema) {
    std::uint64_t bytes = 0;
    for (const ListNode& node : schema)
        bytes += OBJECT + text_size(node.name) + text_size(node.zone) +
                 node.unknown.size();
    return bytes;
}

std::uint64_t table_size(const PartitionedTable& table) {
    std::uint64_t bytes = schema_size(table.schema);
    for (const Partition& p : table.partitions)
        bytes += OBJECT + text_size(p.file) + p.unknown.size() +
                 p.directory_unknown.size();
    return bytes;
}

std::uint64_t item_list_size(const ItemList& list) {
    std::uint64_t bytes = OBJECT + list.unknown.size();
    for (const DroppedFile& d : list.dropped)
        bytes += OBJECT + text_size(d.file) + d.unknown.size();
    for (const Entry& e : list.entries) bytes += entry_size(e);
    return bytes;
}

}  // namespace dftracer::utils::artifact::detail
