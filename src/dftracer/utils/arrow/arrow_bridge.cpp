// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/vector.h>

// nanoarrow must precede c_api.h: it defines ARROW_FLAG_DICTIONARY_ORDERED,
// nanoarrow's outer include guard, which would otherwise suppress its
// ArrowArrayStream definition.
#include <dftracer/utils/arrow/internal.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/text_writer.h>
#include <dftracer/utils/dataframe/internal/view_builder.h>
#include <dftracer/utils/dataframe/kernels/cast.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/json/dom_form.h>
#include <dftracer/utils/json/line.h>
#include <dftracer/utils/json/record_parser.h>
#include <nanoarrow/nanoarrow.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <stdexcept>

namespace dftracer::utils::arrow {

using dataframe::adopt_type_from;
using dataframe::borrow_buffer;
using dataframe::BufferView;
using dataframe::DataFrame;
using dataframe::Encoding;
using dataframe::or_empty;
using dataframe::Series;
using dataframe::TimeUnit;
using dataframe::TypeId;
using dataframe::writable;

namespace {

ArrowTimeUnit to_arrow_time_unit(TimeUnit u) {
    return static_cast<ArrowTimeUnit>(u);
}

TimeUnit from_arrow_time_unit(ArrowTimeUnit u) {
    return static_cast<TimeUnit>(u);
}

struct TypePair {
    TypeId id;
    ArrowType arrow;
};

// Leaf types first; the nested types (no per-leaf import) come last.
constexpr TypePair TYPE_PAIRS[] = {
    {TypeId::Bool, NANOARROW_TYPE_BOOL},
    {TypeId::Int8, NANOARROW_TYPE_INT8},
    {TypeId::Int16, NANOARROW_TYPE_INT16},
    {TypeId::Int32, NANOARROW_TYPE_INT32},
    {TypeId::Int64, NANOARROW_TYPE_INT64},
    {TypeId::Uint8, NANOARROW_TYPE_UINT8},
    {TypeId::Uint16, NANOARROW_TYPE_UINT16},
    {TypeId::Uint32, NANOARROW_TYPE_UINT32},
    {TypeId::Uint64, NANOARROW_TYPE_UINT64},
    {TypeId::Float32, NANOARROW_TYPE_FLOAT},
    {TypeId::Float64, NANOARROW_TYPE_DOUBLE},
    {TypeId::String, NANOARROW_TYPE_STRING},
    {TypeId::Binary, NANOARROW_TYPE_BINARY},
    {TypeId::Float16, NANOARROW_TYPE_HALF_FLOAT},
    {TypeId::Date32, NANOARROW_TYPE_DATE32},
    {TypeId::Date64, NANOARROW_TYPE_DATE64},
    {TypeId::Time32, NANOARROW_TYPE_TIME32},
    {TypeId::Time64, NANOARROW_TYPE_TIME64},
    {TypeId::Timestamp, NANOARROW_TYPE_TIMESTAMP},
    {TypeId::Duration, NANOARROW_TYPE_DURATION},
    {TypeId::Decimal128, NANOARROW_TYPE_DECIMAL128},
    {TypeId::Decimal256, NANOARROW_TYPE_DECIMAL256},
    {TypeId::FixedSizeBinary, NANOARROW_TYPE_FIXED_SIZE_BINARY},
    {TypeId::LargeString, NANOARROW_TYPE_LARGE_STRING},
    {TypeId::LargeBinary, NANOARROW_TYPE_LARGE_BINARY},
    {TypeId::List, NANOARROW_TYPE_LIST},
    {TypeId::Struct, NANOARROW_TYPE_STRUCT},
    {TypeId::LargeList, NANOARROW_TYPE_LARGE_LIST},
    {TypeId::FixedSizeList, NANOARROW_TYPE_FIXED_SIZE_LIST},
    {TypeId::Map, NANOARROW_TYPE_MAP},
};
constexpr std::size_t NESTED_TYPE_COUNT = 5;
constexpr std::size_t LEAF_TYPE_COUNT =
    sizeof(TYPE_PAIRS) / sizeof(TYPE_PAIRS[0]) - NESTED_TYPE_COUNT;

// TypeId::Unknown is a schema-only marker, never a real Series' type.
ArrowType to_arrow_type(TypeId t) {
    for (const auto& pair : TYPE_PAIRS)
        if (pair.id == t) return pair.arrow;
    return NANOARROW_TYPE_UNINITIALIZED;
}

// Populates `out` from `view.type`, and fails loudly (naming the Arrow type)
// rather than silently for a type this bridge cannot represent. List/
// LargeList/FixedSizeList/Struct/Map/DICTIONARY are handled by their own
// import_* functions before this is reached.
bool from_arrow_type(const ArrowSchemaView& view, TypeId& out) {
    if (view.type == NANOARROW_TYPE_STRING_VIEW) {
        out = TypeId::String;
        return true;
    }
    if (view.type == NANOARROW_TYPE_BINARY_VIEW) {
        out = TypeId::Binary;
        return true;
    }
    for (std::size_t i = 0; i < LEAF_TYPE_COUNT; ++i) {
        if (TYPE_PAIRS[i].arrow != view.type) continue;
        out = TYPE_PAIRS[i].id;
        return true;
    }
    DFTRACER_UTILS_LOG_ERROR(
        "Arrow import: unsupported type '{}'",
        ArrowTypeString(view.type) ? ArrowTypeString(view.type) : "?");
    return false;
}

/// Keeps a column's buffers (and, for a selection, its base) alive for as long
/// as an exported ArrowArray references them, and owns the array's buffer list.
struct ExportedArray : dstd::HeapObject {
    dstd::Vector<BufferView> keep;
    dstd::SharedPtr<dftu_series> child_keep;
    dstd::Vector<dstd::SharedPtr<dftu_series>> children_keep;
    const void* buffers[3];
    dstd::Vector<const void*> view_buffers;
    dstd::Vector<std::int64_t> view_sizes;
    /// The exported dictionary or child arrays, and pointers to the children.
    dstd::Vector<ArrowArray> arrays;
    dstd::Vector<ArrowArray*> child_ptrs;

    /// Sets aside @p n zeroed arrays; call once.
    ArrowArray* reserve_arrays(std::size_t n) {
        arrays.resize(n);
        return arrays.data();
    }
    void set_children(ArrowArray* array, std::size_t n) {
        reserve_arrays(n);
        child_ptrs.resize(n);
        for (std::size_t i = 0; i < n; ++i) child_ptrs[i] = &arrays[i];
        array->n_children = static_cast<std::int64_t>(n);
        array->children = child_ptrs.data();
    }
};

bool is_varwidth(TypeId t) {
    return t == TypeId::String || t == TypeId::Binary;
}

bool is_varwidth_large(TypeId t) {
    return t == TypeId::LargeString || t == TypeId::LargeBinary;
}

bool is_list_like(TypeId t) { return t == TypeId::List || t == TypeId::Map; }

void release_exported(ArrowArray* array) {
    if (array->dictionary != nullptr) {
        if (array->dictionary->release != nullptr)
            array->dictionary->release(array->dictionary);
        array->dictionary = nullptr;
    }
    for (std::int64_t i = 0; i < array->n_children; ++i) {
        if (array->children[i]->release != nullptr)
            array->children[i]->release(array->children[i]);
    }
    array->children = nullptr;
    delete static_cast<ExportedArray*>(array->private_data);
    array->private_data = nullptr;
    array->release = nullptr;
}

// Zeroes `array` and fills it. After an error the caller still releases what it
// holds.
dstd::Result<void> export_array(const dftu_series& col, ArrowArray* array);

const void* buffer_or_null(const BufferView& b) {
    return b.block() ? b.data() : nullptr;
}

// Allocates the handle, keeps the validity buffer and fills the fields every
// export shares. The caller adds the buffers after the validity.
ExportedArray* begin_export(const dftu_series& col, ArrowArray* array,
                            std::int64_t n_buffers) {
    auto* h = new ExportedArray();
    h->keep.push_back(col.validity);
    h->buffers[0] = buffer_or_null(col.validity);
    array->length = col.length;
    array->null_count = col.null_count;
    array->offset = 0;
    array->n_buffers = n_buffers;
    array->buffers = h->buffers;
    array->private_data = h;
    array->release = release_exported;
    return h;
}

void export_flat(const dftu_series& col, ArrowArray* array) {
    auto* h = begin_export(col, array, 2);
    h->keep.push_back(col.data);
    h->buffers[1] = buffer_or_null(col.data);
}

// Whether a VIEW column exports as plain text: it was plain text at import
// and its bytes fit int32 offsets, or it has a Large type, which Arrow has no
// view form of. Consumers then get the type the text had, as the views are an
// engine layout.
bool view_exports_plain(const dftu_series& col) {
    if (is_varwidth_large(col.type)) return true;
    if (!col.view_of_plain()) return false;
    std::uint64_t total = 0;
    const std::uint8_t* views = col.data.data();
    for (std::int64_t i = 0; i < col.length; ++i) {
        std::int32_t size;
        std::memcpy(&size, views + static_cast<std::size_t>(i) * 16, 4);
        total += static_cast<std::uint32_t>(size);
    }
    return total <=
           static_cast<std::uint64_t>(std::numeric_limits<std::int32_t>::max());
}

// Buffers: validity, views, each data buffer, then the int64 sizes of the data
// buffers that the C Data Interface requires last. All but the sizes alias the
// column; the sizes live in `h`.
void export_view(const dftu_series& col, ArrowArray* array) {
    auto* h = begin_export(col, array, 0);
    h->keep.push_back(col.data);
    h->view_buffers.push_back(buffer_or_null(col.validity));
    h->view_buffers.push_back(buffer_or_null(col.data));
    if (col.blobs)
        for (const auto& b : *col.blobs) {
            h->keep.push_back(b);
            h->view_buffers.push_back(b.data());
            h->view_sizes.push_back(static_cast<std::int64_t>(b.size()));
        }
    h->view_buffers.push_back(h->view_sizes.data());
    array->n_buffers = static_cast<std::int64_t>(h->view_buffers.size());
    array->buffers = h->view_buffers.data();
}

// SELECTION and DICTIONARY both export as an Arrow dictionary array: int32
// codes or int64 indices with the base/dictionary as the child array. A
// SELECTION outer-fill row (index -1) exports as a null row over index 0.
dstd::Result<void> export_dict(const dftu_series& col, ArrowArray* array) {
    auto* h = begin_export(col, array, 2);
    h->keep.push_back(col.data);
    h->child_keep = col.child();
    h->buffers[1] = buffer_or_null(col.data);
    if (col.encoding == Encoding::Selection && col.data.block()) {
        const auto* idx =
            reinterpret_cast<const std::int64_t*>(col.data.data());
        const std::int64_t n = col.length;
        std::int64_t fills = 0;
        for (std::int64_t i = 0; i < n; ++i) fills += idx[i] < 0;
        if (fills > 0) {
            DFTRACER_UTILS_TRY(
                BufferView fixed,
                dataframe::try_make_buffer(static_cast<std::size_t>(n) *
                                           sizeof(std::int64_t)));
            DFTRACER_UTILS_TRY(BufferView valid, dataframe::try_make_bitmap(n));
            auto* out = reinterpret_cast<std::int64_t*>(writable(fixed));
            if (col.validity.block())
                std::memcpy(writable(valid), col.validity.data(), valid.size());
            else
                std::memset(writable(valid), 0xff, valid.size());
            for (std::int64_t i = 0; i < n; ++i) {
                out[i] = idx[i] < 0 ? 0 : idx[i];
                if (idx[i] < 0)
                    writable(valid)[i >> 3] &=
                        static_cast<std::uint8_t>(~(1u << (i & 7)));
            }
            std::int64_t nulls = 0;
            for (std::int64_t i = 0; i < n; ++i)
                nulls += !((valid.data()[i >> 3] >> (i & 7)) & 1);
            h->keep.push_back(fixed);
            h->keep.push_back(valid);
            h->buffers[0] = valid.data();
            h->buffers[1] = fixed.data();
            array->null_count = nulls;
        }
    }
    array->dictionary = h->reserve_arrays(1);
    return export_array(*col.child(), array->dictionary);
}

void export_varwidth(const dftu_series& col, ArrowArray* array) {
    auto* h = begin_export(col, array, 3);
    h->keep.push_back(col.offsets);
    h->keep.push_back(col.data);
    h->buffers[1] = buffer_or_null(col.offsets);
    h->buffers[2] = buffer_or_null(col.data);
}

dstd::Result<void> export_child(ExportedArray* h, ArrowArray* array,
                                const dftu_series& col) {
    h->child_keep = col.child();
    h->set_children(array, 1);
    return export_array(*col.child(), array->children[0]);
}

// STRUCT: one validity buffer, one child array per field.
dstd::Result<void> export_struct(const dftu_series& col, ArrowArray* array) {
    auto* h = begin_export(col, array, 1);
    h->set_children(array, col.num_fields());
    for (std::size_t i = 0; i < col.num_fields(); ++i) {
        DFTRACER_UTILS_TRY_VOID(
            export_array(*col.nested[i].series, array->children[i]));
        h->children_keep.push_back(col.nested[i].series);
    }
    return {};
}

// LIST, MAP and LargeList: validity + offsets, one child array (the flattened
// values for LIST, the Struct{key, value} entries for MAP). LargeList uses
// int64 offsets in the same slot.
dstd::Result<void> export_list(const dftu_series& col, ArrowArray* array) {
    auto* h = begin_export(col, array, 2);
    h->keep.push_back(col.offsets);
    h->buffers[1] = buffer_or_null(col.offsets);
    return export_child(h, array, col);
}

// FixedSizeList: validity only, no offsets - each row is `col.fixed_size`
// elements of the flattened child.
dstd::Result<void> export_fixed_size_list(const dftu_series& col,
                                          ArrowArray* array) {
    auto* h = begin_export(col, array, 1);
    return export_child(h, array, col);
}

bool is_dict_encoded(const dftu_series& col) {
    return (col.encoding == Encoding::Selection && col.arrow_dictionary) ||
           col.encoding == Encoding::Dictionary;
}

// A SELECTION the engine made (a filter, a take) exports its rows gathered.
bool exports_gathered(const dftu_series& col) {
    return col.encoding == Encoding::Selection && !col.arrow_dictionary;
}

dstd::Result<Series> try_gathered(const dftu_series& col) {
    // The selected rows in the base's own layout, so a view stays a view.
    if (!col.validity.block() && col.child() &&
        (col.length == 0 || col.data.block())) {
        DFTRACER_UTILS_TRY(
            Series rows,
            dataframe::try_take(
                *col.child(),
                dstd::Span<const std::int64_t>(
                    reinterpret_cast<const std::int64_t*>(col.data.data()),
                    static_cast<std::size_t>(col.length))));
        if (rows.valid()) return rows;
    }
    DFTRACER_UTILS_TRY(Series out, dataframe::try_materialize(col));
    if (!out.valid()) dstd::fatal("to_arrow: cannot gather a selection");
    return out;
}

Series gathered(const dftu_series& col) {
    return dataframe::or_end([&] { return try_gathered(col); });
}

dstd::Result<void> export_array(const dftu_series& col, ArrowArray* array) {
    std::memset(array, 0, sizeof(*array));
    if (col.is_chunked()) {
        DFTRACER_UTILS_TRY(const Series joined,
                           dataframe::try_materialize(col));
        if (!joined.valid())
            dstd::fatal("to_arrow: cannot join a chunked column");
        return export_array(*joined.handle(), array);
    }
    if (exports_gathered(col)) {
        DFTRACER_UTILS_TRY(const Series rows, try_gathered(col));
        return export_array(*rows.handle(), array);
    }
    if (is_dict_encoded(col)) return export_dict(col, array);
    if (col.type == TypeId::Struct) return export_struct(col, array);
    if (is_list_like(col.type) || col.type == TypeId::LargeList)
        return export_list(col, array);
    if (col.type == TypeId::FixedSizeList)
        return export_fixed_size_list(col, array);
    if (col.encoding == Encoding::View && view_exports_plain(col)) {
        // The array holds the buffers of the copy.
        DFTRACER_UTILS_TRY(const Series flat, dataframe::try_materialize(col));
        if (!flat.valid()) dstd::fatal("to_arrow: cannot copy a view column");
        return export_array(*flat.handle(), array);
    }
    if (col.encoding == Encoding::View)
        export_view(col, array);
    else if (is_varwidth(col.type) || is_varwidth_large(col.type))
        export_varwidth(col, array);
    else
        export_flat(col, array);
    return {};
}

void build_schema(const dftu_series& col, ArrowSchema* schema);

constexpr dstd::StringView JSON_EXTENSION = "arrow.json";

// Marks `schema` as the canonical `arrow.json` extension over utf8.
void set_json_extension(ArrowSchema* schema) {
    ArrowBuffer meta;
    ArrowMetadataBuilderInit(&meta, nullptr);
    ArrowMetadataBuilderAppend(
        &meta, ArrowCharView("ARROW:extension:name"),
        ArrowStringView{JSON_EXTENSION.data(),
                        static_cast<std::int64_t>(JSON_EXTENSION.size())});
    ArrowMetadataBuilderAppend(&meta, ArrowCharView("ARROW:extension:metadata"),
                               ArrowCharView(""));
    ArrowSchemaSetMetadata(schema, reinterpret_cast<const char*>(meta.data));
    ArrowBufferReset(&meta);
}

// Sets `schema`'s format (and recurses into children) for `col`'s type,
// WITHOUT calling ArrowSchemaInit/InitFromType: `schema` may already be
// initialized and named (a List/LargeList/FixedSizeList "item" child, or a
// Map's pre-built "entries"/"key"/"value" nodes) and re-initing it would
// orphan that name allocation.
void set_type_in_place(const dftu_series& col, ArrowSchema* schema) {
    if (exports_gathered(col)) {
        set_type_in_place(*gathered(col).handle(), schema);
    } else if (is_dict_encoded(col)) {
        // SELECTION indices are int64; DICTIONARY codes are int32.
        ArrowSchemaSetType(schema, col.encoding == Encoding::Selection
                                       ? NANOARROW_TYPE_INT64
                                       : NANOARROW_TYPE_INT32);
        ArrowSchemaAllocateDictionary(schema);
        build_schema(*col.child(), schema->dictionary);
    } else if (col.type == TypeId::Struct) {
        ArrowSchemaSetType(schema, NANOARROW_TYPE_STRUCT);
        ArrowSchemaAllocateChildren(
            schema, static_cast<std::int64_t>(col.num_fields()));
        for (std::size_t i = 0; i < col.num_fields(); ++i) {
            build_schema(*col.nested[i].series, schema->children[i]);
            ArrowSchemaSetName(schema->children[i], col.nested[i].name.c_str());
        }
    } else if (col.type == TypeId::List) {
        ArrowSchemaSetType(schema, NANOARROW_TYPE_LIST);
        set_type_in_place(*col.child(), schema->children[0]);
    } else if (col.type == TypeId::LargeList) {
        ArrowSchemaSetType(schema, NANOARROW_TYPE_LARGE_LIST);
        set_type_in_place(*col.child(), schema->children[0]);
    } else if (col.type == TypeId::FixedSizeList) {
        ArrowSchemaSetTypeFixedSize(schema, NANOARROW_TYPE_FIXED_SIZE_LIST,
                                    col.fixed_size());
        set_type_in_place(*col.child(), schema->children[0]);
    } else if (col.type == TypeId::Map) {
        ArrowSchemaSetType(schema, NANOARROW_TYPE_MAP);
        ArrowSchema* entries = schema->children[0];
        set_type_in_place(*col.child()->nested[0].series, entries->children[0]);
        set_type_in_place(*col.child()->nested[1].series, entries->children[1]);
    } else if (col.type == TypeId::Timestamp || col.type == TypeId::Time32 ||
               col.type == TypeId::Time64 || col.type == TypeId::Duration) {
        const char* tz =
            (col.type == TypeId::Timestamp && !col.timezone().empty())
                ? col.timezone().data()
                : nullptr;
        ArrowSchemaSetTypeDateTime(schema, to_arrow_type(col.type),
                                   to_arrow_time_unit(col.time_unit()), tz);
    } else if (col.type == TypeId::Decimal128 ||
               col.type == TypeId::Decimal256) {
        ArrowSchemaSetTypeDecimal(schema, to_arrow_type(col.type),
                                  col.decimal_precision(), col.decimal_scale());
    } else if (col.type == TypeId::FixedSizeBinary) {
        ArrowSchemaSetTypeFixedSize(schema, NANOARROW_TYPE_FIXED_SIZE_BINARY,
                                    col.fixed_size());
    } else {
        ArrowType t = to_arrow_type(col.type);
        if (col.encoding == Encoding::View && !view_exports_plain(col))
            t = col.type == TypeId::String ? NANOARROW_TYPE_STRING_VIEW
                                           : NANOARROW_TYPE_BINARY_VIEW;
        ArrowSchemaSetType(schema, t);
        if (col.json()) set_json_extension(schema);
    }
}

// Initialize a fresh `schema` (root, or a child from AllocateChildren) for
// `col`, which holds no CHUNKED column that the exported type depends on (see
// join_for_export).
void build_schema(const dftu_series& col, ArrowSchema* schema) {
    ArrowSchemaInit(schema);
    set_type_in_place(col, schema);
}

bool is_text(TypeId t) {
    return t == TypeId::String || t == TypeId::LargeString ||
           t == TypeId::Binary || t == TypeId::LargeBinary;
}

// Whether the Arrow type of the join of a CHUNKED column depends on the chunks
// beyond their type: a nested one keeps the layout of its children, a text one
// joins into a view or a dictionary, and one over a dictionary keeps it.
bool type_depends_on_join(const dftu_series& col) {
    return col.is_chunked() &&
           (dataframe::is_nested(col.type) || is_text(col.type) ||
            (!col.nested.empty() &&
             col.nested.front().series->encoding == Encoding::Dictionary));
}

// Sets `out` to `col` with every CHUNKED column that its exported type depends
// on joined, so the schema and the array come from one object: an Arrow array
// has no chunks, and the first chunk's schema can differ from the join's. The
// join copies the rows, as an export of a chunked column always did, except
// that chunked text dictionaries join into one dictionary (only the codes are
// copied) when their values merge, and into plain text otherwise. Chunks over
// one dictionary of another type keep it too. The
// search goes through struct fields, list-like and map children, and the
// base of a SELECTION or DICTIONARY. False, leaving `out` alone, when `col`
// has none.
dstd::Result<bool> join_for_export(const dftu_series& col, Series& out) {
    if (exports_gathered(col)) {
        DFTRACER_UTILS_TRY(Series rows, try_gathered(col));
        Series joined;
        DFTRACER_UTILS_TRY(const bool is_joined,
                           join_for_export(*rows.handle(), joined));
        out = is_joined ? std::move(joined) : std::move(rows);
        return true;
    }
    if (type_depends_on_join(col)) {
        if (!dataframe::is_nested(col.type)) {
            dstd::Vector<Series> owned;
            dstd::Vector<const Series*> parts;
            owned.reserve(col.nested.size());
            for (const dftu_nested& n : col.nested)
                owned.emplace_back(dftu_series_share(n.series.get()));
            for (const Series& p : owned) parts.push_back(&p);
            DFTRACER_UTILS_TRY(Series dictionary,
                               dataframe::concat_dictionaries(parts));
            if (dictionary.valid()) {
                out = std::move(dictionary);
                return true;
            }
        }
        DFTRACER_UTILS_TRY(out, dataframe::try_materialize(col));
        if (!out.valid()) dstd::fatal("to_arrow: cannot join a chunked column");
        return true;
    }
    if (col.is_chunked() || col.nested.empty()) return false;
    dstd::Vector<Series> joined(col.nested.size());
    bool any = false;
    for (std::size_t i = 0; i < col.nested.size(); ++i) {
        DFTRACER_UTILS_TRY(const bool is_joined,
                           join_for_export(*col.nested[i].series, joined[i]));
        any |= is_joined;
    }
    if (!any) return false;
    auto* copy = new dftu_series(col);
    for (std::size_t i = 0; i < joined.size(); ++i)
        if (joined[i].valid())
            copy->nested[i].series = adopt_series(joined[i].release());
    out = Series{copy};
    return true;
}

// Whether two FLAT columns of one type export under one schema: the same
// encodings, parameters and field names down to the last child.
bool same_layout_of(const dftu_series& a, const dftu_series& b) {
    if (a.type != b.type || a.encoding != b.encoding ||
        a.arrow_dictionary != b.arrow_dictionary ||
        !a.params.same(a.type, b.params) ||
        (a.encoding == Encoding::View &&
         a.view_of_plain() != b.view_of_plain()) ||
        a.nested.size() != b.nested.size())
        return false;
    for (std::size_t i = 0; i < a.nested.size(); ++i)
        if (a.nested[i].name != b.nested[i].name ||
            !same_layout_of(*a.nested[i].series, *b.nested[i].series))
            return false;
    return true;
}

// Whether the type of `a` and `b` is the same at every node: formats, names,
// children and dictionaries. Only the metadata of a child counts (the JSON
// extension), as the root carries the frame's index.
bool same_schema_node(const ArrowSchema& a, const ArrowSchema& b, bool root) {
    auto name_of = [](const ArrowSchema& s) {
        return dstd::StringView(s.name != nullptr ? s.name : "");
    };
    if (dstd::StringView(a.format) != dstd::StringView(b.format) ||
        name_of(a) != name_of(b) || a.n_children != b.n_children ||
        (a.dictionary == nullptr) != (b.dictionary == nullptr) ||
        (!root && (a.metadata == nullptr) != (b.metadata == nullptr)))
        return false;
    for (std::int64_t i = 0; i < a.n_children; ++i)
        if (!same_schema_node(*a.children[i], *b.children[i], false))
            return false;
    return a.dictionary == nullptr ||
           same_schema_node(*a.dictionary, *b.dictionary, false);
}

constexpr dstd::StringView STREAM_OP = "to_arrow_stream";

bool is_text_column(TypeId t) {
    return t == TypeId::String || t == TypeId::LargeString ||
           t == TypeId::Binary || t == TypeId::LargeBinary;
}

// `col` shaped like the Arrow type `target` where only the layout differs: a
// text column as views, plain text or a dictionary, and the children of nested
// columns the same way. Other differences stay for the caller's check. A struct
// field is matched by name when `by_name`, else by position. Copies the bytes
// of a text column whose layout changes (decoding a dictionary copies its
// values per row; encoding one builds the distinct values and the codes, after
// a copy of a view column's text into one buffer), and the headers of the
// nested columns above it.
dstd::Result<Series> conform_column(const Series& col,
                                    const ArrowSchema& target, bool by_name) {
    const dftu_series& c = *col.handle();
    if (exports_gathered(c)) {
        DFTRACER_UTILS_TRY(const Series rows,
                           dataframe::named(STREAM_OP, try_gathered(c)));
        return conform_column(rows, target, by_name);
    }
    const bool want_dict = target.dictionary != nullptr;
    const bool want_selection =
        want_dict && std::strcmp(target.format, "l") == 0;
    const bool decode =
        is_dict_encoded(c) &&
        (!want_dict || (c.encoding == Encoding::Selection && !want_selection));
    // Encode only into dictionary values of this column's own type, so a
    // column of another type stays as it is for the caller's check.
    auto own_values = [&](dstd::StringView f) {
        switch (c.type) {
            case TypeId::String:
                return f == "u" || f == "vu";
            case TypeId::LargeString:
                return f == "U";
            case TypeId::Binary:
                return f == "z" || f == "vz";
            case TypeId::LargeBinary:
                return f == "Z";
            default:
                return false;
        }
    };
    const bool encode = !is_dict_encoded(c) && want_dict &&
                        is_text_column(c.type) && !c.json() &&
                        own_values(target.dictionary->format);
    if (decode || encode) {
        Series changed;
        if (decode) {
            DFTRACER_UTILS_TRY(changed, dataframe::try_materialize(c));
        } else {
            changed = col.dictionary_encode();
        }
        if (!changed.valid())
            return common::make_error<
                "to_arrow_stream: a column cannot change its dictionary "
                "layout">(common::ErrorCode::InvalidArgument);
        return conform_column(changed, target, by_name);
    }
    if (want_dict != is_dict_encoded(c)) return col.share();
    if (target.dictionary != nullptr) {
        dstd::Result<Series> values =
            conform_column(Series{dftu_series_share(c.child().get())},
                           *target.dictionary, false);
        if (!values) return values;
        Series result = col.share();
        auto* copy = result.handle();
        if (want_selection && c.encoding == Encoding::Dictionary) {
            if (c.length > 0) {
                const Series codes{dftu_series_dictionary_codes(&c)};
                const Series wide = codes.cast(TypeId::Int64);
                if (!wide.valid())
                    return common::make_error<
                        "to_arrow_stream: cannot widen dictionary indices">(
                        common::ErrorCode::InvalidArgument);
                copy->data = wide.handle()->data;
            }
            copy->encoding = Encoding::Selection;
            copy->arrow_dictionary = true;
        }
        copy->set_child(adopt_series(values->release()));
        return result;
    }
    if (is_text_column(c.type)) {
        const bool want_view = std::strcmp(target.format, "vu") == 0 ||
                               std::strcmp(target.format, "vz") == 0;
        const bool exports_view =
            c.encoding == Encoding::View && !view_exports_plain(c);
        if (want_view == exports_view) return col.share();
        if (want_view && c.encoding == Encoding::View) {
            // The views as they are, exported as views.
            auto* copy = new dftu_series(c);
            copy->type = dataframe::narrow_varwidth_type(c.type);
            copy->params.set_view_of_plain(copy->type, false);
            return Series{copy};
        }
        if (want_view) {
            dataframe::ViewBuilder builder;
            DFTRACER_UTILS_TRY_VOID(builder.try_append_column(c));
            const bool binary =
                c.type == TypeId::Binary || c.type == TypeId::LargeBinary;
            return builder.finish(binary ? TypeId::Binary : TypeId::String,
                                  c.json());
        }
        DFTRACER_UTILS_TRY(Series flat, dataframe::try_materialize(c));
        if (!flat.valid())
            return common::make_error<
                "to_arrow_stream: a text column cannot be made plain">(
                common::ErrorCode::InvalidArgument);
        return flat;
    }
    const bool has_child =
        c.type == TypeId::List || c.type == TypeId::LargeList ||
        c.type == TypeId::FixedSizeList || c.type == TypeId::Map;
    if (has_child && c.child() && target.n_children == 1) {
        dstd::Result<Series> child =
            conform_column(Series{dftu_series_share(c.child().get())},
                           *target.children[0], false);
        if (!child) return child;
        auto* copy = new dftu_series(c);
        copy->set_child(adopt_series(child->release()));
        return Series{copy};
    }
    if (c.has_fields()) {
        if (!by_name &&
            static_cast<std::int64_t>(c.nested.size()) != target.n_children)
            return col.share();
        auto* copy = new dftu_series(c);
        Series owner{copy};
        for (std::size_t i = 0; i < c.nested.size(); ++i) {
            const ArrowSchema* want = nullptr;
            if (!by_name) {
                want = target.children[i];
            } else {
                for (std::int64_t k = 0; k < target.n_children; ++k)
                    if (c.nested[i].name == target.children[k]->name)
                        want = target.children[k];
            }
            if (want == nullptr) continue;
            dstd::Result<Series> field = conform_column(
                Series{dftu_series_share(c.nested[i].series.get())}, *want,
                false);
            if (!field) return field;
            copy->nested[i].series = adopt_series(field->release());
        }
        return owner;
    }
    return col.share();
}

// Whether every nested or dictionary column of `got` that `target` also has,
// with the same outer format, has the same type at every node. A deeper
// difference fails the stream here: the column cannot take the locked schema
// and the extra column holds only scalar values.
bool same_nested_columns(const ArrowSchema& target, const ArrowSchema& got) {
    for (std::int64_t i = 0; i < got.n_children; ++i) {
        const ArrowSchema& g = *got.children[i];
        for (std::int64_t k = 0; k < target.n_children; ++k) {
            const ArrowSchema& t = *target.children[k];
            if (dstd::StringView(t.name != nullptr ? t.name : "") !=
                    dstd::StringView(g.name != nullptr ? g.name : "") ||
                dstd::StringView(t.format) != dstd::StringView(g.format))
                continue;
            const bool nested = g.format[0] == '+' || g.dictionary != nullptr;
            if (nested && !same_schema_node(t, g, false)) return false;
        }
    }
    return true;
}

// An Arrow schema name ends at its first NUL byte, so a struct field name
// that holds one cannot cross.
dstd::Result<void> check_names(const dftu_series& col) {
    for (const dftu_nested& n : col.nested) {
        if (col.type == TypeId::Struct &&
            std::memchr(n.name.data(), 0, n.name.size()) != nullptr)
            return common::make_error<
                "to_arrow: a struct field name holds a NUL byte, which an "
                "Arrow schema cannot store">(
                common::ErrorCode::InvalidArgument);
        if (!n.series) continue;
        dstd::Result<void> ok = check_names(*n.series);
        if (!ok) return ok;
    }
    return {};
}

}  // namespace

namespace detail {

bool is_json_extension(const ArrowSchema& schema) {
    ArrowStringView name{nullptr, 0};
    return schema.metadata != nullptr &&
           ArrowMetadataGetValue(schema.metadata,
                                 ArrowCharView("ARROW:extension:name"),
                                 &name) == NANOARROW_OK &&
           dstd::StringView(name.data, static_cast<std::size_t>(
                                           name.size_bytes)) == JSON_EXTENSION;
}

bool same_schema(const ArrowSchema& a, const ArrowSchema& b) {
    return same_schema_node(a, b, true);
}

dstd::Result<Series> conform_to_schema(const Series& col,
                                       const ArrowSchema& schema,
                                       bool by_name) {
    dstd::Result<Series> out = conform_column(col, schema, by_name);
    if (!out) return out;
    ArrowSchema got{};
    dstd::Result<void> named = column_schema(*out, &got);
    if (!named) return dstd::Unexpected(std::move(named.error()));
    const bool same =
        by_name ? same_nested_columns(schema, got) : same_schema(schema, got);
    got.release(&got);
    if (!same)
        return common::make_error<
            "to_arrow_stream: a batch has other columns than the first one; "
            "collect() the query instead">(common::ErrorCode::InvalidArgument);
    return out;
}

dstd::Result<Series> for_export(const Series& col) {
    const dftu_series* c = col.handle();
    if (c == nullptr) return Series{};
    Series joined;
    DFTRACER_UTILS_TRY(
        const bool is_joined,
        dataframe::named("to_arrow", join_for_export(*c, joined)));
    if (is_joined) return joined;
    return col.share();
}

dstd::Result<Series> export_first(const Series& col, ArrowSchema* schema) {
    DFTRACER_UTILS_TRY(Series ready, for_export(col));
    const dstd::Result<void> named = column_schema(ready, schema);
    if (!named) return named.error();
    return ready;
}

bool same_layout(const Series& a, const Series& b) {
    return same_layout_of(*a.handle(), *b.handle());
}

dstd::Result<void> to_arrow(const Series& col, ArrowSchema* schema,
                            ArrowArray* array) {
    DFTRACER_UTILS_TRY(const Series ready, for_export(col));
    dstd::Result<void> named = column_schema(ready, schema);
    if (!named) return named;
    dstd::Result<void> filled = column_array(ready, array);
    if (!filled) schema->release(schema);
    return filled;
}

dstd::Result<void> column_schema(const Series& col, ArrowSchema* schema) {
    DFTRACER_UTILS_TRY(const Series ready, for_export(col));
    const dftu_series* c = ready.handle();
    if (c == nullptr) {
        ArrowSchemaInitFromType(schema, NANOARROW_TYPE_STRUCT);
        return {};
    }
    dstd::Result<void> named = check_names(*c);
    if (!named) return named;
    build_schema(*c, schema);
    return {};
}

dstd::Result<void> check_field_names(const Series& col) {
    const dftu_series* c = col.handle();
    if (c == nullptr) return {};
    return check_names(*c);
}

// `made`, with its name, and nothing left in `array` after an error.
static dstd::Result<void> keep_whole(dstd::Result<void> made,
                                     ArrowArray* array) {
    if (!made.has_value() && array->release != nullptr) array->release(array);
    return dataframe::named("to_arrow", std::move(made));
}

dstd::Result<void> column_array(const Series& col, ArrowArray* array) {
    const dftu_series* c = col.handle();
    if (c != nullptr) return keep_whole(export_array(*c, array), array);
    auto* h = new ExportedArray();
    std::memset(array, 0, sizeof(*array));
    array->length = 0;
    array->n_buffers = 1;
    array->buffers = h->buffers;
    array->private_data = h;
    array->release = release_exported;
    return {};
}

}  // namespace detail

namespace {

// The validity or bool bits [offset, offset + n) of `bits`: wrapped when the
// offset is byte-aligned, else copied into a fresh bitmap. Empty when the
// memory is not available, with the error left by keep_refusal.
BufferView import_bits(const void* bits, std::int64_t offset, std::int64_t n,
                       const dstd::SharedPtr<void>& owner) {
    auto* p = static_cast<std::uint8_t*>(const_cast<void*>(bits));
    const std::size_t bytes = (static_cast<std::size_t>(n) + 7) / 8;
    if (offset % 8 == 0) return borrow_buffer(p + offset / 8, bytes, owner);
    auto out = or_empty(dataframe::try_make_bitmap(n));
    if (!out.block()) return out;
    for (std::int64_t i = 0; i < n; ++i) {
        const std::int64_t b = offset + i;
        if ((p[b >> 3] >> (b & 7)) & 1)
            writable(out)[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    }
    return out;
}

void import_validity(dftu_series* col, const ArrowArray* arr,
                     const dstd::SharedPtr<void>& owner) {
    if (arr->n_buffers == 0 || arr->buffers[0] == nullptr ||
        arr->null_count == 0)
        return;
    col->validity =
        import_bits(arr->buffers[0], arr->offset, arr->length, owner);
    if (arr->null_count < 0 && col->validity.block()) {
        std::int64_t nulls = 0;
        for (std::int64_t i = 0; i < arr->length; ++i)
            nulls += !((col->validity.data()[i >> 3] >> (i & 7)) & 1);
        col->null_count = nulls;
    }
    // A column with no nulls has no bitmap; slices and kernels rely on it.
    if (col->null_count == 0) col->validity = {};
}

// A child of a sliced parent: the parent's offset shifts the child's window.
// The copy aliases the child's buffers and is never released.
ArrowArray child_window(const ArrowArray* child, std::int64_t offset,
                        std::int64_t length) {
    ArrowArray c = *child;
    c.offset += offset;
    c.length = length;
    c.null_count = -1;
    return c;
}

dftu_series* begin_import(TypeId type, const ArrowArray* arr) {
    auto* col = new dftu_series();
    col->type = type;
    col->encoding = Encoding::Flat;
    col->length = arr->length;
    col->null_count = arr->null_count < 0 ? 0 : arr->null_count;
    return col;
}

// `owner` keeps the backing Arrow array alive for as long as any wrapped buffer
// survives, so the imported buffers can alias `arr` zero copy.
Series import_flat(const ArrowSchema* schema, const ArrowArray* arr,
                   dstd::SharedPtr<void> owner) {
    ArrowSchemaView view;
    ArrowError error;
    if (ArrowSchemaViewInit(&view, schema, &error) != NANOARROW_OK)
        return Series{};
    TypeId type;
    if (!from_arrow_type(view, type)) return Series{};

    auto* col = begin_import(type, arr);
    std::int64_t n = arr->length;
    if (type == TypeId::Timestamp || type == TypeId::Time32 ||
        type == TypeId::Time64 || type == TypeId::Duration) {
        col->set_time_unit(from_arrow_time_unit(view.time_unit));
        if (type == TypeId::Timestamp && view.timezone != nullptr)
            col->set_timezone(view.timezone);
    } else if (type == TypeId::Decimal128 || type == TypeId::Decimal256) {
        col->set_decimal(view.decimal_precision, view.decimal_scale);
    } else if (type == TypeId::FixedSizeBinary) {
        col->set_fixed_size(view.fixed_size);
    }

    auto wrap_validity = [&]() { import_validity(col, arr, owner); };

    if (view.type == NANOARROW_TYPE_STRING_VIEW ||
        view.type == NANOARROW_TYPE_BINARY_VIEW) {
        // validity, views, n_buffers - 3 data buffers, then their int64 sizes.
        // Views are self-contained, so a slice only shifts the views pointer.
        if (arr->n_buffers < 3) {
            delete col;
            return Series{};
        }
        col->encoding = Encoding::View;
        auto* views =
            static_cast<std::uint8_t*>(const_cast<void*>(arr->buffers[1])) +
            static_cast<std::size_t>(arr->offset) * 16;
        col->data =
            borrow_buffer(views, static_cast<std::size_t>(n) * 16, owner);
        const std::int64_t n_blobs = arr->n_buffers - 3;
        const auto* sizes =
            static_cast<const std::int64_t*>(arr->buffers[arr->n_buffers - 1]);
        auto blobs = dstd::make_shared<dstd::Vector<BufferView>>();
        for (std::int64_t k = 0; k < n_blobs; ++k)
            blobs->push_back(
                borrow_buffer(static_cast<std::uint8_t*>(
                                  const_cast<void*>(arr->buffers[2 + k])),
                              static_cast<std::size_t>(sizes[k]), owner));
        col->blobs = std::move(blobs);
        wrap_validity();
        return Series{col};
    }

    if (is_varwidth(type)) {
        // 3 buffers: validity, int32 offsets (n+1), data. The offsets start at
        // arr->offset and index the data as they are.
        const std::int32_t* offs =
            static_cast<const std::int32_t*>(arr->buffers[1]) + arr->offset;
        std::size_t data_size =
            offs != nullptr ? static_cast<std::size_t>(offs[n]) : 0;
        col->offsets = borrow_buffer(
            reinterpret_cast<std::uint8_t*>(const_cast<std::int32_t*>(offs)),
            static_cast<std::size_t>(n + 1) * sizeof(std::int32_t), owner);
        col->data = borrow_buffer(
            static_cast<std::uint8_t*>(const_cast<void*>(arr->buffers[2])),
            data_size, owner);
        wrap_validity();
        return Series{col};
    }

    if (is_varwidth_large(type)) {
        // 3 buffers: validity, int64 offsets (n+1), data.
        const std::int64_t* offs =
            static_cast<const std::int64_t*>(arr->buffers[1]) + arr->offset;
        std::size_t data_size =
            offs != nullptr ? static_cast<std::size_t>(offs[n]) : 0;
        col->offsets = borrow_buffer(
            reinterpret_cast<std::uint8_t*>(const_cast<std::int64_t*>(offs)),
            static_cast<std::size_t>(n + 1) * sizeof(std::int64_t), owner);
        col->data = borrow_buffer(
            static_cast<std::uint8_t*>(const_cast<void*>(arr->buffers[2])),
            data_size, owner);
        wrap_validity();
        return Series{col};
    }

    // Bool is bit-packed, so a nonzero offset is a bit offset.
    // FixedSizeBinary's per-row width is col->fixed_size, not a per-TypeId
    // constant, so byte_width needs it passed alongside the type.
    std::size_t width = byte_width(type, col->fixed_size()).value_or(0);
    std::size_t ptr_off = static_cast<std::size_t>(arr->offset) * width;
    if (type == TypeId::Bool) {
        col->data = import_bits(arr->buffers[1], arr->offset, n, owner);
        wrap_validity();
        return Series{col};
    }
    auto* data = static_cast<std::uint8_t*>(const_cast<void*>(arr->buffers[1]));
    std::size_t data_size = (type == TypeId::FixedSizeBinary)
                                ? static_cast<std::size_t>(n) * width
                                : buffer_bytes(type, n);
    col->data = borrow_buffer(data + ptr_off, data_size, owner);
    wrap_validity();
    return Series{col};
}

Series import_any(const ArrowSchema* schema, const ArrowArray* arr,
                  dstd::SharedPtr<void> owner);

// LIST, MAP and LargeList: validity + offsets (n+1), one child array.
// `result_type` is the TypeId to tag the result with; `Offset` is int32 for
// LIST and MAP (the child is the Struct{key, value} entries for MAP) and int64
// for LargeList. The child is imported recursively.
template <class Offset>
Series import_list_like(TypeId result_type, const ArrowSchema* schema,
                        const ArrowArray* arr, dstd::SharedPtr<void> owner) {
    if (schema->n_children != 1 || arr->n_children != 1) return Series{};
    auto* col = begin_import(result_type, arr);
    std::int64_t n = arr->length;
    col->offsets = borrow_buffer(
        static_cast<std::uint8_t*>(const_cast<void*>(arr->buffers[1])) +
            static_cast<std::size_t>(arr->offset) * sizeof(Offset),
        static_cast<std::size_t>(n + 1) * sizeof(Offset), owner);
    import_validity(col, arr, owner);
    Series child = import_any(schema->children[0], arr->children[0], owner);
    if (!child.valid()) {
        delete col;
        return Series{};
    }
    col->set_child(adopt_series(child.release()));
    return Series{col};
}

// FixedSizeList: validity only, no offsets - the child array holds
// length * fixed_size flattened elements.
Series import_fixed_size_list(const ArrowSchemaView& view,
                              const ArrowSchema* schema, const ArrowArray* arr,
                              dstd::SharedPtr<void> owner) {
    if (schema->n_children != 1 || arr->n_children != 1) return Series{};
    auto* col = begin_import(TypeId::FixedSizeList, arr);
    col->set_fixed_size(view.fixed_size);
    std::int64_t n = arr->length;
    import_validity(col, arr, owner);
    const std::int64_t fsz = view.fixed_size;
    ArrowArray window =
        child_window(arr->children[0], arr->offset * fsz, n * fsz);
    Series child = import_any(schema->children[0], &window, owner);
    if (!child.valid()) {
        delete col;
        return Series{};
    }
    col->set_child(adopt_series(child.release()));
    return Series{col};
}

// Inverse of export_struct; each field column is imported recursively and
// aliases `arr` through `owner`.
Series import_struct(const ArrowSchema* schema, const ArrowArray* arr,
                     dstd::SharedPtr<void> owner) {
    if (schema->n_children != arr->n_children) return Series{};
    auto* col = begin_import(TypeId::Struct, arr);
    const std::int64_t n = arr->length;
    import_validity(col, arr, owner);
    for (std::int64_t i = 0; i < arr->n_children; ++i) {
        ArrowArray window = child_window(arr->children[i], arr->offset, n);
        Series child = import_any(schema->children[i], &window, owner);
        if (!child.valid()) {
            delete col;
            return Series{};
        }
        col->nested.push_back(
            {adopt_series(child.release()),
             schema->children[i]->name ? schema->children[i]->name : ""});
    }
    return Series{col};
}

// Inverse of export_dict. int32 indices map to a DICTIONARY column and int64 to
// a SELECTION column (the widths the engine and exporter use); any other index
// width is copied into int32 DICTIONARY codes.
Series import_dict(const ArrowSchema* schema, const ArrowArray* arr,
                   dstd::SharedPtr<void> owner) {
    if (schema->dictionary == nullptr || arr->dictionary == nullptr)
        return Series{};
    ArrowSchemaView view;
    ArrowError error;
    if (ArrowSchemaViewInit(&view, schema, &error) != NANOARROW_OK)
        return Series{};
    // A dictionary schema reports view.type == DICTIONARY; the index integer
    // type is in storage_type.
    TypeId index_type;
    ArrowSchemaView index_view = view;
    index_view.type = view.storage_type;
    if (!from_arrow_type(index_view, index_type)) return Series{};

    Series values = import_any(schema->dictionary, arr->dictionary, owner);
    if (!values.valid()) return Series{};

    const std::int64_t n = arr->length;
    // A sliced array starts its index buffer at arr->offset (mirrors
    // import_flat adding offset*width to the data pointer).
    const std::size_t off = static_cast<std::size_t>(arr->offset);
    auto* col = new dftu_series();
    adopt_type_from(*col, *values.handle());
    col->length = n;
    col->null_count = arr->null_count < 0 ? 0 : arr->null_count;
    col->set_child(adopt_series(values.release()));
    import_validity(col, arr, owner);

    if (index_type == TypeId::Int64) {
        col->encoding = Encoding::Selection;
        col->arrow_dictionary = true;
        col->data = borrow_buffer(
            static_cast<std::uint8_t*>(const_cast<void*>(arr->buffers[1])) +
                off * sizeof(std::int64_t),
            static_cast<std::size_t>(n) * sizeof(std::int64_t), owner);
        return Series{col};
    }
    if (index_type == TypeId::Int32) {
        col->encoding = Encoding::Dictionary;
        col->data = borrow_buffer(
            static_cast<std::uint8_t*>(const_cast<void*>(arr->buffers[1])) +
                off * sizeof(std::int32_t),
            static_cast<std::size_t>(n) * sizeof(std::int32_t), owner);
        return Series{col};
    }

    // Other index widths (int8/16, uint*): copy into int32 DICTIONARY codes.
    col->encoding = Encoding::Dictionary;
    col->data = or_empty(dataframe::try_make_buffer(
        static_cast<std::size_t>(n) * sizeof(std::int32_t)));
    if (!col->data.block()) {
        delete col;
        return Series{};
    }
    auto* codes = reinterpret_cast<std::int32_t*>(writable(col->data));
    const std::size_t w = byte_width(index_type).value_or(0);
    const auto* raw =
        static_cast<const std::uint8_t*>(arr->buffers[1]) + off * w;
    const bool is_signed =
        index_type == TypeId::Int8 || index_type == TypeId::Int16;
    for (std::int64_t i = 0; i < n; ++i) {
        std::uint64_t code = 0;
        std::memcpy(&code, raw + static_cast<std::size_t>(i) * w, w);
        if (is_signed) {
            // Sign-extend from the index width: a negative code is a large one.
            const int shift = static_cast<int>((sizeof(std::int64_t) - w) * 8);
            code = static_cast<std::uint64_t>(
                static_cast<std::int64_t>(code << shift) >> shift);
        }
        // A code past int32 must not wrap into the dictionary: -1 is refused.
        codes[i] = code > static_cast<std::uint64_t>(
                              std::numeric_limits<std::int32_t>::max())
                       ? -1
                       : static_cast<std::int32_t>(code);
    }
    return Series{col};
}

// The text column `text` as a JSON column, which has 32-bit offsets; an invalid
// Series when they do not hold its text.
dstd::Result<Series> json_of(const Series& text) {
    if (text.type() != TypeId::LargeString) return text.as_json();
    DFTRACER_UTILS_TRY(const Series narrow,
                       dataframe::try_cast(text, TypeId::String));
    return narrow.valid() ? narrow.as_json() : Series{};
}

// Dispatch on the Arrow type: dictionary-encoded via import_dict, List/
// LargeList/FixedSizeList/Struct/Map nest recursively, everything else (flat
// fixed-width and variable-width) through import_flat.
Series import_any(const ArrowSchema* schema, const ArrowArray* arr,
                  dstd::SharedPtr<void> owner) {
    if (schema->dictionary != nullptr) return import_dict(schema, arr, owner);
    ArrowSchemaView view;
    ArrowError error;
    if (ArrowSchemaViewInit(&view, schema, &error) != NANOARROW_OK)
        return Series{};
    if (view.type == NANOARROW_TYPE_LIST)
        return import_list_like<std::int32_t>(TypeId::List, schema, arr, owner);
    if (view.type == NANOARROW_TYPE_LARGE_LIST)
        return import_list_like<std::int64_t>(TypeId::LargeList, schema, arr,
                                              owner);
    if (view.type == NANOARROW_TYPE_FIXED_SIZE_LIST)
        return import_fixed_size_list(view, schema, arr, owner);
    if (view.type == NANOARROW_TYPE_STRUCT)
        return import_struct(schema, arr, owner);
    if (view.type == NANOARROW_TYPE_MAP) {
        // MAP's single child is the pre-built Struct{key, value} "entries"
        // array; reuse the List import path (same int32-offset + one-child
        // layout) and just tag the result Map.
        return import_list_like<std::int32_t>(TypeId::Map, schema, arr, owner);
    }
    // An Arrow null column has no buffers. The engine has no null type, so it
    // is a String column of nulls (polars and pandas give it for an all-null
    // column).
    if (view.type == NANOARROW_TYPE_NA)
        return or_empty(dataframe::try_nulls(TypeId::String, arr->length));
    Series out = import_flat(schema, arr, owner);
    if (!out.valid() || !detail::is_json_extension(*schema)) return out;
    if (out.type() != TypeId::String && out.type() != TypeId::LargeString)
        return out;
    auto cells = json_of(out);
    if (!cells || cells->valid()) return or_empty(std::move(cells));
    // The mark on a LargeString makes check_cells refuse it.
    out.handle()->set_json(true);
    return out;
}

std::int64_t code_at(const dftu_series& col, std::int64_t row) {
    return col.encoding == Encoding::Selection
               ? reinterpret_cast<const std::int64_t*>(col.data.data())[row]
               : reinterpret_cast<const std::int32_t*>(col.data.data())[row];
}

// A nested or dictionary column of an import and the column that holds it.
struct Holder {
    const dftu_series& col;
    const Holder* above;
};

// Calls `use(row, begin, end)` for each row of `col` that is not null and that
// `held` holds, with the rows of the children of `col` in it. Empty `held`:
// each row.
template <class Use>
void for_held_rows(const dftu_series& col, dstd::Span<const std::uint8_t> held,
                   Use use) {
    const auto each = [&](auto first_child) {
        const std::int64_t rows = col.nested.front().series->length;
        for (std::int64_t i = 0; i < col.length; ++i) {
            if (!held.empty() && held[static_cast<std::size_t>(i)] == 0)
                continue;
            if (!dataframe::own_valid(col, i)) continue;
            const std::int64_t begin = first_child(i);
            use(i, begin,
                is_dict_encoded(col) ? begin + 1
                                     : std::min(first_child(i + 1), rows));
        }
    };
    if (is_dict_encoded(col))
        return each([&](std::int64_t i) { return code_at(col, i); });
    if (col.has_fields()) return each([](std::int64_t i) { return i; });
    if (col.type == TypeId::FixedSizeList)
        return each([&](std::int64_t i) { return i * col.fixed_size(); });
    const std::uint8_t* offsets = col.offsets.data();
    if (col.wide_offsets())
        return each([&](std::int64_t i) {
            return reinterpret_cast<const std::int64_t*>(offsets)[i];
        });
    each([&](std::int64_t i) -> std::int64_t {
        return reinterpret_cast<const std::int32_t*>(offsets)[i];
    });
}

using RowFlags = dstd::RawBuffer<std::uint8_t>;

// One flag per row of the children of `at`: whether a row that is null at no
// level above holds it.
dstd::Result<RowFlags> reached_rows(const Holder& at) {
    RowFlags held;
    if (at.above != nullptr) {
        DFTRACER_UTILS_TRY(held, reached_rows(*at.above));
    }
    RowFlags out;
    DFTRACER_UTILS_TRY_VOID(out.try_assign(
        static_cast<std::size_t>(at.col.nested.front().series->length), 0));
    for_held_rows(at.col, held,
                  [&](std::int64_t, std::int64_t begin, std::int64_t end) {
                      for (std::int64_t k = begin; k < end; ++k)
                          out[static_cast<std::size_t>(k)] = 1;
                  });
    return out;
}

// The first row of the whole column that shows a row that `bad` flags, a flag
// per row of the children of `at`; null `at`: per row of the column.
dstd::Result<std::int64_t> first_shown(const Holder* at, RowFlags bad) {
    for (; at != nullptr; at = at->above) {
        RowFlags up;
        DFTRACER_UTILS_TRY_VOID(
            up.try_assign(static_cast<std::size_t>(at->col.length), 0));
        for_held_rows(
            at->col, {},
            [&](std::int64_t i, std::int64_t begin, std::int64_t end) {
                for (std::int64_t k = begin; k < end; ++k)
                    up[static_cast<std::size_t>(i)] |=
                        bad[static_cast<std::size_t>(k)];
            });
        bad = std::move(up);
    }
    return std::find(bad.begin(), bad.end(), 1) - bad.begin();
}

// Makes each row of `col` null that `reached` leaves out.
dstd::Result<void> drop_unreached(dftu_series& col,
                                  dstd::Span<const std::uint8_t> reached) {
    DFTRACER_UTILS_TRY(BufferView valid,
                       dataframe::try_make_bitmap(col.length));
    std::uint8_t* bits = dataframe::writable(valid);
    std::int64_t nulls = 0;
    for (std::int64_t i = 0; i < col.length; ++i) {
        const bool is_kept = reached[static_cast<std::size_t>(i)] != 0 &&
                             dataframe::own_valid(col, i);
        bits[i >> 3] |= static_cast<std::uint8_t>(is_kept << (i & 7));
        nulls += !is_kept;
    }
    col.validity = std::move(valid);
    col.null_count = nulls;
    return {};
}

dstd::Result<void> outside_code(const dftu_series& col, dstd::StringView label,
                                const Holder* above, std::int64_t first_row) {
    const std::int64_t entries = col.child()->length;
    RowFlags bad;
    DFTRACER_UTILS_TRY_VOID(
        bad.try_resize(static_cast<std::size_t>(col.length)));
    for (std::int64_t row = 0; row < col.length; ++row) {
        const std::int64_t code = code_at(col, row);
        bad[static_cast<std::size_t>(row)] =
            dataframe::own_valid(col, row) && (code < 0 || code >= entries);
    }
    DFTRACER_UTILS_TRY(const std::int64_t shown,
                       first_shown(above, std::move(bad)));
    return common::make_error<
        "arrow import: {}: the code of row {} is outside its dictionary of {} "
        "values">(common::ErrorCode::InvalidArgument, label, first_row + shown,
                  entries);
}

// What the cells of a JSON column are.
struct JsonCells {
    static constexpr std::int64_t NO_ROW =
        std::numeric_limits<std::int64_t>::max();
    // The first row whose cell is no JSON value.
    std::int64_t bad = NO_ROW;
    bool needs_one_line = false;
    dstd::Optional<dstd::Error> refused;
};

constexpr dstd::StringView JSON_STEP = "arrow import: a JSON column";

// Reads the rows of `cells` that are not null and that `shown` holds; empty:
// each row.
JsonCells read_json_cells(const Series& cells,
                          dstd::Span<const std::uint8_t> shown) {
    constexpr std::int64_t GRAIN = 16384;
    return dataframe::parallel_reduce(
        cells.length(), GRAIN, JsonCells{},
        [&](std::int64_t begin, std::int64_t end) {
            JsonCells out;
            json::RecordParser parser;
            for (std::int64_t i = begin; i < end; ++i) {
                if (cells.is_null(i) ||
                    (!shown.empty() && shown[static_cast<std::size_t>(i)] == 0))
                    continue;
                const dstd::StringView cell = cells.string_at(i);
                const auto checked =
                    json::is_json_value(parser, cell, JSON_STEP);
                if (!checked.has_value()) {
                    out.refused = checked.error();
                    break;
                }
                if (!*checked) {
                    out.bad = i;
                    break;
                }
                out.needs_one_line =
                    out.needs_one_line || json::needs_one_line(cell);
            }
            return out;
        },
        [](JsonCells a, JsonCells b) {
            a.bad = std::min(a.bad, b.bad);
            a.needs_one_line = a.needs_one_line || b.needs_one_line;
            if (!a.refused) a.refused = std::move(b.refused);
            return a;
        });
}

dstd::Unexpected<dstd::Error> wide_json(dstd::StringView label) {
    return common::make_error<
        "arrow import: {}: the text of a JSON column takes more than {} bytes; "
        "import it in more than one batch">(
        common::ErrorCode::InvalidArgument, label,
        std::numeric_limits<std::int32_t>::max());
}

// The error of the JSON column `cells`, whose first shown cell that is no JSON
// is at `bad`. `reached` as `shown` in read_json_cells.
dstd::Result<void> no_json(const Series& cells, dstd::StringView label,
                           std::int64_t bad,
                           dstd::Span<const std::uint8_t> reached,
                           const Holder* above, std::int64_t first_row) {
    std::int64_t row = bad;
    if (above != nullptr) {
        // The rows above can show the cells in another order.
        RowFlags flags;
        DFTRACER_UTILS_TRY_VOID(
            flags.try_assign(static_cast<std::size_t>(cells.length()), 0));
        flags[static_cast<std::size_t>(bad)] = 1;
        json::RecordParser parser;
        for (std::int64_t i = bad + 1; i < cells.length(); ++i) {
            const auto at = static_cast<std::size_t>(i);
            if (reached[at] == 0 || cells.is_null(i)) continue;
            const auto checked =
                json::is_json_value(parser, cells.string_at(i), JSON_STEP);
            flags[at] = checked.has_value() && !*checked;
        }
        DFTRACER_UTILS_TRY(row, first_shown(above, std::move(flags)));
    }
    return common::make_error<
        "arrow import: {}: the cell of row {} is not JSON">(
        common::ErrorCode::InvalidArgument, label, first_row + row);
}

// `cells` with each value on one line, as a writer of JSON lines needs it.
dstd::Result<Series> json_on_one_line(const Series& cells) {
    std::size_t total = 0;
    for (std::int64_t i = 0; i < cells.length(); ++i)
        if (!cells.is_null(i)) total += cells.string_at(i).size();
    if (dataframe::needs_wide_offsets(total))
        return common::make_error<
            "arrow import: a JSON column with a line break in a cell holds {} "
            "bytes, more than one column of JSON does">(
            common::ErrorCode::InvalidArgument, total);
    const auto rows = static_cast<std::size_t>(cells.length());
    DFTRACER_UTILS_TRY(
        dataframe::TextWriter out,
        dataframe::named(JSON_STEP, dataframe::TextWriter::try_make(
                                        TypeId::String, rows, total)));
    for (std::int64_t i = 0; i < cells.length(); ++i) {
        if (!cells.is_null(i)) {
            const dstd::StringView cell = cells.string_at(i);
            if (json::needs_one_line(cell))
                out.wrote(json::write_one_line(cell, out.next()));
            else
                out.append(cell);
        }
        out.end_row();
    }
    Series column = std::move(out).finish().as_json();
    column.handle()->validity = cells.handle()->validity;
    column.handle()->null_count = cells.handle()->null_count;
    return column;
}

// Refuses a cell of the JSON column `cells` that is no JSON value and that a
// row shows, and brings each value on one line. The text comes from outside,
// and no writer or kernel checks it again.
dstd::Result<void> check_json(dftu_series& cells, dstd::StringView label,
                              const Holder* above, std::int64_t first_row) {
    if (cells.type != TypeId::String) return wide_json(label);
    RowFlags reached;
    if (above != nullptr) {
        DFTRACER_UTILS_TRY(reached, reached_rows(*above));
    }
    const Series column{dftu_series_share(&cells)};
    const JsonCells read = read_json_cells(column, reached);
    if (read.bad != JsonCells::NO_ROW)
        return no_json(column, label, read.bad, reached, above, first_row);
    if (read.refused) return *read.refused;
    if (!read.needs_one_line) return {};
    auto lines = json_on_one_line(column);
    if (!lines) return lines.error();
    cells = *lines->handle();
    return {};
}

// Refuses a dictionary code outside its dictionary and a cell of a JSON column
// that is no JSON, at any depth of `col`, in the rows that the column shows. A
// producer leaves code 0 under a null struct or list row, so such a row becomes
// null. `first_row` is the row of the whole input that is row 0 of the column.
dstd::Result<void> check_cells(dftu_series& col, dstd::StringView label,
                               const Holder* above, std::int64_t first_row) {
    if (is_dict_encoded(col)) {
        if (!dftu_dictionary_codes_in_range(col)) {
            if (above != nullptr) {
                DFTRACER_UTILS_TRY(const RowFlags reached,
                                   reached_rows(*above));
                DFTRACER_UTILS_TRY_VOID(drop_unreached(col, reached));
            }
            if (above == nullptr || !dftu_dictionary_codes_in_range(col))
                return outside_code(col, label, above, first_row);
        }
    } else if (col.json()) {
        return check_json(col, label, above, first_row);
    }
    const Holder here{col, above};
    for (dftu_nested& part : col.nested) {
        const dstd::String name =
            col.has_fields() ? dstd::fmt<"{} field '{}'">(label, part.name)
                             : dstd::String(label);
        if (auto ok = check_cells(*part.series, name, &here, first_row); !ok)
            return ok;
    }
    return {};
}

// A column of `schema`, checked; an invalid Series for a type the engine
// cannot hold, and OutOfMemory for a copy with no room. A row that `held`
// leaves out is null; empty: every row is held.
dstd::Result<Series> import_column(const ArrowSchema* schema,
                                   const ArrowArray* array,
                                   const dstd::SharedPtr<void>& owner,
                                   dstd::Span<const std::uint8_t> held,
                                   std::int64_t first_row) {
    DFTRACER_UTILS_TRY(
        Series col, dataframe::named("arrow import", dataframe::try_value([&] {
                                         return import_any(schema, array,
                                                           owner);
                                     })));
    if (!col.valid()) return col;
    if (!held.empty())
        DFTRACER_UTILS_TRY_VOID(drop_unreached(*col.handle(), held));
    const char* name = schema->name != nullptr ? schema->name : "";
    if (auto ok = check_cells(*col.handle(), dstd::fmt<"column '{}'">(name),
                              nullptr, first_row);
        !ok)
        return ok.error();
    return col;
}

// An imported array plus whatever else must outlive its buffers: the IPC file
// mapping, a caller's bytes, or a sibling struct, any of which can have a
// shorter lifetime than the array itself.
struct ArrayOwner {
    ArrowArray array;
    dstd::SharedPtr<void> keep;
};

// Move `array` into a shared owner that runs its release once the last wrapped
// buffer is dropped; the caller's array is marked released.
dstd::SharedPtr<ArrayOwner> adopt_array(ArrowArray* array,
                                        dstd::SharedPtr<void> keep) {
    auto* moved = dstd::make_unique<ArrayOwner>().release();
    moved->array = *array;
    moved->keep = std::move(keep);
    array->release = nullptr;
    return dstd::adopt_shared_ptr(moved, [](ArrayOwner* o) {
        if (o->array.release != nullptr) o->array.release(&o->array);
        dstd::UniquePtr<ArrayOwner>(o).reset();
    });
}

}  // namespace

namespace detail {

dstd::Result<Series> import_series(const ArrowSchema* schema, ArrowArray* array,
                                   dstd::SharedPtr<void> keep,
                                   std::int64_t first_row) {
    dstd::SharedPtr<ArrayOwner> owner = adopt_array(array, std::move(keep));
    return import_column(schema, &owner->array, owner, {}, first_row);
}

dstd::Result<Series> import_json(const Series& text, dstd::StringView name) {
    const dstd::String label = dstd::fmt<"column '{}'">(name);
    DFTRACER_UTILS_TRY(Series col,
                       dataframe::named("arrow import", json_of(text)));
    if (!col.valid()) return wide_json(label);
    if (auto ok = check_cells(*col.handle(), label, nullptr, 0); !ok)
        return ok.error();
    return col;
}

dstd::Result<DataFrame> import_frame(const ArrowSchema* schema,
                                     ArrowArray* array,
                                     dstd::SharedPtr<void> keep,
                                     std::int64_t first_row) {
    ArrowSchemaView view;
    ArrowError error;
    if (ArrowSchemaViewInit(&view, schema, &error) != NANOARROW_OK)
        return DataFrame{};
    if (view.type != NANOARROW_TYPE_STRUCT) return DataFrame{};

    dstd::SharedPtr<ArrayOwner> owner = adopt_array(array, std::move(keep));
    // A frame has no rows of its own: the window and the nulls of the struct go
    // to each column.
    const ArrowArray& root = owner->array;
    DFTRACER_UTILS_TRY(
        const Series rows,
        dataframe::named("arrow import", dataframe::try_value([&] {
                             Series made{begin_import(TypeId::Struct, &root)};
                             import_validity(made.handle(), &root, owner);
                             return made;
                         })));
    RowFlags held;
    if (rows.handle()->null_count > 0) {
        DFTRACER_UTILS_TRY_VOID(
            held.try_resize(static_cast<std::size_t>(root.length)));
        for (std::int64_t i = 0; i < root.length; ++i)
            held[static_cast<std::size_t>(i)] =
                dataframe::own_valid(*rows.handle(), i);
    }
    DataFrame df;
    df.names.reserve(static_cast<std::size_t>(schema->n_children));
    df.columns.reserve(static_cast<std::size_t>(schema->n_children));
    for (std::int64_t i = 0; i < schema->n_children; ++i) {
        const ArrowSchema* cs = schema->children[i];
        df.names.emplace_back(cs->name != nullptr ? cs->name : "");
        const ArrowArray* child = root.children[i];
        ArrowArray window;
        if (root.offset != 0 || child->length != root.length) {
            window = child_window(child, root.offset, root.length);
            child = &window;
        }
        dstd::Result<Series> column =
            import_column(cs, child, owner, held, first_row);
        if (!column) return column.error();
        df.columns.push_back(std::move(*column));
    }
    import_frame_metadata(schema, df);
    return df;
}

bool is_struct(const ArrowSchema* schema) {
    if (schema == nullptr) return false;
    ArrowSchemaView view;
    ArrowError error;
    return ArrowSchemaViewInit(&view, schema, &error) == NANOARROW_OK &&
           view.type == NANOARROW_TYPE_STRUCT;
}

dataframe::DataType field_type(const ArrowSchema* schema) {
    dataframe::DataType type;
    if (schema == nullptr) return type;
    if (schema->dictionary != nullptr) return field_type(schema->dictionary);
    ArrowSchemaView view;
    ArrowError error;
    if (ArrowSchemaViewInit(&view, schema, &error) != NANOARROW_OK) return type;
    const bool map_view = view.type == NANOARROW_TYPE_MAP;
    auto one_child = [&]() {
        return field_type(schema->n_children == 1 ? schema->children[0]
                                                  : nullptr);
    };
    if (view.type == NANOARROW_TYPE_STRUCT) {
        dstd::Vector<dataframe::Field> fields;
        fields.reserve(static_cast<std::size_t>(schema->n_children));
        for (std::int64_t i = 0; i < schema->n_children; ++i) {
            const ArrowSchema* cs = schema->children[i];
            fields.push_back({cs->name != nullptr ? cs->name : "",
                              field_type(cs),
                              (cs->flags & ARROW_FLAG_NULLABLE) != 0});
        }
        return dataframe::struct_of(std::move(fields));
    }
    if (view.type == NANOARROW_TYPE_LIST)
        return dataframe::list_of(one_child());
    if (view.type == NANOARROW_TYPE_LARGE_LIST)
        return dataframe::large_list_of(one_child());
    if (view.type == NANOARROW_TYPE_FIXED_SIZE_LIST)
        return dataframe::fixed_size_list_of(one_child(), view.fixed_size);
    if (map_view && schema->n_children == 1 &&
        schema->children[0]->n_children == 2)
        return dataframe::map_of(field_type(schema->children[0]->children[0]),
                                 field_type(schema->children[0]->children[1]));

    if (view.type == NANOARROW_TYPE_NA)
        return dataframe::scalar(TypeId::String);
    TypeId id;
    if (!from_arrow_type(view, id)) return type;
    if (is_json_extension(*schema) && id == TypeId::LargeString)
        id = TypeId::String;
    type = dataframe::scalar(id);
    if (id == TypeId::String) type.set_json(is_json_extension(*schema));
    if (id == TypeId::Timestamp || id == TypeId::Time32 ||
        id == TypeId::Time64 || id == TypeId::Duration) {
        type.set_time_unit(from_arrow_time_unit(view.time_unit));
        if (id == TypeId::Timestamp && view.timezone != nullptr)
            type.set_timezone(view.timezone);
    } else if (id == TypeId::Decimal128 || id == TypeId::Decimal256) {
        type.set_decimal(view.decimal_precision, view.decimal_scale);
    } else if (id == TypeId::FixedSizeBinary) {
        type.set_fixed_size(view.fixed_size);
    }
    return type;
}

}  // namespace detail

}  // namespace dftracer::utils::arrow
