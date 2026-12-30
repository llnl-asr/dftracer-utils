// SPDX-License-Identifier: MIT

#include <dftracer/utils/arrow/array_view.h>
#include <dftracer/utils/arrow/internal.h>
#include <dftracer/utils/arrow/schema_reconcile.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/fmt.h>

#include <cstdint>
#include <cstring>

namespace dftracer::utils::arrow {

namespace {

// A null parent appends empty (valid) rows to its children, whose dictionary
// codes are 0; an empty dictionary under such rows gets one null entry so each
// code is in range.
int fill_empty_dictionaries(ArrowArray *a) {
    if (a->dictionary != nullptr && a->length > 0 && a->dictionary->length == 0)
        if (ArrowArrayAppendNull(a->dictionary, 1) != NANOARROW_OK) return -1;
    for (std::int64_t i = 0; i < a->n_children; ++i)
        if (fill_empty_dictionaries(a->children[i]) != 0) return -1;
    return 0;
}

int build_null_array(const ArrowSchema *child_schema, std::int64_t length,
                     ArrowArray *out) {
    ArrowError err;
    ArrowErrorInit(&err);
    if (ArrowArrayInitFromSchema(out, child_schema, &err) != NANOARROW_OK)
        return -1;
    if (ArrowArrayStartAppending(out) != NANOARROW_OK ||
        ArrowArrayAppendNull(out, length) != NANOARROW_OK ||
        fill_empty_dictionaries(out) != 0 ||
        ArrowArrayFinishBuildingDefault(out, &err) != NANOARROW_OK) {
        out->release(out);
        return -1;
    }
    return 0;
}

void json_escape(dstd::StringView in, dstd::String &out) {
    for (char c : in) {
        switch (c) {
            case '"':
                out.append("\\\"");
                break;
            case '\\':
                out.append("\\\\");
                break;
            case '\n':
                out.append("\\n");
                break;
            case '\r':
                out.append("\\r");
                break;
            case '\t':
                out.append("\\t");
                break;
            default:
                if (static_cast<unsigned char>(c) < 0x20) {
                    char buf[8];
                    const auto text = dstd::fmt_to<"\\u{:04x}">(
                        buf, sizeof(buf),
                        static_cast<unsigned>(static_cast<unsigned char>(c)));
                    out.append(buf, text.size);
                } else {
                    out.push_back(c);
                }
        }
    }
}

// Appends `text` quoted.
void append_json_text(dstd::StringView text, dstd::String &out) {
    out.push_back('"');
    json_escape(text, out);
    out.push_back('"');
}

// The exact text of a decimal, which no JSON number keeps.
bool append_json_decimal(const ArrowArrayView *view, const ArrowSchema *schema,
                         std::int64_t row, dstd::String &out) {
    ArrowSchemaView type;
    if (ArrowSchemaViewInit(&type, schema, nullptr) != NANOARROW_OK)
        return false;
    ArrowDecimal value;
    ArrowDecimalInit(&value, type.decimal_bitwidth, type.decimal_precision,
                     type.decimal_scale);
    ArrowArrayViewGetDecimalUnsafe(view, row, &value);
    nanoarrow::UniqueBuffer text;
    if (ArrowDecimalAppendStringToBuffer(&value, text.get()) != NANOARROW_OK)
        return false;
    append_json_text(
        dstd::StringView(reinterpret_cast<const char *>(text->data),
                         static_cast<std::size_t>(text->size_bytes)),
        out);
    return true;
}

// Appends row `row` of `view`, a column of `schema`, as JSON; false for a value
// with no JSON form. A time is the count that it is stored as.
bool append_json_value(const ArrowArrayView *view, const ArrowSchema *schema,
                       std::int64_t row, dstd::String &out) {
    if (ArrowArrayViewIsNull(view, row)) {
        out.append("null");
        return true;
    }
    if (view->dictionary != nullptr) {
        const std::int64_t code = ArrowArrayViewGetIntUnsafe(view, row);
        return code >= 0 && code < view->dictionary->length &&
               append_json_value(view->dictionary, schema->dictionary, code,
                                 out);
    }
    const auto append_items = [&](std::int64_t from, std::int64_t to) {
        out.push_back('[');
        for (std::int64_t i = from; i < to; ++i) {
            if (i > from) out.push_back(',');
            if (!append_json_value(view->children[0], schema->children[0], i,
                                   out))
                return false;
        }
        out.push_back(']');
        return true;
    };
    switch (view->storage_type) {
        case NANOARROW_TYPE_BOOL:
            out.append(ArrowArrayViewGetIntUnsafe(view, row) ? "true"
                                                             : "false");
            return true;
        case NANOARROW_TYPE_INT8:
        case NANOARROW_TYPE_INT16:
        case NANOARROW_TYPE_INT32:
        case NANOARROW_TYPE_INT64:
            dstd::fmt_append<"{}">(out, ArrowArrayViewGetIntUnsafe(view, row));
            return true;
        case NANOARROW_TYPE_UINT8:
        case NANOARROW_TYPE_UINT16:
        case NANOARROW_TYPE_UINT32:
        case NANOARROW_TYPE_UINT64:
            dstd::fmt_append<"{}">(out, ArrowArrayViewGetUIntUnsafe(view, row));
            return true;
        case NANOARROW_TYPE_HALF_FLOAT:
        case NANOARROW_TYPE_FLOAT:
        case NANOARROW_TYPE_DOUBLE:
            out.append(
                json::double_text(ArrowArrayViewGetDoubleUnsafe(view, row)));
            return true;
        case NANOARROW_TYPE_STRING:
        case NANOARROW_TYPE_LARGE_STRING:
        case NANOARROW_TYPE_STRING_VIEW: {
            const auto cell = ArrowArrayViewGetStringUnsafe(view, row);
            const dstd::StringView text(
                cell.data, static_cast<std::size_t>(cell.size_bytes));
            if (detail::is_json_extension(*schema))
                out.append(text);
            else
                append_json_text(text, out);
            return true;
        }
        case NANOARROW_TYPE_DECIMAL128:
        case NANOARROW_TYPE_DECIMAL256:
            return append_json_decimal(view, schema, row, out);
        case NANOARROW_TYPE_LIST:
        case NANOARROW_TYPE_LARGE_LIST:
        case NANOARROW_TYPE_MAP: {
            const std::int64_t at = view->offset + row;
            return append_items(ArrowArrayViewListChildOffset(view, at),
                                ArrowArrayViewListChildOffset(view, at + 1));
        }
        case NANOARROW_TYPE_FIXED_SIZE_LIST: {
            const std::int64_t size = view->layout.child_size_elements;
            const std::int64_t at = (view->offset + row) * size;
            return append_items(at, at + size);
        }
        case NANOARROW_TYPE_STRUCT:
            out.push_back('{');
            for (std::int64_t c = 0; c < view->n_children; ++c) {
                if (c > 0) out.push_back(',');
                const char *name = schema->children[c]->name;
                append_json_text(name ? name : "", out);
                out.push_back(':');
                if (!append_json_value(view->children[c], schema->children[c],
                                       view->offset + row, out))
                    return false;
            }
            out.push_back('}');
            return true;
        default:
            return false;
    }
}

// Whether two columns have the same type down to the last child and dictionary:
// formats, whether a text is JSON and, under a struct, field names. An array of
// one type read under the other's schema would be misread, so a mismatch at any
// depth counts.
bool same_format(const ArrowSchema *a, const ArrowSchema *b) {
    if (!a || !b || !a->format || !b->format ||
        dstd::StringView(a->format) != dstd::StringView(b->format) ||
        detail::is_json_extension(*a) != detail::is_json_extension(*b) ||
        a->n_children != b->n_children ||
        (a->dictionary == nullptr) != (b->dictionary == nullptr))
        return false;
    const bool is_struct = dstd::StringView(a->format) == "+s";
    for (std::int64_t i = 0; i < a->n_children; ++i) {
        const ArrowSchema *x = a->children[i];
        const ArrowSchema *y = b->children[i];
        if (is_struct && x && y &&
            dstd::StringView(x->name ? x->name : "") !=
                dstd::StringView(y->name ? y->name : ""))
            return false;
        if (!same_format(x, y)) return false;
    }
    return a->dictionary == nullptr ||
           same_format(a->dictionary, b->dictionary);
}

}  // namespace

SchemaReconciler::SchemaReconciler() = default;

bool SchemaReconciler::merge(const ArrowSchema *incoming) {
    if (finalized_ || !incoming) return false;
    bool added = false;
    for (std::int64_t i = 0; i < incoming->n_children; ++i) {
        const ArrowSchema *child = incoming->children[i];
        if (!child || !child->name) continue;
        dstd::String name(child->name);
        if (name == EXTRA_COLUMN_NAME) continue;  // reserved
        if (name_to_idx_.count(name)) continue;
        nanoarrow::UniqueSchema copy;
        if (ArrowSchemaDeepCopy(child, copy.get()) != NANOARROW_OK) {
            last_error_ = "schema deep-copy failed while merging";
            return added;
        }
        std::int64_t idx = static_cast<std::int64_t>(names_.size());
        names_.push_back(name);
        child_schemas_.push_back(std::move(copy));
        name_to_idx_.emplace(std::move(name), idx);
        added = true;
    }
    return added;
}

int SchemaReconciler::finalize() {
    if (finalized_) return 0;
    std::int64_t n = static_cast<std::int64_t>(child_schemas_.size()) + 1;
    ArrowSchemaInit(locked_schema_.get());
    if (ArrowSchemaSetTypeStruct(locked_schema_.get(), n) != NANOARROW_OK) {
        last_error_ = "failed to initialize union struct schema";
        return -1;
    }
    for (std::size_t i = 0; i < child_schemas_.size(); ++i) {
        nanoarrow::UniqueSchema tmp;
        if (ArrowSchemaDeepCopy(child_schemas_[i].get(), tmp.get()) !=
            NANOARROW_OK) {
            last_error_ = "failed to deep-copy union child";
            return -1;
        }
        ArrowSchemaMove(tmp.get(), locked_schema_->children[i]);
    }
    ArrowSchema *extra = locked_schema_->children[child_schemas_.size()];
    if (ArrowSchemaSetType(extra, NANOARROW_TYPE_STRING) != NANOARROW_OK) {
        last_error_ = "failed to set _extra column type";
        return -1;
    }
    if (ArrowSchemaSetName(extra, EXTRA_COLUMN_NAME) != NANOARROW_OK) {
        last_error_ = "failed to name _extra column";
        return -1;
    }
    finalized_ = true;
    return 0;
}

int SchemaReconciler::copy_schema(ArrowSchema *out) const {
    if (!finalized_) {
        last_error_ = "copy_schema called before finalize";
        return -1;
    }
    nanoarrow::UniqueSchema tmp;
    if (ArrowSchemaDeepCopy(locked_schema_.get(), tmp.get()) != NANOARROW_OK) {
        last_error_ = "failed to deep-copy locked schema";
        return -1;
    }
    ArrowSchemaMove(tmp.get(), out);
    return 0;
}

int SchemaReconciler::reconcile(const ArrowSchema *in_schema,
                                ArrowArray *in_array,
                                ArrowArray *result) const {
    if (!finalized_) {
        last_error_ = "reconcile called before finalize";
        return -1;
    }
    if (!in_schema || !in_array || !result) return -1;

    std::int64_t num_rows = in_array->length;

    // Freed on an error.
    nanoarrow::UniqueArray built;
    ArrowArray *out = built.get();
    // Initialize out as a struct matching the locked schema. This allocates
    // children of the right types; we'll populate them below.
    ArrowError err;
    ArrowErrorInit(&err);
    if (ArrowArrayInitFromSchema(out, locked_schema_.get(), &err) !=
        NANOARROW_OK) {
        last_error_ = "ArrowArrayInitFromSchema failed for reconciled array";
        return -1;
    }

    // Build: input-name -> input-child-index
    dstd::HashMap<dstd::String, std::int64_t> in_idx;
    in_idx.reserve(static_cast<std::size_t>(in_schema->n_children));
    for (std::int64_t i = 0; i < in_schema->n_children; ++i) {
        const ArrowSchema *c = in_schema->children[i];
        if (c && c->name) in_idx.emplace(c->name, i);
    }

    // For each known union column (all except the final _extra), try to take
    // it from the input batch. If missing, null-pad.
    std::int64_t n_known = known_column_count();
    for (std::int64_t i = 0; i < n_known; ++i) {
        const dstd::String &name = names_[static_cast<std::size_t>(i)];
        auto it = in_idx.find(name);
        if (it != in_idx.end() &&
            same_format(locked_schema_->children[i],
                        in_schema->children[it->second])) {
            // Release the pre-initialized placeholder child and move the
            // input child into its slot (zero copy; release of the input
            // goes null after the move).
            ArrowArray *slot = out->children[i];
            if (slot->release) slot->release(slot);
            ArrowArrayMove(in_array->children[it->second], slot);
        } else {
            ArrowArray *slot = out->children[i];
            if (slot->release) slot->release(slot);
            if (build_null_array(locked_schema_->children[i], num_rows, slot) !=
                0) {
                last_error_ = "failed to build null column for missing field";
                return -1;
            }
        }
    }

    // Input children whose names aren't in the union feed _extra, and so do
    // those whose type differs from the locked column: moving such a child in
    // would make a reader misread its buffers.
    dstd::Vector<std::int64_t> unknown_in;
    for (std::int64_t i = 0; i < in_schema->n_children; ++i) {
        const ArrowSchema *c = in_schema->children[i];
        if (!c || !c->name) continue;
        const auto known = name_to_idx_.find(dstd::StringView(c->name));
        if (known == name_to_idx_.end() ||
            !same_format(locked_schema_->children[known->second], c))
            unknown_in.push_back(i);
    }

    // Build the _extra column. Fast path: no unknowns -> all nulls.
    ArrowArray *extra_slot = out->children[n_known];
    if (extra_slot->release) extra_slot->release(extra_slot);
    if (unknown_in.empty()) {
        if (ArrowArrayInitFromType(extra_slot, NANOARROW_TYPE_STRING) !=
            NANOARROW_OK) {
            last_error_ = "failed to init null _extra column";
            return -1;
        }
        if (ArrowArrayStartAppending(extra_slot) != NANOARROW_OK ||
            ArrowArrayAppendNull(extra_slot, num_rows) != NANOARROW_OK ||
            ArrowArrayFinishBuildingDefault(extra_slot, &err) != NANOARROW_OK) {
            last_error_ = "failed to append nulls to _extra";
            return -1;
        }
    } else {
        // Slow path: JSON-encode unknown fields per row.
        if (ArrowArrayInitFromType(extra_slot, NANOARROW_TYPE_STRING) !=
            NANOARROW_OK) {
            last_error_ = "failed to init string _extra column";
            return -1;
        }
        if (ArrowArrayStartAppending(extra_slot) != NANOARROW_OK) {
            last_error_ = "failed to start appending to _extra";
            return -1;
        }
        // Bind one ArrowArrayView per unknown column once, then index by row.
        dstd::Vector<nanoarrow::UniqueArrayView> views(unknown_in.size());
        for (std::size_t k = 0; k < unknown_in.size(); ++k) {
            ArrowSchema *cs = in_schema->children[unknown_in[k]];
            if (init_array_view(*views[k].get(), cs,
                                in_array->children[unknown_in[k]]) !=
                NANOARROW_OK) {
                last_error_ = dstd::fmt<"cannot read the column '{}' for {}">(
                    cs->name, EXTRA_COLUMN_NAME);
                return -1;
            }
        }

        dstd::String buf;
        for (std::int64_t row = 0; row < num_rows; ++row) {
            buf.clear();
            buf.push_back('{');
            for (std::size_t k = 0; k < unknown_in.size(); ++k) {
                const ArrowSchema *cs = in_schema->children[unknown_in[k]];
                if (k > 0) buf.push_back(',');
                append_json_text(cs->name, buf);
                buf.push_back(':');
                if (!append_json_value(views[k].get(), cs, row, buf)) {
                    last_error_ = dstd::fmt<
                        "the column '{}' came after the first batch or changed "
                        "its type, and its values of the Arrow format '{}' "
                        "have no JSON form for {}; cast it first">(
                        cs->name, cs->format, EXTRA_COLUMN_NAME);
                    return -1;
                }
            }
            buf.push_back('}');
            ArrowStringView sv{buf.data(),
                               static_cast<std::int64_t>(buf.size())};
            if (ArrowArrayAppendString(extra_slot, sv) != NANOARROW_OK) {
                last_error_ = "failed to append _extra row";
                return -1;
            }
        }
        if (ArrowArrayFinishBuildingDefault(extra_slot, &err) != NANOARROW_OK) {
            last_error_ = "failed to finish _extra column";
            return -1;
        }
    }

    out->length = num_rows;
    out->null_count = 0;
    ArrowArrayMove(out, result);
    return 0;
}

}  // namespace dftracer::utils::arrow
