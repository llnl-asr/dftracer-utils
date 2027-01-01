// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/frame_native.h>
#include <dftracer/utils/dataframe/internal/reshape.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/rows.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/python/core/errors.h>
#include <dftracer/utils/python/core/list_helpers.h>
#include <dftracer/utils/python/core/seq_helpers.h>
#include <dftracer/utils/python/frame/frame_op_helpers.h>
#include <dftracer/utils/python/frame/series_detail.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <exception>
#include <limits>
#include <utility>

namespace dftracer::utils::python::frame::series_detail {

namespace {

// Both objects as Series; a TypeError with `message` when one is not.
bool series_pair(PyObject* a_obj, PyObject* b_obj, Series*& a, Series*& b,
                 const char* message) {
    a = as_native_or_null<Series>(a_obj);
    b = as_native_or_null<Series>(b_obj);
    if (a && b) return true;
    PyErr_SetString(PyExc_TypeError, message);
    return false;
}

// Shares of the Series of `obj`; a TypeError with `not_seq` when it is no
// sequence and with `not_series` when an item is no Series.
bool series_keys(PyObject* obj, const char* not_seq, const char* not_series,
                 dftracer::utils::dstd::Vector<Series>& keys) {
    return core::parse_seq(obj, not_seq, keys, [&](PyObject* item, auto& out) {
        Series* k = as_native_or_null<Series>(item);
        if (!k) {
            PyErr_SetString(PyExc_TypeError, not_series);
            return false;
        }
        out.push_back(k->share());
        return true;
    });
}

PyObject* series_list(dftracer::utils::dstd::Span<Series> columns) {
    return list_from(columns,
                     [](Series& s) { return make_series(std::move(s)); });
}

}  // namespace

namespace {

std::size_t buffer_size(const dataframe::BufferView& b) {
    return b.block() ? b.size() : 0;
}

std::size_t nbytes_of(const dftu_series& c) {
    if (c.is_chunked())
        return static_cast<std::size_t>(dftu_series_buffer_bytes(&c));
    std::size_t total =
        buffer_size(c.data) + buffer_size(c.offsets) + buffer_size(c.validity);
    for (const auto& k : c.nested) total += nbytes_of(*k.series);
    return total;
}

}  // namespace

Series flat_copy(const HeldSeries& s, dstd::StringView op) {
    if (s.encoding() == dataframe::Encoding::Flat) return s.share();
    Series flat = kernel(s, [&] {
        return dataframe::named(op, dataframe::try_materialize(*s.handle()));
    });
    if (!flat.valid())
        invalid_result(PyExc_TypeError,
                       "a column of type '%s' has a layout with no flat form",
                       dataframe::type_name(s.type()));
    return flat;
}

Series retype_series(const HeldSeries& s, TypeId type, dataframe::TimeUnit unit,
                     dftracer::utils::dstd::StringView zone, int precision,
                     int scale, int width) {
    Series flat = flat_copy(s, "retype");
    if (!flat.valid()) return flat;
    const auto from_width = dataframe::byte_width(flat.type());
    const auto to_width = dataframe::byte_width(type, width);
    if (!from_width || !to_width || *from_width != *to_width) return Series{};
    auto* h = new dftu_series(*flat.handle());
    h->type = type;
    h->set_time_unit(unit);
    h->set_timezone(zone);
    h->set_decimal(precision, scale);
    h->set_fixed_size(width);
    h->set_json(false);
    return Series{h};
}

// The physical integers of a date, time, timestamp, duration or float16
// column, sharing its buffers and nulls: int32 for date32 and time32, int64
// for date64, time64, timestamp and duration, uint16 for float16.
PyObject* Series_physical(PyObject* self, PyObject*) {
    Held held(self);
    HeldSeries* a = held.get();
    if (!a) return nullptr;
    Series flat = flat_copy(*a, "physical");
    if (!flat.valid()) return nullptr;
    TypeId to = TypeId::Int64;
    switch (flat.type()) {
        case TypeId::Date32:
        case TypeId::Time32:
            to = TypeId::Int32;
            break;
        case TypeId::Date64:
        case TypeId::Time64:
        case TypeId::Timestamp:
        case TypeId::Duration:
            to = TypeId::Int64;
            break;
        case TypeId::Float16:
            to = TypeId::Uint16;
            break;
        default:
            PyErr_SetString(PyExc_TypeError,
                            "physical(): not a date, time, timestamp, "
                            "duration or float16 column");
            return nullptr;
    }
    auto* h = new dftu_series(*flat.handle());
    h->type = to;
    h->set_time_unit(dataframe::TimeUnit::Micro);
    h->set_timezone({});
    return make_series(Series{h});
}

// _dictionary_parts() -> (codes, values) of a DICTIONARY column, both sharing
// its buffers.
PyObject* Series_dictionary_parts(PyObject* self, PyObject*) {
    Series* a = as_native<Series>(self);
    if (!a) return nullptr;
    if (a->encoding() != dataframe::Encoding::Dictionary) {
        PyErr_SetString(PyExc_TypeError,
                        "_dictionary_parts(): not a dictionary-encoded column");
        return nullptr;
    }
    Series codes{dftu_series_dictionary_codes(a->handle())};
    Series values{dftu_series_dictionary_values(a->handle())};
    if (!codes.valid() || !values.valid()) {
        PyErr_SetString(PyExc_ValueError,
                        "_dictionary_parts(): the column has no codes or "
                        "no values");
        return nullptr;
    }
    return pair_steal(make_series(std::move(codes)),
                      [&] { return make_series(std::move(values)); });
}

// _series_from_dictionary(codes, values): see dataframe::dictionary_of.
PyObject* series_from_dictionary(PyObject*, PyObject* args) {
    PyObject* codes_obj = nullptr;
    PyObject* values_obj = nullptr;
    if (!PyArg_ParseTuple(args, "OO", &codes_obj, &values_obj)) return nullptr;
    Series *codes, *values;
    if (!series_pair(codes_obj, values_obj, codes, values,
                     "_series_from_dictionary: expected two Series"))
        return nullptr;
    if (!codes->is_flat() || codes->type() != TypeId::Int32) {
        PyErr_SetString(PyExc_TypeError,
                        "_series_from_dictionary: codes must be a flat Int32 "
                        "Series");
        return nullptr;
    }
    auto out = dataframe::dictionary_of(*codes, *values);
    if (!out) {
        core::set_py_error(out.error());
        return nullptr;
    }
    return make_series(std::move(*out));
}

namespace {

// Whether `c` or a column under it (a chunk, a dictionary or selection base,
// a list's values, a struct field) holds view strings.
bool has_view_text(const dftu_series& c) {
    if (c.encoding == dataframe::Encoding::View) return true;
    return std::any_of(c.nested.begin(), c.nested.end(),
                       [](const dftu_nested& n) {
                           return n.series && has_view_text(*n.series);
                       });
}

// `s` with no view strings anywhere in it. A view is made flat (a copy of its
// text); the rest is shared.
dstd::Result<Series> plain_text(const Series& s) {
    const dftu_series* h = s.handle();
    if (!has_view_text(*h)) return s.share();
    if (h->is_chunked()) {
        dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
        chunks.reserve(h->nested.size());
        for (const dftu_nested& c : h->nested) {
            Series one{new dftu_series(*c.series)};
            auto flat = plain_text(one);
            if (!flat) return flat;
            chunks.push_back(adopt_series(flat->release()));
        }
        Series out{dataframe::make_chunked(std::move(chunks))};
        out.handle()->name = h->name;
        out.handle()->labels = h->labels;
        return out;
    }
    if (h->encoding == dataframe::Encoding::Dictionary && h->child() &&
        h->child()->encoding == dataframe::Encoding::View) {
        Series codes{dftu_series_dictionary_codes(h)};
        Series values{dftu_series_dictionary_values(h)};
        auto out = dataframe::dictionary_of(codes, values);
        if (out) {
            out->handle()->name = h->name;
            out->handle()->labels = h->labels;
        }
        return out;
    }
    if (h->encoding != dataframe::Encoding::Flat) {
        // A view, or a selection or dictionary over views or over nested
        // columns that hold them: gathered flat, then cleaned below.
        DFTRACER_UTILS_TRY(Series flat, dataframe::try_materialize(*h));
        if (!has_view_text(*flat.handle())) return flat;
        return plain_text(flat);
    }
    // A FLAT nested column: the same buffers over children with no views.
    auto* out = new dftu_series(*h);
    Series owned{out};
    for (dftu_nested& n : out->nested) {
        auto clean = plain_text(Series{new dftu_series(*n.series)});
        if (!clean) return clean;
        n.series = adopt_series(clean->release());
    }
    return owned;
}

}  // namespace

// _plain_text() -> Series: see plain_text.
PyObject* Series_plain_text(PyObject* self, PyObject*) {
    Series* a = as_native<Series>(self);
    if (!a) return nullptr;
    auto out = plain_text(*a);
    if (!out) {
        core::set_py_error(out.error());
        return nullptr;
    }
    return make_series(std::move(*out));
}

// _joined_dictionary() -> Series or None: a CHUNKED column whose chunks are all
// dictionaries joined into one column (its codes copied), a dictionary where
// the values allow one, so pandas sees one category; None for any other column.
PyObject* Series_joined_dictionary(PyObject* self, PyObject*) {
    Series* a = as_native<Series>(self);
    if (!a) return nullptr;
    const dftu_series* h = a->handle();
    const bool dictionaries =
        h->is_chunked() && !h->nested.empty() &&
        std::all_of(
            h->nested.begin(), h->nested.end(), [](const dftu_nested& c) {
                return c.series->encoding == dataframe::Encoding::Dictionary;
            });
    if (!dictionaries) Py_RETURN_NONE;
    auto out =
        dataframe::named("joined_dictionary", dataframe::join_chunks(*a));
    if (!out) {
        core::set_py_error(out.error());
        return nullptr;
    }
    return make_series(std::move(*out));
}

// _nulls_like(n) -> Series: n null rows of this column's full type, nested
// types included (see dataframe::try_null_column_like).
PyObject* Series_nulls_like(PyObject* self, PyObject* arg) {
    Held held(self);
    HeldSeries* a = held.get();
    if (!a) return nullptr;
    const long long n = PyLong_AsLongLong(arg);
    if (n == -1 && PyErr_Occurred()) return nullptr;
    if (n < 0) {
        PyErr_SetString(PyExc_ValueError, "_nulls_like: n must be >= 0");
        return nullptr;
    }
    Series out =
        kernel(*a, [&] { return dataframe::try_null_column_like(*a, n); });
    if (!out.valid()) {
        return invalid_result(
            PyExc_TypeError,
            "_nulls_like: a column of type '%s' has no null form",
            dataframe::type_name(a->type()));
    }
    return make_series(std::move(out));
}

namespace {

// The null mask of `c` (a byte per row, 1 where null) into `dst`, chunk by
// chunk, with no copy of the column. A dictionary row is null where its code
// is null or the value it points at is.
void fill_null_mask(const dftu_series& c, std::uint8_t* dst) {
    const std::int64_t n = c.length;
    if (c.is_chunked()) {
        const auto* starts =
            reinterpret_cast<const std::int64_t*>(c.data.data());
        for (std::size_t k = 0; k < c.nested.size(); ++k)
            fill_null_mask(*c.nested[k].series, dst + starts[k]);
        return;
    }
    if (c.encoding == dataframe::Encoding::Flat ||
        c.encoding == dataframe::Encoding::View ||
        c.encoding == dataframe::Encoding::Dictionary) {
        if (c.validity.block() && c.null_count > 0) {
            expand_null_bytes(c.validity.data(), n, dst);
        } else {
            std::memset(dst, 0, static_cast<std::size_t>(n));
        }
        if (c.encoding != dataframe::Encoding::Dictionary || !c.rowwise_nulls())
            return;
        for (std::int64_t i = 0; i < n; ++i)
            if (!dst[i] && dftu_series_is_null(&c, i)) dst[i] = 1;
        return;
    }
    for (std::int64_t i = 0; i < n; ++i)
        dst[i] = dftu_series_is_null(&c, i) ? 1 : 0;
}

}  // namespace

// _null_bytes() -> None without nulls, else a bytearray of a byte per row, 1
// where the row is null. One pass over the validity, no copy of the column.
PyObject* Series_null_bytes(PyObject* self, PyObject*) {
    Series* a = as_native<Series>(self);
    if (!a) return nullptr;
    const dftu_series* h = a->handle();
    const bool entry_nulls =
        h->encoding == dataframe::Encoding::Dictionary && h->rowwise_nulls();
    if (!entry_nulls && dftu_series_null_count(h) == 0 && !h->is_chunked())
        Py_RETURN_NONE;
    PyObject* out = PyByteArray_FromStringAndSize(
        nullptr, static_cast<Py_ssize_t>(h->length));
    if (!out) return nullptr;
    auto* dst = reinterpret_cast<std::uint8_t*>(PyByteArray_AS_STRING(out));
    fill_null_mask(*h, dst);
    if ((h->is_chunked() || entry_nulls) &&
        std::find(dst, dst + h->length, std::uint8_t{1}) == dst + h->length) {
        Py_DECREF(out);
        Py_RETURN_NONE;
    }
    return out;
}

// _series_retype(series, type_id, unit, timezone, precision, scale, width)
PyObject* series_retype(PyObject*, PyObject* args) {
    PyObject* obj = nullptr;
    int type = 0, unit = 0, precision = 0, scale = 0, width = 0;
    const char* zone = "";
    if (!PyArg_ParseTuple(args, "Oi|isiii", &obj, &type, &unit, &zone,
                          &precision, &scale, &width))
        return nullptr;
    Held held(obj, Held::Optional);
    HeldSeries* a = held.get();
    if (!a) {
        PyErr_SetString(PyExc_TypeError, "retype: expected a Series");
        return nullptr;
    }
    if (unit < 0 || unit > 3) {
        PyErr_SetString(PyExc_ValueError, "retype: bad time unit");
        return nullptr;
    }
    Series out = retype_series(*a, static_cast<TypeId>(type),
                               static_cast<dataframe::TimeUnit>(unit), zone,
                               precision, scale, width);
    if (!out.valid())
        return invalid_result(PyExc_TypeError,
                              "retype: the target type does not have the width "
                              "of the column");
    return make_series(std::move(out));
}

// _series_list_of(values, ends): a List column whose row i holds
// values[ends[i - 1]:ends[i]], the first row starting at 0.
PyObject* series_list_of(PyObject*, PyObject* args) {
    PyObject* values_obj = nullptr;
    PyObject* offsets_obj = nullptr;
    if (!PyArg_ParseTuple(args, "OO", &values_obj, &offsets_obj))
        return nullptr;
    Held held_values(values_obj, Held::Optional);
    Held held_ends(offsets_obj, Held::Optional);
    const HeldSeries* values = held_values.get();
    const HeldSeries* ends = held_ends.get();
    if (!values || !ends) {
        PyErr_SetString(PyExc_TypeError, "list_of: expected two Series");
        return nullptr;
    }
    const Series flat_ends = flat_copy(*ends, "list_of");
    if (!flat_ends.valid()) return nullptr;
    if (flat_ends.type() != TypeId::Int64 || flat_ends.null_count() != 0) {
        PyErr_SetString(PyExc_ValueError,
                        "list_of: ends must be an Int64 column without nulls");
        return nullptr;
    }
    const std::int64_t n = flat_ends.length();
    const auto* src = flat_ends.data<std::int64_t>();
    auto offsets = dataframe::named(
        "list_of",
        dataframe::try_make_buffer((static_cast<std::size_t>(n) + 1) *
                                   sizeof(std::int32_t)));
    if (!offsets) {
        core::set_py_error(offsets.error());
        return nullptr;
    }
    auto* narrow =
        reinterpret_cast<std::int32_t*>(dataframe::writable(*offsets));
    narrow[0] = 0;
    for (std::int64_t i = 0; i < n; ++i) {
        const std::int64_t at = src[i];
        if (at < 0 || at > values->length() || (i > 0 && at < src[i - 1]) ||
            at > std::numeric_limits<std::int32_t>::max()) {
            PyErr_SetString(PyExc_ValueError,
                            "list_of: ends must not decrease and must stay "
                            "within the values");
            return nullptr;
        }
        narrow[i + 1] = static_cast<std::int32_t>(at);
    }
    Series cells = flat_copy(*values, "list_of");
    if (!cells.valid()) return nullptr;
    return make_series(
        dataframe::list_over(std::move(*offsets), std::move(cells), n));
}

PyObject* Series_get_nbytes(PyObject* self, void*) {
    Series* a = as_native<Series>(self);
    if (!a) return nullptr;
    return PyLong_FromSize_t(nbytes_of(*a->handle()));
}

PyObject* Series_to_bytes(PyObject* self, PyObject*) {
    Series* a = as_native<Series>(self);
    if (!a) return nullptr;
    return guard_as(PyExc_TypeError, [&]() -> PyObject* {
        dataframe::DataFrame f;
        f.names.emplace_back("v");
        f.columns.push_back(a->share());
        return frame_bytes(f);
    });
}

// _tz_set_search_path(paths): the directories searched first for time zone
// files, separated by ':'.
PyObject* tz_set_search_path(PyObject*, PyObject* arg) {
    Py_ssize_t size = 0;
    const char* paths = PyUnicode_AsUTF8AndSize(arg, &size);
    if (!paths) return nullptr;
    dftu_tz_set_search_path(paths, static_cast<std::int32_t>(size));
    Py_RETURN_NONE;
}

// _series_nulls(type_id, n): a column of `n` nulls of the given type.
PyObject* series_nulls(PyObject*, PyObject* args) {
    int type_id = 0;
    Py_ssize_t n = 0;
    if (!PyArg_ParseTuple(args, "in", &type_id, &n)) return nullptr;
    if (n < 0) {
        PyErr_SetString(PyExc_ValueError,
                        "_series_nulls: the length must not be negative");
        return nullptr;
    }
    auto out = dataframe::named(
        "nulls", dataframe::try_nulls(static_cast<TypeId>(type_id),
                                      static_cast<std::int64_t>(n)));
    if (!out) {
        core::set_py_error(out.error());
        return nullptr;
    }
    return make_series(std::move(*out));
}

// _series_positions(n, start): the Int64 column start .. start + n - 1.
PyObject* series_positions(PyObject*, PyObject* args) {
    long long n = 0;
    long long start = 0;
    if (!PyArg_ParseTuple(args, "LL", &n, &start)) return nullptr;
    if (n < 0) {
        PyErr_SetString(PyExc_ValueError,
                        "_series_positions: the length must not be negative");
        return nullptr;
    }
    auto out = core::without_gil(n, [&] {
        return dataframe::named("positions", dataframe::row_numbers(start, n));
    });
    if (!out) {
        core::set_py_error(out.error());
        return nullptr;
    }
    return make_series(std::move(*out));
}

// _number_rows(keys, sorted) -> (ids, first): see dataframe::number_rows.
PyObject* number_rows(PyObject*, PyObject* args) {
    PyObject* keys_obj = nullptr;
    int sorted = 0;
    if (!PyArg_ParseTuple(args, "Op", &keys_obj, &sorted)) return nullptr;
    dftracer::utils::dstd::Vector<Series> keys;
    if (!series_keys(keys_obj, "_number_rows: keys must be a list",
                     "_number_rows: expected Series", keys))
        return nullptr;
    const std::int64_t n = keys.empty() ? 0 : keys.front().length();
    auto out = core::without_gil(
        n, [&] { return dataframe::number_rows(keys, sorted != 0); });
    if (!out) {
        core::set_py_error(dataframe::named_refusal("unstack", out.error()));
        return nullptr;
    }
    return pair_steal(make_series(std::move(out->ids)),
                      [&] { return make_series(std::move(out->first)); });
}

// _group_distinct(keys, value) -> (keys, count) | None: see
// dataframe::group_distinct_counts.
PyObject* group_distinct(PyObject*, PyObject* args) {
    PyObject* keys_obj = nullptr;
    PyObject* value_obj = nullptr;
    if (!PyArg_ParseTuple(args, "OO", &keys_obj, &value_obj)) return nullptr;
    dftracer::utils::dstd::Vector<Series> keys;
    if (!series_keys(keys_obj, "_group_distinct: keys must be a list",
                     "_group_distinct: expected Series", keys))
        return nullptr;
    Series* v = as_native_or_null<Series>(value_obj);
    if (!v) {
        PyErr_SetString(PyExc_TypeError, "_group_distinct: expected Series");
        return nullptr;
    }
    const HeldSeries value(v->share());
    auto counted = without_gil(value, [&] {
        return dataframe::named("group_by",
                                dataframe::group_distinct_counts(keys, value));
    });
    if (!counted) {
        core::set_py_error(counted.error());
        return nullptr;
    }
    auto& out = *counted;
    if (!out) Py_RETURN_NONE;
    return pair_steal(series_list(out->keys),
                      [&] { return make_series(std::move(out->count)); });
}

// _unstack_positions(rows, cols, row_count, col_count) -> Series: see
// dataframe::unstack_positions.
PyObject* unstack_positions(PyObject*, PyObject* args) {
    PyObject* rows_obj = nullptr;
    PyObject* cols_obj = nullptr;
    long long row_count = 0;
    long long col_count = 0;
    if (!PyArg_ParseTuple(args, "OOLL", &rows_obj, &cols_obj, &row_count,
                          &col_count))
        return nullptr;
    Series *rows, *cols;
    if (!series_pair(rows_obj, cols_obj, rows, cols,
                     "_unstack_positions: expected Series"))
        return nullptr;
    const HeldSeries r(rows->share());
    const HeldSeries c(cols->share());
    auto out = without_gil({r, c}, [&] {
        return dataframe::named("unstack", dataframe::unstack_positions(
                                               r, c, row_count, col_count));
    });
    if (!out) {
        core::set_py_error(out.error());
        return nullptr;
    }
    return make_series(std::move(*out));
}

// _unstack_columns(values, positions, row_count) -> list of Series: see
// dataframe::unstack_columns.
PyObject* unstack_columns(PyObject*, PyObject* args) {
    PyObject* values_obj = nullptr;
    PyObject* positions_obj = nullptr;
    long long row_count = 0;
    if (!PyArg_ParseTuple(args, "OOL", &values_obj, &positions_obj, &row_count))
        return nullptr;
    Series *values, *positions;
    if (!series_pair(values_obj, positions_obj, values, positions,
                     "_unstack_columns: expected Series"))
        return nullptr;
    const HeldSeries v(values->share());
    const HeldSeries p(positions->share());
    auto out = without_gil(
        {v, p}, [&] { return dataframe::unstack_columns(v, p, row_count); });
    if (!out) {
        core::set_py_error(dataframe::named_refusal("unstack", out.error()));
        return nullptr;
    }
    return series_list(*out);
}

PyObject* series_from_bytes(PyObject*, PyObject* obj) {
    constexpr const char* OTHER = "not a Series written by this version";
    auto f = frame_from_buffer(obj, OTHER);
    if (!f) return nullptr;
    if (f->columns.size() != 1) {
        PyErr_SetString(PyExc_ValueError, OTHER);
        return nullptr;
    }
    return make_series(std::move(f->columns.front()));
}

}  // namespace dftracer::utils::python::frame::series_detail
