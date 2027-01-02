// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/rows.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/python/core/scalar_helpers.h>
#include <dftracer/utils/python/core/seq_helpers.h>
#include <dftracer/utils/python/frame/dataframe.h>
#include <dftracer/utils/python/frame/frame_op_helpers.h>
#include <dftracer/utils/python/frame/series.h>
#include <dftracer/utils/python/frame/series_detail.h>

#include <array>
#include <cstdint>
#include <exception>
#include <limits>

namespace dftracer::utils::python::frame::series_detail {

PyObject* Series_quantile(PyObject* self, PyObject* args, PyObject* kwds) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    double q = 0.5;
    const char* interpolation = "linear";
    if (!parse_kw<"|ds">(args, kwds, {"q", "interpolation"}, &q,
                         &interpolation))
        return nullptr;
    if (!(q >= 0.0 && q <= 1.0)) {
        PyErr_SetString(PyExc_ValueError, "quantile: q must be in [0, 1]");
        return nullptr;
    }
    const dftracer::utils::dstd::StringView which = interpolation;
    dftu_interpolation code = DFTU_INTERP_LINEAR;
    if (which == "nearest")
        code = DFTU_INTERP_NEAREST;
    else if (which == "lower")
        code = DFTU_INTERP_LOWER;
    else if (which == "higher")
        code = DFTU_INTERP_HIGHER;
    else if (which == "midpoint")
        code = DFTU_INTERP_MIDPOINT;
    else if (which != "linear") {
        PyErr_SetString(PyExc_ValueError,
                        "quantile: interpolation must be 'linear', "
                        "'nearest', 'lower', 'higher' or 'midpoint'");
        return nullptr;
    }
    const auto out = counted(
        *a, [&] { return dftu_series_quantile_interp(a->handle(), q, code); });
    return out ? reduced_float(*a, "quantile", *out) : nullptr;
}
PyObject* Series_median(PyObject* self, PyObject*) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    const auto out = counted(*a, [&] {
        const dataframe::EntryName entry_name("median");
        return a->median();
    });
    return out ? reduced_float(*a, "median", *out) : nullptr;
}
namespace {
PyObject* sample_reduce(PyObject* self, PyObject* args, PyObject* kwds,
                        dstd::StringView name,
                        double (*fn)(const dftu_series*, std::int32_t)) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    int sample = 1;
    if (!parse_kw<"|p">(args, kwds, {"sample"}, &sample)) return nullptr;
    const auto out = counted(*a, [&] { return fn(a->handle(), sample); });
    return out ? reduced_float(*a, name, *out) : nullptr;
}
}  // namespace
PyObject* Series_variance(PyObject* self, PyObject* args, PyObject* kwds) {
    return sample_reduce(self, args, kwds, "variance", dftu_series_variance);
}
PyObject* Series_stddev(PyObject* self, PyObject* args, PyObject* kwds) {
    return sample_reduce(self, args, kwds, "stddev", dftu_series_stddev);
}
PyObject* Series_value_counts(PyObject* self, PyObject*) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    auto out = without_gil(*a, [&] { return dataframe::value_counts(*a); });
    if (!out) {
        core::set_py_error(out.error());
        return nullptr;
    }
    return dftracer::utils::python::frame::wrap_dataframe(std::move(*out));
}
PyObject* Series_is_sorted(PyObject* self, PyObject* args, PyObject* kwds) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    int descending = 0;
    if (!parse_kw<"|p">(args, kwds, {"descending"}, &descending))
        return nullptr;
    const auto out = counted(
        *a, [&] { return dftu_series_is_sorted(a->handle(), descending); });
    return out ? PyBool_FromLong(*out) : nullptr;
}
PyObject* Series_is_in(PyObject* self, PyObject* other) {
    return with_two_held(
        self, other, [](HeldSeries& a, HeldSeries& values) -> PyObject* {
            if (refuses_two_kinds_of_time(a.type(), values.type()))
                return nullptr;
            return make_series(
                named_like(kernel({a, values},
                                  [&] {
                                      return Series{dftu_series_is_in(
                                          a.handle(), values.handle())};
                                  }),
                           a));
        });
}
namespace {

using OrderMethod = Series (Series::*)(bool, bool) const;

// A sort whose nulls go where the caller or the default says.
PyObject* series_order(PyObject* self, PyObject* args, PyObject* kwds,
                       int nulls_last, OrderMethod method) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        int descending = 0;
        if (!parse_kw<"|pp">(args, kwds, {"descending", "nulls_last"},
                             &descending, &nulls_last))
            return nullptr;
        return make_series(kernel(
            a, [&] { return (a.*method)(descending != 0, nulls_last != 0); }));
    });
}

}  // namespace

PyObject* Series_sort(PyObject* self, PyObject* args, PyObject* kwds) {
    return series_order(self, args, kwds, 0, &Series::sort);
}
namespace {

// A kernel of no argument.
template <Series (Series::*Method)() const>
PyObject* series_kernel(PyObject* self, PyObject*) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        return make_series(kernel(a, [&] { return call_method<Method>(a); }));
    });
}

// A kernel of one integer argument.
template <Series (Series::*Method)(std::int64_t) const>
PyObject* series_int_kernel(PyObject* self, PyObject* arg) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        long long n = PyLong_AsLongLong(arg);
        if (n == -1 && PyErr_Occurred()) return nullptr;
        return make_series(kernel(a, [&] {
            return call_method<Method>(a, static_cast<std::int64_t>(n));
        }));
    });
}

// A kernel of an optional integer argument `n`, which is 5 when it is left out.
template <dstd::Result<Series> (*Try)(const Series&, std::int64_t)>
PyObject* series_n_kernel(PyObject* self, PyObject* args, PyObject* kwds) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        long long n = 5;
        if (!parse_kw<"|L">(args, kwds, {"n"}, &n)) return nullptr;
        return make_series(
            kernel(a, [&] { return Try(a, static_cast<std::int64_t>(n)); }));
    });
}

}  // namespace

PyObject* Series_head(PyObject* self, PyObject* args, PyObject* kwds) {
    return series_n_kernel<&dataframe::try_head>(self, args, kwds);
}
PyObject* Series_tail(PyObject* self, PyObject* args, PyObject* kwds) {
    return series_n_kernel<&dataframe::try_tail>(self, args, kwds);
}
PyObject* Series_shift(PyObject* self, PyObject* arg) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    long long n = PyLong_AsLongLong(arg);
    if (n == -1 && PyErr_Occurred()) return nullptr;
    // A fixed-width column shifts as two chunks, a run of nulls and a slice of
    // the values: no copy. The C ABI shift stays FLAT for callers that read
    // its buffer.
    const std::int64_t len = a->length();
    const bool far = n == std::numeric_limits<long long>::min();
    const std::int64_t k = far     ? len
                           : n < 0 ? -static_cast<std::int64_t>(n)
                                   : static_cast<std::int64_t>(n);
    const bool has_chunks = n != 0 && k < len &&
                            (dataframe::is_arithmetic_type(a->type()) ||
                             dataframe::is_temporal_type(a->type()));
    const auto shifted = [&]() -> dstd::Result<Series> {
        if (has_chunks) {
            DFTRACER_UTILS_TRY(Series nulls,
                               dataframe::try_null_column_like(*a, k));
            DFTRACER_UTILS_TRY(
                Series kept,
                dataframe::try_slice(*a->handle(), n > 0 ? 0 : k, len - k));
            if (nulls.valid() && kept.valid()) {
                dstd::Vector<Series> parts;
                parts.reserve(2);
                parts.push_back(n > 0 ? std::move(nulls) : std::move(kept));
                parts.push_back(n > 0 ? std::move(kept) : std::move(nulls));
                dstd::Result<Series> joined =
                    dataframe::chunked_column(std::move(parts));
                if (joined ? joined->valid()
                           : joined.error().is(dstd::Condition::OutOfMemory))
                    return joined;
            }
        }
        return Series{dftu_series_shift(a->handle(), n)};
    };
    return make_series(named_like(
        kernel(*a, [&] { return dataframe::named("shift", shifted()); }), *a));
}
PyObject* Series_top_k(PyObject* self, PyObject* arg) {
    return series_int_kernel<&Series::top_k>(self, arg);
}
PyObject* Series_bottom_k(PyObject* self, PyObject* arg) {
    return series_int_kernel<&Series::bottom_k>(self, arg);
}
PyObject* Series_sample(PyObject* self, PyObject* args, PyObject* kwds) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    long long n = 0;
    unsigned long long seed = 0;
    if (!parse_kw<"L|K">(args, kwds, {"n", "seed"}, &n, &seed)) return nullptr;
    return make_series(kernel(*a, [&] {
        return dataframe::try_sample(*a, static_cast<std::int64_t>(n),
                                     static_cast<std::uint64_t>(seed));
    }));
}
PyObject* Series_rank(PyObject* self, PyObject* args, PyObject* kwds) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    const char* method = "average";
    int descending = 0;
    int pct = 0;
    if (!parse_kw<"|spp">(args, kwds, {"method", "descending", "pct"}, &method,
                          &descending, &pct))
        return nullptr;
    dftu_rank_method code = DFTU_RANK_AVERAGE;
    if (!dftracer::utils::python::frame::rank_method_from_str(method, &code))
        return nullptr;
    const int flags = (descending ? DFTU_RANK_FLAG_DESCENDING : 0) |
                      (pct ? DFTU_RANK_FLAG_PCT : 0);
    return make_series(named_like(
        kernel(
            *a,
            [&] { return Series{dftu_series_rank(a->handle(), code, flags)}; }),
        *a));
}
namespace {
// The items of a sequence that one 64-bit type holds exactly, with the place
// each has in the sequence.
struct NeedleGroup {
    TypeId type;
    dstd::Vector<std::uint64_t> bits;
    dstd::Vector<std::int64_t> places;
};
using NeedleGroups = std::array<NeedleGroup, 3>;

// The numbers of the list or tuple `seq` by type, so that a float beside an
// integer past 2^53 does not round it. False with a Python error set for an
// item that is no number.
bool read_needles(PyObject* seq, NeedleGroups& out) {
    const Py_ssize_t count = PySequence_Fast_GET_SIZE(seq);
    for (Py_ssize_t i = 0; i < count; ++i) {
        PyObject* item = PySequence_Fast_GET_ITEM(seq, i);
        std::size_t group = 2;
        std::uint64_t bits = 0;
        dftu_scalar whole{};
        if (PyIndex_Check(item) && py_to_scalar(item, &whole)) {
            const bool is_big = whole.kind == DFTU_SCALAR_TAG_U64;
            group = is_big ? 1 : 0;
            bits = is_big ? whole.value.u
                          : static_cast<std::uint64_t>(whole.value.i);
        } else {
            PyErr_Clear();
            const double number = PyFloat_AsDouble(item);
            if (number == -1.0 && PyErr_Occurred()) return false;
            bits = dstd::double_bits(number);
        }
        out[group].bits.push_back(bits);
        out[group].places.push_back(i);
    }
    return true;
}

// The insertion index of each needle, in the order of the sequence.
Series search_needles(const Series& sorted, const NeedleGroups& groups,
                      int right) {
    std::size_t count = 0;
    for (const NeedleGroup& g : groups) count += g.places.size();
    dstd::Vector<std::int64_t> out(count);
    for (const NeedleGroup& g : groups) {
        if (g.places.empty() && count != 0) continue;
        const Series needles = Series::flat(
            g.type, g.bits.data(), static_cast<std::int64_t>(g.bits.size()));
        const Series found{dftu_series_search_sorted_side(
            sorted.handle(), needles.handle(), right)};
        if (!found.valid()) return Series{};
        // One empty search checks the column.
        if (count == 0) break;
        for (std::size_t i = 0; i < g.places.size(); ++i)
            out[static_cast<std::size_t>(g.places[i])] =
                found.data<std::int64_t>()[i];
    }
    return Series::flat_i64(out.data(), static_cast<std::int64_t>(count));
}
}  // namespace
PyObject* Series_search_sorted(PyObject* self, PyObject* args, PyObject* kwds) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    PyObject* other = nullptr;
    const char* side = "left";
    if (!parse_kw<"O|s">(args, kwds, {"element", "side"}, &other, &side))
        return nullptr;
    const dftracer::utils::dstd::StringView which = side;
    if (which != "left" && which != "right" && which != "any") {
        PyErr_SetString(PyExc_ValueError,
                        "search_sorted: side must be 'left', 'right' or 'any'");
        return nullptr;
    }
    const int right = which == "right" ? 1 : 0;
    // A scalar gives its insertion index, a Series or a sequence of numbers a
    // Series of them.
    const bool scalar = PyFloat_Check(other) || PyLong_Check(other);
    Held held_values(other, Held::Optional, a->is_own());
    const HeldSeries* given = held_values.get();
    NeedleGroups groups{{{TypeId::Int64, {}, {}},
                         {TypeId::Uint64, {}, {}},
                         {TypeId::Float64, {}, {}}}};
    if (!given && (scalar || PySequence_Check(other))) {
        PyObject* seq = scalar ? PyTuple_Pack(1, other)
                               : PySequence_Fast(other,
                                                 "values must be a "
                                                 "sequence of numbers");
        if (!seq) return nullptr;
        const bool is_read = read_needles(seq, groups);
        Py_DECREF(seq);
        if (!is_read) return nullptr;
    } else if (!given) {
        PyErr_SetString(PyExc_TypeError,
                        "values must be a number, a sequence of numbers or a "
                        "Series");
        return nullptr;
    }
    PyObject* found = make_series(kernel({*a, given ? *given : *a}, [&] {
        return given ? Series{dftu_series_search_sorted_side(
                           a->handle(), given->handle(), right)}
                     : search_needles(*a, groups, right);
    }));
    if (!found || !scalar) return found;
    PyObject* first = PySequence_GetItem(found, 0);
    Py_DECREF(found);
    return first;
}

PyObject* Series_unique(PyObject* self, PyObject* args, PyObject* kwds) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    int maintain_order = 0;
    if (!parse_kw<"|p">(args, kwds, {"maintain_order"}, &maintain_order))
        return nullptr;
    auto out = without_gil(*a, [&] {
        return dataframe::named(
            "unique",
            dataframe::try_unique(a->without_index(), maintain_order != 0));
    });
    if (!out) {
        core::set_py_error(out.error());
        return nullptr;
    }
    // The values of an index are not one for each row, so no labels.
    if (out->valid()) out->handle()->name = a->handle()->name;
    return make_series(std::move(*out));
}

PyObject* Series_duplicated(PyObject* self, PyObject* args, PyObject* kwds) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    PyObject* keep_obj = nullptr;
    if (!parse_kw<"|O">(args, kwds, {"keep"}, &keep_obj)) return nullptr;
    int keep = 0;
    if (keep_obj == Py_False) {
        keep = 2;
    } else if (keep_obj && PyUnicode_Check(keep_obj)) {
        const char* text = as_utf8(keep_obj);
        if (!text) return nullptr;
        const dftracer::utils::dstd::StringView which = text;
        if (which == "last")
            keep = 1;
        else if (which != "first")
            keep = -1;
    } else if (keep_obj && keep_obj != Py_None) {
        keep = -1;
    }
    if (keep < 0) {
        PyErr_SetString(PyExc_ValueError,
                        "duplicated: keep must be 'first', 'last' or False");
        return nullptr;
    }
    return make_series(named_like(
        kernel(
            *a,
            [&] { return Series{dftu_series_duplicated(a->handle(), keep)}; }),
        *a));
}

PyObject* Series_take(PyObject* self, PyObject* seq) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    Series holder;
    dstd::RawBuffer<std::int64_t> parsed;
    dstd::Span<const std::int64_t> idx;
    if (!frame::row_indices_from_py(seq, "take() expects a sequence of ints",
                                    holder, parsed, idx))
        return nullptr;
    Series out = kernel(*a, [&] { return dataframe::try_take(*a, idx); });
    if (!out.valid())
        return invalid_result(
            PyExc_IndexError,
            "take: an index is at or past the column's length");
    return make_series(std::move(out));
}

PyObject* Series_filter(PyObject* self, PyObject* other) {
    return with_two_held(self, other, [](HeldSeries& a, HeldSeries& mask) {
        if (mask.length() != a.length()) {
            PyErr_Format(PyExc_ValueError,
                         "Boolean index has wrong length: %lld instead of %lld",
                         static_cast<long long>(mask.length()),
                         static_cast<long long>(a.length()));
            return static_cast<PyObject*>(nullptr);
        }
        return make_series(
            kernel({a, mask}, [&] { return dataframe::try_filter(a, mask); }));
    });
}

PyObject* Series_where(PyObject* self, PyObject* args) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    PyObject* mask_obj = nullptr;
    PyObject* other_obj = nullptr;
    if (!PyArg_ParseTuple(args, "OO", &mask_obj, &other_obj)) return nullptr;
    Held held_mask(mask_obj, Held::Required, a->is_own());
    HeldSeries* mask = held_mask.get();
    if (!mask) return nullptr;
    Held held_other(other_obj, Held::Required, a->is_own());
    HeldSeries* other = held_other.get();
    if (!other) return nullptr;
    Series out =
        kernel({*a, *mask, *other}, [&] { return a->where(*mask, *other); });
    if (!out.valid())
        return invalid_result(
            PyExc_ValueError,
            "where() needs a Bool mask and two columns of one type, "
            "one length and the same row labels");
    return make_series(std::move(out));
}

static PyObject* argsort_with_default(PyObject* self, PyObject* args,
                                      PyObject* kwds, int default_nulls_last) {
    return series_order(self, args, kwds, default_nulls_last, &Series::argsort);
}

PyObject* Series_argsort(PyObject* self, PyObject* args, PyObject* kwds) {
    return argsort_with_default(self, args, kwds, 1);
}

PyObject* Series_arg_sort(PyObject* self, PyObject* args, PyObject* kwds) {
    return argsort_with_default(self, args, kwds, 0);
}

PyObject* Series_dictionary_encode(PyObject* self, PyObject*) {
    return series_kernel<&Series::dictionary_encode>(self, nullptr);
}
PyObject* Series_materialize(PyObject* self, PyObject*) {
    return with_held(self, [](HeldSeries& a) {
        return make_series(
            named_like(kernel(a,
                              [&] {
                                  return dataframe::named(
                                      "materialize",
                                      dataframe::try_materialize(*a.handle()));
                              }),
                       a));
    });
}
PyObject* Series_arg_true(PyObject* self, PyObject*) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        if (a.type() != dataframe::TypeId::Bool) return make_series(Series{});
        return make_series(kernel(a, [&] {
            return dataframe::named(
                "arg_true",
                dataframe::try_mask_index_column(a.without_index()));
        }));
    });
}
PyObject* Series_arg_topk(PyObject* self, PyObject* args) {
    long long k = 0;
    int largest = 1;
    if (!PyArg_ParseTuple(args, "Lp", &k, &largest)) return nullptr;
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        return make_series(kernel(a, [&] {
            return dataframe::named(
                largest ? "nlargest" : "nsmallest", dataframe::try_series([&] {
                    return a.arg_topk(static_cast<std::int64_t>(k),
                                      largest != 0);
                }));
        }));
    });
}
PyObject* Series_share(PyObject* self, PyObject*) {
    return with_series(self, [](Series& a) { return make_series(a.share()); });
}
PyObject* Series_slice(PyObject* self, PyObject* args) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        long long offset = 0, length = 0;
        if (!PyArg_ParseTuple(args, "LL", &offset, &length)) return nullptr;
        return make_series(kernel(a, [&] {
            return dataframe::named(
                "slice", dataframe::try_slice(
                             *a.handle(), static_cast<std::int64_t>(offset),
                             static_cast<std::int64_t>(length)));
        }));
    });
}

namespace {

// `fn(series, i)` for the integer `arg`.
template <class Fn>
PyObject* with_index(PyObject* self, PyObject* arg, Fn fn) {
    return with_series(self, [&](Series& a) -> PyObject* {
        const long long i = PyLong_AsLongLong(arg);
        if (i == -1 && PyErr_Occurred()) return nullptr;
        return fn(a, static_cast<std::int64_t>(i));
    });
}

}  // namespace

PyObject* Series_is_null(PyObject* self, PyObject* arg) {
    return with_index(self, arg, [](Series& a, std::int64_t i) {
        return PyBool_FromLong(a.is_null(i));
    });
}
PyObject* Series_num_children(PyObject* self, PyObject*) {
    return with_series(
        self, [](Series& a) { return PyLong_FromLongLong(a.num_children()); });
}
PyObject* Series_child(PyObject* self, PyObject* arg) {
    return with_index(self, arg, [](Series& a, std::int64_t i) {
        return make_series(a.child(i));
    });
}

}  // namespace dftracer::utils::python::frame::series_detail
