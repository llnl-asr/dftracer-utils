// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_FRAME_FRAME_ARGS_H
#define DFTRACER_UTILS_PYTHON_FRAME_FRAME_ARGS_H

#include <Python.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/python/core/call.h>
#include <dftracer/utils/python/core/scalar_helpers.h>
#include <dftracer/utils/python/core/seq_helpers.h>
#include <dftracer/utils/python/frame/frame_op_helpers.h>
#include <dftracer/utils/python/frame/join_helpers.h>
#include <dftracer/utils/python/frame/series.h>

#include <cstdint>

namespace dftracer::utils::python::frame {

// The arguments of the methods that DataFrame and LazyFrame share, read the
// same way by both. A `check_other` argument runs on the `other` frame right
// after the call is unpacked, so that a bad frame is reported before a bad
// value in a later argument.

// The C strings of `names`, for the string-list operands of a plan step; valid
// while `names` is.
inline dstd::Vector<const char*> c_strings(
    dstd::Span<const dstd::String> names) {
    dstd::Vector<const char*> out;
    out.reserve(names.size());
    for (const dstd::String& name : names) out.push_back(name.c_str());
    return out;
}

// The Series a `fill` argument names, or nothing for None. A TypeError with
// `message` when it is another object.
inline bool fill_series_from(PyObject* obj, const char* message,
                             dataframe::Series& out) {
    if (obj == Py_None) return true;
    const dataframe::Series* fill = unwrap_vec_column(obj);
    if (!fill) {
        PyErr_SetString(PyExc_TypeError, message);
        return false;
    }
    out = fill->share();
    return true;
}

// _locate_range(start, stop): the label bounds, a list of one-row Series per
// level, empty for an open end.
struct LocateRangeArgs {
    dstd::Vector<dataframe::Series> start;
    dstd::Vector<dataframe::Series> stop;

    bool parse(PyObject* args) {
        PyObject* start_obj = nullptr;
        PyObject* stop_obj = nullptr;
        if (!PyArg_ParseTuple(args, "OO", &start_obj, &stop_obj)) return false;
        return series_list_from_py(
                   start_obj, "_locate_range: bounds must be Series", start) &&
               series_list_from_py(
                   stop_obj, "_locate_range: bounds must be Series", stop);
    }
};

// _reindex(keys, method, limit, tolerance, fill, tolerance_nanos=None): method
// 0 none, 1 pad, 2 backfill, 3 nearest.
struct ReindexArgs {
    dstd::Vector<dataframe::Series> keys;
    dataframe::ReindexOptions options;
    dataframe::Series fill;

    bool parse(PyObject* args) {
        PyObject* keys_obj = nullptr;
        PyObject* fill_obj = nullptr;
        PyObject* nanos_obj = Py_None;
        int method = 0;
        long long limit = -1;
        double tolerance = 0;
        if (!PyArg_ParseTuple(args, "OiLdO|O", &keys_obj, &method, &limit,
                              &tolerance, &fill_obj, &nanos_obj))
            return false;
        if (!series_list_from_py(keys_obj, "_reindex: keys must be Series",
                                 keys))
            return false;
        if (method < 0 || method > 3) {
            PyErr_SetString(PyExc_ValueError, "_reindex: method must be 0..3");
            return false;
        }
        options.method = static_cast<dataframe::FillMethod>(method);
        options.limit = limit;
        options.tolerance = tolerance;
        if (nanos_obj != Py_None) {
            options.tolerance_nanos = PyLong_AsLongLong(nanos_obj);
            if (options.tolerance_nanos == -1 && PyErr_Occurred()) return false;
            options.tolerance_is_nanos = true;
        }
        return fill_series_from(fill_obj, "_reindex: fill must be a Series",
                                fill);
    }
};

struct SortByArgs {
    const char* name = nullptr;
    int descending = 0;
    int nulls_last = 1;

    bool parse(PyObject* args, PyObject* kwds) {
        return core::parse_kw<"s|pp">(args, kwds,
                                      {"name", "descending", "nulls_last"},
                                      &name, &descending, &nulls_last);
    }
};

struct SortByMultiArgs {
    dstd::Vector<dstd::String> names;
    dstd::Vector<bool> descending;
    dstd::Vector<bool> nulls_last;

    // `descending` is either a single bool (broadcasts) or a sequence of bool,
    // one per name; a bare Python list is never truthy-coerced.
    template <class Names>
    bool parse(PyObject* args, PyObject* kwds, Names names_from_obj) {
        PyObject* names_obj = nullptr;
        PyObject* descending_obj = nullptr;
        PyObject* nulls_last_obj = nullptr;
        if (!core::parse_kw<"O|OO">(
                args, kwds, {"names", "descending", "nulls_last"}, &names_obj,
                &descending_obj, &nulls_last_obj))
            return false;
        if (!names_from_obj(names_obj, names)) return false;
        if (!descending_from_obj(descending_obj, descending)) return false;
        if (!nulls_last_obj) {
            nulls_last.push_back(true);
            return true;
        }
        return descending_from_obj(
            nulls_last_obj, nulls_last,
            "nulls_last must be a bool or a sequence of bool");
    }
};

struct TopkArgs {
    const char* name = nullptr;
    long long k = 0;
    int largest = 1;

    bool parse(PyObject* args, PyObject* kwds) {
        return core::parse_kw<"sL|p">(args, kwds, {"name", "k", "largest"},
                                      &name, &k, &largest);
    }
};

struct SampleArgs {
    long long n = 0;
    unsigned long long seed = 0;

    bool parse(PyObject* args, PyObject* kwds) {
        return core::parse_kw<"L|K">(args, kwds, {"n", "seed"}, &n, &seed);
    }
};

struct UnnestArgs {
    const char* column = nullptr;
    int keep_empty = 0;

    bool parse(PyObject* args, PyObject* kwds) {
        return core::parse_kw<"s|p">(args, kwds, {"column", "keep_empty"},
                                     &column, &keep_empty);
    }
};

// fill_nan(value): None turns a NaN into a null.
inline bool parse_fill_nan(PyObject* args, PyObject* kwds, dftu_scalar& out) {
    PyObject* value = nullptr;
    if (!core::parse_kw<"O">(args, kwds, {"value"}, &value)) return false;
    out = dftu_scalar{};
    return py_to_fill_scalar(value, &out);
}

// reduce_specs(agg, keys=None): the aggregate name and the key columns.
struct ReduceSpecsArgs {
    const char* agg = nullptr;
    dstd::Vector<dstd::String> keys;

    template <class Names>
    bool parse(PyObject* args, Names names_from_obj) {
        PyObject* keys_obj = Py_None;
        if (!PyArg_ParseTuple(args, "s|O", &agg, &keys_obj)) return false;
        return keys_obj == Py_None || names_from_obj(keys_obj, keys);
    }
};

// unique(subset=None): None keeps `subset` empty, which keys on every column.
struct SubsetArgs {
    dstd::Vector<dstd::String> subset;

    template <class Names>
    bool parse(PyObject* args, PyObject* kwds, Names names_from_obj) {
        PyObject* subset_obj = Py_None;
        if (!core::parse_kw<"|O">(args, kwds, {"subset"}, &subset_obj))
            return false;
        return subset_obj == Py_None || names_from_obj(subset_obj, subset);
    }
};

struct JoinArgs {
    PyObject* other = nullptr;
    dataframe::JoinHow how = dataframe::JoinHow::Inner;
    dstd::Vector<dstd::String> left;
    dstd::Vector<dstd::String> right;
    const char* suffix = "_right";
    int nulls_equal = 0;

    template <class CheckOther>
    bool parse(PyObject* args, PyObject* kwds, CheckOther check_other) {
        PyObject* on = nullptr;
        const char* how_name = "inner";
        PyObject* left_on = nullptr;
        PyObject* right_on = nullptr;
        if (!core::parse_kw<"O|OsOOsp">(args, kwds,
                                        {"other", "on", "how", "left_on",
                                         "right_on", "suffix", "nulls_equal"},
                                        &other, &on, &how_name, &left_on,
                                        &right_on, &suffix, &nulls_equal))
            return false;
        return check_other(other) && join_how_from_str(how_name, how) &&
               join_keys_from_objs(on, left_on, right_on, how, left, right);
    }
};

struct WindowArgs {
    dstd::Vector<dstd::String> partition;
    dstd::Vector<dstd::String> order;
    WindowSpecs specs;

    bool parse(PyObject* args, PyObject* kwds) {
        PyObject* part = nullptr;
        PyObject* order_obj = nullptr;
        PyObject* specs_obj = nullptr;
        if (!core::parse_kw<"OOO">(args, kwds,
                                   {"partition_by", "order_by", "specs"}, &part,
                                   &order_obj, &specs_obj))
            return false;
        return core::parse_string_seq(
                   part, "window: partition_by must be names", partition) &&
               core::parse_string_seq(
                   order_obj, "window: order_by must be names", order) &&
               parse_window_specs(specs_obj, specs);
    }
};

struct GapFillArgs {
    dstd::Vector<dstd::String> partition;
    dstd::Vector<dstd::String> values;
    const char* time = nullptr;
    long long bucket = 0;
    dftu_gap_fill_mode mode = DFTU_GAP_FILL_NONE;
    bool has_range = false;
    std::int64_t start = 0;
    std::int64_t end = 0;

    bool parse(PyObject* args, PyObject* kwds) {
        PyObject* part = nullptr;
        PyObject* values_obj = nullptr;
        const char* mode_name = nullptr;
        PyObject* start_obj = Py_None;
        PyObject* end_obj = Py_None;
        if (!core::parse_kw<"OsLOs|OO">(args, kwds,
                                        {"partition_by", "time", "bucket",
                                         "values", "mode", "start", "end"},
                                        &part, &time, &bucket, &values_obj,
                                        &mode_name, &start_obj, &end_obj))
            return false;
        if (!gap_fill_mode_from_str(mode_name, &mode)) return false;
        if (!core::parse_string_seq(
                part, "gap_fill: partition_by must be names", partition) ||
            !core::parse_string_seq(values_obj,
                                    "gap_fill: values must be names", values))
            return false;
        if (start_obj == Py_None) return true;
        const long long s = PyLong_AsLongLong(start_obj);
        const long long e = PyLong_AsLongLong(end_obj);
        if (PyErr_Occurred()) return false;
        has_range = true;
        start = static_cast<std::int64_t>(s);
        end = static_cast<std::int64_t>(e);
        return true;
    }
};

struct AsofArgs {
    PyObject* other = nullptr;
    const char* on = nullptr;
    dftu_asof_direction direction = DFTU_ASOF_BACKWARD;
    dstd::Vector<dstd::String> by;
    dstd::Optional<double> tolerance;

    template <class CheckOther>
    bool parse(PyObject* args, PyObject* kwds, CheckOther check_other) {
        PyObject* by_obj = nullptr;
        const char* direction_name = nullptr;
        PyObject* tol_obj = Py_None;
        if (!core::parse_kw<"OsOsO">(
                args, kwds, {"other", "on", "by", "direction", "tolerance"},
                &other, &on, &by_obj, &direction_name, &tol_obj))
            return false;
        if (!check_other(other) ||
            !asof_direction_from_str(direction_name, &direction) ||
            !core::parse_string_seq(by_obj, "asof: by must be names", by))
            return false;
        if (tol_obj == Py_None) return true;
        const double t = PyFloat_AsDouble(tol_obj);
        if (PyErr_Occurred()) return false;
        if (!(t >= 0)) {
            PyErr_SetString(PyExc_ValueError,
                            "asof: tolerance must not be negative");
            return false;
        }
        tolerance = t;
        return true;
    }
};

struct IntervalArgs {
    PyObject* other = nullptr;
    const char* point = nullptr;
    const char* lo = nullptr;
    const char* hi = nullptr;
    dstd::Vector<dstd::String> by;
    int outer = 0;

    template <class CheckOther>
    bool parse(PyObject* args, PyObject* kwds, CheckOther check_other) {
        PyObject* by_obj = nullptr;
        if (!core::parse_kw<"OsssOp">(
                args, kwds, {"other", "point", "lo", "hi", "by", "outer"},
                &other, &point, &lo, &hi, &by_obj, &outer))
            return false;
        return check_other(other) &&
               core::parse_string_seq(by_obj, "interval: by must be names", by);
    }
};

}  // namespace dftracer::utils::python::frame

#endif  // DFTRACER_UTILS_PYTHON_FRAME_FRAME_ARGS_H
