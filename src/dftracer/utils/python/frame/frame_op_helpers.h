// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_FRAME_FRAME_OP_HELPERS_H
#define DFTRACER_UTILS_PYTHON_FRAME_FRAME_OP_HELPERS_H

#include <Python.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/frame_native.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/python/core/call.h>
#include <dftracer/utils/python/core/seq_helpers.h>
#include <dftracer/utils/python/core/str_helpers.h>

#include <cstdint>
#include <cstring>

namespace dftracer::utils::python::frame {

/// The native bytes of @p frame as a bytes object, or a TypeError; a
/// MemoryError when a hard limit has no room for them.
inline PyObject* frame_bytes(const dataframe::DataFrame& frame) {
    const auto bytes = core::without_gil(
        frame.num_rows(), [&] { return dataframe::frame_to_native(frame); });
    if (!bytes) {
        core::set_py_error_as(PyExc_TypeError, bytes.error());
        return nullptr;
    }
    return PyBytes_FromStringAndSize(bytes->data(),
                                     static_cast<Py_ssize_t>(bytes->size()));
}

/// The native frame in the bytes-like @p obj. Empty with a Python error set
/// when it has no buffer, when a hard limit has no room, or, a ValueError of
/// the text @p other, when it holds none.
inline dftracer::utils::dstd::Optional<dataframe::DataFrame> frame_from_buffer(
    PyObject* obj, const char* other) {
    Py_buffer view;
    if (PyObject_GetBuffer(obj, &view, PyBUF_SIMPLE) < 0) return {};
    auto frame = dataframe::frame_from_native(
        dftracer::utils::dstd::StringView(static_cast<const char*>(view.buf),
                                          static_cast<std::size_t>(view.len)));
    PyBuffer_Release(&view);
    if (frame) return std::move(*frame);
    if (frame.error().is(dftracer::utils::dstd::Condition::OutOfMemory))
        core::set_py_error(frame.error());
    else
        PyErr_SetString(PyExc_ValueError, other);
    return {};
}

/// The window specs of one window() call in their C ABI shape, with the
/// column names they point at owned here (a deque keeps them stable).
struct WindowSpecs {
    dftracer::utils::dstd::Deque<dftracer::utils::dstd::String> names;
    dftracer::utils::dstd::Vector<dftu_window_spec> specs;
};

/// The sort directions (or null positions) of a multi-key sort: one bool or a
/// sequence of bool,
/// never a truthy-coerced list. Appends to @p out; false with a Python error
/// set.
inline bool descending_from_obj(
    PyObject* obj, dftracer::utils::dstd::Vector<bool>& out,
    const char* what = "descending must be a bool or a sequence of bool") {
    if (!obj) {
        out.push_back(false);
        return true;
    }
    if (PyBool_Check(obj) || PyLong_Check(obj)) {
        out.push_back(PyObject_IsTrue(obj) != 0);
        return true;
    }
    return core::parse_seq<bool>(
        obj, what, out,
        [](PyObject* item, dftracer::utils::dstd::Vector<bool>& o) {
            const int truth = PyObject_IsTrue(item);
            if (truth < 0) return false;
            o.push_back(truth != 0);
            return true;
        });
}

inline bool window_func_from_str(const char* name, dftu_window_func* out) {
    static const NamedValue<dftu_window_func> TABLE[] = {
        {"row_number", DFTU_WINDOW_ROW_NUMBER},
        {"rank", DFTU_WINDOW_RANK},
        {"dense_rank", DFTU_WINDOW_DENSE_RANK},
        {"lag", DFTU_WINDOW_LAG},
        {"lead", DFTU_WINDOW_LEAD},
        {"running_sum", DFTU_WINDOW_RUNNING_SUM},
        {"running_min", DFTU_WINDOW_RUNNING_MIN},
        {"running_max", DFTU_WINDOW_RUNNING_MAX},
        {"running_count", DFTU_WINDOW_RUNNING_COUNT},
        {"delta", DFTU_WINDOW_DELTA},
        {"rate", DFTU_WINDOW_RATE},
        {"sessionize", DFTU_WINDOW_SESSIONIZE},
        {"frame_sum", DFTU_WINDOW_FRAME_SUM},
        {"frame_min", DFTU_WINDOW_FRAME_MIN},
        {"frame_max", DFTU_WINDOW_FRAME_MAX},
        {"frame_count", DFTU_WINDOW_FRAME_COUNT},
        {"frame_mean", DFTU_WINDOW_FRAME_MEAN},
        {"frame_var", DFTU_WINDOW_FRAME_VAR},
        {"frame_std", DFTU_WINDOW_FRAME_STD},
        {"frame_quantile", DFTU_WINDOW_FRAME_QUANTILE},
        {"frame_count_distinct", DFTU_WINDOW_FRAME_COUNT_DISTINCT},
        {"frame_arg_max", DFTU_WINDOW_FRAME_ARG_MAX},
        {"frame_arg_min", DFTU_WINDOW_FRAME_ARG_MIN},
        {"frame_collect", DFTU_WINDOW_FRAME_COLLECT},
        {"ntile", DFTU_WINDOW_NTILE},
        {"first_value", DFTU_WINDOW_FIRST_VALUE},
        {"last_value", DFTU_WINDOW_LAST_VALUE},
        {"nth_value", DFTU_WINDOW_NTH_VALUE},
        {"fill_forward", DFTU_WINDOW_FILL_FORWARD},
        {"running_prod", DFTU_WINDOW_RUNNING_PROD}};
    if (find_named(TABLE, name, out)) return true;
    PyErr_Format(PyExc_ValueError, "window: unknown function '%s'", name);
    return false;
}

/// Parse the sequence of 12-tuples the Python wrapper normalizes a window()
/// call into: (func, value_col|None, offset, name, time_col|None, threshold,
/// counter, frame_preceding, frame_following, end_col|None, span, range_frame).
/// Returns false with a Python error set.
inline bool parse_window_specs(PyObject* seq, WindowSpecs& out) {
    // A name the spec holds, or nullptr for None; false on a Python error.
    auto name_of = [&](PyObject* o, const char*& to) {
        to = nullptr;
        if (o == Py_None) return true;
        const char* c = as_utf8(o);
        if (!c) return false;
        to = out.names.emplace_back(c).c_str();
        return true;
    };
    auto parse_one = [&](PyObject* t,
                         dftracer::utils::dstd::Vector<dftu_window_spec>&) {
        if (!PyTuple_Check(t)) {
            PyErr_SetString(PyExc_TypeError,
                            "window: each spec must be a 12-tuple");
            return false;
        }
        const char* func = nullptr;
        PyObject* value_obj = nullptr;
        Py_ssize_t offset = 0;
        const char* name = nullptr;
        PyObject* time_obj = nullptr;
        double threshold = 0.0;
        int counter = 0;
        Py_ssize_t frame_pre = 0;
        Py_ssize_t frame_post = 0;
        PyObject* end_obj = nullptr;
        double span = 0.0;
        int range_frame = 0;
        dftu_window_spec s{};
        const char* time = nullptr;
        const char* end = nullptr;
        if (!PyArg_ParseTuple(t, "sOnsOdpnnOdp", &func, &value_obj, &offset,
                              &name, &time_obj, &threshold, &counter,
                              &frame_pre, &frame_post, &end_obj, &span,
                              &range_frame) ||
            !window_func_from_str(func, &s.func) ||
            !name_of(value_obj, s.value) || !name_of(time_obj, time) ||
            !name_of(end_obj, end)) {
            return false;
        }
        s.out = out.names.emplace_back(name).c_str();
        switch (s.func) {
            case DFTU_WINDOW_FRAME_SUM:
            case DFTU_WINDOW_FRAME_MIN:
            case DFTU_WINDOW_FRAME_MAX:
            case DFTU_WINDOW_FRAME_COUNT:
            case DFTU_WINDOW_FRAME_MEAN:
            case DFTU_WINDOW_FRAME_VAR:
            case DFTU_WINDOW_FRAME_STD:
            case DFTU_WINDOW_FRAME_QUANTILE:
            case DFTU_WINDOW_FRAME_COUNT_DISTINCT:
            case DFTU_WINDOW_FRAME_ARG_MAX:
            case DFTU_WINDOW_FRAME_ARG_MIN:
            case DFTU_WINDOW_FRAME_COLLECT:
                s.param.frame = {static_cast<std::int64_t>(offset),
                                 static_cast<std::int64_t>(frame_pre),
                                 static_cast<std::int64_t>(frame_post),
                                 range_frame ? DFTU_WINDOW_FRAME_RANGE
                                             : DFTU_WINDOW_FRAME_ROWS,
                                 threshold,
                                 end};
                break;
            case DFTU_WINDOW_RATE:
                s.param.rate.time = time;
                s.param.rate.counter = counter;
                break;
            case DFTU_WINDOW_SESSIONIZE:
                s.param.session = {time, end, threshold, span};
                break;
            default:
                s.param.offset = static_cast<std::int64_t>(offset);
                break;
        }
        out.specs.push_back(s);
        return true;
    };
    return core::parse_seq<dftu_window_spec>(
        seq, "window: specs must be a sequence", out.specs, parse_one);
}

inline bool gap_fill_mode_from_str(const char* mode, dftu_gap_fill_mode* out) {
    static const NamedValue<dftu_gap_fill_mode> TABLE[] = {
        {"none", DFTU_GAP_FILL_NONE},
        {"locf", DFTU_GAP_FILL_LOCF},
        {"linear", DFTU_GAP_FILL_LINEAR}};
    if (find_named(TABLE, mode, out)) return true;
    PyErr_Format(PyExc_ValueError, "gap_fill: unknown mode '%s'", mode);
    return false;
}

inline bool asof_direction_from_str(const char* direction,
                                    dftu_asof_direction* out) {
    static const NamedValue<dftu_asof_direction> TABLE[] = {
        {"backward", DFTU_ASOF_BACKWARD},
        {"forward", DFTU_ASOF_FORWARD},
        {"nearest", DFTU_ASOF_NEAREST}};
    if (find_named(TABLE, direction, out)) return true;
    PyErr_Format(PyExc_ValueError, "asof: unknown direction '%s'", direction);
    return false;
}

inline bool groupwise_op_from_str(const char* name, dftu_groupwise_op* out) {
    static const NamedValue<dftu_groupwise_op> TABLE[] = {
        {"cumsum", DFTU_GROUPWISE_CUMSUM},
        {"cummax", DFTU_GROUPWISE_CUMMAX},
        {"cummin", DFTU_GROUPWISE_CUMMIN},
        {"cumcount", DFTU_GROUPWISE_CUMCOUNT},
        {"shift", DFTU_GROUPWISE_SHIFT},
        {"diff", DFTU_GROUPWISE_DIFF},
        {"pct_change", DFTU_GROUPWISE_PCT_CHANGE},
        {"rank", DFTU_GROUPWISE_RANK},
        {"ngroup", DFTU_GROUPWISE_NGROUP},
        {"head", DFTU_GROUPWISE_HEAD},
        {"tail", DFTU_GROUPWISE_TAIL},
        {"nth", DFTU_GROUPWISE_NTH},
        {"ffill", DFTU_GROUPWISE_FFILL},
        {"bfill", DFTU_GROUPWISE_BFILL},
        {"rolling_sum", DFTU_GROUPWISE_ROLLING_SUM},
        {"rolling_mean", DFTU_GROUPWISE_ROLLING_MEAN},
        {"rolling_min", DFTU_GROUPWISE_ROLLING_MIN},
        {"rolling_max", DFTU_GROUPWISE_ROLLING_MAX},
        {"cumprod", DFTU_GROUPWISE_CUMPROD},
    };
    if (find_named(TABLE, name, out)) return true;
    PyErr_Format(PyExc_ValueError, "group_by: unknown transform '%s'", name);
    return false;
}

// The pandas rank methods; `first` is the engine's ordinal rank.
inline bool rank_method_from_str(const char* name, dftu_rank_method* out) {
    static const NamedValue<dftu_rank_method> TABLE[] = {
        {"average", DFTU_RANK_AVERAGE}, {"min", DFTU_RANK_MIN},
        {"dense", DFTU_RANK_DENSE},     {"first", DFTU_RANK_ORDINAL},
        {"ordinal", DFTU_RANK_ORDINAL}, {"max", DFTU_RANK_MAX}};
    if (find_named(TABLE, name, out)) return true;
    PyErr_SetString(PyExc_ValueError,
                    "rank: method must be average, min, max, dense or first");
    return false;
}

// group_transform(keys, kind, n=0, method="average", ascending=True,
// nan_missing=True): the shared argument parse of the DataFrame and LazyFrame
// bindings.
struct GroupwiseArgs {
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> keys;
    dftu_groupwise_op kind = DFTU_GROUPWISE_CUMSUM;
    std::int64_t n = 0;
    dftu_rank_method method = DFTU_RANK_AVERAGE;
    int ascending = 1;
    int nan_missing = 1;

    dataframe::NanRule nan() const {
        return nan_missing ? dataframe::NanRule::Missing
                           : dataframe::NanRule::Value;
    }
};

template <class Names>
bool parse_groupwise_args(PyObject* args, PyObject* kwds, Names names_from_obj,
                          GroupwiseArgs& out) {
    PyObject* keys_obj = nullptr;
    const char* kind = nullptr;
    const char* method = "average";
    long long n = 0;
    int ascending = 1;
    int nan_missing = 1;
    if (!core::parse_kw<"Os|Lspp">(
            args, kwds,
            {"keys", "kind", "n", "method", "ascending", "nan_missing"},
            &keys_obj, &kind, &n, &method, &ascending, &nan_missing))
        return false;
    if (!names_from_obj(keys_obj, out.keys)) return false;
    if (!groupwise_op_from_str(kind, &out.kind)) return false;
    if (!rank_method_from_str(method, &out.method)) return false;
    out.n = static_cast<std::int64_t>(n);
    out.ascending = ascending;
    out.nan_missing = nan_missing;
    return true;
}

}  // namespace dftracer::utils::python::frame

#endif  // DFTRACER_UTILS_PYTHON_FRAME_FRAME_OP_HELPERS_H
