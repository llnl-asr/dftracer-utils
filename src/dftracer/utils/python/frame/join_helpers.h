// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_FRAME_JOIN_HELPERS_H
#define DFTRACER_UTILS_PYTHON_FRAME_JOIN_HELPERS_H

#include <Python.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/python/core/seq_helpers.h>
#include <dftracer/utils/python/core/str_helpers.h>

#include <cstring>

namespace dftracer::utils::python::frame {

/// Parse a join `how` name. "outer" (pandas) and "full" (polars) both mean
/// JoinHow::Outer. Returns false with a Python ValueError set on any other
/// name.
inline bool join_how_from_str(const char* how, dataframe::JoinHow& out) {
    using dataframe::JoinHow;
    static const NamedValue<JoinHow> TABLE[] = {
        {"inner", JoinHow::Inner},   {"left", JoinHow::Left},
        {"right", JoinHow::Right},   {"outer", JoinHow::Outer},
        {"full", JoinHow::Outer},    {"semi", JoinHow::Semi},
        {"anti", JoinHow::Anti},     {"cross", JoinHow::Cross},
        {"lookup", JoinHow::Lookup}, {"nest", JoinHow::Nest}};
    if (find_named(TABLE, how, &out)) return true;
    PyErr_Format(PyExc_ValueError,
                 "join() how must be "
                 "inner|left|right|outer|full|semi|anti|cross|lookup|nest, "
                 "got '%s'",
                 how);
    return false;
}

/// The join(on=, left_on=, right_on=) keys resolved to one pair of lists: `on`
/// (a str or sequence) names both sides, else `left_on` / `right_on` (each a
/// str or sequence) name each side. A cross join takes none. Returns false
/// with a Python error set when the combination is invalid.
inline bool join_keys_from_objs(
    PyObject* on, PyObject* left_on, PyObject* right_on, dataframe::JoinHow how,
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String>& l,
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String>& r) {
    auto is_set = [](PyObject* o) { return o && o != Py_None; };
    if (how == dataframe::JoinHow::Cross) {
        if (is_set(on) || is_set(left_on) || is_set(right_on)) {
            PyErr_SetString(PyExc_ValueError,
                            "join(): a cross join takes no key columns");
            return false;
        }
        return true;
    }
    if (is_set(on)) {
        if (is_set(left_on) || is_set(right_on)) {
            PyErr_SetString(PyExc_ValueError,
                            "join(): pass either on= or left_on=/right_on=, "
                            "not both");
            return false;
        }
        if (!core::parse_str_or_seq(on, "on must be a str or a sequence of str",
                                    l))
            return false;
        r = l;
    } else {
        if (!is_set(left_on) || !is_set(right_on)) {
            PyErr_SetString(PyExc_ValueError,
                            "join(): pass on= or both left_on= and right_on=");
            return false;
        }
        if (!core::parse_str_or_seq(
                left_on, "left_on must be a str or a sequence of str", l) ||
            !core::parse_str_or_seq(
                right_on, "right_on must be a str or a sequence of str", r))
            return false;
    }
    if (l.empty()) {
        PyErr_SetString(PyExc_ValueError,
                        "join(): 'on' must name at least one key column");
        return false;
    }
    if (l.size() != r.size()) {
        PyErr_SetString(PyExc_ValueError,
                        "join(): left_on and right_on differ in length");
        return false;
    }
    return true;
}

}  // namespace dftracer::utils::python::frame

#endif  // DFTRACER_UTILS_PYTHON_FRAME_JOIN_HELPERS_H
