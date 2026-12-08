// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_CORE_STR_HELPERS_H
#define DFTRACER_UTILS_PYTHON_CORE_STR_HELPERS_H

#include <Python.h>

#include <cstddef>
#include <cstring>

// Single-string plumbing shared across the CPython bindings. List<->vector
// conversion lives in list_helpers.h (parse_str_list / str_list_from).

// The UTF-8 bytes and length of the str `obj`, as a name: NULL with a
// ValueError set when it holds a NUL, which a C string would end at.
inline const char *utf8_name(PyObject *obj, Py_ssize_t *len) {
    const char *s = PyUnicode_AsUTF8AndSize(obj, len);
    if (s && std::memchr(s, 0, static_cast<std::size_t>(*len))) {
        PyErr_SetString(PyExc_ValueError, "embedded null character");
        return nullptr;
    }
    return s;
}

// Borrowed UTF-8 bytes of a str object, valid while `obj` lives. NULL with the
// Python error set if `obj` is null, not a str or holds a NUL.
inline const char *as_utf8(PyObject *obj) {
    Py_ssize_t len = 0;
    return obj ? utf8_name(obj, &len) : nullptr;
}

// A name a user types and the value it stands for.
template <class E>
struct NamedValue {
    const char *name;
    E value;
};

// The value of the row of `table` named `name`, written to `*out`. False when
// no row has that name, with no Python error set.
template <class E, std::size_t N>
inline bool find_named(const NamedValue<E> (&table)[N], const char *name,
                       E *out) {
    for (const NamedValue<E> &row : table) {
        if (std::strcmp(row.name, name) == 0) {
            *out = row.value;
            return true;
        }
    }
    return false;
}

#endif  // DFTRACER_UTILS_PYTHON_CORE_STR_HELPERS_H
