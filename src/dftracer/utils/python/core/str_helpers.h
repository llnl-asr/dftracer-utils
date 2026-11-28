// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_CORE_STR_HELPERS_H
#define DFTRACER_UTILS_PYTHON_CORE_STR_HELPERS_H

#include <Python.h>

#include <cstddef>
#include <cstring>

// Single-string plumbing shared across the CPython bindings. List<->vector
// conversion lives in list_helpers.h (parse_str_list / str_list_from).

// Borrowed UTF-8 bytes of a str object, valid while `obj` lives. NULL with the
// Python error set if `obj` is null or not a str.
inline const char *as_utf8(PyObject *obj) {
    return obj ? PyUnicode_AsUTF8(obj) : nullptr;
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
