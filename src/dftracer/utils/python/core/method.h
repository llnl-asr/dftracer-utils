// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_CORE_METHOD_H
#define DFTRACER_UTILS_PYTHON_CORE_METHOD_H

#include <Python.h>

// Cast a typed C-API callback to the generic PyCFunction slot in PyMethodDef,
// routing through void(*)() so -Wcast-function-type stays quiet. Replaces the
// private CPython _PyCFunction_CAST, which is not defined on every toolchain.
#define DFTRACER_UTILS_PYCFUNCTION(...) \
    (reinterpret_cast<PyCFunction>(reinterpret_cast<void (*)()>(__VA_ARGS__)))

#define DFTRACER_UTILS_PY_OP_METHOD(NAME, KERNEL, KIND) \
    PyObject* NAME(PyObject* self, PyObject* other) {   \
        return KERNEL(self, other, KIND);               \
    }

#endif  // DFTRACER_UTILS_PYTHON_CORE_METHOD_H
