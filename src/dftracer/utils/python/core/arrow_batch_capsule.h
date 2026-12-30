// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_CORE_ARROW_BATCH_CAPSULE_H
#define DFTRACER_UTILS_PYTHON_CORE_ARROW_BATCH_CAPSULE_H

#include <Python.h>
#include <dftracer/utils/arrow/batch.h>
#include <dftracer/utils/common/config.h>

typedef struct {
    PyObject_HEAD dftracer::utils::arrow::Batch *result;
} ArrowBatchCapsuleObject;

extern PyTypeObject ArrowBatchCapsuleType;

namespace dftracer::utils::python::core {

int init_arrow_batch_capsule(PyObject *m);

}  // namespace dftracer::utils::python::core

#endif  // DFTRACER_UTILS_PYTHON_CORE_ARROW_BATCH_CAPSULE_H
