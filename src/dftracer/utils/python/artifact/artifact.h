// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_ARTIFACT_ARTIFACT_H
#define DFTRACER_UTILS_PYTHON_ARTIFACT_ARTIFACT_H

#include <Python.h>

namespace dftracer::utils::python::artifact {

int init_artifact(PyObject *m);

}  // namespace dftracer::utils::python::artifact

#endif  // DFTRACER_UTILS_PYTHON_ARTIFACT_ARTIFACT_H
