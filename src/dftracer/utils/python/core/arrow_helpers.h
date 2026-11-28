// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_CORE_ARROW_HELPERS_H
#define DFTRACER_UTILS_PYTHON_CORE_ARROW_HELPERS_H

#include <Python.h>
#include <dftracer/utils/arrow/batch.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/result.h>

namespace dftracer::utils::python::core {

using dftracer::utils::arrow::Batch;

/// Wrap a Batch in an ArrowBatchCapsuleObject.
/// Returns a new reference, or NULL on error.
PyObject *wrap_arrow_result(Batch result);

template <class T>
inline constexpr const char *ARROW_CAPSULE_NAME = nullptr;
template <>
inline constexpr const char *ARROW_CAPSULE_NAME<ArrowSchema> = "arrow_schema";
template <>
inline constexpr const char *ARROW_CAPSULE_NAME<ArrowArray> = "arrow_array";
template <>
inline constexpr const char *ARROW_CAPSULE_NAME<ArrowArrayStream> =
    "arrow_array_stream";

/// The destructor of a capsule named ARROW_CAPSULE_NAME<T>: releases the
/// struct, then frees it.
template <class T>
void release_arrow_capsule(PyObject *capsule) {
    T *object =
        static_cast<T *>(PyCapsule_GetPointer(capsule, ARROW_CAPSULE_NAME<T>));
    if (object == nullptr) return;
    if (object->release != nullptr) object->release(object);
    dstd::UniquePtr<T>(object).reset();
}

/// Sets NotImplementedError and returns false when @p requested_schema, the
/// argument of an __arrow_c_stream__ call, is given and not None.
bool no_requested_schema(PyObject *requested_schema);

/// Hands @p stream to a new "arrow_array_stream" capsule, whose destructor
/// releases and frees it. On failure the stream is released and freed too.
/// Returns a new reference, or NULL on error.
PyObject *stream_capsule(dstd::UniquePtr<ArrowArrayStream> stream);

/// Calls obj.__arrow_c_stream__() and takes the stream out of its capsule, so
/// the capsule releases nothing. Returns null with the Python error set on
/// failure.
dstd::UniquePtr<ArrowArrayStream> take_arrow_stream(PyObject *obj);

/// The (schema, array) capsule pair of an __arrow_c_array__ call for @p batch,
/// which takes the Batch. A failed @p batch sets the Python error.
/// Returns a new reference, or NULL on error.
PyObject *array_capsules(dstd::Result<Batch> batch);

}  // namespace dftracer::utils::python::core

#endif  // DFTRACER_UTILS_PYTHON_CORE_ARROW_HELPERS_H
