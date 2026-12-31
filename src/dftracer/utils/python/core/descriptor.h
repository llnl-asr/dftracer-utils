// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_CORE_DESCRIPTOR_H
#define DFTRACER_UTILS_PYTHON_CORE_DESCRIPTOR_H

#include <dftracer/utils/dstd/file.h>

namespace dftracer::utils::python::core {

/// Gives @p file to the caller as a descriptor that `os.close` closes. On an
/// error, @p file stays open and owned.
dstd::Expected<int, dstd::Error> to_descriptor(dstd::File &file);

/// Closes a descriptor of @ref to_descriptor that the caller did not get.
void close_descriptor(int descriptor) noexcept;

/// The handle behind a descriptor of Python, which keeps it.
dstd::NativeHandle handle_of(int descriptor) noexcept;

}  // namespace dftracer::utils::python::core

#endif  // DFTRACER_UTILS_PYTHON_CORE_DESCRIPTOR_H
