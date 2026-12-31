// SPDX-License-Identifier: MIT
#include <dftracer/utils/python/core/descriptor.h>
#include <unistd.h>

namespace dftracer::utils::python::core {

dstd::Expected<int, dstd::Error> to_descriptor(dstd::File &file) {
    return file.release();
}

void close_descriptor(int descriptor) noexcept { (void)::close(descriptor); }

dstd::NativeHandle handle_of(int descriptor) noexcept { return descriptor; }

}  // namespace dftracer::utils::python::core
