// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/python/core/descriptor.h>
#include <io.h>

namespace dftracer::utils::python::core {

dstd::Expected<int, dstd::Error> to_descriptor(dstd::File &file) {
    const int descriptor = ::_open_osfhandle(file.native_handle(), 0);
    if (descriptor < 0)
        return common::make_error<"no file descriptor is left">(
            common::ErrorCode::Io);
    file.release();
    return descriptor;
}

void close_descriptor(int descriptor) noexcept { (void)::_close(descriptor); }

dstd::NativeHandle handle_of(int descriptor) noexcept {
    return dstd::internal::from_system(
        dstd::internal::descriptor_handle(descriptor));
}

}  // namespace dftracer::utils::python::core
