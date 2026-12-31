// SPDX-License-Identifier: MIT
#include <dftracer/utils/runtime/io/io_backend_factory.h>
#include <dftracer/utils/runtime/io/windows_backend.h>

namespace dftracer::utils::runtime::io {

bool has_backend(IoBackendType type) noexcept {
    return type == IoBackendType::Auto || type == IoBackendType::IoRing ||
           type == IoBackendType::Iocp;
}

dstd::Result<dstd::UniquePtr<IoBackend>> make_system_backend(
    IoBackendType backend_type, bool /*forced*/, std::size_t pool_size,
    unsigned batch_threshold, IoPoolOptions pool_options) {
    return make_windows_backend(backend_type, WorkerRings::is_available(),
                                pool_size, batch_threshold, pool_options);
}

}  // namespace dftracer::utils::runtime::io
