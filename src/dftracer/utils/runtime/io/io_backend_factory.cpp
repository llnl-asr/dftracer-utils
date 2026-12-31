// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/runtime/io/io_backend_factory.h>

namespace dftracer::utils::runtime::io {

namespace {

struct BackendName {
    dstd::StringView name;
    IoBackendType type;
};

constexpr BackendName BACKEND_NAMES[] = {
    {"auto", IoBackendType::Auto},
    {"io_uring", IoBackendType::IoUring},
    {"epoll", IoBackendType::EpollThreadpool},
    {"kqueue", IoBackendType::KqueueThreadpool},
    {"threadpool", IoBackendType::Threadpool},
    {"io_ring", IoBackendType::IoRing},
    {"iocp", IoBackendType::Iocp},
};

// Auto when the variable is unset, empty or "auto". Otherwise the backend it
// names. One the platform lacks or an unknown name is an error.
dstd::Result<IoBackendType> backend_from_env() {
    auto raw = common::Env::get<dstd::StringView>(
        common::constants::io_settings::BACKEND_ENV);
    if (!raw || raw->empty()) return IoBackendType::Auto;
    for (const BackendName& known : BACKEND_NAMES) {
        if (*raw != known.name) continue;
        if (has_backend(known.type)) return known.type;
        return bad_backend_env(*raw, "is not available here");
    }
    dstd::String here;
    for (const BackendName& known : BACKEND_NAMES)
        if (has_backend(known.type))
            dstd::fmt_append<"{}{}">(here, here.empty() ? "" : ", ",
                                     known.name);
    return bad_backend_env(
        *raw, dstd::fmt<"is not a backend (here there are {})">(here));
}

}  // namespace

dstd::Unexpected<dstd::Error> bad_backend_env(dstd::StringView value,
                                              dstd::StringView why) {
    return common::make_error<"{}: '{}' {}">(
        common::ErrorCode::InvalidArgument,
        common::constants::io_settings::BACKEND_ENV, value, why);
}

dstd::Result<dstd::UniquePtr<IoBackend>> make_io_backend(
    std::size_t pool_size, IoBackendType backend_type, unsigned batch_threshold,
    IoPoolOptions pool_options) {
    bool forced = false;
    if (backend_type == IoBackendType::Auto) {
        auto chosen = backend_from_env();
        if (!chosen) return dstd::Unexpected<dstd::Error>(chosen.error());
        backend_type = *chosen;
        forced = backend_type != IoBackendType::Auto;
    }
    return make_system_backend(backend_type, forced, pool_size, batch_threshold,
                               pool_options);
}

}  // namespace dftracer::utils::runtime::io
