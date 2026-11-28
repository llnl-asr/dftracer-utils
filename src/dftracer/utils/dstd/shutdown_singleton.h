// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_SHUTDOWN_SINGLETON_H
#define DFTRACER_UTILS_DSTD_SHUTDOWN_SINGLETON_H

#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/singleton.h>

namespace dftracer::utils::dstd {

/// The one T of the process. The first call registers `Clear(T&)` to run at
/// the cache-freeing stage of shutdown, where it takes any lock T needs.
template <class T, void (*Clear)(T&)>
T& singleton_cleared_at_shutdown() {
    T& held = Singleton<T>::get();
    [[maybe_unused]] static const bool hooked = [] {
        add_shutdown_hook(ShutdownStage::FreeCaches,
                          []() noexcept { Clear(Singleton<T>::get()); });
        return true;
    }();
    return held;
}

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_SHUTDOWN_SINGLETON_H
