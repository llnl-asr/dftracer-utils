// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_JCC_VARIANT_H
#define DFTRACER_UTILS_COMMON_JCC_VARIANT_H

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/cpu_features.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/string.h>

namespace dftracer::utils::common {

/// The plain build of a kernel, the padded one and the name that a warning
/// gives it. Both callbacks must be set; `jcc` returns null when this build has
/// no padded kernel.
template <class T>
struct JccBuilds {
    const T& (*plain)();
    const T* (*jcc)();
    dstd::StringView what;
};

/// The build of a padded kernel that @p request takes on a CPU that has the
/// erratum when @p cpu_affected: the padded build when it takes it and this
/// build has one, else the plain one. A request for jcc that this build cannot
/// give logs a warning that names the kernel.
template <class T>
const T& resolve_jcc_variant(JccKernels request, bool cpu_affected,
                             const JccBuilds<T>& builds) {
    if (!prefers_jcc_kernels(request, cpu_affected)) return builds.plain();
    if (const T* padded = builds.jcc()) return *padded;
    if (request == JccKernels::Jcc)
        DFTRACER_UTILS_LOG_WARN(
            "{}=jcc, but this build has no jcc {}; using plain",
            constants::jcc_kernel_settings::KERNELS_ENV, builds.what);
    return builds.plain();
}

/// @ref resolve_jcc_variant for this process's request and CPU. A selector
/// keeps the result in its own function-local static and calls this once.
template <class T>
const T& resolve_process_jcc_variant(const JccBuilds<T>& builds) {
    return resolve_jcc_variant(jcc_kernels_request(), cpu_has_jcc_erratum(),
                               builds);
}

/// The build that @p kind names; null for Auto, and for Jcc when this build has
/// no padded one.
template <class T>
const T* jcc_variant(JccKernels kind, const JccBuilds<T>& builds) {
    switch (kind) {
        case JccKernels::Plain:
            return &builds.plain();
        case JccKernels::Jcc:
            return builds.jcc();
        case JccKernels::Auto:
            break;
    }
    return nullptr;
}

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_JCC_VARIANT_H
