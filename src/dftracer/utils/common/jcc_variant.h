// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_JCC_VARIANT_H
#define DFTRACER_UTILS_COMMON_JCC_VARIANT_H

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/cpu_features.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/string.h>

namespace dftracer::utils::common {

/// The build of a padded kernel that @p request takes on a CPU that has the
/// erratum when @p cpu_affected: `*jcc()` when it takes the padded build and
/// this build has one (`jcc()` is not null), else `plain()`. A request for jcc
/// that this build cannot give logs a warning that names @p what.
template <class T>
const T& resolve_jcc_variant(JccKernels request, bool cpu_affected,
                             const T& (*plain)(), const T* (*jcc)(),
                             dstd::StringView what) {
    if (!prefers_jcc_kernels(request, cpu_affected)) return plain();
    if (const T* padded = jcc()) return *padded;
    if (request == JccKernels::Jcc)
        DFTRACER_UTILS_LOG_WARN(
            "{}=jcc, but this build has no jcc {}; using plain",
            constants::jcc_kernel_settings::KERNELS_ENV, what);
    return plain();
}

/// The build that @p kind names; null for Auto, and for Jcc when this build has
/// no padded one.
template <class T>
const T* jcc_variant(JccKernels kind, const T& (*plain)(), const T* (*jcc)()) {
    switch (kind) {
        case JccKernels::Plain:
            return &plain();
        case JccKernels::Jcc:
            return jcc();
        case JccKernels::Auto:
            break;
    }
    return nullptr;
}

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_JCC_VARIANT_H
