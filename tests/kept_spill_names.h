// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_KEPT_SPILL_NAMES_H
#define DFTRACER_UTILS_TESTS_KEPT_SPILL_NAMES_H

#include <dftracer/utils/common/spill_dir_internal.h>

namespace dftu_utils_test {

/// While one lives, a new run file has a name in its folder on Windows too, so
/// that a test can count and damage the files.
struct KeptSpillNames {
#if DFTRACER_UTILS_TEST_PROBES
    KeptSpillNames() {
        dftracer::utils::common::detail::g_keep_spill_names.store(true);
    }
    ~KeptSpillNames() {
        dftracer::utils::common::detail::g_keep_spill_names.store(false);
    }
    KeptSpillNames(const KeptSpillNames&) = delete;
    KeptSpillNames& operator=(const KeptSpillNames&) = delete;
#endif
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_KEPT_SPILL_NAMES_H
