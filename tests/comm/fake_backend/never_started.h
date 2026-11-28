// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_COMM_FAKE_BACKEND_NEVER_STARTED_H
#define DFTRACER_UTILS_TESTS_COMM_FAKE_BACKEND_NEVER_STARTED_H

#include <dftracer/utils/comm/backend/loader.h>

namespace dftu_comm_test {

inline dftracer::utils::dstd::Result<dftracer::utils::comm::Providers>
never_started(const dftracer::utils::comm::StartOptions&) {
    return dftracer::utils::dstd::Unexpected(dftracer::utils::dstd::Error(
        dftracer::utils::dstd::Condition::Internal, "the fake never starts"));
}

}  // namespace dftu_comm_test

#endif  // DFTRACER_UTILS_TESTS_COMM_FAKE_BACKEND_NEVER_STARTED_H
