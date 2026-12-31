// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_THREAD_PROBE_H
#define DFTRACER_UTILS_DSTD_THREAD_PROBE_H

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
namespace dftracer::utils::dstd::detail {

/// After the next `skip` thread creations, `count` fail with EAGAIN, as they do
/// at the RLIMIT_NPROC or cgroup pids.max limit. A count of zero turns it off.
void fail_thread_creates(int count, int skip = 0) noexcept;

}  // namespace dftracer::utils::dstd::detail
#endif

#endif  // DFTRACER_UTILS_DSTD_THREAD_PROBE_H
