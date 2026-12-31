// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_VERIFY_H
#define DFTRACER_UTILS_ARTIFACT_VERIFY_H

#include <dftracer/utils/artifact/artifact.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>

namespace dftracer::utils::artifact::detail {

/// @ref verify as a task. A stop of the task ends it with Cancelled.
coro::CoroTask<dstd::Result<Report>> verify_task(dstd::Path path);

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_VERIFY_H
