// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_COMM_MPI_MPI_SUPPORT_H
#define DFTRACER_UTILS_TESTS_COMM_MPI_MPI_SUPPORT_H

// Helpers of the tests that run as one process of an mpirun job, so each test
// case has one rank here and the other ranks in the other processes.

#include <comm/support.h>
#include <dftracer/utils/comm/group.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>

#include <cstdint>
#include <utility>

namespace dftu_comm_test {

/// The communicator of the backend library, loaded at run time as a tool loads
/// it.
inline dftracer::utils::comm::Communicator start_mpi() {
    auto started = dftracer::utils::comm::Communicator::start(
        dftracer::utils::comm::BackendKind::Mpi);
    REQUIRE_MESSAGE(started.has_value(),
                    doctest::String(started.error().c_str()));
    return std::move(*started);
}

/// Runs the one rank of this process, and gives the error it ended with.
template <class Body>
Optional<Error> run_here(dftracer::utils::Runtime& rt, Body body) {
    auto errors = run_ranks(rt, 1, [&body](std::uint32_t) { return body(); });
    return errors[0];
}

/// Runs @p body on the world group of this process, on a runtime of two
/// threads, and checks that it ends with no error.
template <class Body>
void run_in_world(dftracer::utils::comm::Communicator& communicator,
                  Body body) {
    dftracer::utils::Runtime rt(2);
    auto error = run_here(rt, [&communicator, &body]() {
        return body(communicator.world(communicator.rank()));
    });
    if (error) FAIL_CHECK(doctest::String(error->c_str()));
}

}  // namespace dftu_comm_test

#endif  // DFTRACER_UTILS_TESTS_COMM_MPI_MPI_SUPPORT_H
