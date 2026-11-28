// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMM_MPI_DETACHER_H
#define DFTRACER_UTILS_COMM_MPI_DETACHER_H

#include <dftracer/utils/dstd/memory.h>

#include <utility>

namespace dftracer::utils::comm::mpi {

/// Stops a provider from taking work when its last handle goes. The state lives
/// on while queued jobs hold it.
template <typename State>
struct Detacher {
    explicit Detacher(dstd::SharedPtr<State> held) : impl(std::move(held)) {}
    Detacher(const Detacher&) = delete;
    Detacher& operator=(const Detacher&) = delete;
    ~Detacher() { impl->detach(); }
    dstd::SharedPtr<State> impl;
};

}  // namespace dftracer::utils::comm::mpi

#endif  // DFTRACER_UTILS_COMM_MPI_DETACHER_H
