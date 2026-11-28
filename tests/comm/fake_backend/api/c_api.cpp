// SPDX-License-Identifier: MIT
// A backend library with the stamp of this build and an API version that no
// comm has: the loader must refuse it.
#include <comm/fake_backend/never_started.h>
#include <dftracer/utils/comm/backend/loader.h>

extern "C" const dftracer::utils::comm::backend::BackendEntry*
dftu_comm_mpi_entry() {
    static const dftracer::utils::comm::backend::BackendEntry entry{
        "9.9.9", DFTU_FAKE_STAMP, &dftu_comm_test::never_started};
    return &entry;
}
