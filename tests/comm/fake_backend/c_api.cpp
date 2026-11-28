// SPDX-License-Identifier: MIT
// A backend library built for another comm: its stamp is not the stamp of the
// comm that loads it, so the loader must refuse it.
#include <comm/fake_backend/never_started.h>
#include <dftracer/utils/comm/backend/loader.h>
#include <dftracer/utils/common/versions.h>

extern "C" const dftracer::utils::comm::backend::BackendEntry*
dftu_comm_mpi_entry() {
    static const dftracer::utils::comm::backend::BackendEntry entry{
        DFTRACER_UTILS_API_VERSION_STRING, "a-stamp-of-another-build",
        &dftu_comm_test::never_started};
    return &entry;
}
