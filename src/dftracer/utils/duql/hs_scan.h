// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DUQL_HS_SCAN_H
#define DFTRACER_UTILS_DUQL_HS_SCAN_H

#include <dftracer/utils/common/config.h>

#ifdef DFTRACER_UTILS_ENABLE_VECTORSCAN
#include <dftracer/utils/dstd/string.h>
#include <hs.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::duql {

/// A number for a new database that no other one of the process has.
inline std::uint64_t next_hs_id() {
    static std::atomic<std::uint64_t> last{0};
    return last.fetch_add(1, std::memory_order_relaxed) + 1;
}

/// Scans `s`, at most UINT32_MAX bytes, with the database `db` of number `id`.
///
/// hs_scan() crashes on a scratch that was sized for other databases only: its
/// own check misses most of the sizes. hs_alloc_scratch() allocates on every
/// call, so each thread notes the databases that its scratch already fits.
inline hs_error_t hs_scan_sized(const hs_database_t* db, std::uint64_t id,
                                dstd::StringView s, match_event_handler fn,
                                void* ctx) {
    struct Scratch {
        hs_scratch_t* scratch = nullptr;
        std::array<std::uint64_t, 64> fits{};
        ~Scratch() { hs_free_scratch(scratch); }
    };
    thread_local Scratch t;
    std::uint64_t& slot = t.fits[id % t.fits.size()];
    if (slot != id) [[unlikely]] {
        const hs_error_t rc = hs_alloc_scratch(db, &t.scratch);
        if (rc != HS_SUCCESS) {
            t.fits.fill(0);
            return rc;
        }
        slot = id;
    }
    return hs_scan(db, s.empty() ? "" : s.data(),
                   static_cast<unsigned>(s.size()), 0, t.scratch, fn, ctx);
}

}  // namespace dftracer::utils::duql
#endif

#endif
