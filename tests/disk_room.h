// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DISK_ROOM_H
#define DFTRACER_UTILS_TESTS_DISK_ROOM_H

#include <dftracer/utils/dstd/file_probe.h>

#include <cstdint>

namespace dftu_utils_test {

// The writes of this guard's life take `bytes` in all.
struct DiskRoom {
    explicit DiskRoom(std::int64_t bytes) {
        dftracer::utils::dstd::detail::set_disk_room(bytes);
    }
    ~DiskRoom() { dftracer::utils::dstd::detail::set_disk_room(-1); }
    DiskRoom(const DiskRoom&) = delete;
    DiskRoom& operator=(const DiskRoom&) = delete;
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_DISK_ROOM_H
