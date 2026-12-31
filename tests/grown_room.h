// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_GROWN_ROOM_H
#define DFTRACER_UTILS_TESTS_GROWN_ROOM_H

#include <dftracer/utils/dstd/compiler.h>

#include <algorithm>
#include <cstdint>

namespace dftu_utils_test {

// The vectors of MSVC grow by a half.
inline constexpr bool VECTORS_DOUBLE = DFTRACER_UTILS_NEXT_CAPACITY(2) == 4;

// The capacity of a vector that got `count` values one by one. That many values
// fill it.
constexpr std::int64_t grown_room(std::int64_t count) {
    std::int64_t room = 1;
    while (room < count)
        room = std::max(room + 1, DFTRACER_UTILS_NEXT_CAPACITY(room));
    return room;
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_GROWN_ROOM_H
