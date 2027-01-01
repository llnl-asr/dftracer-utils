// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_COMPILER_H
#define DFTRACER_UTILS_DSTD_COMPILER_H

// What each compiler spells in its own way. Only the preprocessor, so that the
// memory library can include it too.

#if defined(_MSC_VER)
#include <intrin.h>
#endif

#if defined(_MSC_VER) && !defined(__clang__)
#define DFTRACER_UTILS_NOINLINE __declspec(noinline)
/// For a small function on a hot path whose callers the compiler would not
/// inline it into. It goes first in an `inline` function, and after the
/// parameters of a lambda.
#define DFTRACER_UTILS_ALWAYS_INLINE [[msvc::forceinline]]
/// For a function that seldom runs: it stays out of its callers and away from
/// the code that is hot.
#define DFTRACER_UTILS_COLD __declspec(noinline)
/// Goes after a value is taken out of a slot that the next loop writes to,
/// because cl can read the value from that slot again after the write.
#define DFTRACER_UTILS_KEEP_TAKEN_VALUE() _ReadWriteBarrier()
/// Goes before the get_return_object of a coroutine type that destroys its
/// frame. If cl can inline that function, it may keep the frame on the stack of
/// the caller, aligned to 8 bytes, while the coroutine needs 16.
#define DFTRACER_UTILS_FRAME_ON_HEAP __declspec(noinline)
#else
#define DFTRACER_UTILS_NOINLINE __attribute__((noinline))
#define DFTRACER_UTILS_ALWAYS_INLINE __attribute__((always_inline))
#define DFTRACER_UTILS_COLD __attribute__((noinline, cold))
#define DFTRACER_UTILS_KEEP_TAKEN_VALUE() static_cast<void>(0)
#define DFTRACER_UTILS_FRAME_ON_HEAP
#endif

/// A member that takes no room when its type is empty. Both compilers for
/// Windows ignore the standard spelling.
#if defined(_MSC_VER)
#define DFTRACER_UTILS_NO_UNIQUE_ADDRESS [[msvc::no_unique_address]]
#else
#define DFTRACER_UTILS_NO_UNIQUE_ADDRESS [[no_unique_address]]
#endif

/// Where the function that holds this returns to, and an address in its part of
/// the stack.
#if defined(_MSC_VER)
#define DFTRACER_UTILS_RETURN_ADDRESS() _ReturnAddress()
#define DFTRACER_UTILS_FRAME_ADDRESS() _AddressOfReturnAddress()
#else
#define DFTRACER_UTILS_RETURN_ADDRESS() __builtin_return_address(0)
#define DFTRACER_UTILS_FRAME_ADDRESS() __builtin_frame_address(0)
#endif

/// Whether a map, a set, a list or a deque holds a block while it is empty, as
/// in the C++ library of Visual Studio.
#if defined(_MSC_VER)
#define DFTRACER_UTILS_EMPTY_CONTAINERS_ALLOCATE 1
#else
#define DFTRACER_UTILS_EMPTY_CONTAINERS_ALLOCATE 0
#endif

/// The capacity that a full vector of @p capacity takes next, if that is
/// enough: half as much more in the C++ library of Visual Studio, else twice as
/// much.
#if defined(_MSC_VER)
#define DFTRACER_UTILS_NEXT_CAPACITY(capacity) ((capacity) + (capacity) / 2)
#else
#define DFTRACER_UTILS_NEXT_CAPACITY(capacity) ((capacity) * 2)
#endif

#endif  // DFTRACER_UTILS_DSTD_COMPILER_H
