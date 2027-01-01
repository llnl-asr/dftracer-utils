// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_NESTED_CALLS_H
#define DFTRACER_UTILS_TESTS_NESTED_CALLS_H

#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>

namespace dftu_utils_test {

// A trace of one thread with `depth` calls, each inside the one before it. The
// innermost takes 2 us and each other one 2 us more than the call inside it.
inline dftracer::utils::dstd::String nested_calls(int depth) {
    dftracer::utils::dstd::String out = "[\n";
    for (int i = 0; i < depth; ++i)
        dftracer::utils::dstd::fmt_append<
            R"({"id":{},"name":"call","cat":"APP","pid":1,"tid":1,"ts":{},"dur":{},"ph":1,"args":{{}}})"
            "\n">(out, i, 1000 + i, 2 * (depth - i));
    return out;
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_NESTED_CALLS_H
