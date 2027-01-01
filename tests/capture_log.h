// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_CAPTURE_LOG_H
#define DFTRACER_UTILS_TESTS_CAPTURE_LOG_H

#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>

#include <cstddef>
#include <cstdio>
#include <cstdlib>

namespace dftu_utils_test {

// Run fn() with the logger writing to an in-memory sink and return everything
// it emitted. Ambient logging env vars are cleared first so cfg alone drives
// behavior; a safe stderr sink is restored before the memory stream is closed.
template <typename F>
dftracer::utils::dstd::String capture_log(
    dftracer::utils::common::logger::Config cfg, F&& fn) {
    ::unsetenv("DFTRACER_UTILS_LOG_LEVEL");
    ::unsetenv("DFTRACER_UTILS_LOG_COLOR");
    ::unsetenv("DFTRACER_UTILS_LOG_FILE");
    ::unsetenv("NO_COLOR");
    ::unsetenv("FORCE_COLOR");
    ::unsetenv("CLICOLOR_FORCE");

    char* buf = nullptr;
    std::size_t size = 0;
    std::FILE* fp = ::open_memstream(&buf, &size);
    REQUIRE(fp != nullptr);

    cfg.sink = fp;
    dftracer::utils::common::logger::init(cfg);
    fn();
    std::fflush(fp);
    dftracer::utils::dstd::String out(buf, size);

    dftracer::utils::common::logger::init(
        dftracer::utils::common::logger::
            Config{});  // restore stderr sink before closing the stream
    std::fclose(fp);
    std::free(buf);
    return out;
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_CAPTURE_LOG_H
