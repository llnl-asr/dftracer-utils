// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_CAPTURE_LOG_H
#define DFTRACER_UTILS_TESTS_CAPTURE_LOG_H

#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unix_process.h>

#include <cstddef>
#include <cstdio>
#include <cstdlib>

namespace dftu_utils_test {

/// A stream that keeps what is written to it. Windows has none in memory, so
/// there it is a file.
class TextSink {
   public:
#ifdef _WIN32
    TextSink()
        : folder_(make_temp_dir("dftu_sink")),
          file_(::_wfopen(wide((folder_.path() / "text").str()).c_str(),
                          L"w+b")) {
        REQUIRE(file_ != nullptr);
    }
#else
    TextSink() : file_(::open_memstream(&bytes_, &size_)) {
        REQUIRE(file_ != nullptr);
    }
#endif
    ~TextSink() {
        std::fclose(file_);
#ifndef _WIN32
        std::free(bytes_);
#endif
    }
    TextSink(const TextSink&) = delete;
    TextSink& operator=(const TextSink&) = delete;

    std::FILE* file() const { return file_; }

    dftracer::utils::dstd::String text() {
        REQUIRE(std::fflush(file_) == 0);
#ifdef _WIN32
        return ok(
            dftracer::utils::dstd::fs::read_file(folder_.path() / "text"));
#else
        return {bytes_, size_};
#endif
    }

   private:
#ifdef _WIN32
    dftracer::utils::dstd::TempDir folder_;
#else
    char* bytes_ = nullptr;
    std::size_t size_ = 0;
#endif
    std::FILE* file_;
};

/// What the logger writes with @p config until it ends.
class LogText {
   public:
    explicit LogText(dftracer::utils::common::logger::Config config) {
        config.sink = sink_.file();
        dftracer::utils::common::logger::init(config);
    }
    ~LogText() { dftracer::utils::common::logger::init({}); }
    LogText(const LogText&) = delete;
    LogText& operator=(const LogText&) = delete;

    /// The text up to here. The logger writes to stderr again.
    dftracer::utils::dstd::String take() {
        dftracer::utils::common::logger::init({});
        return sink_.text();
    }

   private:
    TextSink sink_;
};

// Run fn() with the logger writing to a sink of its own and return everything
// it emitted. Ambient logging env vars are cleared first so cfg alone drives
// behavior; a safe stderr sink is restored before that sink is closed.
template <typename F>
dftracer::utils::dstd::String capture_log(
    dftracer::utils::common::logger::Config cfg, F&& fn) {
    ::unsetenv("DFTRACER_UTILS_LOG_LEVEL");
    ::unsetenv("DFTRACER_UTILS_LOG_COLOR");
    ::unsetenv("DFTRACER_UTILS_LOG_FILE");
    ::unsetenv("NO_COLOR");
    ::unsetenv("FORCE_COLOR");
    ::unsetenv("CLICOLOR_FORCE");

    LogText log(cfg);
    fn();
    return log.take();
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_CAPTURE_LOG_H
