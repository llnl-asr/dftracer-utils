// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DOMAINS_WORKLOAD_REPLAY_GZ_TRACE_WRITER_H
#define DFTRACER_UTILS_TESTS_DOMAINS_WORKLOAD_REPLAY_GZ_TRACE_WRITER_H

#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <testing_utilities.h>

namespace dftu_utils_test {

/// Traces must be gzip. Drop-in for the std::ofstream these fixtures used:
/// same `<<` and close(), but the bytes land compressed.
class GzTraceWriter {
   public:
    explicit GzTraceWriter(dftracer::utils::dstd::StringView path)
        : path_(path) {}
    ~GzTraceWriter() { close(); }

    template <typename T>
    GzTraceWriter& operator<<(const T& value) {
        buffer_ << value;
        return *this;
    }

    bool is_open() const { return true; }

    void close() {
        if (closed_) return;
        closed_ = true;
        write_gz_trace(path_, buffer_.str());
    }

   private:
    dftracer::utils::dstd::String path_;
    TextOut buffer_;
    bool closed_ = false;
};

/// One event line of a replay trace, pid and tid 12345.
struct ReplayEvent {
    int id;
    const char* name;
    const char* cat;
    long ts;
    long dur;
    const char* args;
};

/// Writes `events` as a trace array, one line each, with a comma after every
/// line but the last when `commas`. Returns whether the writer was open.
inline bool write_replay_trace(
    dftracer::utils::dstd::StringView path,
    dftracer::utils::dstd::Span<const ReplayEvent> events,
    bool commas = false) {
    GzTraceWriter file(path);
    file << "[\n";
    for (std::size_t i = 0; i < events.size(); ++i) {
        const ReplayEvent& e = events[i];
        file << R"({"id":)" << e.id << R"(,"name":")" << e.name
             << R"(","cat":")" << e.cat << R"(","pid":12345,"tid":12345,"ts":)"
             << e.ts << R"(,"dur":)" << e.dur << R"(,"ph":1,"args":)" << e.args
             << "}";
        if (commas && i + 1 < events.size()) file << ",";
        file << "\n";
    }
    file << "]";
    const bool is_open = file.is_open();
    file.close();
    return is_open;
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_DOMAINS_WORKLOAD_REPLAY_GZ_TRACE_WRITER_H
