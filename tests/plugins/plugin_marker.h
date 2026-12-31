// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_PLUGIN_MARKER_H
#define DFTRACER_UTILS_TESTS_PLUGINS_PLUGIN_MARKER_H
// Watches a plugin library that appends to a marker file when it releases
// something.

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <plugins/plugin_load.h>
#include <unix_process.h>

#include <cstdio>
#include <cstdlib>
#include <thread>

namespace dftracer::utils::plugin_test {

// The marker file a plugin appends to, named to it by the variable `env`, in a
// temporary directory of its own whose name starts with `prefix`. The file and
// the directory are removed and the variable unset when the scope ends, also
// when a REQUIRE fails.
class Marker {
   public:
    // `env` must outlive the marker (a literal).
    Marker(dstd::StringView prefix, dstd::CStringView env) : env_(env) {
        auto dir = dstd::TempDir::create(prefix);
        if (!dir) return;
        dir_.emplace(std::move(*dir));
        path_ = (dir_->path() / "marker").str();
        setenv(env_.c_str(), path_.c_str(), 1);
    }
    Marker(const Marker&) = delete;
    Marker& operator=(const Marker&) = delete;
    ~Marker() { unsetenv(env_.c_str()); }

    bool ok() const { return dir_.has_value(); }

    dstd::String text() const {
        dstd::String text;
        std::FILE* f = std::fopen(path_.c_str(), "rb");
        if (!f) return text;
        char buf[64];
        std::size_t n = 0;
        while ((n = std::fread(buf, 1, sizeof(buf), f)) > 0)
            text.append(buf, n);
        std::fclose(f);
        return text;
    }

    // collect() returns once its root task has completed, but the plan it was
    // handed is a parameter of that task's frame, which the runtime may free
    // a moment later on another thread, so the last reference to the node and
    // the provider can drop after dftu_lazyframe_free returns. Waits, on the
    // marker itself, until `size` bytes are there.
    dstd::String wait_for(std::size_t size) const {
        dstd::String seen = text();
        for (int i = 0; i < 1000000 && seen.size() < size; ++i) {
            std::this_thread::yield();
            seen = text();
        }
        return seen;
    }

   private:
    dstd::CStringView env_;
    dstd::Optional<dstd::TempDir> dir_;
    dstd::String path_;
};

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_PLUGIN_MARKER_H
