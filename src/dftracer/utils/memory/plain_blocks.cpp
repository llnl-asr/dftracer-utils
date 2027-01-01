// SPDX-License-Identifier: MIT
#include <dftracer/utils/memory/plain_blocks.h>
#include <dftracer/utils/memory/settings.h>

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES

#include <dlfcn.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <mutex>

#if __has_include(<execinfo.h>)
#include <execinfo.h>
#endif

namespace dftracer::utils::memory::detail {

namespace {

constexpr std::size_t MAX_SITES = 1024;

std::mutex g_lock;
// A thread that read the probe before stop() can record after it.
bool g_is_open = false;
std::size_t g_largest = 0;
std::size_t g_total = 0;
std::size_t g_site_count = 0;
PlainSite g_sites[MAX_SITES];
thread_local bool t_recording = false;

void record(std::size_t bytes, bool is_ending) noexcept {
    if (t_recording) return;
    // backtrace() can allocate on its first call.
    t_recording = true;
    PlainSite site{bytes, bytes, is_ending, 0, {}};
#if __has_include(<execinfo.h>)
    site.depth = ::backtrace(site.frames, PlainSite::MAX_DEPTH);
#endif
    {
        const std::lock_guard lock(g_lock);
        if (!g_is_open) {
            t_recording = false;
            return;
        }
        g_largest = std::max(g_largest, bytes);
        g_total += bytes;
        PlainSite* const end = g_sites + g_site_count;
        PlainSite* const seen =
            std::find_if(g_sites, end, [&](const PlainSite& s) {
                return s.is_ending == is_ending && s.depth == site.depth &&
                       std::memcmp(s.frames, site.frames,
                                   sizeof(site.frames)) == 0;
            });
        if (seen != end) {
            seen->largest = std::max(seen->largest, bytes);
            seen->total += bytes;
        } else if (g_site_count < MAX_SITES) {
            g_sites[g_site_count++] = site;
        }
    }
    t_recording = false;
}

bool see_request(std::size_t bytes, bool is_fallible) noexcept {
    if (!is_fallible) record(bytes, false);
    return true;
}

void see_ending() noexcept { record(0, true); }

}  // namespace

std::string describe(const PlainSite& site) {
    std::string out;
    for (int f = 0; f < site.depth; ++f) {
        Dl_info info{};
        if (::dladdr(site.frames[f], &info) == 0 || info.dli_fname == nullptr)
            continue;
        const char* const slash = std::strrchr(info.dli_fname, '/');
        const auto offset = static_cast<std::uintptr_t>(
            static_cast<const char*>(site.frames[f]) -
            static_cast<const char*>(info.dli_fbase));
        char text[256];
        std::snprintf(text, sizeof(text), " %s+%zx",
                      slash == nullptr ? info.dli_fname : slash + 1, offset);
        out += text;
    }
    return out;
}

PlainBlocks::PlainBlocks() noexcept {
    {
        const std::lock_guard lock(g_lock);
        g_largest = g_total = g_site_count = 0;
        g_is_open = true;
    }
    set_request_probe(&see_request);
    set_ending_probe(&see_ending);
}

PlainBlocks::~PlainBlocks() { stop(); }

void PlainBlocks::stop() noexcept {
    set_request_probe(nullptr);
    set_ending_probe(nullptr);
    const std::lock_guard lock(g_lock);
    g_is_open = false;
}

std::size_t PlainBlocks::largest() const noexcept {
    const std::lock_guard lock(g_lock);
    return g_largest;
}
std::size_t PlainBlocks::total() const noexcept {
    const std::lock_guard lock(g_lock);
    return g_total;
}
std::span<const PlainSite> PlainBlocks::sites() const noexcept {
    const std::lock_guard lock(g_lock);
    return {g_sites, g_site_count};
}

}  // namespace dftracer::utils::memory::detail

#endif
