// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_HOST_FIXTURE_H
#define DFTRACER_UTILS_TESTS_PLUGINS_HOST_FIXTURE_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/plugins/host/fold_adapter.h>
#include <dftracer/utils/plugins/plugin.h>
#include <plugins/test_abi_ctx.h>

#include <cstdint>

namespace dftracer::utils::plugin_test {

struct TrivialSlice {
    explicit TrivialSlice(const plugins::Config&) {}
    void step(dataframe::FrameView, plugins::Host) {}
    void merge(TrivialSlice&) {}
    void finalize(plugins::Host) {}
};

// Owns a PluginFold plus its trivial backing plugin, exposing the wired host.
// The fold references the plugin, so it must be destroyed before the plugin.
struct HostFixture {
    dstd::StringIntern intern;
    dftu_plugin* plugin = plugins::make_plugin<TrivialSlice>(nullptr);
    dstd::UniquePtr<plugins::host::PluginFold> fold =
        dstd::make_unique<plugins::host::PluginFold>(plugin, intern);
    test_plugin_common::Ctx ctx_;
    dftu_plugin_host& host() { return fold->host(); }
    dftu_ctx* ctx() { return ctx_.get(); }
    dftu_str intern_str(dstd::CStringView s) {
        return host().intern(host().h, s.c_str(),
                             static_cast<std::uint32_t>(s.size()));
    }
    ~HostFixture() {
        fold.reset();
        if (plugin && plugin->destroy) plugin->destroy(plugin->self);
    }
};

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_HOST_FIXTURE_H
