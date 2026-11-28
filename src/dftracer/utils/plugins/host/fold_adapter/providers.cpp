// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/plugins/host/fold_adapter/ext.h>
#include <dftracer/utils/plugins/host/provider_source.h>
#include <dftracer/utils/plugins/host/reserved_names.h>

namespace dftracer::utils::plugins::host {
namespace {

// Registration is a load-time concern, the same reasoning host_ops_register
// applies to dftu_svc_ops: a provider registered mid-scan reaches no plan that
// was built before it existed, so the scan-time host does not register
// providers.
dftu_status host_providers_register(::dftu_ctx* ctx, void*, const char* name,
                                    const ::dftu_source_vt*, void*) {
    return refuse_scan_time_register(ctx, "provider", view_of(name));
}

const ::dftu_svc_providers g_providers = {sizeof(::dftu_svc_providers),
                                          host_providers_register};

}  // namespace

dftu_status detail::register_plugin_provider(
    ::dftu_ctx* ctx, dstd::StringView plugin, dstd::StringView name,
    const ::dftu_source_vt* vt, void* self,
    dstd::SharedPtr<PluginLibrary> library,
    dstd::SharedPtr<PluginMemory> memory) {
    return register_in_plugin_namespace(ctx, "provider", plugin, name, [&] {
        return register_provider_vtable(name, vt, self, std::move(library),
                                        std::move(memory));
    });
}

const void* detail::providers_ext_vtable() { return &g_providers; }

}  // namespace dftracer::utils::plugins::host
