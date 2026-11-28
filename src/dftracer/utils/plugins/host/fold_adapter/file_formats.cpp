// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/plugins/host/file_format_source.h>
#include <dftracer/utils/plugins/host/fold_adapter/ext.h>
#include <dftracer/utils/plugins/host/reserved_names.h>

namespace dftracer::utils::plugins::host {
namespace {

// Registration is a load-time concern, as for providers: a format registered
// mid-scan reaches no plan built before it existed, so the scan-time host does
// not register formats or sinks.
dftu_status host_file_formats_register_format(::dftu_ctx* ctx, void*,
                                              const char* name,
                                              const ::dftu_file_format_vt*,
                                              void*) {
    return refuse_scan_time_register(ctx, "file format", view_of(name));
}

dftu_status host_file_formats_register_sink(::dftu_ctx* ctx, void*,
                                            const char* name,
                                            const ::dftu_sink_vt*, void*) {
    return refuse_scan_time_register(ctx, "sink", view_of(name));
}

const ::dftu_svc_file_formats g_file_formats = {
    sizeof(::dftu_svc_file_formats), host_file_formats_register_format,
    host_file_formats_register_sink};

}  // namespace

dftu_status detail::register_plugin_file_format(
    ::dftu_ctx* ctx, dstd::StringView plugin, dstd::StringView name,
    const ::dftu_file_format_vt* vt, void* self,
    dstd::SharedPtr<PluginLibrary> library,
    dstd::SharedPtr<PluginMemory> memory) {
    return register_in_plugin_namespace(ctx, "file format", plugin, name, [&] {
        return register_file_format_vtable(name, vt, self, std::move(library),
                                           std::move(memory));
    });
}

dftu_status detail::register_plugin_sink(
    ::dftu_ctx* ctx, dstd::StringView plugin, dstd::StringView name,
    const ::dftu_sink_vt* vt, void* self,
    dstd::SharedPtr<PluginLibrary> library) {
    return register_in_plugin_namespace(ctx, "sink", plugin, name, [&] {
        return register_sink_vtable(name, vt, self, std::move(library));
    });
}

const void* detail::file_formats_ext_vtable() { return &g_file_formats; }

}  // namespace dftracer::utils::plugins::host
