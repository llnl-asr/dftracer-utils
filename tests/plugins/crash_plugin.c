// SPDX-License-Identifier: MIT
/* Test-only plugin that crashes. It registers one file format under the bare
 * name "crash" (the plugin's own name) whose scan() calls abort(), so
 * `dftracer_plugin check` on a golden test over a `.crash` file reports the
 * child's death by signal and exits non-zero, while the tool itself returns.
 *
 * The abort is inside a plugin callback, and a probe never runs one, so the
 * library loads cleanly first: only the query runs the aborting callback. */

#include <plugins/c_api_stub_format.h>

static dftu_plugin plugin;
static dftu_file_format_vt format;
static char suffix[] = ".crash";

static dftu_status crash_scan(dftu_ctx* ctx, void* file, uint64_t chunk,
                              const dftu_plugin_host* host,
                              const dftu_scan_request* req, int32_t* pushed,
                              void** cursor_self,
                              const dftu_cursor_vt** cursor_vt) {
    (void)ctx;
    (void)file;
    (void)chunk;
    (void)host;
    (void)req;
    (void)pushed;
    (void)cursor_self;
    (void)cursor_vt;
    abort();
}

DFTU_PLUGIN_INFO("crash", "1.0")

DFTU_PLUGIN_EXPORT dftu_status dftracer_plugin(dftu_ctx* ctx,
                                               dftu_plugin_host* h,
                                               const dftu_value* config,
                                               dftu_plugin** out) {
    (void)config;
    return dftu_test_register_stub(ctx, h, "crash", suffix, crash_scan, &format,
                                   &plugin, out);
}
