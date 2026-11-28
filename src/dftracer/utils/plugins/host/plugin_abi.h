// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PLUGINS_HOST_PLUGIN_ABI_H
#define DFTRACER_UTILS_PLUGINS_HOST_PLUGIN_ABI_H

#include <dftracer/utils/common/c_api_error.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>

#include <cstdint>

namespace dftracer::utils::plugins::host {

bool abi_compatible(std::uint32_t host_version,
                    std::uint32_t plugin_version) noexcept;

dstd::String abi_version_string(std::uint32_t version);

enum class PluginStruct : std::uint8_t {
    PluginInfo,
    Plugin,
    StateDesc,
    NodeVt,
    CursorVt,
    SourceVt,
    FileFormatVt,
    SinkVt,
    IndexExtension,
    JobDesc,
    UdfDesc,
    UdafDesc,
    ChannelDesc,
};

bool plugin_struct_size_ok(PluginStruct id, std::uint32_t src_size,
                           std::uint32_t host_size) noexcept;

/// Whether the plugin record @p record, read through its leading
/// struct_size, is no smaller than the minimum of @p id and no larger than the
/// host's own `T`.
template <class T>
bool plugin_struct_fits(PluginStruct id, const T* record) noexcept {
    return plugin_struct_size_ok(id, record->struct_size,
                                 static_cast<std::uint32_t>(sizeof(T)));
}

std::uint32_t plugin_struct_min_size(PluginStruct id) noexcept;

/// A host-sized copy of the plugin record @p record, whose struct_size
/// @ref plugin_struct_fits accepted: the bytes the plugin gave, and zero for
/// the optional tail it left out.
template <class T>
T copy_plugin_record(PluginStruct id, const T* record) {
    T copy{};
    common::copy_struct(&copy, sizeof(copy), record, record->struct_size,
                        plugin_struct_min_size(id));
    return copy;
}

/// Fails when the vtable @p vt that the plugin registered as @p name of
/// @p kind (such as "sink") has a struct_size outside the range @p id allows.
template <class T>
dstd::Result<void> check_vtable_size(PluginStruct id, dstd::StringView kind,
                                     dstd::StringView name, const T* vt) {
    if (plugin_struct_fits(id, vt)) return {};
    return dstd::Error::from_format<
        "{} '{}': struct_size {} is outside [{}, {}]">(
        dstd::Condition::InvalidArgument, kind, name, vt->struct_size,
        plugin_struct_min_size(id), static_cast<std::uint32_t>(sizeof(T)));
}
const char* plugin_struct_name(PluginStruct id) noexcept;

/// The text a C ABI entry received; a null pointer gives a view whose data()
/// is null, which a caller tells from an empty string.
inline dstd::StringView view_of(const char* text) noexcept {
    return text != nullptr ? dstd::StringView(text) : dstd::StringView();
}

/// The host-sized copy of the vtable @p vt a plugin registered as @p name of
/// @p kind (such as "sink"), or the error for a missing name or vtable or a
/// struct_size out of the range @p id allows.
template <class T>
dstd::Result<T> checked_vtable(PluginStruct id, dstd::StringView kind,
                               dstd::StringView name, const T* vt) {
    if (name.empty() || !vt)
        return dstd::Error::from_format<
            "{} register: the name and the vtable must be set">(
            dstd::Condition::InvalidArgument, kind);
    if (auto fits = check_vtable_size(id, kind, name, vt); !fits)
        return fits.error();
    return copy_plugin_record(id, vt);
}

}  // namespace dftracer::utils::plugins::host

#endif  // DFTRACER_UTILS_PLUGINS_HOST_PLUGIN_ABI_H
