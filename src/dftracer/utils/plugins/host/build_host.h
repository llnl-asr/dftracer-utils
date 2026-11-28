// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PLUGINS_HOST_BUILD_HOST_H
#define DFTRACER_UTILS_PLUGINS_HOST_BUILD_HOST_H

#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/abi.h>
#include <dftracer/utils/plugins/host/plugin_library.h>
#include <dftracer/utils/plugins/host/plugin_memory.h>
#include <dftracer/utils/plugins/host/port_plan.h>
#include <dftracer/utils/plugins/host/state_registry.h>

#include <cstddef>
#include <cstdint>
#include <utility>

namespace dftracer::utils::plugins::host {

/// The registries a plugin factory adds names to.
enum class Registry : std::uint8_t {
    Op,
    Udf,
    Udaf,
    Provider,
    Node,
    FileFormat,
    Sink,
    IndexExtension,
};

inline constexpr std::size_t REGISTRY_COUNT = 8;

constexpr std::size_t registry_index(Registry kind) noexcept {
    return static_cast<std::size_t>(kind);
}

/// The host a plugin factory receives. It answers only the registration
/// groups - DFTU_SVC_OPS, DFTU_SVC_AGG, DFTU_SVC_PORTS, DFTU_SVC_PROVIDERS,
/// DFTU_SVC_NODES, DFTU_SVC_INDEX, DFTU_SVC_FILE_FORMATS -
/// and, inside those,
/// only the registration slots, plus dftu_svc_task::run, which uses no host
/// state and so stays valid after the factory returns. Anything that needs a
/// scan (a fold, a batch, the intern table, the runtime) does not exist yet at
/// load, so every other service returns NULL and records the denial: the loader
/// then fails the load naming it, rather than letting the factory dereference a
/// host that is not there. What a factory may do is enforced here, not
/// documented.
class BuildHost {
   public:
    /// `library` is the plugin library being loaded; every object the factory
    /// registers through this host keeps a reference to it. Null for a
    /// plugin that was not loaded from a library.
    explicit BuildHost(dstd::String plugin_name,
                       dstd::SharedPtr<PluginLibrary> library = nullptr);

    const dstd::SharedPtr<PluginLibrary>& library() const { return library_; }

    /// The pool of the plugin being loaded. The providers and nodes the
    /// factory registers charge their cursors to it, and the loaded plugin
    /// keeps it for its folds.
    const dstd::SharedPtr<PluginMemory>& memory() const { return memory_; }

    /// Handed to the factory; valid only for that call.
    dftu_plugin_host* host() { return &host_; }

    /// The first service the factory was denied, empty when it stayed inside
    /// the registration surface.
    const dstd::String& denied() const { return denied_; }

    const dstd::String& plugin_name() const { return plugin_name_; }

    /// The name the plugin declares in its dftu_plugin_info, or the load-path
    /// stem when it declares none. This is the namespace providers, file
    /// formats and sinks register under (name_in_plugin_namespace).
    const dstd::String& declared_name() const {
        return declared_name_.empty() ? plugin_name_ : declared_name_;
    }

    /// The declared name arrives with dftu_plugin_info, which the loader reads
    /// before it constructs the factory's host.
    void set_declared_name(dstd::String name) {
        declared_name_ = std::move(name);
    }

    /// Record `what` as denied; only the first is kept, so the loader reports
    /// the call that first stepped outside the build phase.
    void deny(dstd::StringView what);

    /// The state types the factory registered, moved out once it returns.
    StateRegistry take_states() { return std::move(states_); }

    StateRegistry& states() { return states_; }

    /// The names the factory registered into the registry `kind`, moved out
    /// once it returns. The loader must unregister each of them before it
    /// dlcloses the plugin, or the registry keeps a dangling name and vtable.
    dstd::Vector<dstd::String> take_registered(Registry kind) {
        return std::move(registered(kind));
    }

    dstd::Vector<dstd::String>& registered(Registry kind) {
        return registered_[registry_index(kind)];
    }

    /// The channel ends and phase results the factory declared through
    /// dftu_svc_ports, moved out once it returns.
    PortDecls take_ports() { return std::move(ports_); }

    PortDecls& ports() { return ports_; }

   private:
    PortDecls ports_;
    dstd::SharedPtr<PluginLibrary> library_;
    dstd::String plugin_name_;
    dstd::String declared_name_;
    dstd::SharedPtr<PluginMemory> memory_;
    dstd::String denied_;
    StateRegistry states_;
    dstd::Vector<dstd::String> registered_[REGISTRY_COUNT];
    dftu_plugin_host host_{};
};

}  // namespace dftracer::utils::plugins::host

#endif  // DFTRACER_UTILS_PLUGINS_HOST_BUILD_HOST_H
