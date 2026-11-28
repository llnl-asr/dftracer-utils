// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_FOLD_PAIR_H
#define DFTRACER_UTILS_TESTS_PLUGINS_FOLD_PAIR_H

#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/plugins/abi.h>
#include <dftracer/utils/plugins/host/fold_adapter.h>
#include <dftracer/utils/plugins/host/plugins_internal.h>
#include <dftracer/utils/plugins/host/port_hub.h>
#include <doctest/doctest.h>
#include <plugins/slice_callbacks.h>

namespace dftracer::utils::plugin_test {

// Two folds wired to one hub the way Plugins::run wires them.
struct FoldPair {
    using Declare = dftu_status (*)(dftu_ctx*, const dftu_plugin_host*);

    dstd::StringIntern intern;
    dftu_plugin plugin_first = make_bare_plugin();
    dftu_plugin plugin_second = make_bare_plugin();
    dstd::Optional<plugins::host::Plugins> set;
    dstd::UniquePtr<plugins::host::PortHub> hub;
    dstd::UniquePtr<plugins::host::PluginFold> first;
    dstd::UniquePtr<plugins::host::PluginFold> second;

    FoldPair(dstd::String first_name, Declare first_declare,
             dstd::String second_name, Declare second_declare) {
        auto built = plugins::host::build_injected_plugins_declaring(
            {plugins::host::InjectedPlugin{&plugin_first, first_name,
                                           first_declare},
             plugins::host::InjectedPlugin{&plugin_second, second_name,
                                           second_declare}});
        REQUIRE(built.has_value());
        set.emplace(std::move(*built));
        hub = plugins::host::make_port_hub(*set);
        first =
            dstd::make_unique<plugins::host::PluginFold>(&plugin_first, intern);
        second = dstd::make_unique<plugins::host::PluginFold>(&plugin_second,
                                                              intern);
        first->bind_ports(hub.get(), first_name);
        second->bind_ports(hub.get(), second_name);
    }
};

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_FOLD_PAIR_H
