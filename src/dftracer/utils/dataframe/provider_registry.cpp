// SPDX-License-Identifier: MIT
// A process-lifetime, name-keyed registry of source providers, mirroring the op
// registry in op_registry.cpp, and dftu_lazyframe_from_provider, which builds a
// plan over a provider by name.

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/cached_state.h>
#include <dftracer/utils/dataframe/internal/lazyframe_handle.h>
#include <dftracer/utils/dataframe/internal/provider_registry.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>

#include <utility>

namespace dftracer::utils::dataframe {

dstd::Result<void> register_provider(dstd::StringView name,
                                     dstd::SharedPtr<ProviderFactory> factory) {
    if (name.empty() || !factory) {
        return dstd::Error::from_format<
            "provider register: the name and the provider must be set">(
            dstd::Condition::InvalidArgument);
    }
    if (!NameRegistry<ProviderFactory>::add(name, std::move(factory))) {
        return dstd::Error::from_format<"provider '{}' is already registered">(
            dstd::Condition::InvalidArgument, name);
    }
    return {};
}

bool unregister_provider(dstd::StringView name) {
    return NameRegistry<ProviderFactory>::remove(name);
}

dstd::SharedPtr<ProviderFactory> find_provider(dstd::StringView name) {
    return NameRegistry<ProviderFactory>::find(name);
}

}  // namespace dftracer::utils::dataframe

int dftu_provider_unregister(const char* name) {
    if (!name) return 1;
    return dftracer::utils::dataframe::unregister_provider(name) ? 0 : 1;
}

dftu_lazyframe* dftu_lazyframe_from_provider(const char* name) {
    if (!name) return nullptr;
    dftracer::utils::dstd::SharedPtr<
        dftracer::utils::dataframe::ProviderFactory>
        factory = dftracer::utils::dataframe::find_provider(name);
    if (!factory) return nullptr;
    return dftracer::utils::dataframe::lazyframe_handle_wrap(
        dftracer::utils::dataframe::LazyFrame::scan(factory->make_source()));
}
