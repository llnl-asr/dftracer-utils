// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_PLUGIN_LOAD_H
#define DFTRACER_UTILS_TESTS_PLUGINS_PLUGIN_LOAD_H
// Loads a plugin library and reads what it exports.

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/plugins/host/plugins.h>
#include <dlfcn.h>
#include <doctest/doctest.h>

#include <cstdint>
#include <initializer_list>
#include <utility>

namespace dftracer::utils::plugin_test {

inline bool has(dstd::StringView text, dstd::StringView word) {
    return text.find(word) != dstd::StringView::npos;
}

// The plugin set of the library at `path`, failing the test case when it does
// not load.
inline dstd::Optional<plugins::host::Plugins> require_load(
    dstd::StringView path) {
    auto built =
        plugins::host::Plugins::builder().add(dstd::String(path)).build();
    INFO((built.has_value() ? dstd::String{}
                            : dstd::String(built.error().message())));
    REQUIRE(built.has_value());
    return std::move(*built);
}

// The plugin set of all the libraries at `paths`, failing the test case when
// one does not load.
inline dstd::Optional<plugins::host::Plugins> require_load_all(
    std::initializer_list<const char*> paths) {
    plugins::host::Plugins::Builder builder;
    for (const char* path : paths) builder.add(dstd::String(path));
    auto built = builder.build();
    const dstd::String failure = built.has_value()
                                     ? dstd::String()
                                     : dstd::String(built.error().message());
    CAPTURE(failure);
    REQUIRE(built.has_value());
    return std::move(built).value();
}

// The plugin set of the library at `path`, or nullopt after a MESSAGE.
inline dstd::Optional<plugins::host::Plugins> try_load(dstd::StringView path) {
    auto loaded =
        plugins::host::Plugins::Builder().add(dstd::String(path)).build();
    if (!loaded) {
        MESSAGE("cannot load ", path, ": ", loaded.error().c_str());
        return dstd::nullopt;
    }
    return dstd::Optional<plugins::host::Plugins>(std::move(*loaded));
}

// True while the library at `path` is still mapped in this process.
inline bool library_mapped(dstd::CStringView path) {
    void* handle = dlopen(path.c_str(), RTLD_NOW | RTLD_NOLOAD);
    if (!handle) return false;
    dlclose(handle);
    return true;
}

// The exported function `name` of the already loaded library at `path`.
inline void* require_symbol(dstd::CStringView path, dstd::CStringView name) {
    void* h = dlopen(path.c_str(), RTLD_NOW | RTLD_NOLOAD);
    REQUIRE(h != nullptr);
    void* fn = dlsym(h, name.c_str());
    dlclose(h);
    REQUIRE(fn != nullptr);
    return fn;
}

// What the exported counter `name`, an `int64_t (*)()`, gives.
inline std::int64_t read_counter(dstd::CStringView path,
                                 dstd::CStringView name) {
    return reinterpret_cast<std::int64_t (*)()>(require_symbol(path, name))();
}

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_PLUGIN_LOAD_H
