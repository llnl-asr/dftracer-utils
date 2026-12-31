// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_PLUGIN_LOAD_H
#define DFTRACER_UTILS_TESTS_PLUGINS_PLUGIN_LOAD_H
// Loads a plugin library and reads what it exports.

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/shared_library.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/plugins/host/plugins.h>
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
        plugins::host::Plugins::builder().add(dstd::Path(path)).build();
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
    for (const char* path : paths) builder.add(dstd::Path(path));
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
        plugins::host::Plugins::Builder().add(dstd::Path(path)).build();
    if (!loaded) {
        MESSAGE("cannot load ", path, ": ", loaded.error().c_str());
        return dstd::nullopt;
    }
    return dstd::Optional<plugins::host::Plugins>(std::move(*loaded));
}

// True while the library at `path` is still mapped in this process.
inline bool library_mapped(dstd::CStringView path) {
    return dstd::SharedLibrary::find_open(path).is_open();
}

// The exported function `name` of the already loaded library at `path`.
inline void* require_symbol(dstd::CStringView path, dstd::CStringView name) {
    const auto library = dstd::SharedLibrary::find_open(path);
    REQUIRE(library.is_open());
    void* const fn = library.symbol(name);
    REQUIRE(fn != nullptr);
    return fn;
}

// The library at `path`. The first call opens it and keeps it open to the end
// of the program, so what it counted stays readable after the host closed it.
inline const dstd::SharedLibrary& kept_library(dstd::CStringView path) {
    static dstd::Map<dstd::String, dstd::SharedLibrary> libraries;
    dstd::SharedLibrary& library = libraries[dstd::String(path.view())];
    if (!library.is_open()) {
        auto opened = dstd::SharedLibrary::open(path);
        REQUIRE(opened.has_value());
        library = std::move(*opened);
    }
    return library;
}

// The exported function `name` of the kept library at `path`.
template <class Fn>
Fn kept_symbol(dstd::CStringView path, dstd::CStringView name) {
    const auto fn = kept_library(path).function<Fn>(name);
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
