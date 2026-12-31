// SPDX-License-Identifier: MIT
// dftu_op_count()/dftu_op_at() must contain exactly the rows in
// exported_series_ops.def and exported_frame_ops.def, plus the fixed set
// host_ops.cpp registers at runtime - no more, no less.
// RTLD_DEFAULT is a GNU extension on glibc; Mach-O declares it either way.
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>

#ifdef _WIN32
#include <dftracer/utils/dstd/shared_library.h>
#else
#include <dlfcn.h>
#endif

#include <cstdint>
#include <initializer_list>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

bool is_exported(dstd::CStringView name) {
#ifdef _WIN32
    static const auto library = dstd::SharedLibrary::open(DFTU_TEST_ENGINE_DLL);
    REQUIRE(library.has_value());
    return library->symbol(name.c_str()) != nullptr;
#else
    return ::dlsym(RTLD_DEFAULT, name.c_str()) != nullptr;
#endif
}

dstd::Set<dstd::String> series_def_names() {
    dstd::Set<dstd::String> names;
#define DFTU_SERIES_OP(name, fn, ret, o0, o1, o2) names.insert(#name);
#include <dftracer/utils/dataframe/exported_series_ops.def>
    return names;
}

dstd::Set<dstd::String> frame_def_names() {
    dstd::Set<dstd::String> names;
#define DFTU_FRAME_OP(name, fn, ret, o0, o1, o2, o3, o4, o5, o6) \
    names.insert("dftu.frame." #name);
#include <dftracer/utils/dataframe/exported_frame_ops.def>
    return names;
}

dstd::Set<dstd::String> lazy_def_names() {
    dstd::Set<dstd::String> names;
#define DFTU_LAZY_OP(name, fn, ret, o0, o1, o2, o3, o4, o5, o6) \
    names.insert("dftu.lazy." #name);
#include <dftracer/utils/dataframe/exported_lazy_ops.def>
    return names;
}

// Registered by plugins/host/host_ops.cpp outside the .def tables (I/O ops
// the columnar engine itself has no business depending on, per
// exported_series_ops.def's own header comment). Shrinks only if one of
// these moves into the .def; grows only with a matching host_ops.cpp change.
const dstd::Set<dstd::String>& runtime_registered_series_ops() {
    static const dstd::Set<dstd::String> names = {
        "dftu.fs.scan_dir",      "dftu.fs.scan_dir_pattern",
        "dftu.file.compress",    "dftu.file.decompress",
        "dftu.text.line_filter",
    };
    return names;
}

// Registered at run time by dataframe/frame_ops.cpp, not as .def rows. Grows
// only with a matching frame_ops.cpp change.
const dstd::Set<dstd::String>& runtime_registered_frame_ops() {
    static const dstd::Set<dstd::String> names = {
        "dftu.frame.window",
        "dftu.frame.gap_fill",
        "dftu.frame.asof",
        "dftu.frame.interval",
    };
    return names;
}

// The C ABI symbol each .def row names as its implementation. A row whose
// function is not exported still WORKS through dftu_op_run, because the
// registry holds a raw pointer, so nothing else notices; but a plugin or any
// other consumer calling the C ABI directly cannot link it. Stringify the fn
// token and look it up in this process to catch that.
dstd::Set<dstd::String> def_fn_symbols() {
    dstd::Set<dstd::String> fns;
#define DFTU_SERIES_OP(name, fn, ret, o0, o1, o2) fns.insert(#fn);
#include <dftracer/utils/dataframe/exported_series_ops.def>
#define DFTU_FRAME_OP(name, fn, ret, o0, o1, o2, o3, o4, o5, o6) \
    fns.insert(#fn);
#include <dftracer/utils/dataframe/exported_frame_ops.def>
#define DFTU_LAZY_OP(name, fn, ret, o0, o1, o2, o3, o4, o5, o6) fns.insert(#fn);
#include <dftracer/utils/dataframe/exported_lazy_ops.def>
    return fns;
}

dstd::String joined(const dstd::Set<dstd::String>& names) {
    dstd::String out;
    for (const auto& n : names) {
        if (!out.empty()) out += ", ";
        out += n;
    }
    return out;
}

bool kind_in(OpKind k, std::initializer_list<OpKind> kinds) {
    for (OpKind want : kinds) {
        if (k == want) return true;
    }
    return false;
}

// `claimed_elsewhere` names a row that lives in a DIFFERENT .def file's
// bijection (e.g. dftu.frame.mask: a table -> series row in
// exported_frame_ops.def, so its kind is Series, not Frame) - it is excluded
// here so it is checked exactly once, against the file it is actually
// declared in.
void check_bijection(const dstd::Set<dstd::String>& def_names,
                     const dstd::Set<dstd::String>& known_extra,
                     std::initializer_list<OpKind> kinds,
                     const dstd::Set<dstd::String>& claimed_elsewhere = {}) {
    dstd::Set<dstd::String> registered;
    std::uint32_t n = op_count();
    for (std::uint32_t i = 0; i < n; ++i) {
        auto op = op_at(i);
        REQUIRE(static_cast<bool>(op));
        dstd::String name(op.name());
        bool relevant =
            kind_in(op.sig().kind(), kinds) || def_names.count(name);
        if (relevant && claimed_elsewhere.count(name) == 0)
            registered.insert(name);
    }

    dstd::Set<dstd::String> missing_from_registry;
    for (const auto& name : def_names) {
        if (registered.count(name) == 0) missing_from_registry.insert(name);
    }
    dstd::Set<dstd::String> unexpected_in_registry;
    for (const auto& name : registered) {
        if (def_names.count(name) != 0) continue;
        if (known_extra.count(name) != 0) continue;
        unexpected_in_registry.insert(name);
    }

    INFO(def_names.size() << " .def rows, " << registered.size()
                          << " registered, " << known_extra.size()
                          << " known runtime-registered extras");
    if (!missing_from_registry.empty()) {
        FAIL(".def op(s) not in the registry: "
             << joined(missing_from_registry));
    }
    if (!unexpected_in_registry.empty()) {
        FAIL(
            "registry op(s) not backed by a .def row or the runtime allowlist: "
            << joined(unexpected_in_registry));
    }
}

}  // namespace

TEST_SUITE("op_parity") {
    TEST_CASE(
        "every exported_series_ops.def row is registered, and vice versa") {
        check_bijection(series_def_names(), runtime_registered_series_ops(),
                        {OpKind::Series, OpKind::Aggregate}, frame_def_names());
    }

    TEST_CASE(
        "every exported_frame_ops.def row is registered, and vice versa") {
        check_bijection(frame_def_names(), runtime_registered_frame_ops(),
                        {OpKind::Frame});
    }

    TEST_CASE("every exported_lazy_ops.def row is registered, and vice versa") {
        check_bijection(lazy_def_names(), {}, {OpKind::Lazy});
    }

    TEST_CASE("every .def row's function is an exported C ABI symbol") {
        dstd::Set<dstd::String> hidden;
        for (const auto& fn : def_fn_symbols()) {
            if (!is_exported(fn)) hidden.insert(fn);
        }
        INFO(def_fn_symbols().size() << " .def functions checked");
        if (!hidden.empty()) {
            FAIL(
                ".def function(s) not exported from the C ABI (reachable "
                "through dftu_op_run, but not linkable by a plugin): "
                << joined(hidden));
        }
    }
}
