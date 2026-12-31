// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/shared_library.h>
#include <dlfcn.h>

namespace dftracer::utils::dstd {

SharedLibrary::~SharedLibrary() {
    if (handle_ != nullptr) (void)::dlclose(handle_);
}

Expected<SharedLibrary, Error> SharedLibrary::open(CStringView path,
                                                   SymbolScope scope) {
    void* const handle = ::dlopen(
        path.c_str(),
        RTLD_NOW | (scope == SymbolScope::Global ? RTLD_GLOBAL : RTLD_LOCAL));
    if (handle != nullptr) return SharedLibrary(handle);
    const char* const why = ::dlerror();
    return Unexpected(Error::from_format<"{}">(
        Condition::Io,
        StringView(why != nullptr ? why : "unknown error of dlopen")));
}

SharedLibrary SharedLibrary::find_open(CStringView path) noexcept {
    return SharedLibrary(::dlopen(path.c_str(), RTLD_NOW | RTLD_NOLOAD));
}

void* SharedLibrary::symbol(CStringView name) const noexcept {
    // A null handle asks dlsym for the symbols of the whole program.
    return handle_ != nullptr ? ::dlsym(handle_, name.c_str()) : nullptr;
}

String shared_library_name(StringView name) {
#if defined(__APPLE__)
    return fmt<"lib{}.dylib">(name);
#else
    return fmt<"lib{}.so">(name);
#endif
}

const void* module_base(const void* address) noexcept {
    Dl_info info{};
    return ::dladdr(address, &info) != 0 ? info.dli_fbase : nullptr;
}

Path module_path(const void* address) {
    Dl_info info{};
    if (::dladdr(address, &info) == 0 || info.dli_fname == nullptr) return {};
    return Path(info.dli_fname);
}

void share_symbols(const void* address) noexcept {
    Dl_info info{};
    if (::dladdr(address, &info) == 0 || info.dli_fname == nullptr) return;
    // It is open already, so this only changes who finds its symbols. Nothing
    // closes it again.
    (void)::dlopen(info.dli_fname, RTLD_NOW | RTLD_GLOBAL | RTLD_NOLOAD);
}

}  // namespace dftracer::utils::dstd
