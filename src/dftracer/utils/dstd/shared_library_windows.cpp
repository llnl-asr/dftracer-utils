// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/dstd/shared_library.h>
#include <dftracer/utils/dstd/vector.h>
#include <windows.h>

namespace dftracer::utils::dstd {

namespace {

HMODULE module_of(const void* address) noexcept {
    HMODULE found = nullptr;
    (void)::GetModuleHandleExW(GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS |
                                   GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT,
                               static_cast<const wchar_t*>(address), &found);
    return found;
}

bool is_bare(PathView name) { return name.filename() == name.str(); }

// What the loader gets for @p name. A path with a folder is one from the
// current directory, as on Unix. A bare name stays bare at any length, so that
// the search of the system finds it, which never looks in that directory.
Expected<Vector<wchar_t>, Error> loader_name(CStringView name) {
    Vector<wchar_t> wide;
    DWORD error = 0;
    if (is_bare(name.view())) {
        error = internal::widen(name, wide);
    } else {
        const auto absolute = fs::absolute(name.view());
        if (!absolute) return Unexpected(absolute.error());
        const internal::WidePath path(absolute->str());
        error = path.error();
        wide.assign(path.c_str(), path.c_str() + path.size() + 1);
    }
    if (error != 0) return Unexpected(internal::windows_error(error, name));
    return wide;
}

}  // namespace

SharedLibrary::~SharedLibrary() {
    if (handle_ != nullptr) (void)::FreeLibrary(static_cast<HMODULE>(handle_));
}

Expected<SharedLibrary, Error> SharedLibrary::open(CStringView path,
                                                   SymbolScope) {
    const auto name = loader_name(path);
    if (!name) return Unexpected(name.error());
    // The libraries it needs come from its own folder first. That flag wants a
    // full path.
    const DWORD flags =
        LOAD_LIBRARY_SEARCH_DEFAULT_DIRS |
        (is_bare(path.view()) ? 0 : LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR);
    if (const HMODULE module = ::LoadLibraryExW(name->data(), nullptr, flags))
        return SharedLibrary(module);
    return Unexpected(internal::windows_error(::GetLastError(), path));
}

SharedLibrary SharedLibrary::find_open(CStringView path) noexcept {
    HMODULE found = nullptr;
    if (const auto name = loader_name(path))
        (void)::GetModuleHandleExW(0, name->data(), &found);
    return SharedLibrary(found);
}

void* SharedLibrary::symbol(CStringView name) const noexcept {
    if (handle_ == nullptr) return nullptr;
    return reinterpret_cast<void*>(
        ::GetProcAddress(static_cast<HMODULE>(handle_), name.c_str()));
}

String shared_library_name(StringView name) { return fmt<"{}.dll">(name); }

const void* module_base(const void* address) noexcept {
    return module_of(address);
}

Path module_path(const void* address) {
    const HMODULE module = module_of(address);
    return module == nullptr ? Path() : Path(internal::module_file(module));
}

void share_symbols(const void*) noexcept {}

}  // namespace dftracer::utils::dstd
