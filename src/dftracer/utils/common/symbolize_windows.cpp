// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/symbolize_internal.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/no_destructor.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/dstd/vector.h>
// After windows.h.
#include <dbghelp.h>

#include <cstddef>
#include <mutex>
#include <new>
#include <type_traits>

namespace dftracer::utils::common::detail {

namespace {

dstd::Vector<wchar_t> file_of(HMODULE module) {
    dstd::Vector<wchar_t> path(MAX_PATH);
    for (;;) {
        const DWORD size = ::GetModuleFileNameW(
            module, path.data(), static_cast<DWORD>(path.size()));
        if (size < path.size()) {
            path.resize(size);
            return path;
        }
        path.resize(path.size() * 2);
    }
}

// The folder of the library that holds this code, or of the program.
dstd::Vector<wchar_t> own_folder() {
    static const char inside = 0;
    HMODULE own = nullptr;
    (void)::GetModuleHandleExW(GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS |
                                   GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT,
                               reinterpret_cast<const wchar_t*>(&inside), &own);
    dstd::Vector<wchar_t> path = file_of(own);
    while (!path.empty() && path.back() != L'\\') path.pop_back();
    path.push_back(L'\0');
    return path;
}

// The part of dbghelp.dll that reads names from the .pdb files. Loaded at the
// first use, so a tool that asks for no name does not pay for it.
class SymbolReader {
   public:
    SymbolReader() noexcept {
        const HMODULE library = ::LoadLibraryExW(L"dbghelp.dll", nullptr,
                                                 LOAD_LIBRARY_SEARCH_SYSTEM32);
        if (library == nullptr) return;
        const auto load = [library](auto& function, dstd::CStringView name) {
            function =
                reinterpret_cast<std::remove_reference_t<decltype(function)>>(
                    reinterpret_cast<void*>(
                        ::GetProcAddress(library, name.c_str())));
            return function != nullptr;
        };
        decltype(&::SymSetOptions) set_options = nullptr;
        decltype(&::SymGetOptions) get_options = nullptr;
        decltype(&::SymInitializeW) initialize = nullptr;
        if (!load(set_options, "SymSetOptions") ||
            !load(get_options, "SymGetOptions") ||
            !load(initialize, "SymInitializeW") ||
            !load(refresh_, "SymRefreshModuleList") ||
            !load(from_address_, "SymFromAddrW"))
            return;
        // Its own handle, as a session of another library in this process would
        // refuse the one from GetCurrentProcess.
        const HANDLE self = ::GetCurrentProcess();
        if (::DuplicateHandle(self, self, self, &session_, 0, FALSE,
                              DUPLICATE_SAME_ACCESS) == 0)
            return;
        (void)set_options(get_options() | SYMOPT_UNDNAME |
                          SYMOPT_DEFERRED_LOADS | SYMOPT_FAIL_CRITICAL_ERRORS |
                          SYMOPT_NO_PROMPTS);
        // It also looks where the linker put a .pdb file. Without a folder here
        // it would ask the servers in _NT_SYMBOL_PATH, which can be slow.
        is_ready_ = initialize(session_, own_folder().data(), TRUE) != 0;
    }

    dstd::String name_of(const void* address) {
        if (!is_ready_) return {};
        constexpr ULONG MAX_NAME = 1024;
        alignas(SYMBOL_INFOW) std::byte
            storage[sizeof(SYMBOL_INFOW) + MAX_NAME * sizeof(wchar_t)];
        auto& symbol = *new (storage) SYMBOL_INFOW{};
        symbol.SizeOfStruct = sizeof(SYMBOL_INFOW);
        symbol.MaxNameLen = MAX_NAME;
        const auto at = reinterpret_cast<DWORD64>(address);
        DWORD64 past = 0;
        if (from_address_(session_, at, &past, &symbol) == 0) {
            // A library that came after the start of the session.
            if (refresh_(session_) == 0 ||
                from_address_(session_, at, &past, &symbol) == 0)
                return {};
        }
        // Without a .pdb file it gives the nearest exported name, which can be
        // of another function.
        if ((symbol.Flags & SYMFLAG_EXPORT) != 0 && past != 0) return {};
        return dstd::internal::narrow(symbol.Name, symbol.NameLen);
    }

   private:
    decltype(&::SymRefreshModuleList) refresh_ = nullptr;
    decltype(&::SymFromAddrW) from_address_ = nullptr;
    HANDLE session_ = nullptr;
    bool is_ready_ = false;
};

dstd::String name_of(const void* address) {
    // dbghelp.dll allows one call at a time.
    static dstd::NoDestructor<std::mutex> mutex;
    std::lock_guard<std::mutex> lock(*mutex);
    static SymbolReader reader;
    dstd::String name = reader.name_of(address);
    // The compilers mark the parts of a coroutine after its name.
    for (const dstd::StringView mark :
         {"$_ResumeCoro$", "$_InitCoro$", "$_DestroyCoro$", ".resume",
          ".destroy", ".cleanup"}) {
        const std::size_t end = dstd::StringView(name).rfind(mark);
        if (end != dstd::StringView::npos && end != 0) name.resize(end);
    }
    return name;
}

}  // namespace

FoundSymbol find_symbol(const void* address) {
    FoundSymbol found;
    // Holds the library, so that no other thread unloads it.
    HMODULE module = nullptr;
    if (::GetModuleHandleExW(GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS,
                             static_cast<const wchar_t*>(address),
                             &module) == 0)
        return found;
    found.name = name_of(address);
    if (!found.name.empty()) {
        (void)::FreeLibrary(module);
        return found;
    }
    found.has_module = true;
    const dstd::Vector<wchar_t> path = file_of(module);
    found.module = dstd::internal::narrow(path.data(), path.size());
    found.offset =
        static_cast<std::uint64_t>(static_cast<const char*>(address) -
                                   reinterpret_cast<const char*>(module));
    (void)::FreeLibrary(module);
    return found;
}

}  // namespace dftracer::utils::common::detail
