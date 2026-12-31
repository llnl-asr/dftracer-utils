// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_SHARED_LIBRARY_H
#define DFTRACER_UTILS_DSTD_SHARED_LIBRARY_H

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>

#include <utility>

namespace dftracer::utils::dstd {

/// Who finds the symbols of a library that is opened. On Windows a library
/// names the ones it imports from, so both are the same there.
enum class SymbolScope : bool { Private, Global };

/// A library opened while the program runs. The destructor closes it.
class SharedLibrary {
   public:
    SharedLibrary() = default;
    SharedLibrary(SharedLibrary&& other) noexcept
        : handle_(std::exchange(other.handle_, nullptr)) {}
    SharedLibrary& operator=(SharedLibrary&& other) noexcept {
        SharedLibrary moved(std::move(other));
        std::swap(handle_, moved.handle_);
        return *this;
    }
    ~SharedLibrary();

    /// Opens the file @p path with every symbol it needs, or the library of
    /// that name on the search path of the system when @p path has no folder.
    static Expected<SharedLibrary, Error> open(
        CStringView path, SymbolScope scope = SymbolScope::Private);
    /// The library @p path if this process holds it already, else an empty one.
    static SharedLibrary find_open(CStringView path) noexcept;

    bool is_open() const noexcept { return handle_ != nullptr; }
    /// The exported symbol @p name, or null.
    void* symbol(CStringView name) const noexcept;
    /// The exported function @p name, or null.
    template <class Fn>
    Fn function(CStringView name) const noexcept {
        return reinterpret_cast<Fn>(symbol(name));
    }
    /// Keeps the library until the process ends.
    void release() noexcept { handle_ = nullptr; }

   private:
    explicit SharedLibrary(void* handle) noexcept : handle_(handle) {}

    void* handle_ = nullptr;
};

/// The file name of the library @p name, such as "libm.so" for "m".
String shared_library_name(StringView name);

/// Where the program or library that holds @p address starts in memory, or null
/// when none does.
const void* module_base(const void* address) noexcept;

/// The file of the program or library that holds @p address, empty when it is
/// not known.
Path module_path(const void* address);

/// Lets libraries that are opened later find the symbols of the one that holds
/// @p address. A library that Python opened hides them on Linux.
void share_symbols(const void* address) noexcept;

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_SHARED_LIBRARY_H
