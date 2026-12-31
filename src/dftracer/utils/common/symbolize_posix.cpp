// SPDX-License-Identifier: MIT
#include <cxxabi.h>
#include <dftracer/utils/common/symbolize_internal.h>
#include <dlfcn.h>

#include <cstdlib>

namespace dftracer::utils::common::detail {

FoundSymbol find_symbol(const void* address) {
    FoundSymbol found;
    Dl_info info;
    if (dladdr(address, &info) == 0) return found;
    if (info.dli_sname != nullptr) {
        int status = 0;
        char* const name =
            abi::__cxa_demangle(info.dli_sname, nullptr, nullptr, &status);
        found.name = status == 0 && name != nullptr ? name : info.dli_sname;
        std::free(name);
    } else if (info.dli_fbase != nullptr) {
        found.has_module = true;
        if (info.dli_fname != nullptr) found.module = info.dli_fname;
        found.offset = static_cast<std::uint64_t>(
            static_cast<const char*>(address) -
            static_cast<const char*>(info.dli_fbase));
    }
    return found;
}

}  // namespace dftracer::utils::common::detail
