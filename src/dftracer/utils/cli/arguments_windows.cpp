// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <fcntl.h>
#include <io.h>
#include <process.h>

#include <cstddef>
#include <cstdio>
#include <cwchar>

namespace dftracer::utils::cli {

namespace {

/// The arguments of this program in UTF-8, in place of those in the code page
/// of the user. The C runtime reads __argv for main after this object is made.
class Arguments {
   public:
    Arguments() {
        if (::_configure_wide_argv(_crt_argv_unexpanded_arguments) != 0)
            dstd::fatal("arguments", "cannot read the command line");
        // The count is the one of the wide arguments now. In the code page of
        // the user a letter can turn into a quote, so there can be fewer.
        const auto count = static_cast<std::size_t>(__argc);
        texts_.reserve(count);
        argv_.reserve(count + 1);
        for (std::size_t i = 0; i < count; ++i) {
            const wchar_t* text = __wargv[i];
            texts_.push_back(dstd::internal::narrow(text, std::wcslen(text)));
            argv_.push_back(texts_.back().data());
        }
        argv_.push_back(nullptr);
        before_ = __argv;
        __argv = argv_.data();
        // An output has the same bytes on each system, with no '\r' added.
        (void)::_setmode(::_fileno(stdout), _O_BINARY);
    }
    // The debug C runtime frees its own array at the end.
    ~Arguments() { __argv = before_; }

   private:
    char** before_ = nullptr;
    dstd::Vector<dstd::String> texts_;
    dstd::Vector<char*> argv_;
};

const Arguments g_arguments;

}  // namespace

}  // namespace dftracer::utils::cli
