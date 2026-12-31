// SPDX-License-Identifier: MIT
#include <dftracer/utils/memory/detail/manager.h>

#ifdef _MSC_VER
// cl has no constructor priority. This area starts before the one of the
// other files.
#pragma warning(disable : 4073)
#pragma init_seg(lib)
#endif

namespace {

// Does for a sanitizer build what init() of global_new.cpp does. The manager
// registers the exit check when it is made, so it is made before any static
// that owns blocks; priority 101 runs before the executable's constructors, so
// the check runs after its static destructors.
#ifndef _MSC_VER
[[gnu::constructor(101)]]
#endif
void init() {
    (void)dftracer::utils::memory::detail::Manager::get();
    dftracer::utils::memory::detail::rearm_exit_check();
}

#ifdef _MSC_VER
[[maybe_unused]] const bool g_armed = (init(), true);
#endif

}  // namespace
