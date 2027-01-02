// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/export.h>

static int calls;

DFTU_EXPORT int fixture_count(void) { return ++calls; }
