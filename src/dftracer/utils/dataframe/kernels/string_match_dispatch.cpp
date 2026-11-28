// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/cpu_features.h>
#include <dftracer/utils/common/jcc_variant.h>
#include <dftracer/utils/dataframe/kernels/string_match.h>

#ifndef DFTRACER_UTILS_HAS_JCC_VARIANT
#define DFTRACER_UTILS_HAS_JCC_VARIANT 0
#endif

namespace dftracer::utils::dataframe::kernels {

namespace {

const StringMatch* jcc_table() {
#if DFTRACER_UTILS_HAS_JCC_VARIANT
    return &jcc::table();
#else
    return nullptr;
#endif
}

}  // namespace

const StringMatch& resolve_string_match(common::JccKernels request,
                                        bool cpu_affected) {
    return common::resolve_jcc_variant(request, cpu_affected, &plain::table,
                                       &jcc_table, "string kernels");
}

const StringMatch& string_match() {
    static const StringMatch& chosen = resolve_string_match(
        common::jcc_kernels_request(), common::cpu_has_jcc_erratum());
    return chosen;
}

const StringMatch* string_match_variant(common::JccKernels kind) {
    return common::jcc_variant(kind, &plain::table, &jcc_table);
}

}  // namespace dftracer::utils::dataframe::kernels
