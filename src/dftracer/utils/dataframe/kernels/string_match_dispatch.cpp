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

const common::JccBuilds<StringMatch>& string_match_builds() {
    static constexpr common::JccBuilds<StringMatch> BUILDS{
        &plain::table, &jcc_table, "string kernels"};
    return BUILDS;
}

const StringMatch& string_match() {
    static const StringMatch& chosen =
        common::resolve_process_jcc_variant(string_match_builds());
    return chosen;
}

}  // namespace dftracer::utils::dataframe::kernels
