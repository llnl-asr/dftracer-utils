// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_FAILURE_CHECK_H
#define DFTRACER_UTILS_TESTS_PLUGINS_FAILURE_CHECK_H
// Checks that an error text holds every given word.

#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <plugins/plugin_load.h>

namespace dftracer::utils::plugin_test {

template <class... Words>
void check_has_all(dstd::StringView text, Words... words) {
    for (const dstd::StringView word : {dstd::StringView(words)...}) {
        INFO(word);
        CHECK(has(text, word));
    }
}

// `got` is a result that must hold an error whose message has every word.
template <class Result, class... Words>
void check_refused(const Result& got, Words... words) {
    REQUIRE_FALSE(got.has_value());
    check_has_all(got.error().message(), words...);
}

}  // namespace dftracer::utils::plugin_test

#endif
