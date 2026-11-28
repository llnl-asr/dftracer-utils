// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_SCHEMA_CHECKS_H
#define DFTRACER_UTILS_TESTS_PLUGINS_SCHEMA_CHECKS_H

#include <dftracer/utils/dataframe/types.h>
#include <doctest/doctest.h>

namespace dftracer::utils::plugin_test {

// The "ts" field a provider declares as a Timestamp in UTC, in milliseconds.
inline void check_utc_milli_ts(const dataframe::Field& field) {
    CHECK(field.name == "ts");
    CHECK(field.type.id == dataframe::TypeId::Timestamp);
    CHECK(field.type.time_unit() == dataframe::TimeUnit::Milli);
    CHECK(field.type.timezone() == "UTC");
}

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_SCHEMA_CHECKS_H
