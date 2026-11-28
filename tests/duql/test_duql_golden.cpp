// SPDX-License-Identifier: MIT
// Every filter string from the tests and docs, recorded with the parser that
// duql replaced: each must parse to the same printed tree, or fail as before.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/duql/parser.h>
#include <doctest/doctest.h>
#include <duql/golden.h>
#include <simdjson.h>
#include <testing_utilities.h>

#include <fstream>
#include <string>

using namespace dftracer::utils;

TEST_CASE("the golden filters keep their trees") {
    std::size_t checked = 0;
    duql_test::for_each_golden_row([&](simdjson::dom::element row) {
        const dstd::String q(row["q"].get_string().value());
        const bool ok = row["ok"].get_bool().value();
        const auto tree = dftracer::utils::duql::parse(q);
        CAPTURE(q);
        CHECK(tree.has_value() == ok);
        if (ok && tree)
            CHECK(dftracer::utils::duql::detail::to_string(**tree) ==
                  dstd::String(row["tree"].get_string().value()));
        ++checked;
    });
    CHECK(checked > 300);
}
