// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DUQL_REGISTERED_OPS_H
#define DFTRACER_UTILS_TESTS_DUQL_REGISTERED_OPS_H

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

namespace duql_test {

/// The plugin ops that `add` registered, unregistered when the holder goes.
class RegisteredOps {
   public:
    RegisteredOps() = default;
    RegisteredOps(const RegisteredOps&) = delete;
    RegisteredOps& operator=(const RegisteredOps&) = delete;
    ~RegisteredOps() {
        for (const auto* name : names_) dftu_op_unregister(name);
    }

    void add(dftracer::utils::dstd::Span<const dftu_op_desc> ops) {
        for (const dftu_op_desc& op : ops) {
            REQUIRE(dftu_op_register(&op) == 0);
            names_.push_back(op.name);
        }
    }

   private:
    dftracer::utils::dstd::Vector<decltype(dftu_op_desc::name)> names_;
};

}  // namespace duql_test

#endif  // DFTRACER_UTILS_TESTS_DUQL_REGISTERED_OPS_H
