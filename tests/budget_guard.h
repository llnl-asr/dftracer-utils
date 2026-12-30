// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_BUDGET_GUARD_H
#define DFTRACER_UTILS_TESTS_BUDGET_GUARD_H

#include <dftracer/utils/memory/detail/manager.h>

#include <cstddef>

namespace dftu_utils_test {

/// Puts the automatic memory budget back at its end.
struct BudgetGuard {
    BudgetGuard() = default;
    explicit BudgetGuard(std::size_t bytes) {
        dftracer::utils::memory::detail::Manager::get().set_budget(bytes);
    }
    BudgetGuard(const BudgetGuard&) = delete;
    BudgetGuard& operator=(const BudgetGuard&) = delete;
    ~BudgetGuard() {
        dftracer::utils::memory::detail::Manager::get().set_budget(0);
    }
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_BUDGET_GUARD_H
