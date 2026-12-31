// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_CORE_IN_USE_H
#define DFTRACER_UTILS_PYTHON_CORE_IN_USE_H

#include <atomic>

namespace dftracer::utils::python::core {

/// Takes the flag of an object that one thread at a time may use. When another
/// call has it, @ref held is false and the caller raises an error.
class InUse {
   public:
    explicit InUse(std::atomic<bool> &busy) : busy_(busy) {
        bool idle = false;
        held_ = busy_.compare_exchange_strong(idle, true);
    }
    ~InUse() {
        if (held_) busy_.store(false);
    }
    InUse(const InUse &) = delete;
    InUse &operator=(const InUse &) = delete;
    bool held() const { return held_; }

   private:
    std::atomic<bool> &busy_;
    bool held_;
};

}  // namespace dftracer::utils::python::core

#endif  // DFTRACER_UTILS_PYTHON_CORE_IN_USE_H
