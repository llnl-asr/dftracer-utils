// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_FUNCTION_REGISTRY_H
#define DFTRACER_UTILS_DATAFRAME_FUNCTION_REGISTRY_H

// What the scalar UDF registry and the UDAF registry share: the immutable
// record of a registered function, its binding to one call site and the list
// of records by name.

#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/singleton.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <mutex>
#include <utility>

namespace dftracer::utils::dataframe {

/// A registered function: a copy of its descriptor and name, and the library
/// behind its callbacks kept loaded until the last holder is gone.
template <class Desc>
class FunctionRecord {
   public:
    FunctionRecord(const Desc& desc, void* self,
                   dstd::SharedPtr<const void> keep_alive)
        : desc_(desc),
          name_(desc.name),
          self_(self),
          keep_alive_(std::move(keep_alive)) {
        desc_.name = name_.c_str();
    }
    FunctionRecord(const FunctionRecord&) = delete;
    FunctionRecord& operator=(const FunctionRecord&) = delete;

    dstd::StringView name() const noexcept { return name_; }
    const Desc& desc() const noexcept { return desc_; }
    void* self() const noexcept { return self_; }

   private:
    Desc desc_;
    dstd::String name_;
    void* self_;
    dstd::SharedPtr<const void> keep_alive_;
};

/// A function bound to the argument types of one call site: the `bound` of its
/// bind and the result type bind chose. Move-only; free_bound runs when it is
/// destroyed, so it must outlive everything made for it.
template <class Record>
class FunctionBinding {
   public:
    FunctionBinding(FunctionBinding&& other) noexcept
        : record_(std::move(other.record_)),
          bound_(other.bound_),
          result_(std::move(other.result_)),
          arg_count_(other.arg_count_) {
        other.bound_ = nullptr;
    }
    FunctionBinding& operator=(FunctionBinding&&) = delete;
    FunctionBinding(const FunctionBinding&) = delete;
    FunctionBinding& operator=(const FunctionBinding&) = delete;
    ~FunctionBinding() {
        if (record_ && bound_ != nullptr &&
            record_->desc().free_bound != nullptr)
            record_->desc().free_bound(bound_);
    }

    const DataType& result_type() const noexcept { return result_; }
    void* bound() const noexcept { return bound_; }
    std::uint32_t arg_count() const noexcept { return arg_count_; }

   protected:
    FunctionBinding(dstd::SharedPtr<const Record> record, void* bound,
                    DataType result, std::uint32_t arg_count) noexcept
        : record_(std::move(record)),
          bound_(bound),
          result_(std::move(result)),
          arg_count_(arg_count) {}

    const Record& record() const noexcept { return *record_; }

   private:
    dstd::SharedPtr<const Record> record_;
    void* bound_;
    DataType result_;
    std::uint32_t arg_count_;
};

/// The records of one kind of function, in registration order.
template <class Record>
class RecordList {
   public:
    /// False when a record of that name is held.
    static bool add(dstd::SharedPtr<const Record> record) {
        List& list = List::get();
        const std::lock_guard<std::mutex> lock(list.mutex);
        for (const auto& held : list.items)
            if (held->name() == record->name()) return false;
        list.items.push_back(std::move(record));
        return true;
    }

    static dstd::SharedPtr<const Record> find(dstd::StringView name) {
        List& list = List::get();
        const std::lock_guard<std::mutex> lock(list.mutex);
        for (const auto& held : list.items)
            if (held->name() == name) return held;
        return nullptr;
    }

    static dstd::Vector<dstd::String> names() {
        List& list = List::get();
        const std::lock_guard<std::mutex> lock(list.mutex);
        dstd::Vector<dstd::String> out;
        for (const auto& held : list.items) out.emplace_back(held->name());
        return out;
    }

    /// Takes out the first record that `match` accepts and returns it, or null.
    /// The last reference may drop the plugin library, so the caller releases
    /// it outside any lock of its own.
    template <class Match>
    static dstd::SharedPtr<const Record> take(Match match) {
        List& list = List::get();
        const std::lock_guard<std::mutex> lock(list.mutex);
        for (auto it = list.items.begin(); it != list.items.end(); ++it) {
            if (!match(**it)) continue;
            dstd::SharedPtr<const Record> removed = std::move(*it);
            list.items.erase(it);
            // The singleton lives to process exit, so an empty list gives
            // back its storage, or the exit check sees it as a leak.
            if (list.items.empty())
                list.items = dstd::Vector<dstd::SharedPtr<const Record>>();
            return removed;
        }
        return nullptr;
    }

   private:
    struct List {
        std::mutex mutex;
        dstd::Vector<dstd::SharedPtr<const Record>> items;

        static List& get() { return dstd::Singleton<List>::get(); }
    };
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_FUNCTION_REGISTRY_H
