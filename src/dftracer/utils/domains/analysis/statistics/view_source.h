// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_ANALYSIS_STATISTICS_VIEW_SOURCE_H
#define DFTRACER_UTILS_DOMAINS_ANALYSIS_STATISTICS_VIEW_SOURCE_H

#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/view.h>

#include <utility>

namespace dftracer::utils::domains::analysis::statistics {

/// The trace files a statistics view reads: one file with its index, or many
/// files. Holds a source, not a result. `Derived` must be default
/// constructible.
template <class Derived>
class ViewSource {
   public:
    static Derived from_file(dstd::String file, dstd::String index = "") {
        Derived s;
        s.file_ = std::move(file);
        s.index_ = std::move(index);
        return s;
    }
    static Derived from_files(dstd::Vector<trace::views::ViewFile> files) {
        Derived s;
        s.files_ = std::move(files);
        s.multi_ = true;
        return s;
    }

    /// A fresh View over this source.
    trace::views::View view() const {
        return multi_ ? trace::views::View::from_files(files_)
                      : trace::views::View::from_file(file_, index_);
    }

   private:
    dstd::String file_, index_;
    dstd::Vector<trace::views::ViewFile> files_;
    bool multi_ = false;
};

}  // namespace dftracer::utils::domains::analysis::statistics

#endif  // DFTRACER_UTILS_DOMAINS_ANALYSIS_STATISTICS_VIEW_SOURCE_H
