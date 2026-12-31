// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_LIST_CHANGE_H
#define DFTRACER_UTILS_ARTIFACT_LIST_CHANGE_H

#include <dftracer/utils/artifact/item_list.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// One call of a Writer, which its commit plays on the list that is there then.
struct ListChange {
    enum class Act : std::uint8_t { Put, PutPartition, Remove };

    Act act = Act::Put;
    /// Its `offset`, and that of `partition`, count from the first byte that
    /// the Writer packed. For PutPartition only `item` counts, with the
    /// `num_partitions` that the call gave, and for Remove only its name.
    Entry entry;
    dstd::Vector<ListNode> schema;
    Partition partition;
};

/// Plays @p changes in order on @p list. The packed bytes of the Writer lie
/// from @p base on. A part file that no partition uses any more goes to the end
/// of the dropped ones, with no time. Gives whether a table got a schema or
/// another one. After an error the list is of no use.
dstd::Result<bool> play(ItemList& list, dstd::Span<ListChange> changes,
                        std::uint64_t base);

/// Puts the part file of @p partition, when it has one, at the end of those
/// that @p list dropped, with no time.
void drop_part(ItemList& list, const Partition& partition);

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_LIST_CHANGE_H
