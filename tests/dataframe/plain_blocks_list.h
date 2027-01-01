// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_PLAIN_BLOCKS_LIST_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_PLAIN_BLOCKS_LIST_H

#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>

#include <algorithm>
#include <cstddef>

namespace dftracer::utils::dataframe::op_inputs {

/// The places of data/plain_blocks.txt for each "<operation> <kind>". The names
/// of the Python methods are for plain_blocks.py.
inline dstd::Map<dstd::String, int> known_places() {
    dstd::Map<dstd::String, int> out;
    const auto text = dstd::fs::read_file(PLAIN_BLOCKS_PATH);
    REQUIRE(text);
    dstd::StringView left(*text);
    while (!left.empty()) {
        const dstd::StringView all = left.substr(0, left.find('\n'));
        left.remove_prefix(std::min(all.size() + 1, left.size()));
        if (!all.starts_with("dftu")) continue;
        const std::size_t colon = all.find(':');
        REQUIRE(colon != dstd::StringView::npos);
        dstd::StringView kinds = all.substr(colon + 1);
        while (!kinds.empty()) {
            kinds.remove_prefix(1);
            const std::size_t space = std::min(kinds.find(' '), kinds.size());
            const dstd::StringView kind = kinds.substr(0, space);
            const std::size_t is = kind.find('=');
            REQUIRE(is != dstd::StringView::npos);
            int places = 0;
            for (const char digit : kind.substr(is + 1))
                places = places * 10 + (digit - '0');
            out[dstd::fmt<"{} {}">(all.substr(0, colon), kind.substr(0, is))] =
                places;
            kinds.remove_prefix(space);
        }
    }
    return out;
}

}  // namespace dftracer::utils::dataframe::op_inputs

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_PLAIN_BLOCKS_LIST_H
