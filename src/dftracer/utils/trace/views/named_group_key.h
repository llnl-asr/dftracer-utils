// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_NAMED_GROUP_KEY_H
#define DFTRACER_UTILS_TRACE_VIEWS_NAMED_GROUP_KEY_H

#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/views/view.h>

namespace dftracer::utils::trace::views {

/// The group key that a fixed name asks for, such as "name", "pid" or
/// "file_path"; nullopt for any other text, an "arg:" key included.
inline dstd::Optional<GroupKey> named_group_key(dstd::StringView name) {
    struct Named {
        dstd::StringView name;
        GroupKey (*make)();
    };
    static constexpr Named KEYS[] = {{"name", GroupKey::name},
                                     {"cat", GroupKey::cat},
                                     {"pid", GroupKey::pid},
                                     {"tid", GroupKey::tid},
                                     {"fhash", GroupKey::fhash},
                                     {"hhash", GroupKey::hhash},
                                     {"io_cat", GroupKey::io_cat},
                                     {"acc_pat", GroupKey::acc_pat},
                                     {"file_path", GroupKey::file_path},
                                     {"file_name", GroupKey::file_name},
                                     {"host_name", GroupKey::host_name},
                                     {"rank", GroupKey::rank}};
    for (const Named& key : KEYS)
        if (name == key.name) return key.make();
    return dstd::nullopt;
}

}  // namespace dftracer::utils::trace::views

#endif  // DFTRACER_UTILS_TRACE_VIEWS_NAMED_GROUP_KEY_H
