// SPDX-License-Identifier: MIT
#include <arpa/inet.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/domains/server/origin_policy.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/fmt.h>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>

namespace dftracer::utils::domains::server {

namespace {

constexpr dstd::StringView SCHEME_END = "://";

bool matches(dstd::StringView pattern, dstd::StringView text) {
    const auto star = pattern.find('*');
    if (star == dstd::StringView::npos)
        return dstd::ascii_iequals(pattern, text);
    const auto head = pattern.substr(0, star);
    const auto tail = pattern.substr(star + 1);
    return text.size() >= head.size() + tail.size() &&
           dstd::ascii_iequals(text.substr(0, head.size()), head) &&
           dstd::ascii_iequals(text.substr(text.size() - tail.size()), tail);
}

// `host` with no port.
dstd::StringView name_of(dstd::StringView host) {
    return host.substr(
        0, host.starts_with('[') ? host.find(']') + 1 : host.find(':'));
}

}  // namespace

dstd::Result<void> OriginPolicy::allow(dstd::StringView pattern) {
    const auto scheme = pattern.find(SCHEME_END);
    const bool is_origin =
        scheme != dstd::StringView::npos && scheme > 0 &&
        pattern.size() > scheme + SCHEME_END.size() &&
        pattern.find('/', scheme + SCHEME_END.size()) == dstd::StringView::npos;
    if (pattern != "*" &&
        (!is_origin || std::count(pattern.begin(), pattern.end(), '*') > 1))
        return common::make_error<
            "'{}' is not an origin. Use a form such as https://my.site, "
            "'http://localhost:*' or '*'">(common::ErrorCode::InvalidArgument,
                                           pattern);
    patterns_.emplace_back(pattern);
    if (pattern == "*" || dstd::ascii_iequals(pattern.substr(0, 4), "http"))
        allow_host_name(dstd::String(
            is_origin ? name_of(pattern.substr(scheme + SCHEME_END.size()))
                      : pattern));
    return {};
}

void OriginPolicy::allow_machine_names(bool full_name) {
    char name[256] = {};
    if (::gethostname(name, sizeof(name) - 1) != 0) return;
    const dstd::StringView own = name;
    allow_host_name(dstd::String(own));
    allow_host_name(dstd::String(own.substr(0, own.find('.'))));
    if (!full_name) return;
    struct addrinfo hints{};
    hints.ai_flags = AI_CANONNAME;
    struct addrinfo* found = nullptr;
    if (::getaddrinfo(name, nullptr, &hints, &found) != 0) return;
    if (found->ai_canonname) allow_host_name(found->ai_canonname);
    ::freeaddrinfo(found);
}

bool OriginPolicy::allows_origin(dstd::StringView origin,
                                 dstd::StringView host) const {
    for (const dstd::StringView scheme : {"http://", "https://"})
        if (!host.empty() && origin.starts_with(scheme) &&
            dstd::ascii_iequals(origin.substr(scheme.size()), host))
            return true;
    return std::any_of(patterns_.begin(), patterns_.end(),
                       [&](dstd::StringView p) { return matches(p, origin); });
}

bool OriginPolicy::allows_host(dstd::StringView host) const {
    // An IPv6 address is in brackets, and no name starts with one.
    if (host.starts_with('[')) return true;
    const dstd::String name(name_of(host));
    struct in_addr address{};
    if (::inet_pton(AF_INET, name.c_str(), &address) == 1) return true;
    if (matches("localhost", name) || matches("*.localhost", name)) return true;
    return std::any_of(host_names_.begin(), host_names_.end(),
                       [&](dstd::StringView h) { return matches(h, name); });
}

}  // namespace dftracer::utils::domains::server
