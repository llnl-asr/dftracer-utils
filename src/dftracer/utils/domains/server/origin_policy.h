// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_ORIGIN_POLICY_H
#define DFTRACER_UTILS_DOMAINS_SERVER_ORIGIN_POLICY_H

#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

namespace dftracer::utils::domains::server {

/// Decides which web pages may read the server. A page of the server itself
/// and a VS Code webview always may.
class OriginPolicy {
   public:
    /// Also allow the pages of `pattern`: an origin such as
    /// "https://my.site:8080", where one `*` stands for any text, or "*" alone
    /// for every page. An InvalidArgument error when it is neither.
    dstd::Result<void> allow(dstd::StringView pattern);

    /// Also answer requests for the host name `name`, on any port.
    void allow_host_name(dstd::String name) {
        host_names_.push_back(std::move(name));
    }

    /// Also answer requests for the names of this machine. With `full_name`
    /// it asks the resolver for the name with the domain, which can wait for
    /// the network.
    void allow_machine_names(bool full_name);

    /// `host` is the Host header of the same request.
    bool allows_origin(dstd::StringView origin, dstd::StringView host) const;

    /// False for a host name that the server does not know. A website can
    /// point its own name at this server, and its page is then of the same
    /// origin. An address or localhost cannot be used that way.
    bool allows_host(dstd::StringView host) const;

   private:
    dstd::Vector<dstd::String> patterns_{"vscode-webview://*"};
    dstd::Vector<dstd::String> host_names_;
};

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_ORIGIN_POLICY_H
