// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_CANCEL_H
#define DFTRACER_UTILS_DOMAINS_SERVER_CANCEL_H

#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/string.h>

#include <atomic>
#include <cstdint>
#include <mutex>

namespace dftracer::utils::domains::server {

/// Shared state behind a @ref dftracer::utils::domains::server::CancelToken
/// "CancelToken": the cancel flag plus, optionally, the peer socket so a
/// running handler can notice a client disconnect.
struct CancelState {
    std::atomic<bool> flag{false};
    dstd::NativeSocket peer_fd = dstd::INVALID_SOCKET_HANDLE;
    std::atomic<std::uint32_t> probe_tick{0};
};

/// Cooperative cancellation handle for one in-flight request. Cheap to copy;
/// handlers check `cancelled()` at loop boundaries and bail out. A
/// default-constructed token is never cancelled.
class CancelToken {
   public:
    CancelToken() = default;
    explicit CancelToken(dstd::SharedPtr<CancelState> state)
        : state_(std::move(state)) {}

    /// True if cancellation was requested, or (when a peer fd is set) the
    /// client has disconnected. The disconnect check is a throttled
    /// non-blocking probe.
    bool cancelled() const;
    void cancel() const {
        if (state_) state_->flag.store(true, std::memory_order_relaxed);
    }
    explicit operator bool() const { return static_cast<bool>(state_); }

   private:
    dstd::SharedPtr<CancelState> state_;
};

/// Process-global map of request id -> cancel state. Requests register under a
/// client-supplied id for the duration of the handler; a separate cancel
/// request (on another connection) flips the flag by id.
class CancelRegistry {
   public:
    static CancelRegistry& instance();

    /// An empty id yields an unregistered token, still usable for
    /// disconnect-driven cancellation. A `peer_fd` enables the disconnect
    /// probe.
    CancelToken create(dstd::String id, dstd::NativeSocket peer_fd =
                                            dstd::INVALID_SOCKET_HANDLE);
    void remove(dstd::StringView id);
    bool cancel(dstd::StringView id);
    std::size_t size() const;

   private:
    mutable std::mutex mu_;
    dstd::Map<dstd::String, dstd::SharedPtr<CancelState>> tokens_;
};

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_CANCEL_H
