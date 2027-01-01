// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/server/cancel.h>
#include <dftracer/utils/domains/server/signal_handler.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/singleton.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/runtime/io/socket.h>

namespace dftracer::utils::domains::server {

bool CancelToken::cancelled() const {
    // Shutdown cancels everything, including work started without a token, so
    // Ctrl-C does not wait out a long scan.
    if (g_shutdown_requested.load(std::memory_order_acquire)) return true;
    if (!state_) return false;
    if (state_->flag.load(std::memory_order_relaxed)) return true;
    if (state_->peer_fd == dstd::INVALID_SOCKET_HANDLE) return false;
    // Probe the socket only every 16th check to keep the hot path cheap.
    if ((state_->probe_tick.fetch_add(1, std::memory_order_relaxed) & 0xF) != 0)
        return false;
    if (runtime::io::peer_has_closed(state_->peer_fd)) {
        state_->flag.store(true, std::memory_order_relaxed);
        return true;
    }
    return false;
}

CancelRegistry& CancelRegistry::instance() {
    return dstd::Singleton<CancelRegistry>::get();
}

CancelToken CancelRegistry::create(dstd::String id,
                                   dstd::NativeSocket peer_fd) {
    auto state = dstd::make_shared<CancelState>();
    state->peer_fd = peer_fd;
    if (!id.empty()) {
        std::lock_guard<std::mutex> lock(mu_);
        tokens_[std::move(id)] = state;
    }
    return CancelToken(state);
}

void CancelRegistry::remove(dstd::StringView id) {
    if (id.empty()) return;
    std::lock_guard<std::mutex> lock(mu_);
    auto it = tokens_.find(id);
    if (it != tokens_.end()) tokens_.erase(it);
}

bool CancelRegistry::cancel(dstd::StringView id) {
    if (id.empty()) return false;
    dstd::SharedPtr<CancelState> state;
    {
        std::lock_guard<std::mutex> lock(mu_);
        auto it = tokens_.find(id);
        if (it == tokens_.end()) return false;
        state = it->second;
    }
    state->flag.store(true, std::memory_order_relaxed);
    return true;
}

std::size_t CancelRegistry::size() const {
    std::lock_guard<std::mutex> lock(mu_);
    return tokens_.size();
}

}  // namespace dftracer::utils::domains::server
