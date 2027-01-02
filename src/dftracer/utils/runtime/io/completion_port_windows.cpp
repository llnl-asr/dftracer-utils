// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/no_destructor.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/runtime/io/completion_port_windows.h>
#include <dftracer/utils/runtime/io/op_queue.h>
#include <dftracer/utils/runtime/io/socket_calls_windows.h>
#include <dftracer/utils/runtime/io/socket_transfer.h>
#include <windows.h>

#include <cerrno>
#include <cstdint>
#include <iterator>
#include <mutex>
#include <utility>

namespace dftracer::utils::runtime::io {

namespace {

// An operation in progress has its user where the result goes.
PortUser& user_of(const IoOp& op) noexcept {
    return *reinterpret_cast<PortUser*>(static_cast<std::intptr_t>(op.result));
}

thread_local bool t_is_port_thread = false;

class CompletionPort {
   public:
    dstd::Result<void> add_lease();
    void drop_lease() noexcept;
    void submit(IoOp& op) noexcept;
    void ask_cancel() noexcept { ask(is_cancel_asked_); }
    void ask_end_of_receives() noexcept { ask(is_receive_check_asked_); }

   private:
    void run() noexcept;
    void start(IoOp& op) noexcept;
    void end(IoOp& op, std::uint32_t bytes) noexcept;
    void finish(PortUser& user, IoOp& op) noexcept;
    int bind(dstd::NativeSocket socket) noexcept;
    void link(IoOp& op) noexcept;
    void unlink(IoOp& op) noexcept;
    template <class Matches>
    void cancel_running(Matches matches) noexcept;
    void repair_missed_ends() noexcept;
    void ask(std::atomic<bool>& flag) noexcept;
    void wake() noexcept;
    bool has_work() const noexcept;

    std::mutex mutex_;
    // Under the mutex.
    std::size_t leases_ = 0;
    dstd::Thread thread_;

    // Set once, before the first thread.
    std::atomic<HANDLE> port_{nullptr};
    IncomingOps incoming_;
    std::atomic<bool> is_cancel_asked_{false};
    std::atomic<bool> is_receive_check_asked_{false};
    std::atomic<bool> is_stopping_{false};

    // Of the port thread.
    IoOp* running_ = nullptr;
    // Whether one of them can need `repair_missed_ends`.
    bool can_miss_ends_ = false;
    std::uint64_t last_repair_ns_ = 0;
    SendPieces pieces_;
};

CompletionPort& completion_port() noexcept {
    static dstd::NoDestructor<CompletionPort> port;
    return *port;
}

dstd::Result<void> CompletionPort::add_lease() {
    const std::lock_guard<std::mutex> lock(mutex_);
    if (leases_ == 0) {
        if (const int error = start_winsock(); error != 0)
            return dstd::Unexpected(
                dstd::internal::errno_error(-error, "start Winsock"));
        if (port_.load(std::memory_order_relaxed) == nullptr) {
            const HANDLE made =
                ::CreateIoCompletionPort(INVALID_HANDLE_VALUE, nullptr, 0, 1);
            if (made == nullptr)
                return dstd::Unexpected(dstd::internal::windows_error(
                    ::GetLastError(), "make a completion port"));
            port_.store(made, std::memory_order_release);
        }
        is_stopping_.store(false, std::memory_order_seq_cst);
        auto thread =
            dstd::Thread::try_start([this] { run(); }, "dftu-sockets");
        if (!thread) return dstd::Unexpected(std::move(thread).error());
        thread_ = std::move(*thread);
    }
    ++leases_;
    return {};
}

void CompletionPort::drop_lease() noexcept {
    const std::lock_guard<std::mutex> lock(mutex_);
    if (--leases_ != 0) return;
    is_stopping_.store(true, std::memory_order_seq_cst);
    wake();
    thread_.join();
}

void CompletionPort::submit(IoOp& op) noexcept {
    if (incoming_.push(op)) wake();
}

void CompletionPort::ask(std::atomic<bool>& flag) noexcept {
    // One packet for each time the thread takes the flag, so they do not pile
    // up while no thread runs.
    if (port_.load(std::memory_order_acquire) != nullptr &&
        !flag.exchange(true, std::memory_order_seq_cst))
        wake();
}

void CompletionPort::wake() noexcept {
    // Its loop looks at the queue and the flags before it waits.
    if (t_is_port_thread) return;
    // It fails while the system has no memory, and the thread would sleep on.
    while (!::PostQueuedCompletionStatus(port_.load(std::memory_order_acquire),
                                         0, 0, nullptr))
        ::Sleep(1);
}

bool CompletionPort::has_work() const noexcept {
    return !incoming_.empty() ||
           is_cancel_asked_.load(std::memory_order_seq_cst) ||
           is_receive_check_asked_.load(std::memory_order_seq_cst) ||
           is_stopping_.load(std::memory_order_seq_cst);
}

void CompletionPort::run() noexcept {
    t_is_port_thread = true;
    const HANDLE port = port_.load(std::memory_order_acquire);
    OVERLAPPED_ENTRY packets[64];
    OpQueue queue;
    for (;;) {
        ULONG count = 0;
        {
            const bool is_busy = has_work();
            const DWORD idle_ms = can_miss_ends_ ? CANCEL_CHECK_MS : INFINITE;
            const memory::detail::LentHeap lent(!is_busy);
            if (!::GetQueuedCompletionStatusEx(
                    port, packets, static_cast<ULONG>(std::size(packets)),
                    &count, is_busy ? 0 : idle_ms, FALSE))
                count = 0;
        }
        for (ULONG i = 0; i < count; ++i)
            if (packets[i].lpOverlapped != nullptr)
                end(op_of_request(packets[i].lpOverlapped),
                    packets[i].dwNumberOfBytesTransferred);
        incoming_.take(queue);
        while (!queue.empty()) start(queue.pop());
        if (is_cancel_asked_.exchange(false, std::memory_order_seq_cst))
            cancel_running([](const IoOp& op) {
                return user_of(op).is_cancelling.load(
                    std::memory_order_seq_cst);
            });
        if (is_receive_check_asked_.exchange(false, std::memory_order_seq_cst))
            cancel_running([](const IoOp& op) {
                return op.kind == IoOpKind::Recv && is_receive_over(op.socket);
            });
        if (can_miss_ends_) repair_missed_ends();
        if (is_stopping_.load(std::memory_order_seq_cst) &&
            running_ == nullptr && incoming_.empty())
            return;
    }
}

int CompletionPort::bind(dstd::NativeSocket socket) noexcept {
    if (::CreateIoCompletionPort(reinterpret_cast<HANDLE>(socket),
                                 port_.load(std::memory_order_relaxed), 0,
                                 0) != nullptr)
        return 0;
    // ERROR_INVALID_PARAMETER is a socket that has a port, which is ours, or
    // one that is not valid, which the start refuses.
    const DWORD error = ::GetLastError();
    return error == ERROR_INVALID_PARAMETER
               ? 0
               : dstd::internal::errno_from_windows(error);
}

void CompletionPort::start(IoOp& op) noexcept {
    PortUser& user = user_of(op);
    const bool can_wait = can_wait_for_peer(op.kind);
    if (can_wait) {
        const int error = user.is_cancelling.load(std::memory_order_seq_cst)
                              ? ECANCELED
                              : bind(op.socket);
        if (error != 0) {
            fail_socket_op(op, error);
            finish(user, op);
            return;
        }
    }
    if (start_socket_op(op, pieces_, 0)) {
        link(op);
        can_miss_ends_ = can_miss_ends_ || op.can_miss_end;
        return;
    }
    if (op.kind == IoOpKind::Shutdown && op.side == ShutdownSide::Receive &&
        op.result == 0)
        ask_end_of_receives();
    finish(user, op);
}

void CompletionPort::end(IoOp& op, std::uint32_t bytes) noexcept {
    PortUser& user = user_of(op);
    if (!end_socket_op(op, bytes,
                       !user.is_cancelling.load(std::memory_order_seq_cst),
                       0)) {
        can_miss_ends_ = can_miss_ends_ || op.can_miss_end;
        return;
    }
    unlink(op);
    finish(user, op);
}

void CompletionPort::finish(PortUser& user, IoOp& op) noexcept {
    op.complete(op);
    user.in_flight.fetch_sub(1, std::memory_order_acq_rel);
}

void CompletionPort::link(IoOp& op) noexcept {
    op.prev = nullptr;
    op.next = running_;
    if (running_ != nullptr) running_->prev = &op;
    running_ = &op;
}

void CompletionPort::unlink(IoOp& op) noexcept {
    (op.prev != nullptr ? op.prev->next : running_) = op.next;
    if (op.next != nullptr) op.next->prev = op.prev;
}

template <class Matches>
void CompletionPort::cancel_running(Matches matches) noexcept {
    for (IoOp* op = running_; op != nullptr; op = op->next)
        if (matches(*op)) cancel_socket_op(*op);
}

void CompletionPort::repair_missed_ends() noexcept {
    const std::uint64_t now = dstd::steady_now_ns();
    if (now - last_repair_ns_ < CANCEL_CHECK_MS * std::uint64_t{1000000})
        return;
    last_repair_ns_ = now;
    can_miss_ends_ = false;
    for (IoOp* op = running_; op != nullptr; op = op->next) {
        if (!op->can_miss_end) continue;
        can_miss_ends_ = true;
        repair_missed_end(*op);
    }
}

}  // namespace

dstd::Result<void> PortLease::take(PortUser& user) {
    if (user_ != nullptr)
        return dstd::Unexpected(
            dstd::internal::errno_error(EALREADY, "take a port"));
    auto added = completion_port().add_lease();
    if (added) user_ = &user;
    return added;
}

void PortLease::release() noexcept {
    if (user_ == nullptr) return;
    user_ = nullptr;
    completion_port().drop_lease();
}

void PortLease::submit(IoOp& op) noexcept {
    user_->in_flight.fetch_add(1, std::memory_order_acq_rel);
    op.result = reinterpret_cast<std::intptr_t>(user_);
    completion_port().submit(op);
}

void PortLease::cancel_pending() noexcept {
    user_->is_cancelling.store(true, std::memory_order_seq_cst);
    completion_port().ask_cancel();
}

void end_shut_receives() noexcept { completion_port().ask_end_of_receives(); }

}  // namespace dftracer::utils::runtime::io
