// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/file_probe.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/runtime/io/io_ring_windows.h>
#include <dftracer/utils/runtime/io/op_queue.h>
#include <ioringapi.h>
#include <windows.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace dftracer::utils::runtime::io {

namespace {

constexpr UINT32 SUBMISSION_ENTRIES = 64;
constexpr UINT32 COMPLETION_ENTRIES = 2 * SUBMISSION_ENTRIES;
// The first version that writes.
constexpr IORING_VERSION RING_VERSION = IORING_VERSION_3;
constexpr DWORD LEAVE_WAIT_MS = 10;
// The completion of a cancel request. An operation has its address.
constexpr UINT_PTR CANCEL_TAG = 0;

/// The ring functions, which Windows 10 does not have.
struct RingCalls {
    decltype(&::QueryIoRingCapabilities) capabilities;
    decltype(&::CreateIoRing) create;
    decltype(&::GetIoRingInfo) info;
    decltype(&::SetIoRingCompletionEvent) set_event;
    decltype(&::BuildIoRingReadFile) read;
    decltype(&::BuildIoRingWriteFile) write;
    decltype(&::BuildIoRingCancelRequest) cancel;
    decltype(&::SubmitIoRing) submit;
    decltype(&::PopIoRingCompletion) pop;
    decltype(&::CloseIoRing) close;
    bool are_usable;
};

RingCalls find_ring_calls() noexcept {
    RingCalls calls{};
    const HMODULE library = ::GetModuleHandleW(L"kernelbase.dll");
    if (library == nullptr) return calls;
    const auto find = [library](auto& call, dstd::CStringView name) {
        call = reinterpret_cast<std::remove_reference_t<decltype(call)>>(
            reinterpret_cast<void*>(::GetProcAddress(library, name.c_str())));
        return call != nullptr;
    };
    if (!find(calls.capabilities, "QueryIoRingCapabilities") ||
        !find(calls.create, "CreateIoRing") ||
        !find(calls.info, "GetIoRingInfo") ||
        !find(calls.set_event, "SetIoRingCompletionEvent") ||
        !find(calls.read, "BuildIoRingReadFile") ||
        !find(calls.write, "BuildIoRingWriteFile") ||
        !find(calls.cancel, "BuildIoRingCancelRequest") ||
        !find(calls.submit, "SubmitIoRing") ||
        !find(calls.pop, "PopIoRingCompletion") ||
        !find(calls.close, "CloseIoRing"))
        return calls;
    IORING_CAPABILITIES found{};
    calls.are_usable =
        SUCCEEDED(calls.capabilities(&found)) &&
        found.MaxVersion >= RING_VERSION &&
        (found.FeatureFlags & IORING_FEATURE_SET_COMPLETION_EVENT) != 0;
    return calls;
}

const RingCalls& ring_calls() noexcept {
    static const RingCalls calls = find_ring_calls();
    return calls;
}

IORING_HANDLE_REF file_of(const IoOp& op) noexcept {
    return IoRingHandleRefFromHandle(dstd::internal::to_system(op.handle));
}

std::int64_t negative_errno(HRESULT error) noexcept {
    const DWORD code = HRESULT_FACILITY(error) == FACILITY_WIN32
                           ? static_cast<DWORD>(HRESULT_CODE(error))
                           : DWORD{ERROR_GEN_FAILURE};
    return -dstd::internal::errno_from_windows(code);
}

// Set while this thread holds the lock of another worker's ring. Waiting for
// the own lock then can deadlock, as that worker may hold it and wait for its
// own.
thread_local bool t_reaps_other_ring = false;

}  // namespace

struct WorkerRings::WorkerRing {
    // Held for each call on the ring and for `backlog`.
    alignas(DFTRACER_UTILS_OPTIMAL_ALIGNMENT) std::atomic<bool> locked{false};
    std::atomic<bool> live{false};
    // Keeps every thread but the owner out.
    std::atomic<bool> parked{false};
    std::atomic<std::size_t> in_flight{0};

    const RingCalls* calls = nullptr;
    // Of the backend.
    const std::atomic<bool>* cancelling = nullptr;
    HIORING handle = nullptr;
    HANDLE event = nullptr;
    OpQueue backlog;
    // Have a result, and their completion is still to run.
    OpQueue ended;
    UINT32 completion_entries = 0;
    UINT32 ended_count = 0;
    // In the ring and with no cancel request, linked through next and prev.
    IoOp* waiting = nullptr;
    // Built and not yet reaped, submitted or not, with the cancel requests.
    UINT32 in_ring = 0;
    UINT32 unsubmitted = 0;
    // Set only while something is unsubmitted.
    bool submit_failed = false;

    // Only the owner touches these.
    OpQueue fresh;
    bool ring_failed = false;
    // Set while the owner holds the lock and runs completions.
    bool owner_reaps = false;

    WorkerRing() = default;
    ~WorkerRing() {
        close();
        if (event != nullptr) (void)::CloseHandle(event);
    }

    bool open() noexcept;
    void close() noexcept;

    // Sequentially consistent, as the park handshake reads `parked` around it.
    void lock() noexcept {
        while (locked.exchange(true, std::memory_order_seq_cst)) {
            DFTRACER_UTILS_CPU_PAUSE();
        }
    }
    bool try_lock() noexcept {
        return !locked.load(std::memory_order_relaxed) &&
               !locked.exchange(true, std::memory_order_seq_cst);
    }
    void unlock() noexcept { locked.store(false, std::memory_order_release); }

    // Thieves stay out from here on. One already inside finishes first.
    void keep_others_out() noexcept {
        parked.store(true, std::memory_order_seq_cst);
        lock();
        unlock();
    }

    HRESULT build(IoOp& op) noexcept;
    void link_waiting(IoOp& op) noexcept;
    void unlink_waiting(IoOp& op) noexcept;
    void cancel_waiting() noexcept;
    bool start() noexcept;
    HRESULT call_submit() noexcept;
    bool submit() noexcept;
    IoOp* pop() noexcept;
    void end(IoOp& op) noexcept;
    void complete(IoOp& op) noexcept;
    bool advance_once(std::size_t& reaped) noexcept;
    std::size_t advance() noexcept;
    std::size_t advance_locked() noexcept;
    std::size_t advance_as_owner() noexcept;
};

bool WorkerRings::WorkerRing::open() noexcept {
    calls = &ring_calls();
    if (!calls->are_usable) return false;
    if (event == nullptr) {
        event = ::CreateEventW(nullptr, FALSE, FALSE, nullptr);
    }
    if (event == nullptr) return false;
    HIORING made = nullptr;
    if (FAILED(calls->create(RING_VERSION, IORING_CREATE_FLAGS{},
                             SUBMISSION_ENTRIES, COMPLETION_ENTRIES, &made)))
        return false;
    IORING_INFO sizes{};
    if (FAILED(calls->info(made, &sizes)) ||
        FAILED(calls->set_event(made, event))) {
        (void)calls->close(made);
        return false;
    }
    handle = made;
    completion_entries = sizes.CompletionQueueSize;
    return true;
}

void WorkerRings::WorkerRing::close() noexcept {
    if (handle == nullptr) return;
    (void)calls->close(handle);
    handle = nullptr;
    // Cancel requests can be left, as only operations hold back a close.
    in_ring = 0;
    unsubmitted = 0;
    submit_failed = false;
}

HRESULT WorkerRings::WorkerRing::build(IoOp& op) noexcept {
    // The system takes -1 for the end of the file.
    if (op.offset < 0) return HRESULT_FROM_WIN32(ERROR_NEGATIVE_SEEK);
    const auto size =
        static_cast<UINT32>(std::min(op.length, dstd::File::MAX_IO_BYTES));
    // The builder refuses a null buffer also for 0 bytes.
    void* const buffer =
        op.buffer == nullptr && size == 0 ? static_cast<void*>(&op) : op.buffer;
    const auto file = file_of(op);
    const auto memory = IoRingBufferRefFromPointer(buffer);
    const auto offset = static_cast<UINT64>(op.offset);
    const auto tag = reinterpret_cast<UINT_PTR>(&op);
    return op.kind == IoOpKind::Pread
               ? calls->read(handle, file, memory, size, offset, tag,
                             IOSQE_FLAGS_NONE)
               : calls->write(handle, file, memory, size, offset,
                              FILE_WRITE_FLAGS_NONE, tag, IOSQE_FLAGS_NONE);
}

void WorkerRings::WorkerRing::link_waiting(IoOp& op) noexcept {
    op.prev = nullptr;
    op.next = waiting;
    if (waiting != nullptr) waiting->prev = &op;
    waiting = &op;
}

void WorkerRings::WorkerRing::unlink_waiting(IoOp& op) noexcept {
    (op.prev == nullptr ? waiting : op.prev->next) = op.next;
    if (op.next != nullptr) op.next->prev = op.prev;
}

/// Asks the system to end what can wait for a peer, as far as the queues have
/// room. A file ends by itself, and a cancelled write would lose its bytes.
void WorkerRings::WorkerRing::cancel_waiting() noexcept {
    IoOp* op = waiting;
    while (op != nullptr && in_ring + ended_count < completion_entries) {
        IoOp* const older = op->next;
        if (!dstd::internal::has_offsets(op->handle)) {
            const HRESULT built =
                calls->cancel(handle, file_of(*op),
                              reinterpret_cast<UINT_PTR>(op), CANCEL_TAG);
            if (built == IORING_E_SUBMISSION_QUEUE_FULL) {
                if (unsubmitted == 0 || !submit()) return;
                continue;
            }
            if (SUCCEEDED(built)) {
                unlink_waiting(*op);
                // Tells pop that it left the list.
                op->prev = op;
                ++in_ring;
                ++unsubmitted;
            }
        }
        op = older;
    }
}

/// Moves what the queues hold from the backlog to the ring and submits it.
/// Gives whether anything moved. Stops when the system refuses a submit, which
/// then shows in `submit_failed`. Runs no completion.
bool WorkerRings::WorkerRing::start() noexcept {
    bool moved = false;
    const bool cancels = cancelling->load(std::memory_order_seq_cst);
    // A refused submit loses nothing, but room for each completion avoids it.
    // One place stays free, so a full ring can still take a cancel request.
    while (!backlog.empty() && in_ring + ended_count + 1 < completion_entries) {
        IoOp& op = *backlog.front();
        const HRESULT built = cancels && !dstd::internal::has_offsets(op.handle)
                                  ? HRESULT_FROM_WIN32(ERROR_OPERATION_ABORTED)
                                  : build(op);
        if (built == IORING_E_SUBMISSION_QUEUE_FULL) {
            if (unsubmitted == 0 || !submit()) return moved;
            continue;
        }
        (void)backlog.pop();
        moved = true;
        if (FAILED(built)) {
            op.result = negative_errno(built);
            end(op);
            continue;
        }
        link_waiting(op);
        ++in_ring;
        ++unsubmitted;
    }
    if (cancels) cancel_waiting();
    if (unsubmitted != 0 && submit()) moved = true;
    return moved;
}

HRESULT WorkerRings::WorkerRing::call_submit() noexcept {
#if DFTRACER_UTILS_TEST_PROBES
    std::uint32_t left = g_ring_submits_to_refuse.load();
    while (left != 0) {
        if (g_ring_submits_to_refuse.compare_exchange_weak(left, left - 1))
            return E_OUTOFMEMORY;
    }
#endif
    return calls->submit(handle, 0, 0, nullptr);
}

/// False when the system refused. The entries then stay for the next submit.
bool WorkerRings::WorkerRing::submit() noexcept {
    const HRESULT submitted = call_submit();
    if (SUCCEEDED(submitted)) {
        unsubmitted = 0;
        submit_failed = false;
        return true;
    }
    if (!submit_failed) {
        DFTRACER_UTILS_LOG_ERROR(
            "SubmitIoRing failed, trying again: error 0x{:x}",
            static_cast<std::uint32_t>(submitted));
    }
    submit_failed = true;
    return false;
}

/// The next operation that ended, with its result, or null.
IoOp* WorkerRings::WorkerRing::pop() noexcept {
    IORING_CQE entry;
    do {
        if (in_ring == 0 || calls->pop(handle, &entry) != S_OK) return nullptr;
        --in_ring;
    } while (entry.UserData == CANCEL_TAG);
    IoOp& op = *reinterpret_cast<IoOp*>(entry.UserData);
    if (op.prev != &op) unlink_waiting(op);
    if (SUCCEEDED(entry.ResultCode)) {
        op.result = static_cast<std::int64_t>(entry.Information);
    } else if (op.kind == IoOpKind::Pread &&
               (entry.ResultCode == HRESULT_FROM_WIN32(ERROR_HANDLE_EOF) ||
                entry.ResultCode == HRESULT_FROM_WIN32(ERROR_BROKEN_PIPE))) {
        op.result = 0;
    } else {
        op.result = negative_errno(entry.ResultCode);
    }
    return &op;
}

/// Keeps an operation with its result until its completion may run.
void WorkerRings::WorkerRing::end(IoOp& op) noexcept {
    ended.push(op);
    ++ended_count;
}

void WorkerRings::WorkerRing::complete(IoOp& op) noexcept {
    op.complete(op);
    // After the complete, so a reader of the count sees what that started.
    in_flight.fetch_sub(1, std::memory_order_acq_rel);
}

/// Starts and reaps once, until @p reaped is the size of the completion queue.
/// Gives whether anything moved.
bool WorkerRings::WorkerRing::advance_once(std::size_t& reaped) noexcept {
    const std::size_t before = reaped;
    const bool moved = start();
    while (!ended.empty() && reaped < completion_entries) {
        --ended_count;
        complete(ended.pop());
        ++reaped;
    }
    while (reaped < completion_entries) {
        IoOp* const op = pop();
        if (op == nullptr) break;
        complete(*op);
        ++reaped;
    }
    return moved || reaped != before;
}

/// Goes on until nothing is left to start, nothing moves, the system refuses a
/// submit or enough ended, so that reads that each start the next one cannot
/// hold the thread.
std::size_t WorkerRings::WorkerRing::advance() noexcept {
    std::size_t reaped = 0;
    while (advance_once(reaped) && !submit_failed && !backlog.empty() &&
           reaped < completion_entries) {
    }
    return reaped;
}

/// For the owner, which holds the lock.
std::size_t WorkerRings::WorkerRing::advance_locked() noexcept {
    backlog.append(fresh);
    owner_reaps = true;
    const std::size_t reaped = advance();
    owner_reaps = false;
    return reaped;
}

std::size_t WorkerRings::WorkerRing::advance_as_owner() noexcept {
    // A completion that flushes leaves its operations to the loop further up.
    if (owner_reaps) {
        backlog.append(fresh);
        return 0;
    }
    if (in_flight.load(std::memory_order_acquire) == 0) return 0;
    lock();
    const std::size_t reaped = advance_locked();
    unlock();
    return reaped;
}

#if DFTRACER_UTILS_TEST_PROBES
std::atomic<std::uint32_t> g_ring_submits_to_refuse{0};
#endif

bool WorkerRings::is_available() noexcept { return ring_calls().are_usable; }

WorkerRings::WorkerRings() = default;
WorkerRings::~WorkerRings() = default;

void WorkerRings::attach_thread() { rings_.attach(); }

WorkerRings::WorkerRing* WorkerRings::calling_ring() noexcept {
    WorkerRing* const ring = rings_.own();
    if (ring == nullptr || t_reaps_other_ring) return nullptr;
    if (ring->live.load(std::memory_order_relaxed)) return ring;
    // A worker that never reads or writes costs no ring.
    if (ring->ring_failed) return nullptr;
    ring->lock();
    ring->cancelling = &cancelling_;
    const bool opened = ring->open();
    // Sequentially consistent, as cancel_pending() reads it after its own flag.
    if (opened) ring->live.store(true, std::memory_order_seq_cst);
    ring->unlock();
    ring->ring_failed = !opened;
    return opened ? ring : nullptr;
}

bool WorkerRings::submit(IoOp& op) noexcept {
    if (op.kind != IoOpKind::Pread && op.kind != IoOpKind::Pwrite) return false;
    WorkerRing* const ring = calling_ring();
    if (ring == nullptr) return false;
    // The pool reports the full disk of a test.
    if (op.kind == IoOpKind::Pwrite && !dstd::detail::take_disk_room(op.length))
        return false;
    ring->in_flight.fetch_add(1, std::memory_order_acq_rel);
    ring->fresh.push(op);
    return true;
}

void WorkerRings::flush() noexcept {
    // Not only to save work: see t_reaps_other_ring.
    if (t_reaps_other_ring) return;
    if (WorkerRing* const ring = rings_.own()) (void)ring->advance_as_owner();
}

std::size_t WorkerRings::poll() noexcept {
    std::size_t reaped = 0;
    const WorkerRing* const own = rings_.own();
    rings_.for_each([&](WorkerRing& ring) {
        if (&ring == own) {
            if (!t_reaps_other_ring) reaped += ring.advance_as_owner();
            return;
        }
        if (ring.in_flight.load(std::memory_order_relaxed) == 0 ||
            ring.parked.load(std::memory_order_relaxed) || !ring.try_lock()) {
            return;
        }
        if (ring.live.load(std::memory_order_acquire) &&
            !ring.parked.load(std::memory_order_seq_cst)) {
            const bool outer = t_reaps_other_ring;
            t_reaps_other_ring = true;
            // Only once, as the owner spins on the lock meanwhile.
            std::size_t stolen = 0;
            (void)ring.advance_once(stolen);
            reaped += stolen;
            t_reaps_other_ring = outer;
        }
        ring.unlock();
    });
    return reaped;
}

void* WorkerRings::prepare_park() noexcept {
    WorkerRing* const ring = rings_.own();
    if (ring == nullptr ||
        ring->in_flight.load(std::memory_order_acquire) == 0) {
        return nullptr;
    }
    ring->keep_others_out();
    // A thief can end the last one until here, and then nothing ends a park.
    if (ring->in_flight.load(std::memory_order_acquire) == 0) {
        ring->parked.store(false, std::memory_order_seq_cst);
        return nullptr;
    }
    return ring;
}

void WorkerRings::park(void* token, std::int64_t timeout_ms) noexcept {
    auto& ring = *static_cast<WorkerRing*>(token);
    ring.backlog.append(ring.fresh);
    (void)ring.start();
    // Before the wait, as the event fires only when an empty queue fills.
    if (IoOp* const op = ring.pop()) ring.end(*op);
    if (!ring.ended.empty() || ring.submit_failed) return;
    const auto limit = static_cast<DWORD>(
        std::clamp<std::int64_t>(timeout_ms, 0, INFINITE - 1));
    const memory::detail::LentHeap lent;
    (void)::WaitForSingleObject(ring.event, limit);
}

void WorkerRings::unpark(void* token) noexcept {
    (void)::SetEvent(static_cast<WorkerRing*>(token)->event);
}

void WorkerRings::finish_park(void* token) noexcept {
    auto& ring = *static_cast<WorkerRing*>(token);
    // Locked first, so what ended completes on this thread.
    ring.lock();
    ring.parked.store(false, std::memory_order_seq_cst);
    (void)ring.advance_locked();
    ring.unlock();
}

void WorkerRings::detach_thread() noexcept {
    // First, so submit refuses what a completion starts below.
    WorkerRing* const ring = rings_.leave();
    if (ring == nullptr) return;
    if (ring->live.load(std::memory_order_relaxed)) {
        ring->keep_others_out();
        ring->backlog.append(ring->fresh);
        while (ring->in_flight.load(std::memory_order_acquire) != 0) {
            if (ring->advance() == 0) {
                (void)::WaitForSingleObject(ring->event, LEAVE_WAIT_MS);
            }
        }
        ring->lock();
        ring->live.store(false, std::memory_order_release);
        ring->close();
        ring->unlock();
        ring->parked.store(false, std::memory_order_seq_cst);
    }
    ring->ring_failed = false;
    rings_.give_back(*ring);
}

std::size_t WorkerRings::in_flight() const noexcept {
    std::size_t total = 0;
    rings_.for_each([&total](const WorkerRing& ring) {
        total += ring.in_flight.load(std::memory_order_acquire);
    });
    return total;
}

void WorkerRings::cancel_pending() noexcept {
    cancelling_.store(true, std::memory_order_seq_cst);
    // Wakes each worker that waits in its ring. The others see the flag.
    rings_.for_each([](WorkerRing& ring) {
        if (ring.live.load(std::memory_order_seq_cst))
            (void)::SetEvent(ring.event);
    });
}

void WorkerRings::clear() noexcept {
    rings_.clear();
    cancelling_.store(false, std::memory_order_seq_cst);
}

}  // namespace dftracer::utils::runtime::io
