// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/thread.h>
#include <pthread.h>
#include <unistd.h>
#if defined(__EMSCRIPTEN__)
#include <emscripten/threading.h>
#endif

#include <algorithm>
#include <climits>
#include <cstring>
#include <thread>

namespace dftracer::utils::dstd {

unsigned Thread::hardware_concurrency() noexcept {
    return std::thread::hardware_concurrency();
}

bool Thread::Id::operator==(const Id& other) const noexcept {
    if (set_ != other.set_) return false;
    return !set_ || pthread_equal(id_, other.id_) != 0;
}

Thread::Id Thread::id() const noexcept {
    return joinable_ ? Id(handle_) : Id();
}

Thread::Id Thread::current_id() noexcept { return Id(pthread_self()); }

void Thread::join() noexcept {
    if (!joinable_) return;
    joinable_ = false;
    (void)pthread_join(handle_, nullptr);
}

void Thread::detach() noexcept {
    if (!joinable_) return;
    joinable_ = false;
    (void)pthread_detach(handle_);
}

void Thread::set_current_name(StringView name) noexcept {
    char cut[NAME_MAX_BYTES + 1];
    const std::size_t n = std::min(name.size(), NAME_MAX_BYTES);
    std::memcpy(cut, name.data(), n);
    cut[n] = '\0';
#if defined(__APPLE__)
    (void)pthread_setname_np(cut);
#elif defined(__EMSCRIPTEN__)
    emscripten_set_thread_name(pthread_self(), cut);
#else
    (void)pthread_setname_np(pthread_self(), cut);
#endif
}

void* Thread::entry(void* raw) {
    run_start(raw);
    return nullptr;
}

int Thread::create_native(void* raw, std::size_t stack_size) noexcept {
    pthread_attr_t attr;
    int rc = pthread_attr_init(&attr);
    if (rc != 0) return rc;
    if (stack_size != 0) {
        const auto page = static_cast<std::size_t>(sysconf(_SC_PAGESIZE));
        std::size_t size = std::max<std::size_t>(stack_size, PTHREAD_STACK_MIN);
        size = (size + page - 1) / page * page;
        rc = pthread_attr_setstacksize(&attr, size);
    }
    if (rc == 0) rc = pthread_create(&handle_, &attr, &entry, raw);
    (void)pthread_attr_destroy(&attr);
    return rc;
}

}  // namespace dftracer::utils::dstd
