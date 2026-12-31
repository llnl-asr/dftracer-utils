// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/artifact.h>
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/lock_file.h>
#include <dftracer/utils/artifact/private_file.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/spill_dir_internal.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/hex64.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/process.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/dom_value.h>
#include <dftracer/utils/json/writer.h>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <utility>

namespace dftracer::utils::artifact::detail {

namespace {

/// More than a lock record has. A longer file is none.
constexpr std::size_t MAX_RECORD = 16 * 1024;
constexpr std::uint64_t FIRST_PAUSE_NS = 2'000'000;
constexpr std::uint64_t LONGEST_PAUSE_NS = 500'000'000;
/// How many writers in a row can die while they take the lock over.
constexpr std::size_t MAX_DEAD = 8;
constexpr std::size_t THREAD_STACK = std::size_t{256} << 10;

constexpr dstd::StringView LOCK_SUFFIX = ".lock";
constexpr dstd::StringView NEXT_SUFFIX = ".next";

std::atomic<std::int64_t> g_clock_shift{0};
std::atomic<std::chrono::milliseconds> g_wait_limit{
    std::chrono::milliseconds::max()};

constexpr dstd::StringView UNKNOWN = "unknown";

struct Holder {
    dstd::String host;
    dstd::String boot;
    dstd::String space;
    std::uint64_t process = 0;
    std::uint64_t id = 0;
};

Holder this_process(std::uint64_t id) {
    const auto known = [](dstd::String text) {
        return text.empty() ? dstd::String(UNKNOWN) : std::move(text);
    };
    return {known(dstd::internal::host_name()),
            known(dstd::internal::boot_id()),
            common::detail::pid_space().value_or(dstd::String(UNKNOWN)),
            dstd::internal::process_id(), id};
}

dstd::String lock_text(const Holder& holder) {
    dstd::String text;
    json::Writer writer(text);
    writer.begin_object();
    writer.member("host", holder.host);
    writer.member("boot", holder.boot);
    writer.member("space", holder.space);
    writer.member("process", holder.process);
    writer.member("started", dstd::system_now_ns() / 1000);
    writer.member("id", dstd::StringView(dstd::fmt<"{:016x}">(holder.id)));
    writer.end_object();
    return text;
}

// Nothing for a text that a holder has not written yet or that is damaged.
dstd::Optional<Holder> parse_holder(dstd::StringView text) {
    using Type = json::DomValue::Type;
    auto parsed = json::DomDocument::parse(text);
    if (!parsed) return dstd::nullopt;
    const json::DomValue root = parsed->root();
    const auto text_of = [&](dstd::StringView key) {
        const auto value = root.find(key);
        return value && value->type() == Type::String
                   ? dstd::String(value->as_string())
                   : dstd::String(UNKNOWN);
    };
    const auto process = root.find("process");
    const auto id = dstd::hash::parse_hex64(text_of("id"));
    if (!process || process->type() != Type::Int || process->as_int() <= 0 ||
        !id)
        return dstd::nullopt;
    return Holder{text_of("host"), text_of("boot"), text_of("space"),
                  static_cast<std::uint64_t>(process->as_int()), *id};
}

bool is_gone(const Holder& holder) {
    const Holder here = this_process(0);
    const auto agrees = [](dstd::StringView a, dstd::StringView b) {
        return a == b && a != UNKNOWN;
    };
    return agrees(holder.host, here.host) && agrees(holder.boot, here.boot) &&
           agrees(holder.space, here.space) &&
           !dstd::process_is_alive(holder.process);
}

/// A lock file at one moment.
struct Sight {
    dstd::String text;
    std::uint64_t mtime_ns = 0;

    bool operator==(const Sight&) const = default;
};

using Look = dstd::Result<dstd::Optional<Sight>>;

/// Both from one open file. Nothing when none is there.
Look look_at(dstd::PathView path) {
    const auto file = dstd::File::open(path, {});
    if (!file) {
        if (file.error().is(dstd::Condition::NotFound))
            return dstd::Optional<Sight>();
        return file.error();
    }
    Sight out;
    DFTRACER_UTILS_TRY(const dstd::fs::FileStat stat, file->stat());
    out.mtime_ns = stat.mtime_ns;
    std::uint8_t bytes[MAX_RECORD];
    DFTRACER_UTILS_TRY(const std::size_t size, file->read_at(0, bytes));
    out.text.assign(reinterpret_cast<const char*>(bytes), size);
    return dstd::Optional<Sight>(std::move(out));
}

enum class Attempt : std::uint8_t {
    Done,
    Held,
    /// No answer tells whether it worked. The next look does.
    Unknown
};

/// A record that holds a take-over up.
struct Blocker {
    dstd::Path name;
    /// Nothing when it cannot be read.
    dstd::Optional<Holder> holder;
};

/// The attempts of one process to get one lock.
class Taker {
   public:
    static dstd::Result<Taker> make(dstd::Path lock) {
        const Holder self = this_process(new_id());
        Taker out(std::move(lock), lock_text(self));
        // The record is whole and closed before it gets the name of the lock,
        // so that no host sees an empty one.
        DFTRACER_UTILS_TRY(out.record_,
                           PrivateFile::make(dstd::Path(dstd::fmt<"{}.{:016x}">(
                                                 out.lock_.str(), self.id)),
                                             0644));
        DFTRACER_UTILS_TRY_VOID(
            out.record_->file().write_all_at(0, dstd::StringView(out.text_)));
        DFTRACER_UTILS_TRY_VOID(out.record_->file().close());
        return out;
    }

    const dstd::Path& lock() const { return lock_; }
    const dstd::String& text() const { return text_; }

    /// One try to give the record the name @p name. When that does not work,
    /// @p seen gets what has the name.
    dstd::Result<Attempt> acquire(dstd::PathView name, Look& seen) {
        // A look can fail too, and then nobody knows whose record is there.
        if (std::find(names_.begin(), names_.end(), name) == names_.end())
            names_.emplace_back(name);
        const dstd::Result<bool> made = put(name);
        if (made.has_value() && *made) return Attempt::Done;
        // A network file system can lose the answer to a request that it did.
        seen = look_at(name);
        if (seen && *seen && (*seen)->text == text_) return Attempt::Done;
        if (made.has_value()) return Attempt::Held;
        if (!seen) return Attempt::Unknown;
        return made.error();
    }

    /// One try to replace @p dead, whose process is gone, as the holder of the
    /// lock. When another process that takes it over holds it up, @p blocker
    /// gets the record that says so.
    dstd::Result<Attempt> take_over(Sight seen, Holder dead,
                                    dstd::Optional<Blocker>& blocker) {
        // Each name with the text of a dead process, and only one process can
        // have the record that may replace it.
        dstd::Vector<dstd::Pair<dstd::Path, dstd::String>> names;
        names.emplace_back(lock_, std::move(seen.text));
        dstd::Path next = next_name(dead);
        for (;;) {
            Look other = dstd::Optional<Sight>();
            DFTRACER_UTILS_TRY(const Attempt got, acquire(next, other));
            if (got == Attempt::Done) break;
            if (other && !*other) return Attempt::Held;
            auto holder = other ? parse_holder((*other)->text) : dstd::nullopt;
            if (!holder || !is_gone(*holder) || names.size() == MAX_DEAD) {
                blocker = Blocker{std::move(next), std::move(holder)};
                return got;
            }
            names.emplace_back(std::move(next), std::move((*other)->text));
            next = next_name(*holder);
        }
        // The dead process can have given a new file its name with no sync.
        // While its record is there, a writer after a failed sync does this
        // again.
        DFTRACER_UTILS_TRY_VOID(sync_folder_of(lock_));
        while (!names.empty()) {
            // Its dead holder cannot come back, so once the text is still there
            // now, nobody but this process can change it.
            const auto now = look_at(names.back().first);
            if (!now || !*now || (*now)->text != names.back().second ||
                !replace(next, names.back().first)) {
                remove_own(next);
                return Attempt::Held;
            }
            next = std::move(names.back().first);
            names.pop_back();
        }
        return Attempt::Done;
    }

    /// Removes each record that this process may have put somewhere.
    void give_up() const {
        for (const dstd::Path& name : names_) remove_own(name);
    }

   private:
    /// Removes the file at @p path when it is a record of this process.
    void remove_own(dstd::PathView path) const {
        const auto seen = look_at(path);
        if (seen && *seen && (*seen)->text == text_)
            dstd::fs::remove(path).discard();
    }

    Taker(dstd::Path lock, dstd::String text)
        : lock_(std::move(lock)), text_(std::move(text)) {}

    dstd::Path next_name(const Holder& dead) const {
        return dstd::Path(
            dstd::fmt<"{}.{:016x}{}">(lock_.str(), dead.id, NEXT_SUFFIX));
    }

    /// False when something has the name.
    dstd::Result<bool> put(dstd::PathView name) {
        if (has_links_) {
            dstd::Result<bool> linked = make_link(record_->path(), name);
            if (linked.has_value() ||
                !linked.error().is(dstd::Condition::Unsupported))
                return linked;
            has_links_ = false;
        }
        constexpr int ATTEMPTS = 100;
        auto made = create_file(name, 0644);
        for (int attempt = 1; !made; ++attempt) {
            const auto is_there = dstd::fs::exists(name);
            if (is_there.has_value() && *is_there) return false;
            // The file can have gone between the two calls.
            if (attempt == ATTEMPTS || !made.error().is(dstd::Condition::Io))
                return made.error();
            made = create_file(name, 0644);
        }
        dstd::Result<void> written =
            made->write_all_at(0, dstd::StringView(text_));
        const dstd::Result<void> closed = made->close();
        if (written) written = closed;
        if (written) return true;
        // Nobody else takes a lock with no whole record.
        dstd::fs::remove(name).discard();
        return written.error();
    }

    bool replace(dstd::PathView from, dstd::PathView to) {
        if (rename_over(from, to)) return true;
        const auto seen = look_at(to);
        return seen && *seen && (*seen)->text == text_;
    }

    dstd::Path lock_;
    dstd::String text_;
    dstd::Optional<PrivateFile> record_;
    /// Each name that this process has asked for.
    dstd::Vector<dstd::Path> names_;
    bool has_links_ = true;
};

/// The pause of a waiter after @p waited_ns: about a quarter of that, so that a
/// crowd looks at the lock less often and nobody sleeps much longer than the
/// lock was held. Up to half more or less, so that they do not look at the same
/// time.
std::chrono::nanoseconds pause_after(std::uint64_t waited_ns) {
    const std::uint64_t pause =
        std::clamp(waited_ns / 4, FIRST_PAUSE_NS, LONGEST_PAUSE_NS);
    return std::chrono::nanoseconds(pause / 2 + new_id() % pause);
}

std::uint64_t ns_of(std::chrono::milliseconds ms) {
    return static_cast<std::uint64_t>(std::chrono::nanoseconds(ms).count());
}

/// Tries until @p taker has the lock.
dstd::Result<void> wait_for_lock(Taker& taker, std::uint64_t wait_ns,
                                 std::uint64_t longest_ns) {
    const std::uint64_t started = dstd::steady_now_ns();
    std::uint64_t changed = started;
    // An empty text for no lock.
    Sight last;
    for (;;) {
        Look seen = dstd::Optional<Sight>();
        DFTRACER_UTILS_TRY(Attempt got, taker.acquire(taker.lock(), seen));
        if (got == Attempt::Done) return {};
        const std::uint64_t now = dstd::steady_now_ns();
        dstd::Optional<Holder> holder;
        dstd::Optional<Blocker> blocker;
        if (seen) {
            const Sight sight = *seen ? **seen : Sight{};
            if (sight != last) {
                last = sight;
                changed = now;
            }
            holder = parse_holder(sight.text);
            if (holder && is_gone(*holder)) {
                DFTRACER_UTILS_TRY(got,
                                   taker.take_over(sight, *holder, blocker));
                if (got == Attempt::Done) return {};
            }
        }
        if (now - changed >= wait_ns || now - started >= longest_ns) {
            const dstd::Path& name = blocker ? blocker->name : taker.lock();
            const auto& by = blocker ? blocker->holder : holder;
            if (!by)
                return common::make_error<
                    "{} names no writer that can be read; remove the file when "
                    "no writer runs">(ArtifactError::Busy, name.view());
            return common::make_error<
                "{} is held by process {} on host {}; remove the file when "
                "that process does not run">(ArtifactError::Busy, name.view(),
                                             by->process, by->host);
        }
        std::this_thread::sleep_for(pause_after(now - started));
    }
}

/// Whether @p text is 16 hex digits, with `.next` after them or not.
bool is_record_end(dstd::StringView text) {
    if (text.ends_with(NEXT_SUFFIX)) text.remove_suffix(NEXT_SUFFIX.size());
    return dstd::hash::parse_hex64(text).has_value();
}

}  // namespace

bool is_lock_record_name(dstd::StringView name, dstd::StringView target) {
    const dstd::String start = dstd::fmt<"{}{}.">(target, LOCK_SUFFIX);
    return name.starts_with(start) && is_record_end(name.substr(start.size()));
}

bool is_lock_name(dstd::StringView name) {
    if (name.ends_with(LOCK_SUFFIX)) return true;
    const std::size_t at = name.rfind(".lock.");
    return at != dstd::StringView::npos &&
           is_lock_record_name(name, name.substr(0, at));
}

void limit_wait_for_test(std::chrono::milliseconds wait) {
    g_wait_limit.store(wait, std::memory_order_relaxed);
}

std::uint64_t steady_ns() {
    return dstd::steady_now_ns() +
           static_cast<std::uint64_t>(
               g_clock_shift.load(std::memory_order_relaxed)) *
               1000;
}

void shift_clock_for_test(std::int64_t us) {
    g_clock_shift.store(us, std::memory_order_relaxed);
}

/// The lock, and the thread that shows the others that its holder lives.
struct LockFile::Held {
    dstd::Path path;
    dstd::String text;
    const std::uint64_t taker = dstd::internal::process_id();
    std::mutex mutex;
    std::condition_variable wakes;
    /// The lock file, once this process has it.
    dstd::File file;
    bool is_over = false;
    dstd::Thread thread;

    ~Held() {
        stop();
        if (thread.joinable()) thread.join();
    }

    /// Holds the mutex for each sign, so that none comes after @ref stop.
    void show_life(std::chrono::milliseconds sign) {
        std::unique_lock lock(mutex);
        while (!wakes.wait_for(lock, sign, [this] { return is_over; }))
            if (file.is_open()) file.touch().discard();
    }

    void stop() {
        {
            const std::lock_guard lock(mutex);
            is_over = true;
            file.close().discard();
        }
        wakes.notify_one();
    }
};

dstd::Result<LockFile> LockFile::take(dstd::PathView target,
                                      std::chrono::milliseconds wait,
                                      std::chrono::milliseconds longest,
                                      std::chrono::milliseconds sign) {
    coro::BlockingRegion blocking;
    DFTRACER_UTILS_TRY(
        Taker taker,
        Taker::make(dstd::Path(dstd::fmt<"{}{}">(target.str(), LOCK_SUFFIX))));
    auto held = dstd::make_unique<Held>();
    held->path = taker.lock();
    held->text = taker.text();
    // Before the wait, so that nobody waits for the start of a thread.
    Held* const self = held.get();
    DFTRACER_UTILS_TRY(
        held->thread,
        dstd::Thread::try_start([self, sign] { self->show_life(sign); },
                                "dfa-lock", THREAD_STACK));
    const auto hold = [&]() -> dstd::Result<void> {
        DFTRACER_UTILS_TRY_VOID(wait_for_lock(
            taker,
            ns_of(std::min(wait, g_wait_limit.load(std::memory_order_relaxed))),
            ns_of(longest)));
        DFTRACER_UTILS_TRY(
            dstd::File file,
            dstd::File::open(held->path, {.access = dstd::Access::ReadWrite}));
        dstd::Vector<std::uint8_t> bytes(held->text.size());
        DFTRACER_UTILS_TRY_VOID(file.read_exact_at(0, bytes));
        if (!std::equal(bytes.begin(), bytes.end(), held->text.begin(),
                        [](std::uint8_t a, char b) {
                            return a == static_cast<std::uint8_t>(b);
                        }))
            return common::make_error<"{} was changed by somebody else">(
                ArtifactError::Busy, held->path.view());
        {
            const std::lock_guard lock(held->mutex);
            held->file = std::move(file);
        }
        return {};
    };
    if (dstd::Result<void> done = hold(); !done) {
        held->stop();
        taker.give_up();
        return done.error();
    }
    return LockFile(std::move(held));
}

LockFile::LockFile() noexcept = default;
LockFile::LockFile(dstd::UniquePtr<Held> held) noexcept
    : held_(std::move(held)) {}
LockFile::LockFile(LockFile&& other) noexcept = default;

LockFile& LockFile::operator=(LockFile&& other) noexcept {
    if (this != &other) {
        release();
        held_ = std::move(other.held_);
    }
    return *this;
}

LockFile::~LockFile() { release(); }

dstd::Result<std::int64_t> LockFile::now_us() const {
    coro::BlockingRegion blocking;
    DFTRACER_UTILS_TRY_VOID(held_->file.touch());
    DFTRACER_UTILS_TRY(const dstd::fs::FileStat stat, held_->file.stat());
    return static_cast<std::int64_t>(stat.mtime_ns / 1000) +
           g_clock_shift.load(std::memory_order_relaxed);
}

void LockFile::release() {
    if (held_ == nullptr) return;
    // In a child process that fork made there is no thread to join, the mutex
    // can be locked for good, and the lock belongs to the parent.
    if (held_->taker != dstd::internal::process_id()) {
        static_cast<void>(held_.release());
        return;
    }
    coro::BlockingRegion blocking;
    held_->stop();
    const auto seen = look_at(held_->path);
    if (seen && *seen && (*seen)->text == held_->text)
        dstd::fs::remove(held_->path).discard();
    held_.reset();
}

}  // namespace dftracer::utils::artifact::detail
