// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/memory_config.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/settings.h>

#include <mutex>

namespace dftracer::utils::common {

namespace {

// Unset or empty leaves the field at zero. A value that does not parse is an
// error that names the variable.
dstd::Result<std::size_t> read_bytes(dstd::StringView name) {
    auto raw = Env::get<dstd::StringView>(name);
    if (!raw) return std::size_t{0};
    auto parsed = parse_bytes(*raw);
    if (!parsed) {
        return make_error<
            "{}: '{}' is not a byte size (use e.g. 4294967296, 512MB, 4GB)">(
            ErrorCode::InvalidArgument, name, *raw);
    }
    return static_cast<std::size_t>(*parsed);
}

// Runs before the line of the memory manager, which knows no spill file, and
// after the caches let go of theirs.
void report_spill() noexcept {
    dstd::shutdown();
    const SpillBytes spill = spill_bytes();
    char line[96];
    const auto made =
        dstd::fmt_to<"dftracer-utils memory: spill live={} written={}\n">(
            line, sizeof(line), spill.live, spill.written);
    memory::detail::report_line({line, made.size});
}

dstd::Result<void> configure() {
    auto config = memory_config_from_env();
    if (!config) return dstd::Unexpected(std::move(config).error());
    // Here too, so a bad value does not wait for the first spill.
    if (auto limit = spill_limit(); !limit)
        return dstd::Unexpected(std::move(limit).error());
    // What a caller set before the first Runtime stays.
    const memory::Config set = memory::config();
    if (config->budget == 0) config->budget = set.budget;
    if (config->hard_cap == 0) config->hard_cap = set.hard_cap;
    if (config->limit_headroom == 0)
        config->limit_headroom = set.limit_headroom;
    if (config->spill_headroom == 0)
        config->spill_headroom = set.spill_headroom;
    memory::configure(*config);
    const bool reports =
        Env::get<int>(constants::memory_settings::REPORT_ENV)
            .value_or(constants::memory_settings::DEFAULT_REPORT) != 0;
    memory::detail::set_exit_report(reports);
    if (reports) memory::detail::add_exit_hook(&report_spill);
    return {};
}

}  // namespace

dstd::Result<memory::Config> memory_config_from_env() {
    memory::Config config;
    struct Field {
        const char* name;
        std::size_t* target;
    };
    const Field fields[] = {
        {constants::memory_settings::BUDGET_ENV, &config.budget},
        {constants::memory_settings::HARD_LIMIT_ENV, &config.hard_cap},
        {constants::memory_settings::LIMIT_HEADROOM_ENV,
         &config.limit_headroom},
        {constants::memory_settings::SPILL_HEADROOM_ENV,
         &config.spill_headroom},
    };
    for (const Field& f : fields) {
        auto bytes = read_bytes(f.name);
        if (!bytes) return dstd::Unexpected(std::move(bytes).error());
        *f.target = *bytes;
    }
    return config;
}

dstd::Result<void> configure_memory_from_env() {
    static std::once_flag once;
    static dstd::Result<void> first;
    std::call_once(once, [] {
        first = configure();
        // Each caller checks a copy.
        first.discard();
    });
    return first;
}

}  // namespace dftracer::utils::common
