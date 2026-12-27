// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/runtime/fs/inputs.h>
#include <dftracer/utils/runtime/runtime.h>

#include <utility>

namespace dftracer::utils::runtime::fs {

namespace {

using Expanded = dstd::Expected<ExpandedInputs, dstd::Error>;

coro::CoroTask<Expanded> expand_in_scope(dstd::Span<const dstd::Path> inputs,
                                         InputOptions options) {
    auto body = [&](coro::Scope& scope) {
        return expand_inputs(scope, inputs, std::move(options));
    };
    auto scoped = coro::with_scope(body);
    co_return co_await std::move(scoped);
}

}  // namespace

Expanded expand_inputs_on_pool(std::size_t threads, std::size_t io_threads,
                               dstd::Span<const dstd::Path> inputs,
                               InputOptions options) {
    RuntimeSettings settings;
    settings.threads = threads;
    settings.io_threads = io_threads;
    return configure_default_runtime(settings).block_on(coro::named(
        "scan trace files", expand_in_scope(inputs, std::move(options))));
}

}  // namespace dftracer::utils::runtime::fs
