// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_BINARIES_TOOL_FIXTURE_H
#define DFTRACER_UTILS_TESTS_BINARIES_TOOL_FIXTURE_H

#include <binaries/cli_tool.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <testing_utilities.h>
#include <unix_process.h>

namespace dftu_utils_test {

/// One file a case runs the tool with: the variable that overrides its path in
/// the environment, and the name the build gives it.
struct ToolPath {
    dftracer::utils::dstd::CStringView var;
    dftracer::utils::dstd::StringView name;
};

/// The tool under test and the plugin shared objects it is loaded with, all
/// resolved before the case runs, and one trace of `events` events. The first
/// path is the tool itself; the rest are the plugins in the order given.
/// `is_ready()` is false, after one MESSAGE naming what was not found, so a
/// case returns and skips.
class ToolFixture {
   public:
    ToolFixture(dftracer::utils::dstd::Vector<ToolPath> paths, int events) {
        for (std::size_t i = 0; i < paths.size(); ++i) {
            const ToolPath& path = paths[i];
            // The tool is run, the plugins after it are only read.
            dftracer::utils::dstd::String found =
                env_or_probe(path.var, dftracer::utils::dstd::String(path.name),
                             i == 0 ? X_OK : R_OK);
            if (found.empty()) {
                MESSAGE("not found, skipping: "
                        << dftracer::utils::dstd::String(path.name));
                return;
            }
            paths_.push_back(std::move(found));
        }

        if (events > 0) {
            trace_ = create_pfw_gz(env_, events, 0);
            REQUIRE(!trace_.empty());
        }
        ready_ = true;
    }

    bool is_ready() const { return ready_; }
    const dftracer::utils::dstd::String& tool() const { return paths_[0]; }
    /// The path at `i`: the tool at 0, the plugins after it.
    const dftracer::utils::dstd::String& at(std::size_t i) const {
        return paths_[i];
    }
    TestEnvironment& env() { return env_; }
    const dftracer::utils::dstd::Path& trace() const { return trace_; }

    /// The tool run over its trace with every plugin it holds, `extra` last.
    /// The output kept is stderr, where the host log and the run summary land.
    dftu_utils_test::ProcessResult run_with_plugins(
        dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> extra = {})
        const {
        dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> args = {
            dftracer::utils::dstd::String(env_.dir().str())};
        for (std::size_t i = 1; i < paths_.size(); ++i) {
            args.emplace_back("--plugin");
            args.push_back(paths_[i]);
        }
        args.insert(args.end(), extra.begin(), extra.end());
        return dftu_utils_test::run_tool_result(
            tool(), std::move(args), dftu_utils_test::Capture::Stderr);
    }

    /// The tool run with `--describe` over every plugin it holds: the output
    /// kept is stderr, where the description is printed.
    dftu_utils_test::ProcessResult describe() const {
        dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> args = {
            "--describe"};
        for (std::size_t i = 1; i < paths_.size(); ++i) {
            args.emplace_back("--plugin");
            args.push_back(paths_[i]);
        }
        return dftu_utils_test::run_tool_result(
            tool(), std::move(args), dftu_utils_test::Capture::Stderr);
    }

   private:
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> paths_;
    TestEnvironment env_;
    dftracer::utils::dstd::Path trace_;
    bool ready_ = false;
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_BINARIES_TOOL_FIXTURE_H
