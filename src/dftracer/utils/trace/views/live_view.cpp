// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/runtime/fs/inputs.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/new_members.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/live_view.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::trace::views {

namespace {

dstd::Result<dstd::Vector<dstd::Path>> files_of(
    dstd::Span<const dstd::Path> paths) {
    auto scoped = coro::with_scope([&](coro::Scope& scope) {
        return runtime::fs::expand_inputs(scope, paths);
    });
    auto expanded = default_runtime().block_on(std::move(scoped));
    if (!expanded) return expanded.error();
    dstd::Vector<dstd::Path> out;
    out.reserve(expanded->files.size());
    for (auto& file : expanded->files) out.push_back(std::move(file.path));
    return out;
}

dstd::Unexpected<dstd::Error> stat_error(const dstd::Path& path) {
    if (!common::input_exists(path))
        return common::make_error<"File does not exist: {}">(
            common::ErrorCode::NotFound, path.str());
    return common::make_error<"cannot stat {}">(common::ErrorCode::Io,
                                                path.str());
}

/// A View of `pinned` that reads each index through the snapshot its pin came
/// from, so a later refresh cannot show it rows past the pin.
dstd::Result<View> pinned_view(
    dstd::Vector<ViewFile> files,
    dstd::Span<const dstd::SharedPtr<const trace::index::Snapshot>> snapshots) {
    auto plan = dstd::make_shared<detail::ViewPlan>(
        *detail::scan::from_files(std::move(files)));
    if (plan->error) return *plan->error;
    for (std::size_t i = 0; i < plan->files.size(); ++i) {
        const dstd::Path& root = plan->files[i].index_path;
        const bool is_known = std::any_of(
            plan->index_snapshots.begin(), plan->index_snapshots.end(),
            [&](const auto& s) { return s.first == root; });
        if (!is_known) plan->index_snapshots.emplace_back(root, snapshots[i]);
    }
    return detail::view_of(std::move(plan));
}

}  // namespace

LiveView::LiveView(dstd::Vector<dstd::Path> paths, dstd::Path index_dir)
    : paths_(std::move(paths)), index_dir_(std::move(index_dir)) {}

dstd::Result<View> LiveView::snapshot() {
    auto fresh_files = refresh();
    if (!fresh_files) return fresh_files.error();
    dstd::Vector<PinnedFile> refreshed = std::move(*fresh_files);
    if (refreshed.empty()) return View();
    dstd::Vector<ViewFile> pinned;
    dstd::Vector<dstd::SharedPtr<const trace::index::Snapshot>> snapshots;
    pinned.reserve(refreshed.size());
    snapshots.reserve(refreshed.size());
    for (PinnedFile& p : refreshed) {
        pinned.push_back(std::move(p.file));
        snapshots.push_back(std::move(p.index));
    }
    return pinned_view(std::move(pinned), snapshots);
}

dstd::Result<dstd::Optional<View>> LiveView::new_rows() {
    auto fresh_files = refresh();
    if (!fresh_files) return fresh_files.error();
    dstd::Vector<PinnedFile> refreshed = std::move(*fresh_files);
    dstd::Vector<ViewFile> fresh;
    dstd::Vector<dstd::SharedPtr<const trace::index::Snapshot>> snapshots;
    // Kept only when the call succeeds, so the next one returns these rows.
    dstd::Vector<dstd::Pair<dstd::String, ReturnedEnd>> ends;
    for (PinnedFile& p : refreshed) {
        if (p.has_open_line) continue;
        ViewFile& f = p.file;
        f.pinned_c_end = p.new_rows_end.c_end;
        f.pinned_uc_end = p.new_rows_end.uc_end;
        const auto seen = returned_.find(f.file_path.str());
        if (seen != returned_.end()) {
            trace::index::SourceStat stored;
            stored.size = seen->second.c_end;
            stored.hash = seen->second.hash;
            const bool is_same = f.pinned_c_end == seen->second.c_end &&
                                 p.new_rows_end.hash == seen->second.hash;
            if (is_same) continue;
            const auto is_append =
                trace::index::is_append_of(f.file_path, f.pinned_c_end, stored);
            if (!is_append.has_value()) return is_append.error();
            if (*is_append) f.pinned_uc_begin = seen->second.uc_end;
        }
        ends.emplace_back(dstd::String(f.file_path.str()), p.new_rows_end);
        if (f.pinned_uc_end > f.pinned_uc_begin) {
            fresh.push_back(std::move(f));
            snapshots.push_back(std::move(p.index));
        }
    }
    dstd::Optional<View> rows;
    if (!fresh.empty()) {
        auto pinned = pinned_view(std::move(fresh), snapshots);
        if (!pinned) return pinned.error();
        rows = std::move(*pinned);
    }
    for (auto& [path, end] : ends)
        returned_.insert_or_assign(std::move(path), end);
    return rows;
}

dstd::Result<dstd::Vector<LiveView::PinnedFile>> LiveView::refresh() {
    auto listed = files_of(paths_);
    if (!listed) return listed.error();
    const dstd::Vector<dstd::Path> files = std::move(*listed);
    dstd::Vector<common::InputFileStat> stats(files.size());
    for (std::size_t i = 0; i < files.size(); ++i) {
        if (!common::stat_input(files[i], stats[i]))
            return stat_error(files[i]);
    }

    trace::index::build::ResolveAndBuildInput in;
    in.files = files;
    in.index_dir = index_dir_;
    in.require_checkpoints = true;
    in.whole_members = true;
    trace::index::build::ResolverResult built;
    if (!files.empty()) {
        auto resolved = default_runtime().block_on(coro::named(
            "live_view_snapshot",
            trace::index::build::resolve_and_build_index(std::move(in))));
        if (!resolved) return resolved.error();
        built = std::move(*resolved);
    }
    if (!built.failures.empty()) {
        const auto& failure = built.failures.front();
        return dstd::reword_error<"index of {}: {}">(
            failure.error, common::ErrorCode::Io, failure.file_path.str(),
            failure.error.message());
    }

    // The build reads the file again, so a size from before it can be behind
    // what the index holds.
    for (std::size_t i = 0; i < files.size(); ++i) {
        if (!common::stat_input(files[i], stats[i]))
            return stat_error(files[i]);
    }

    status_.clear();
    status_.reserve(files.size());
    dstd::Vector<PinnedFile> pinned;
    pinned.reserve(files.size());
    dstd::Vector<
        dstd::Pair<dstd::Path, dstd::SharedPtr<const trace::index::Snapshot>>>
        opened;
    for (std::size_t i = 0; i < files.size(); ++i) {
        const dstd::Path& path = files[i];
        LiveFileStatus st;
        st.path = path;
        // What the index holds, which a build of every line takes past the
        // verified bytes.
        std::uint64_t served = 0;
        const dstd::Path root =
            internal::determine_index_path(path, index_dir_);
        std::uint64_t uc_end = 0;
        std::size_t members = 0;
        ReturnedEnd new_rows_end;
        bool has_open_line = false;
        dstd::SharedPtr<const trace::index::Snapshot> held;
        if (common::input_exists(trace::index::store_of(root))) {
            for (const auto& [r, s] : opened)
                if (r == root) held = s;
            if (!held) {
                auto taken = trace::index::plan::open_snapshot(root);
                if (!taken) return taken.error();
                held = dstd::make_shared<const trace::index::Snapshot>(
                    std::move(*taken));
                opened.emplace_back(root, held);
            }
            const trace::index::Snapshot& snap = *held;
            const auto found = snap.file(fileio::get_logical_path(path));
            if (!found) return found.error();
            const auto& ref = *found;
            bool is_held = ref && stats[i].size == ref->stat().size;
            if (ref && !is_held) {
                const auto is_append = trace::index::is_append_of(
                    path, stats[i].size, ref->stat());
                if (!is_append.has_value()) return is_append.error();
                is_held = *is_append;
            }
            // A record of old bytes that a new file replaced holds no rows of
            // this one until a member of it is whole.
            if (is_held) {
                served = ref->stat().size;
                const auto meta = trace::index::file_metadata(snap, *ref);
                if (!meta) return meta.error();
                if (*meta) {
                    uc_end = (*meta)->max_bytes;
                    has_open_line = (*meta)->has_open_line;
                }
                const auto listed_members = trace::index::members(snap, *ref);
                if (!listed_members) return listed_members.error();
                members = listed_members->size();
                auto finding = trace::index::build::find_indexed_end(
                    path, *listed_members, *meta && (*meta)->truncated);
                const auto end = default_runtime().block_on(std::move(finding));
                if (!end) return end.error();
                st.verified_bytes = *end;
                new_rows_end = {served, uc_end, ref->stat().hash};
                // An index with a hole names no next member.
                if (*meta && (*meta)->next_member_idx == 0) {
                    const auto behind = std::find_if(
                        listed_members->begin(), listed_members->end(),
                        [&](const auto& m) { return m.c_offset >= *end; });
                    if (behind != listed_members->end()) {
                        new_rows_end.uc_end = behind->uc_offset;
                        has_open_line = behind->opens_mid_line;
                    } else if ((*meta)->truncated &&
                               (members == 0 ||
                                listed_members->back().uc_offset +
                                        listed_members->back().uc_size !=
                                    uc_end)) {
                        // No record tells where the text of the cut member is.
                        has_open_line = true;
                    }
                    const auto file = dstd::File::open(path, {});
                    if (!file) return file.error();
                    new_rows_end.c_end = *end;
                    new_rows_end.hash =
                        fileio::calculate_file_hash(*file, *end);
                }
            }
        }
        st.skipped_bytes = stats[i].size - st.verified_bytes;
        if (st.skipped_bytes > 0) {
            st.state = LiveFileState::Tail;
            auto file = dstd::File::open(path, {});
            if (!file) return file.error();
            auto scan = trace::index::build::find_member_after_hole(
                file->native_handle(), st.verified_bytes, stats[i].size);
            auto searched = default_runtime().block_on(std::move(scan));
            if (!searched) return searched.error();
            const dstd::Optional<std::uint64_t> after = *searched;
            if (after) {
                st.state = LiveFileState::Hole;
                st.hole_bytes = *after - st.verified_bytes;
            }
        }
        if (served > 0) {
            ViewFile vf{path, root};
            vf.pinned_c_end = served;
            vf.pinned_uc_end = uc_end;
            // From the pinned index, so a scan plans the chunks the pin saw.
            vf.uncompressed_size = uc_end;
            vf.checkpoint_count = members;
            pinned.push_back(PinnedFile{std::move(vf), std::move(held),
                                        new_rows_end, has_open_line});
        }
        status_.push_back(std::move(st));
    }
    return pinned;
}

}  // namespace dftracer::utils::trace::views
