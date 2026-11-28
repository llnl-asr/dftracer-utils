// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/fileio/parallel/layout.h>
#include <doctest/doctest.h>

using namespace dftracer::utils;

using fileio::parallel::FileLayout;

namespace {

constexpr std::size_t MB = 1024 * 1024;

/// The sizing of @p workers writers, with a flush of 12 MB and a minimum
/// headroom of 4 MB, on a file system of @p kind.
auto sizing(FileLayout layout, common::FilesystemKind kind,
            std::size_t stripe_size, std::uint32_t stripe_count,
            std::size_t workers, bool padded_layout = false) {
    const fileio::parallel::LayoutInfo info{layout, kind, stripe_size,
                                            stripe_count};
    return fileio::parallel::compute_writer_sizing(info, workers, 12 * MB,
                                                   4 * MB, padded_layout);
}

}  // namespace

TEST_CASE("compute_writer_sizing - local FS uses defaults") {
    const auto s =
        sizing(FileLayout::Striped, common::FilesystemKind::Local, 0, 0, 8);
    CHECK(s.worker_count == 8);
    CHECK(s.flush_threshold == 12 * MB);
    CHECK(s.buffer_capacity == 16 * MB);
}

TEST_CASE("compute_writer_sizing - NFS keeps defaults (no stripe info)") {
    const auto s =
        sizing(FileLayout::Sharded, common::FilesystemKind::Nfs, 0, 0, 8);
    CHECK(s.worker_count == 8);
    CHECK(s.flush_threshold == 12 * MB);
    CHECK(s.buffer_capacity == 16 * MB);
}

TEST_CASE("compute_writer_sizing - Lustre caps workers at stripe_count") {
    const auto s = sizing(FileLayout::Striped, common::FilesystemKind::Lustre,
                          1 * MB, 4, 8);
    CHECK(s.worker_count == 4);
    CHECK(s.flush_threshold == 12 * MB);  // stripe 1MB < default 12MB
    CHECK(s.buffer_capacity == 16 * MB);
}

TEST_CASE("compute_writer_sizing - Lustre grows flush to stripe_size") {
    const auto s = sizing(FileLayout::Striped, common::FilesystemKind::Lustre,
                          32 * MB, 2, 8);
    CHECK(s.worker_count == 2);
    CHECK(s.flush_threshold == 32 * MB);
    CHECK(s.buffer_capacity == 36 * MB);
}

TEST_CASE("compute_writer_sizing - baseline smaller than stripe_count wins") {
    const auto s = sizing(FileLayout::Striped, common::FilesystemKind::Lustre,
                          4 * MB, 16, 4);
    CHECK(s.worker_count == 4);
}

TEST_CASE("compute_writer_sizing - zero baseline coerced to one worker") {
    const auto s =
        sizing(FileLayout::Striped, common::FilesystemKind::Local, 0, 0, 0);
    CHECK(s.worker_count == 1);
}

TEST_CASE(
    "compute_writer_sizing - GPFS treated like Lustre when stripe given") {
    const auto s =
        sizing(FileLayout::Striped, common::FilesystemKind::Gpfs, 8 * MB, 3, 8);
    CHECK(s.worker_count == 3);
    CHECK(s.flush_threshold == 12 * MB);
}

TEST_CASE("compute_writer_sizing - padded layout clamps flush to stripe") {
    const auto s = sizing(FileLayout::Striped, common::FilesystemKind::Lustre,
                          4 * MB, 4, 8, /*padded_layout=*/true);
    // Padded layout does not cap workers by stripe_count; the packer
    // serializes stripe assembly, so extra compression workers are useful.
    CHECK(s.worker_count == 8);
    CHECK(s.flush_threshold == 4 * MB);  // clamped to stripe, not default
    CHECK(s.buffer_capacity == 8 * MB);  // flush + headroom
}

TEST_CASE(
    "compute_writer_sizing - padded keeps baseline regardless of stripe") {
    const auto s = sizing(FileLayout::Striped, common::FilesystemKind::Lustre,
                          32 * MB, 8, 16, /*padded_layout=*/true);
    CHECK(s.worker_count == 16);  // not capped by stripe_count
    CHECK(s.flush_threshold == 32 * MB);
    CHECK(s.buffer_capacity == 36 * MB);
}

TEST_CASE("compute_writer_sizing - padded_layout without stripe is a no-op") {
    const auto s = sizing(FileLayout::Striped, common::FilesystemKind::Local, 0,
                          0, 4, /*padded_layout=*/true);
    // No stripe known, fall back to default flush.
    CHECK(s.flush_threshold == 12 * MB);
}
