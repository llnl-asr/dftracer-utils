// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer_factory.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/reader/error.h>
#include <dftracer/utils/trace/reader/indexed_file_reader_utility.h>
#include <dftracer/utils/trace/reader/internal/reader_factory.h>

namespace dftracer::utils::trace::reader {

coro::CoroTask<dstd::Result<dstd::SharedPtr<reader::internal::Reader>>>
IndexedFileReaderUtility::operator()(const IndexedReadInput& input) const {
    // Validate input
    if (!dftracer::utils::common::input_exists(input.file_path)) {
        co_return common::make_error<"File does not exist: {}">(
            common::ErrorCode::NotFound, input.file_path.str());
    }

    const dstd::Path normalized_index_path =
        input.index_path.empty()
            ? dftracer::utils::trace::internal::determine_index_path(
                  input.file_path)
            : dftracer::utils::trace::index::normalize_index_root(
                  input.index_path);

    bool need_build =
        !dftracer::utils::common::input_exists(
            dftracer::utils::trace::index::store_of(normalized_index_path)) ||
        input.force_rebuild;

    if (input.force_rebuild &&
        dftracer::utils::common::input_exists(
            dftracer::utils::trace::index::store_of(normalized_index_path))) {
        // Force rebuild drops the handle this process keeps before removing
        // the store. The other artifacts in the root stay.
        const dstd::Path store =
            dftracer::utils::trace::index::store_of(normalized_index_path);
        dftracer::utils::trace::index::release_root(normalized_index_path);
        auto removed = dftracer::utils::trace::index::remove_store_dir(store);
        if (!removed.has_value()) co_return removed.error();
        common::forget_input(store);
    }

    const auto make_indexer = [&](bool force) {
        return dftracer::utils::trace::index::gzip::CheckpointIndexerFactory::
            try_create(input.file_path, normalized_index_path,
                       input.checkpoint_size, force);
    };
    auto created = make_indexer(need_build);
    if (!created) co_return created.error();
    if (!*created) {
        // Neither the name nor the first bytes are gzip: the build decides.
        const trace::index::gzip::CheckpointIndexer::VisitorList no_visitors;
        auto checking = trace::index::gzip::build_gzip_index_artifacts(
            input.file_path, input.checkpoint_size, no_visitors);
        const auto checked = co_await std::move(checking);
        if (!checked)
            co_return trace::index::gzip::read_error_of(input.file_path,
                                                        checked.error());
        co_return reader_error<ReaderErrorType::InvalidArgument,
                               "Unsupported archive format for file: {}">(
            input.file_path.str());
    }
    // An index that does not hold the file loads as a file with no bytes. A new
    // indexer builds it, as a loaded one misses the build of another task.
    if (!need_build) {
        const auto loaded = (*created)->load();
        if (!loaded) co_return loaded.error();
        if (!(*created)->is_indexed()) {
            need_build = true;
            created = make_indexer(false);
            if (!created) co_return created.error();
        }
    }
    const dstd::SharedPtr<
        dftracer::utils::trace::index::gzip::CheckpointIndexer>
        indexer = std::move(*created);
    if (need_build) {
        auto building = indexer->try_build_async();
        auto built = co_await std::move(building);
        if (!built)
            co_return trace::index::gzip::read_error_of(input.file_path,
                                                        built.error());
    }
    co_return reader::internal::ReaderFactory::create(indexer);
}

}  // namespace dftracer::utils::trace::reader
