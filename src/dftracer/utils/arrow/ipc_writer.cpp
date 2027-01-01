// SPDX-License-Identifier: MIT
// ZSTD_initStaticCCtx takes a buffer that can be refused.
#define ZSTD_STATIC_LINKING_ONLY
#include <dftracer/utils/arrow/internal.h>
#include <dftracer/utils/arrow/ipc.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <flatcc/flatcc_builder.h>
#include <nanoarrow/ipc/flatcc_generated.h>
#include <nanoarrow/nanoarrow.h>
#include <nanoarrow/nanoarrow_ipc.h>
#include <zstd.h>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <nanoarrow/nanoarrow.hpp>
#include <nanoarrow/nanoarrow_ipc.hpp>
#include <utility>

#define ns(x) FLATBUFFERS_WRAP_NAMESPACE(org_apache_arrow_flatbuf, x)

namespace dftracer::utils::arrow {

namespace {

using dataframe::DataFrame;
using dataframe::Series;

/// Makes the offsets of the text column `h` start at 0, with only its own
/// bytes.
template <class Off>
dstd::Result<void> rebase_text(dftu_series& h) {
    const Off* src = reinterpret_cast<const Off*>(h.offsets.data());
    const std::int64_t n = h.length;
    const Off base = src[0];
    if (base == 0) return {};
    DFTRACER_UTILS_TRY(auto offsets,
                       dataframe::try_make_buffer(
                           static_cast<std::size_t>(n + 1) * sizeof(Off)));
    Off* dst = reinterpret_cast<Off*>(dataframe::writable(offsets));
    for (std::int64_t i = 0; i <= n; ++i) dst[i] = src[i] - base;
    h.data = h.data.block()
                 ? h.data.slice(static_cast<std::size_t>(base),
                                static_cast<std::size_t>(src[n] - base))
                 : dataframe::BufferView{};
    h.offsets = std::move(offsets);
    return {};
}

/// `col` as it is written: FLAT, as an IPC schema has no form for the other
/// encodings, and text with offsets from 0. The same for its children.
dstd::Result<Series> as_written(const dftu_series& col) {
    // A new handle, so its buffers and children may be replaced.
    DFTRACER_UTILS_TRY(Series flat, dataframe::try_materialize(col));
    dftu_series& h = *flat.handle();
    for (dftu_nested& n : h.nested) {
        DFTRACER_UTILS_TRY(Series child, as_written(*n.series));
        n.series = adopt_series(child.release());
    }
    if (dataframe::is_nested(h.type) || h.length == 0 || !h.offsets.block())
        return flat;
    DFTRACER_UTILS_TRY_VOID(h.wide_offsets() ? rebase_text<std::int64_t>(h)
                                             : rebase_text<std::int32_t>(h));
    return flat;
}

dstd::Result<DataFrame> as_written(const DataFrame& frame) {
    DataFrame out;
    out.names = frame.names;
    if (frame.row_index)
        out.row_index =
            dstd::make_unique<dataframe::RowIndex>(*frame.row_index);
    out.columns.reserve(frame.columns.size());
    for (const Series& col : frame.columns) {
        DFTRACER_UTILS_TRY(Series plain, as_written(*col.handle()));
        out.columns.push_back(std::move(plain));
    }
    return out;
}

/// The 8-byte magic an Arrow IPC file starts with: "ARROW1", then two zero
/// bytes of padding.
constexpr std::uint8_t FILE_HEADER_MAGIC[8] = {'A', 'R', 'R', 'O',
                                               'W', '1', 0,   0};
/// The 6-byte magic a file ends with, right after the footer length.
constexpr std::uint8_t FILE_FOOTER_MAGIC[6] = {'A', 'R', 'R', 'O', 'W', '1'};

/// The end of the stream: a continuation mark and a message of no bytes.
constexpr std::uint8_t END_MARK[8] = {0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0};
constexpr std::size_t END_MARK_BYTES = sizeof(END_MARK);

struct BufferInfo {
    std::int64_t offset;
    std::int64_t length;
};

/// Set by a test, so one writer call fails the way a real export can.
std::atomic<bool> g_fail_next_ipc_write{false};

void collect_flat_buffers(ArrowArrayView* view,
                          dstd::Vector<ArrowBufferView>& out, bool is_root) {
    if (!is_root) {
        const std::int64_t count = ArrowArrayViewGetNumBuffers(view);
        for (std::int64_t i = 0; i < count; ++i)
            out.push_back(ArrowArrayViewGetBufferView(view, i));
    }
    for (std::int64_t i = 0; i < view->n_children; ++i)
        collect_flat_buffers(view->children[i], out, false);
}

void collect_nodes(const ArrowArrayView* view,
                   dstd::Vector<ns(FieldNode_t)>& nodes, bool is_root) {
    if (!is_root) {
        ns(FieldNode_t) node;
        node.length = view->length;
        node.null_count = ArrowArrayViewComputeNullCount(view);
        nodes.push_back(node);
    }
    for (std::int64_t i = 0; i < view->n_children; ++i)
        collect_nodes(view->children[i], nodes, false);
}

constexpr dstd::StringView WRITE_OP = "arrow ipc write";

dstd::Unexpected<dstd::Error> encode_error() {
    return common::make_error<"{}: record batch encode failed">(
        common::ErrorCode::Internal, WRITE_OP);
}

/// The continuation mark in front of the size of each message.
constexpr std::int32_t CONTINUATION = -1;
constexpr std::uint8_t PADDING[8] = {};

constexpr std::size_t padding_of(std::size_t bytes) {
    return (8 - bytes % 8) % 8;
}

/// A record batch, whole in memory before its first byte goes out. The body is
/// views of the buffers of the array, or of `packed` when it is compressed.
struct Encoded {
    dstd::Vector<std::uint8_t> header;
    dstd::Vector<dstd::ByteView> body;
    std::size_t body_size = 0;
    dstd::RawBuffer<std::uint8_t> packed;
};

/// The compressed body: each non-empty buffer as an int64 uncompressed size
/// followed by zstd data, padded to 8 bytes.
dstd::Result<void> compress_body(dstd::Span<const ArrowBufferView> buffers,
                                 Encoded& out, dstd::Vector<BufferInfo>& info) {
    constexpr int LEVEL = 3;
    constexpr std::size_t SIZE_BYTES = 8;
    const std::size_t state_bytes = ZSTD_estimateCCtxSize(LEVEL);
    DFTRACER_UTILS_TRY(dataframe::BufferView state,
                       dataframe::try_make_buffer(state_bytes));
    ZSTD_CCtx* const context =
        ZSTD_initStaticCCtx(dataframe::writable(state), state_bytes);
    dstd::RawBuffer<std::uint8_t>& packed = out.packed;
    for (const ArrowBufferView& buffer : buffers) {
        const std::size_t at = packed.size();
        const std::int64_t size = buffer.size_bytes;
        if (size == 0 || buffer.data.data == nullptr) {
            info.push_back({static_cast<std::int64_t>(at), 0});
            continue;
        }
        const std::size_t bound =
            ZSTD_compressBound(static_cast<std::size_t>(size));
        // The size of the body is known only once every buffer is compressed.
        DFTRACER_UTILS_TRY_VOID(
            packed.try_resize(at + SIZE_BYTES + bound + sizeof(PADDING)));
        const std::size_t written = ZSTD_compressCCtx(
            context, packed.data() + at + SIZE_BYTES, bound, buffer.data.data,
            static_cast<std::size_t>(size), LEVEL);
        if (ZSTD_isError(written)) return encode_error();
        std::memcpy(packed.data() + at, &size, SIZE_BYTES);
        const std::size_t total = SIZE_BYTES + written;
        const std::size_t padding = padding_of(total);
        std::memset(packed.data() + at + total, 0, padding);
        packed.try_resize(at + total + padding).discard();
        info.push_back(
            {static_cast<std::int64_t>(at), static_cast<std::int64_t>(total)});
    }
    out.body.emplace_back(packed.data(), packed.size());
    out.body_size = packed.size();
    return {};
}

/// The body as it is: each buffer, padded to 8 bytes.
void plain_body(dstd::Span<const ArrowBufferView> buffers, Encoded& out,
                dstd::Vector<BufferInfo>& info) {
    out.body.reserve(2 * buffers.size());
    for (const ArrowBufferView& buffer : buffers) {
        const auto size = buffer.data.data == nullptr
                              ? std::size_t{0}
                              : static_cast<std::size_t>(buffer.size_bytes);
        info.push_back({static_cast<std::int64_t>(out.body_size),
                        static_cast<std::int64_t>(size)});
        if (size == 0) continue;
        out.body.emplace_back(buffer.data.as_uint8, size);
        const std::size_t padding = padding_of(size);
        if (padding != 0) out.body.emplace_back(PADDING, padding);
        out.body_size += size + padding;
    }
}

/// A record batch message header: the encapsulated prefix, the flatbuffer and
/// its padding, so the whole thing is a multiple of 8 bytes.
bool build_message_header(const ArrowArrayView* view,
                          dstd::Span<const BufferInfo> info,
                          std::int64_t body_length, Compression compression,
                          dstd::Vector<std::uint8_t>& header) {
    dstd::Vector<ns(FieldNode_t)> nodes;
    collect_nodes(view, nodes, true);

    flatcc_builder_t builder;
    if (flatcc_builder_init(&builder) != 0) return false;
    flatcc_builder_set_vtable_clustering(&builder, 0);

    dstd::Vector<ns(Buffer_t)> buffers;
    buffers.reserve(info.size());
    for (const auto& b : info) {
        ns(Buffer_t) entry;
        entry.offset = b.offset;
        entry.length = b.length;
        buffers.push_back(entry);
    }

    ns(BodyCompression_ref_t) zstd = 0;
    if (compression == Compression::Zstd)
        zstd = ns(BodyCompression_create(&builder, ns(CompressionType_ZSTD),
                                         ns(BodyCompressionMethod_BUFFER)));

    ns(Message_start_as_root(&builder));
    ns(Message_version_add(&builder, ns(MetadataVersion_V5)));
    ns(Message_header_RecordBatch_start(&builder));
    ns(RecordBatch_length_add(&builder, view->length));
    ns(RecordBatch_nodes_create(
        &builder, reinterpret_cast<ns(FieldNode_t)*>(nodes.data()),
        nodes.size()));
    ns(RecordBatch_buffers_create(&builder, buffers.data(), buffers.size()));
    if (compression == Compression::Zstd)
        ns(RecordBatch_compression_add(&builder, zstd));
    ns(Message_header_RecordBatch_end(&builder));
    ns(Message_bodyLength_add(&builder, body_length));
    ns(Message_end_as_root(&builder));

    std::size_t message_size = 0;
    void* message = flatcc_builder_get_direct_buffer(&builder, &message_size);
    void* allocated = nullptr;
    if (message == nullptr) {
        message = flatcc_builder_finalize_buffer(&builder, &message_size);
        allocated = message;
    }
    if (message == nullptr || message_size == 0) {
        if (allocated != nullptr) flatcc_builder_free(allocated);
        flatcc_builder_clear(&builder);
        return false;
    }

    const auto size32 =
        static_cast<std::int32_t>(message_size + padding_of(message_size));
    header.resize(8 + static_cast<std::size_t>(size32));
    std::memcpy(header.data(), &CONTINUATION, 4);
    std::memcpy(header.data() + 4, &size32, 4);
    std::memcpy(header.data() + 8, message, message_size);

    if (allocated != nullptr) flatcc_builder_free(allocated);
    flatcc_builder_clear(&builder);
    return true;
}

/// One record batch: its header message and its body, whose views last as long
/// as `batch`.
dstd::Result<Encoded> encode_batch(const Batch& batch,
                                   Compression compression) {
    nanoarrow::UniqueArrayView view;
    ArrowError error;
    if (ArrowArrayViewInitFromSchema(view.get(), batch.schema(), &error) !=
            NANOARROW_OK ||
        ArrowArrayViewSetArray(view.get(), batch.array(), &error) !=
            NANOARROW_OK) {
        DFTRACER_UTILS_LOG_ERROR("{}: array view: {}", WRITE_OP, error.message);
        return encode_error();
    }
    dstd::Vector<ArrowBufferView> buffers;
    collect_flat_buffers(view.get(), buffers, true);
    Encoded out;
    dstd::Vector<BufferInfo> info;
    info.reserve(buffers.size());
    if (compression == Compression::Zstd)
        DFTRACER_UTILS_TRY_VOID(compress_body(buffers, out, info));
    else
        plain_body(buffers, out, info);
    if (!build_message_header(view.get(), info,
                              static_cast<std::int64_t>(out.body_size),
                              compression, out.header))
        return encode_error();
    return out;
}

}  // namespace

namespace detail {

void fail_next_ipc_write_for_test() {
    g_fail_next_ipc_write.store(true, std::memory_order_relaxed);
}

}  // namespace detail

struct Writer::Impl {
    dstd::File file;
    dstd::RawBuffer<std::uint8_t> bytes;
    std::int64_t offset = 0;
    bool is_file = false;
    Compression compression = Compression::None;
    bool schema_written = false;
    bool finished = false;
    nanoarrow::UniqueSchema footer_schema;
    dstd::RawBuffer<ArrowIpcFileBlock> blocks;
    dstd::Vector<dstd::String> names;
    /// The first frame's column types, which every later frame must match.
    dstd::Vector<dataframe::DataType> types;
    bool failed = false;
    common::ErrorCode failure_code = common::ErrorCode::Internal;
    dstd::String failure;

    dstd::Result<void> fail(common::ErrorCode code, dstd::StringView what) {
        DFTRACER_UTILS_LOG_ERROR("arrow ipc write: {}", what);
        failed = true;
        failure_code = code;
        failure = dstd::String(what);
        return common::make_error(code, what);
    }

    dstd::Result<void> not_failed() const {
        if (!failed) return {};
        return common::make_error<"{}, and the writer failed earlier: {}">(
            failure_code, "arrow ipc write", failure);
    }

    /// Room in an output buffer for `size` more bytes and the end mark.
    dstd::Result<void> make_room(std::size_t size) {
        if (is_file) return {};
        const std::size_t need = bytes.size() + size + END_MARK_BYTES;
        if (need <= bytes.capacity()) return {};
        return bytes.try_reserve(std::max(need, 2 * bytes.capacity()));
    }

    /// Appends `parts` to the sink; make_room() was called for them.
    dstd::Result<void> emit(dstd::Span<const dstd::ByteView> parts) {
        std::size_t size = 0;
        for (const dstd::ByteView part : parts) size += part.size();
        if (is_file) {
            auto written = file.write_all_vectored_at(
                static_cast<std::uint64_t>(offset), parts);
            if (!written)
                return fail(common::ErrorCode::Io, written.error().message());
        } else {
            std::size_t at = bytes.size();
            DFTRACER_UTILS_TRY_VOID(bytes.try_resize(at + size));
            for (const dstd::ByteView part : parts) {
                if (part.size() == 0) continue;
                std::memcpy(bytes.data() + at, part.data(), part.size());
                at += part.size();
            }
        }
        offset += static_cast<std::int64_t>(size);
        return {};
    }
    dstd::Result<void> emit(dstd::ByteView data) {
        return emit(dstd::Span<const dstd::ByteView>(&data, 1));
    }

    /// The schema message, with a copy of `schema` kept for the footer.
    dstd::Result<void> encode_schema(const ArrowSchema* schema,
                                     ArrowBuffer* message) {
        // One that an earlier refused batch left goes first.
        footer_schema.reset();
        if (ArrowSchemaDeepCopy(schema, footer_schema.get()) != NANOARROW_OK)
            return fail(common::ErrorCode::Internal, "schema copy failed");
        nanoarrow::ipc::UniqueEncoder encoder;
        ArrowError error{};
        int rc = ArrowIpcEncoderInit(encoder.get());
        if (rc == NANOARROW_OK)
            rc = ArrowIpcEncoderEncodeSchema(encoder.get(), schema, &error);
        if (rc == NANOARROW_OK)
            rc = ArrowIpcEncoderFinalizeBuffer(encoder.get(), 1, message);
        if (rc != NANOARROW_OK)
            return fail(common::ErrorCode::Internal, error.message);
        return {};
    }

    /// One record batch. Everything that can find no room comes before the
    /// first byte goes out.
    dstd::Result<void> write_batch(const DataFrame& written,
                                   const Batch& batch) {
        nanoarrow::UniqueBuffer message;
        if (!schema_written)
            DFTRACER_UTILS_TRY_VOID(
                encode_schema(batch.schema(), message.get()));
        auto encoded = encode_batch(batch, compression);
        if (!encoded) {
            if (encoded.error().is(dstd::Condition::OutOfMemory))
                return encoded.error();
            return fail(common::ErrorCode::Internal, encoded.error().c_str());
        }
        const auto message_size = static_cast<std::size_t>(message->size_bytes);
        DFTRACER_UTILS_TRY_VOID(make_room(
            message_size + encoded->header.size() + encoded->body_size));
        ArrowIpcFileBlock block{};
        block.offset = offset + message->size_bytes;
        block.metadata_length =
            static_cast<std::int32_t>(encoded->header.size());
        block.body_length = static_cast<std::int64_t>(encoded->body_size);
        // Only a file has a footer.
        if (is_file) DFTRACER_UTILS_TRY_VOID(blocks.try_push_back(block));

        dstd::Vector<dstd::ByteView> parts;
        parts.reserve(2 + encoded->body.size());
        parts.emplace_back(message->data, message_size);
        parts.emplace_back(encoded->header);
        parts.insert(parts.end(), encoded->body.begin(), encoded->body.end());
        DFTRACER_UTILS_TRY_VOID(emit(parts));
        if (schema_written) return {};
        schema_written = true;
        names = dstd::to_strings(written.names);
        types.reserve(written.columns.size());
        for (const Series& col : written.columns)
            types.push_back(col.data_type());
        return {};
    }

    dstd::Result<void> write_footer() {
        nanoarrow::ipc::UniqueFooter footer;
        if (ArrowBufferAppend(
                &footer->record_batch_blocks, blocks.data(),
                static_cast<std::int64_t>(blocks.size() * sizeof(blocks[0]))) !=
            NANOARROW_OK)
            return fail(common::ErrorCode::Internal,
                        "footer block append failed");
        ArrowSchemaMove(footer_schema.get(), &footer->schema);
        nanoarrow::ipc::UniqueEncoder encoder;
        ArrowError error{};
        nanoarrow::UniqueBuffer buffer;
        int rc = ArrowIpcEncoderInit(encoder.get());
        if (rc == NANOARROW_OK)
            rc = ArrowIpcEncoderEncodeFooter(encoder.get(), footer.get(),
                                             &error);
        if (rc == NANOARROW_OK)
            rc = ArrowIpcEncoderFinalizeBuffer(encoder.get(), 0, buffer.get());
        if (rc != NANOARROW_OK)
            return fail(common::ErrorCode::Internal, error.message);

        const auto footer_size = static_cast<std::int32_t>(buffer->size_bytes);
        const dstd::ByteView parts[] = {
            {END_MARK, sizeof(END_MARK)},
            {buffer->data, static_cast<std::size_t>(buffer->size_bytes)},
            {reinterpret_cast<const char*>(&footer_size), sizeof(footer_size)},
            {FILE_FOOTER_MAGIC, sizeof(FILE_FOOTER_MAGIC)}};
        DFTRACER_UTILS_TRY_VOID(emit(parts));
        return file.close() ? dstd::Result<void>{}
                            : fail(common::ErrorCode::Io, "close failed");
    }
};

Writer::Writer(dstd::UniquePtr<Impl> impl) noexcept : impl_(std::move(impl)) {}
Writer::Writer(Writer&& other) noexcept = default;
Writer& Writer::operator=(Writer&& other) noexcept = default;
Writer::~Writer() = default;

dstd::Result<Writer> Writer::open(const dstd::Path& path,
                                  WriterOptions options) {
    auto impl = dstd::make_unique<Impl>();
    impl->is_file = true;
    impl->compression = options.compression;
    const dstd::OpenOptions open_options{.access = dstd::Access::Write,
                                         .creation = dstd::Creation::AlwaysNew};
    auto opened = dstd::File::open(path.view(), open_options);
    if (!opened)
        return common::make_error<"arrow ipc open '{}': {}">(
            common::ErrorCode::Io, path.view(), opened.error().message());
    impl->file = std::move(*opened);
    auto header = impl->emit(dstd::ByteView(FILE_HEADER_MAGIC, 8));
    if (!header) return header.error();
    return Writer{std::move(impl)};
}

Writer Writer::to_buffer(WriterOptions options) {
    auto impl = dstd::make_unique<Impl>();
    impl->compression = options.compression;
    return Writer{std::move(impl)};
}

dstd::Result<void> Writer::write(const DataFrame& frame) {
    Impl& self = *impl_;
    DFTRACER_UTILS_TRY_VOID(self.not_failed());
    if (self.finished)
        return self.fail(common::ErrorCode::InvalidArgument,
                         "arrow ipc write: the writer is finished");
    DFTRACER_UTILS_TRY(const DataFrame written,
                       dataframe::named(WRITE_OP, as_written(frame)));
    if (self.schema_written) {
        if (self.names.size() != written.names.size() ||
            self.types.size() != written.columns.size())
            return self.fail(common::ErrorCode::InvalidArgument,
                             "arrow ipc write: a frame with other columns");
        for (std::size_t i = 0; i < self.names.size(); ++i) {
            if (self.names[i] != written.names[i].view())
                return self.fail(common::ErrorCode::InvalidArgument,
                                 "arrow ipc write: a frame with other columns");
        }
        for (std::size_t i = 0; i < self.types.size(); ++i) {
            if (self.types[i] != written.columns[i].data_type())
                return self.fail(common::ErrorCode::InvalidArgument,
                                 "arrow ipc write: a frame with other column "
                                 "types");
        }
    }

    if (g_fail_next_ipc_write.exchange(false, std::memory_order_relaxed))
        return common::make_error<"arrow ipc write: an injected failure">(
            common::ErrorCode::Internal);
    auto batch = to_arrow(written);
    if (!batch) return batch.error();
    return dataframe::named(WRITE_OP, self.write_batch(written, *batch));
}

dstd::Result<void> Writer::finish() {
    Impl& self = *impl_;
    DFTRACER_UTILS_TRY_VOID(self.not_failed());
    if (self.finished) return {};
    if (self.is_file && !self.schema_written)
        return self.fail(common::ErrorCode::InvalidArgument,
                         "arrow ipc finish: no frame was written");
    DFTRACER_UTILS_TRY_VOID(dataframe::named(
        WRITE_OP, self.is_file
                      ? self.write_footer()
                      : self.emit(dstd::ByteView(END_MARK, END_MARK_BYTES))));
    self.finished = true;
    return {};
}

dstd::RawBuffer<std::uint8_t> Writer::take_bytes() {
    if (impl_ == nullptr) return {};
    return std::move(impl_->bytes);
}

}  // namespace dftracer::utils::arrow
