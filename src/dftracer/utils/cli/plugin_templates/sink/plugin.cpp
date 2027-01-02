// SPDX-License-Identifier: MIT
// The @NAME@ sink plugin, made by `dftracer_plugin new`.
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/file_buffer.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/plugins/plugin.h>

#include <array>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::plugins;

/// A sink writes whole frames out in its own format: bind fixes the output,
/// write takes one frame, and finalize or abort releases the handle.
namespace {

class LineWriter : public SinkWriter {
   public:
    explicit LineWriter(dstd::File file) : file_(std::move(file)) {}

    dstd::Result<void> write(FrameView batch) override {
        for (std::int64_t row = 0; row < batch.row_count(); ++row) {
            auto wrote = out_.write(dstd::ByteView("row\n"));
            if (!wrote) return wrote;
        }
        return {};
    }

    dstd::Result<void> finalize() override {
        if (!file_.is_open())
            return dstd::Unexpected(invalid_argument("@NAME@: already closed"));
        auto flushed = out_.flush();
        auto closed = file_.close();
        return flushed ? closed : flushed;
    }

    void abort() override { file_.close().discard(); }

   private:
    dstd::File file_;
    std::array<std::uint8_t, 4096> buffer_{};
    dstd::FileWriter out_{file_, buffer_};
};

class LineSink : public Sink {
   public:
    dstd::Result<dstd::UniquePtr<SinkWriter>> bind(
        const BindView& view) override {
        const dstd::StringView path = view.options.get("path");
        if (path.empty())
            return dstd::Unexpected(invalid_argument(
                "@NAME@: bind needs the option path, e.g. path \"out.txt\""));
        auto file =
            dstd::File::open(path, {.access = dstd::Access::Write,
                                    .creation = dstd::Creation::AlwaysNew});
        if (!file) return dstd::Unexpected(file.error());
        return dstd::UniquePtr<SinkWriter>(
            dstd::make_unique<LineWriter>(std::move(*file)));
    }
};

}  // namespace

DFTU_PLUGIN("@NAME@", "1.0",
            [](PluginBuilder& p, const Config& config) -> dstd::Result<void> {
                (void)config;
                p.sink("@NAME@",
                       dstd::UniquePtr<Sink>(dstd::make_unique<LineSink>()));
                return {};
            })
