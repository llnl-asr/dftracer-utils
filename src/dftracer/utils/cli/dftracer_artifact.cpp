// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/artifact.h>
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/private_file.h>
#include <dftracer/utils/cli/common_cli.h>
#include <dftracer/utils/cli/json_cell_printer.h>
#include <dftracer/utils/common/calendar.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/utf8.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/writer.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/plugins/host/global_plugins.h>
#include <dftracer/utils/runtime/runtime.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <utility>

using namespace dftracer::utils;

namespace {

using artifact::Item;
using artifact::Kind;
using common::ErrorCode;
using common::make_error;

struct Command {
    dstd::StringView name;
    std::size_t min_words;
    std::size_t max_words;
    dstd::StringView usage;
};

constexpr Command COMMANDS[] = {
    {"list", 2, 2, "list FILE [--json]"},
    {"read", 3, 3, "read FILE NAME [--limit N] [-o PATH]"},
    {"save", 3, 4,
     "save FILE NAME --text TEXT or save FILE NAME PATH [--table]"},
    {"remove", 3, 3, "remove FILE NAME"},
    {"compact", 2, 2, "compact FILE"},
    {"verify", 2, 2, "verify FILE"},
};

constexpr dstd::StringView COMMAND_NAMES =
    "list, read, save, remove, compact and verify";

bool is_given(dstd::StringView option) { return option.data() != nullptr; }

class ArtifactArgs : public cli::ArgParse {
   public:
    dstd::Vector<dstd::StringView> words;
    bool is_json = false;
    dstd::Optional<std::uint64_t> limit;
    dstd::PathView output;
    dstd::StringView text;
    bool is_table = false;
    dstd::StringView media_type;
    dstd::PathView index_dir;
    dstd::Optional<std::uint64_t> partition;
    dstd::Optional<std::uint64_t> num_partitions;
    cli::MemoryArgs memory;
    cli::RuntimeArgs runtime;

    explicit ArtifactArgs(cli::ArgParser& parser) : ArgParse(parser) {
        schema(memory, runtime);
    }

    dstd::StringView command() const { return words[0]; }
    dstd::PathView file() const { return dstd::PathView(words[1]); }
    dstd::StringView name() const { return words[2]; }
    /// The file that `save` reads, empty without one.
    dstd::PathView input() const {
        return words.size() > 3 ? dstd::PathView(words[3]) : dstd::PathView();
    }

   protected:
    void register_args() override {
        parser().positional(words, "COMMAND",
                            "A command and its words, as listed above");
        parser().flag(is_json, {"--json"}, "list: one JSON object per item");
        parser().option(limit_, {"--limit"},
                        "read: at most N rows of a table (0 = all)");
        parser().option(output, {"-o", "--output"},
                        "read: write to this file (default: stdout)");
        parser().option(text, {"--text"}, "save: the text of a note");
        parser().flag(is_table, {"--table"},
                      "save: the rows in PATH, a trace or a table file, and "
                      "not its bytes");
        parser().option(index_dir, {"--index-dir"},
                        "save --table: the folder for the index of the trace "
                        "(default: beside the trace)");
        parser().option(media_type, {"--media-type"},
                        "save: the type of the bytes in PATH, such as "
                        "image/png (default: from the extension)");
        parser().option(partition_, {"--partition"},
                        "save --table: the rows are this partition of the "
                        "table, from 0 on");
        parser().option(num_partitions_, {"--num-partitions"},
                        "save --table: how many partitions make the table");
    }

    dstd::Result<void> post_parse() override {
        if (words.empty())
            return make_error<"Give a command: {}">(ErrorCode::InvalidArgument,
                                                    COMMAND_NAMES);
        const auto* const found =
            std::find_if(std::begin(COMMANDS), std::end(COMMANDS),
                         [&](const Command& c) { return c.name == words[0]; });
        if (found == std::end(COMMANDS))
            return make_error<"Unknown command '{}': the commands are {}">(
                ErrorCode::InvalidArgument, words[0], COMMAND_NAMES);
        if (words.size() < found->min_words || words.size() > found->max_words)
            return make_error<"Wrong number of words. Use {}">(
                ErrorCode::InvalidArgument, found->usage);

        const struct {
            dstd::StringView option;
            bool is_given;
            dstd::StringView command;
        } owned[] = {
            {"--json", is_json, "list"},
            {"--limit", is_given(limit_), "read"},
            {"-o", is_given(output.str()), "read"},
            {"--text", is_given(text), "save"},
            {"--table", is_table, "save"},
            {"--media-type", is_given(media_type), "save"},
            {"--index-dir", is_given(index_dir.str()), "save"},
            {"--partition", is_given(partition_), "save"},
            {"--num-partitions", is_given(num_partitions_), "save"},
        };
        for (const auto& o : owned)
            if (o.is_given && o.command != command())
                return make_error<"{} is for {}, not for {}">(
                    ErrorCode::InvalidArgument, o.option, o.command, command());

        if (is_given(output.str()) && output.empty())
            return make_error<
                "-o is empty: give a file, or leave it out to "
                "write to stdout">(ErrorCode::InvalidArgument);
        DFTRACER_UTILS_TRY_VOID(parse_number("--limit", limit_, limit));
        return command() == "save" ? check_save() : dstd::Result<void>{};
    }

   private:
    dstd::StringView limit_;
    dstd::StringView partition_;
    dstd::StringView num_partitions_;

    dstd::Result<void> check_save() {
        const auto wrong = [](dstd::StringView why) -> dstd::Result<void> {
            return make_error<"{}">(ErrorCode::InvalidArgument, why);
        };
        const bool has_input = words.size() > 3;
        if (is_given(text) && (has_input || is_table))
            return wrong(
                "--text saves a note: leave out PATH and --table, or save the "
                "file under a name of its own");
        if (is_table && !has_input)
            return wrong(
                "--table needs a file with rows: save FILE NAME PATH "
                "--table");
        if (!has_input && !is_given(text))
            return wrong("Nothing to save: give --text or a file");
        if (is_given(media_type) && (is_table || !has_input))
            return wrong(
                "--media-type is for a file that is saved as it is: "
                "leave it out with --text and --table");
        if (is_given(media_type) && media_type.empty())
            return wrong(
                "--media-type is empty: give a type such as "
                "'image/png'");
        if (is_given(index_dir.str()) && !is_table)
            return wrong("--index-dir is for the rows of a trace: add --table");
        if (is_given(partition_) && !is_table)
            return wrong("--partition is for rows: add --table");
        if (is_given(num_partitions_) && !is_given(partition_))
            return wrong(
                "--num-partitions needs --partition, the number of "
                "the one to save");
        DFTRACER_UTILS_TRY_VOID(
            parse_number("--partition", partition_, partition));
        return parse_number("--num-partitions", num_partitions_,
                            num_partitions);
    }

    static dstd::Result<void> parse_number(dstd::StringView option,
                                           dstd::StringView given,
                                           dstd::Optional<std::uint64_t>& out) {
        if (!is_given(given)) return {};
        out = dstd::from_chars<std::uint64_t>(given);
        if (!out)
            return make_error<"Invalid number for {}: '{}'">(
                ErrorCode::InvalidArgument, option, given);
        return {};
    }
};

Runtime& use_runtime(const ArtifactArgs& cli) {
    RuntimeSettings settings;
    cli.runtime.apply(settings);
    return configure_default_runtime(settings);
}

/// Where a command writes: stdout, or a file that gets its name when it is
/// whole.
class Sink {
   public:
    static dstd::Result<Sink> open(dstd::PathView output,
                                   dstd::PathView artifact) {
        Sink out;
        if (output.empty()) return out;
        DFTRACER_UTILS_TRY(out.target_, dstd::fs::weakly_canonical(output));
        std::uint32_t mode = 0666;
        DFTRACER_UTILS_TRY(const bool is_there, dstd::fs::exists(out.target_));
        if (is_there) {
            DFTRACER_UTILS_TRY(const dstd::fs::FileStat old,
                               dstd::fs::stat(out.target_));
            if (old.kind != dstd::fs::FileKind::File)
                return make_error<
                    "-o {}: not a file. Leave out -o to write to "
                    "stdout">(ErrorCode::InvalidArgument, output);
            DFTRACER_UTILS_TRY(const dstd::fs::FileStat source,
                               dstd::fs::stat(artifact));
            if (old.dev == source.dev && old.ino == source.ino)
                return make_error<
                    "-o {} is the artifact itself: give another "
                    "file">(ErrorCode::InvalidArgument, output);
            mode = old.mode & 07777;
        }
        const dstd::PathView target = out.target_;
        DFTRACER_UTILS_TRY(
            out.staged_,
            artifact::detail::PrivateFile::make(
                target.parent() /
                    dstd::fmt<".{}.tmp-{}-{}">(target.filename(), ::getpid(),
                                               artifact::detail::new_id()),
                mode));
        return out;
    }

    /// False when nothing reads the other end of the pipe any more.
    dstd::Result<bool> write(dstd::ByteView bytes) {
        const coro::BlockingRegion blocking;
        const int fd =
            staged_ ? staged_->file().native_handle() : STDOUT_FILENO;
        while (!bytes.empty()) {
            const ::ssize_t n =
                ::write(fd, bytes.data(),
                        std::min(bytes.size(), dstd::File::MAX_IO_BYTES));
            if (n >= 0) {
                bytes = bytes.subspan(static_cast<std::size_t>(n));
            } else if (errno == EPIPE) {
                return false;
            } else if (errno != EINTR) {
                return dstd::internal::errno_error(
                    errno, staged_ ? target_.str() : "stdout");
            }
        }
        return true;
    }

    dstd::Result<void> finish() {
        if (!staged_) return {};
        DFTRACER_UTILS_TRY_VOID(artifact::detail::sync_file(staged_->file()));
        DFTRACER_UTILS_TRY_VOID(staged_->file().close());
        DFTRACER_UTILS_TRY_VOID(
            artifact::detail::rename_over(staged_->path(), target_));
        staged_->keep();
        return artifact::detail::sync_folder_of(target_);
    }

   private:
    Sink() = default;

    dstd::Path target_;
    dstd::Optional<artifact::detail::PrivateFile> staged_;
};

dstd::Result<int> print(dstd::StringView text) {
    DFTRACER_UTILS_TRY(Sink out, Sink::open({}, {}));
    DFTRACER_UTILS_TRY_VOID(out.write(text));
    return 0;
}

/// The type in the meta of a blob, empty when there is none.
dstd::String media_type_of(const Item& item) {
    if (item.kind != artifact::Kind::Blob) return {};
    json::Document document;
    auto meta = document.parse(item.meta);
    if (!meta) return {};
    auto type = meta->find("media_type");
    return dstd::String(type ? type->as_string().value_or("")
                             : dstd::StringView());
}

dstd::String created_text(const Item& item, dstd::StringView format) {
    dstd::String out;
    common::format_time(out, common::civil_time(item.created_us, 1000), format);
    return out;
}

dstd::String list_as_json(const artifact::File& file) {
    dstd::String out;
    for (const Item& item : file.items()) {
        const bool is_table = item.kind == Kind::Table;
        const dstd::String media_type = media_type_of(item);
        json::Writer writer(out);
        const auto number = [&](dstd::StringView key, bool is_there,
                                std::uint64_t value) {
            writer.key(key);
            is_there ? writer.value(value) : writer.null();
        };
        writer.begin_object();
        writer.member("name", item.name);
        writer.member("kind", item.kind_name);
        number("rows", is_table, item.rows);
        number("columns", is_table, item.columns);
        number("partitions", item.partition_count != 0, item.partition_count);
        number("num_partitions", item.num_partitions.has_value(),
               item.num_partitions.value_or(0));
        number("size", true, item.size);
        writer.member("created", created_text(item, "%Y-%m-%dT%H:%M:%SZ"));
        writer.key("media_type");
        media_type.empty() ? writer.null() : writer.value(media_type);
        writer.end_object();
        out += '\n';
    }
    return out;
}

/// `text` with its control characters escaped, for a text of the file that no
/// check held to printable ones.
dstd::String printable(dstd::StringView text) {
    dstd::String out;
    json::append_json_escaped(out, text);
    return out;
}

/// How many characters `text` has, which must be UTF-8.
std::size_t width_of(dstd::StringView text) {
    return static_cast<std::size_t>(std::count_if(
        text.begin(), text.end(),
        [](char c) { return (static_cast<unsigned char>(c) & 0xC0) != 0x80; }));
}

dstd::String list_as_text(const artifact::File& file) {
    if (file.items().empty()) return "no items\n";
    struct Column {
        dstd::StringView title;
        bool is_number;
        std::size_t width = 0;
    };
    Column columns[] = {{"name", false},      {"kind", false},
                        {"rows", true},       {"columns", true},
                        {"partitions", true}, {"size", true},
                        {"created", false},   {"media type", false}};
    dstd::Vector<dstd::String> cells;
    for (const Column& c : columns) cells.emplace_back(c.title);
    for (const Item& item : file.items()) {
        const bool is_table = item.kind == Kind::Table;
        cells.push_back(item.name);
        cells.push_back(printable(item.kind_name));
        cells.push_back(is_table ? dstd::int_text(item.rows) : "");
        cells.push_back(is_table ? dstd::int_text(item.columns) : "");
        cells.push_back(
            item.partition_count == 0 ? dstd::String()
            : item.num_partitions
                ? dstd::fmt<"{}/{}">(item.partition_count, *item.num_partitions)
                : dstd::int_text(item.partition_count));
        cells.push_back(common::human_bytes(static_cast<double>(item.size)));
        cells.push_back(created_text(item, "%Y-%m-%d %H:%M:%S"));
        cells.push_back(printable(media_type_of(item)));
    }
    constexpr std::size_t WIDE = std::size(columns);
    for (std::size_t i = 0; i < cells.size(); ++i)
        columns[i % WIDE].width =
            std::max(columns[i % WIDE].width, width_of(cells[i]));

    dstd::String out;
    for (std::size_t i = 0; i < cells.size(); ++i) {
        const Column& c = columns[i % WIDE];
        const std::size_t fill = c.width - width_of(cells[i]);
        if (c.is_number) out.append(fill, ' ');
        out += cells[i];
        if (i % WIDE + 1 < WIDE) {
            out.append(c.is_number ? 2 : fill + 2, ' ');
        } else {
            out.resize(out.find_last_not_of(' ') + 1);
            out += '\n';
        }
    }
    return out;
}

dstd::Result<int> run_list(const ArtifactArgs& cli) {
    DFTRACER_UTILS_TRY(const artifact::File file,
                       artifact::File::open(cli.file()));
    return print(cli.is_json ? list_as_json(file) : list_as_text(file));
}

coro::CoroTask<dstd::Result<void>> write_rows(const dataframe::LazyFrame* plan,
                                              bool has_columns, Sink* out) {
    constexpr std::int64_t ROWS_PER_WRITE = 1024;
    auto stream = plan->stream();
    dstd::String text;
    for (;;) {
        auto pulling = stream.next();
        auto frame = co_await std::move(pulling);
        if (!frame) co_return dstd::Result<void>{};
        if (!*frame) co_return (*frame).error();
        const dataframe::DataFrame& rows = **frame;
        const std::int64_t count = rows.num_rows();
        const dataframe::DataFrame no_columns;
        for (std::int64_t at = 0; at < count; at += ROWS_PER_WRITE) {
            text.clear();
            cli::append_rows_json(text, has_columns ? rows : no_columns, at,
                                  std::min(at + ROWS_PER_WRITE, count));
            const auto written = out->write(dstd::StringView(text));
            if (!written.has_value()) co_return written.error();
            if (!*written) co_return dstd::Result<void>{};
        }
    }
}

dstd::Result<void> read_table(const ArtifactArgs& cli,
                              const artifact::File& file) {
    DFTRACER_UTILS_TRY(dataframe::LazyFrame plan, file.table(cli.name()));
    // A frame counts its rows by its columns.
    const bool has_columns = !plan.output_schema().fields.empty();
    if (!has_columns)
        plan = plan.with_column("row", dataframe::expr_lit(std::int64_t{0}));
    if (cli.limit.value_or(0) != 0)
        plan = plan.head(static_cast<std::int64_t>(
            std::min<std::uint64_t>(*cli.limit, INT64_MAX)));
    if (cli.memory.memory_budget != 0)
        plan = plan.memory_budget(cli.memory.memory_budget);
    DFTRACER_UTILS_TRY(Sink out, Sink::open(cli.output, cli.file()));
    DFTRACER_UTILS_TRY_VOID(use_runtime(cli).block_on(coro::named(
        "DFTracer Artifact", write_rows(&plan, has_columns, &out))));
    return out.finish();
}

dstd::Result<void> read_bytes(const ArtifactArgs& cli,
                              const artifact::File& file, const Item& item) {
    if (cli.limit)
        return make_error<
            "--limit counts the rows of a table, and '{}' is a "
            "{}">(ErrorCode::InvalidArgument, item.name, item.kind_name);
    if (item.kind != Kind::Note && cli.output.empty() &&
        ::isatty(STDOUT_FILENO) != 0)
        return make_error<
            "'{}' is a {}, and its bytes are not for a terminal: "
            "write them to a file with -o">(ErrorCode::InvalidArgument,
                                            item.name, item.kind_name);
    DFTRACER_UTILS_TRY(const dstd::Vector<std::uint8_t> bytes,
                       file.bytes(item.name));
    DFTRACER_UTILS_TRY(Sink out, Sink::open(cli.output, cli.file()));
    DFTRACER_UTILS_TRY_VOID(out.write(bytes));
    return out.finish();
}

dstd::Result<int> run_read(const ArtifactArgs& cli) {
    DFTRACER_UTILS_TRY(const artifact::File file,
                       artifact::File::open(cli.file()));
    const auto items = file.items();
    const auto item =
        std::find_if(items.begin(), items.end(),
                     [&](const Item& i) { return i.name == cli.name(); });
    if (item == items.end())
        return make_error<"the file has no item '{}'">(ErrorCode::NotFound,
                                                       cli.name());
    DFTRACER_UTILS_TRY_VOID(item->kind == Kind::Table
                                ? read_table(cli, file)
                                : read_bytes(cli, file, *item));
    return 0;
}

dstd::StringView media_type_for(dstd::PathView path) {
    constexpr struct {
        dstd::StringView extension;
        dstd::StringView type;
    } KNOWN[] = {
        {".png", "image/png"},         {".jpg", "image/jpeg"},
        {".jpeg", "image/jpeg"},       {".svg", "image/svg+xml"},
        {".pdf", "application/pdf"},   {".html", "text/html"},
        {".json", "application/json"}, {".csv", "text/csv"},
        {".txt", "text/plain"},        {".gz", "application/gzip"},
    };
    for (const auto& k : KNOWN)
        if (dstd::ascii_iequals(path.extension(), k.extension)) return k.type;
    return "application/octet-stream";
}

dstd::Result<void> add_file(const ArtifactArgs& cli, artifact::Writer& writer) {
    const dstd::PathView path = cli.input();
    DFTRACER_UTILS_TRY(const dstd::fs::FileStat stat, dstd::fs::stat(path));
    if (stat.kind != dstd::fs::FileKind::File)
        return make_error<"{}: not a file">(ErrorCode::InvalidArgument, path);
    const std::uint64_t budget =
        memory::resolve_spill_budget(cli.memory.memory_budget);
    // The bytes and their compressed form are in memory at the same time.
    if (stat.size > budget / 2)
        return make_error<
            "{}: a file of {} needs twice its size of memory, "
            "more than the {} of --memory-budget: give more, or "
            "save the rows of a trace with --table">(
            ErrorCode::MemoryBudgetExceeded, path,
            common::human_bytes(static_cast<double>(stat.size)),
            common::human_bytes(static_cast<double>(budget)));
    DFTRACER_UTILS_TRY(const dstd::File file, dstd::File::open(path, {}));
    dstd::Vector<std::uint8_t> bytes(static_cast<std::size_t>(stat.size));
    DFTRACER_UTILS_TRY_VOID(file.read_exact_at(0, bytes));
    return writer.add_blob(
        cli.name(), bytes,
        is_given(cli.media_type) ? cli.media_type : media_type_for(path));
}

/// `plan` with every column declared, as the artifact needs it. The index of a
/// trace lists them.
dstd::Result<dataframe::LazyFrame> with_columns(Runtime& runtime,
                                                dataframe::LazyFrame plan) {
    if (!plan.has_undeclared_columns()) return plan;
    DFTRACER_UTILS_TRY(auto names,
                       dataframe::detail::plan_source(plan)->held_names());
    if (names) return plan.select(std::move(*names));
    // The scan says why there is no index.
    DFTRACER_UTILS_TRY_VOID(runtime.block_on(plan.head(1).collect()));
    return plan;
}

dstd::Result<void> add_rows(const ArtifactArgs& cli, artifact::Writer& writer) {
    DFTRACER_UTILS_TRY_VOID(plugins::host::ensure_global_plugins());
    Runtime& runtime = use_runtime(cli);
    dataframe::LazyFrame plan =
        dataframe::LazyFrame::scan_file(cli.input(), cli.index_dir);
    DFTRACER_UTILS_TRY_VOID(plan.status());
    if (cli.memory.memory_budget != 0)
        plan = plan.memory_budget(cli.memory.memory_budget);
    DFTRACER_UTILS_TRY(plan, with_columns(runtime, std::move(plan)));
    return writer.add_table(
        cli.name(), plan,
        {.partition = cli.partition, .num_partitions = cli.num_partitions});
}

dstd::Result<int> run_save(const ArtifactArgs& cli) {
    DFTRACER_UTILS_TRY(artifact::Writer writer,
                       artifact::Writer::open(cli.file()));
    DFTRACER_UTILS_TRY_VOID(is_given(cli.text)
                                ? writer.add_note(cli.name(), cli.text)
                            : cli.is_table ? add_rows(cli, writer)
                                           : add_file(cli, writer));
    DFTRACER_UTILS_TRY_VOID(writer.commit());
    return 0;
}

dstd::Result<int> run_remove(const ArtifactArgs& cli) {
    DFTRACER_UTILS_TRY(artifact::Writer writer,
                       artifact::Writer::open(cli.file()));
    DFTRACER_UTILS_TRY_VOID(writer.remove(cli.name()));
    DFTRACER_UTILS_TRY_VOID(writer.commit());
    return 0;
}

/// One line per item, with its problems under it, and 1 when there are any.
dstd::Result<int> run_verify(const ArtifactArgs& cli) {
    use_runtime(cli);
    DFTRACER_UTILS_TRY(const artifact::Report report,
                       artifact::verify(cli.file()));
    dstd::String out;
    const auto print_problems = [&](dstd::StringView item) {
        for (const artifact::Problem& p : report.problems)
            if (p.item == item)
                dstd::fmt_append<"  {}\n">(out, printable(p.text));
    };
    print_problems("");
    for (const dstd::String& item : report.items) {
        const bool is_bad = std::any_of(
            report.problems.begin(), report.problems.end(),
            [&](const artifact::Problem& p) { return p.item == item; });
        dstd::fmt_append<"{}: {}\n">(out, printable(item),
                                     is_bad ? "damaged" : "ok");
        print_problems(item);
    }
    dstd::fmt_append<"{}: {}, {} items checked\n">(
        out, cli.file(), report.is_ok() ? "ok" : "damaged",
        report.items.size());
    DFTRACER_UTILS_TRY_VOID(print(out));
    return report.is_ok() ? 0 : 1;
}

dstd::Result<int> run_command(const ArtifactArgs& cli) {
    if (cli.command() == "list") return run_list(cli);
    if (cli.command() == "read") return run_read(cli);
    if (cli.command() == "save") return run_save(cli);
    if (cli.command() == "remove") return run_remove(cli);
    if (cli.command() == "verify") return run_verify(cli);
    use_runtime(cli);
    DFTRACER_UTILS_TRY_VOID(artifact::compact(cli.file()));
    return 0;
}

dstd::String description() {
    dstd::String out =
        "Look at and change a .dfa artifact file, which holds named tables, "
        "notes and blobs.\n\nCommands:";
    for (const Command& c : COMMANDS) dstd::fmt_append<"\n  {}">(out, c.usage);
    return out;
}

}  // namespace

int main(int argc, char** argv) {
    // A closed pipe is the end of the output and no crash.
    std::signal(SIGPIPE, SIG_IGN);
    return cli::cli_main<ArtifactArgs>(
        argc, argv, "dftracer_artifact", description(),
        [](const ArtifactArgs& cli) {
            return cli::exit_code_of(run_command(cli));
        });
}
