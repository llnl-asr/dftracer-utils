// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/rows.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {

// What a concat can tell about some rows of a column. It reads the items under
// a null row like any others and takes them as nulls only when the types do
// not meet, so the items of valid and of null rows are kept apart.
struct Shape {
    struct Rows {
        bool any = false;
        dstd::Vector<Shape> kids;  // empty while no row has an item
    };
    Rows valid;
    Rows null;
};

struct Extent {
    std::int64_t begin = 0;
    std::int64_t end = 0;
};

constexpr std::int64_t WORD_ROWS = 64;

// The rows `[at, at + 64)` with a value in the own bitmap of `c`, one bit for
// each. `at` is a multiple of 64.
std::uint64_t valid_word(const dftu_series& c, std::int64_t at) {
    if (!c.validity.block()) return ~std::uint64_t{0};
    const std::uint8_t* bytes = c.validity.data() + at / 8;
    const std::int64_t n = std::min<std::int64_t>(8, (c.length - at + 7) / 8);
    std::uint64_t word = 0;
    for (std::int64_t k = 0; k < n; ++k)
        word |= std::uint64_t{bytes[k]} << (8 * k);
    return word;
}

// The rows of the children that `rows` of the flat nested column `c` hold.
Extent items_of(const dftu_series& c, Extent rows) {
    if (c.type == TypeId::Struct) return rows;
    if (c.type == TypeId::FixedSizeList)
        return {rows.begin * c.fixed_size(), rows.end * c.fixed_size()};
    const auto at = [&](std::int64_t i) {
        return c.wide_offsets()
                   ? reinterpret_cast<const std::int64_t*>(c.offsets.data())[i]
                   : reinterpret_cast<const std::int32_t*>(c.offsets.data())[i];
    };
    return {at(rows.begin), at(rows.end)};
}

// The rows `[at, at + 64)` of the flat nested column `c` with an item.
std::uint64_t filled_word(const dftu_series& c, std::int64_t at) {
    if (c.type == TypeId::Struct) return ~std::uint64_t{0};
    if (c.type == TypeId::FixedSizeList)
        return c.fixed_size() > 0 ? ~std::uint64_t{0} : 0;
    const std::int64_t n = std::min(WORD_ROWS, c.length - at);
    const auto differ = [&](const auto* ends) {
        std::uint64_t word = 0;
        for (std::int64_t k = at; k < at + n; ++k)
            word |= std::uint64_t{ends[k + 1] != ends[k]} << (k - at);
        return word;
    };
    return c.wide_offsets()
               ? differ(reinterpret_cast<const std::int64_t*>(c.offsets.data()))
               : differ(
                     reinterpret_cast<const std::int32_t*>(c.offsets.data()));
}

// Calls `visit` with each row of `rows` that has its bit in `word_at`, until
// it returns true. Whether it did.
template <class WordAt, class Visit>
bool find_row(Extent rows, const WordAt& word_at, const Visit& visit) {
    for (std::int64_t at = rows.begin / WORD_ROWS * WORD_ROWS; at < rows.end;
         at += WORD_ROWS) {
        std::uint64_t word = word_at(at);
        if (at < rows.begin) word &= ~std::uint64_t{0} << (rows.begin - at);
        if (rows.end - at < WORD_ROWS)
            word &= ~(~std::uint64_t{0} << (rows.end - at));
        for (; word != 0; word &= word - 1)
            if (visit(at + dstd::bits::ctz_u64(word))) return true;
    }
    return false;
}

constexpr auto FIRST = [](std::int64_t) { return true; };

// Whether the rows of the nested column `c` name rows of its child.
bool is_layer(const dftu_series& c) {
    return c.encoding == Encoding::Selection ||
           c.encoding == Encoding::Dictionary;
}

// Whether no other row of `c` can change `shape`.
bool is_final(const dftu_series& c, const Shape& shape) {
    if (!is_nested(c.type))
        return shape.valid.any ||
               (shape.null.any && is_leaf(c) && c.null_count == c.length);
    if (is_layer(c)) return shape.null.any && is_final(*c.child(), shape);
    if (c.encoding != Encoding::Flat) return false;
    const auto is_side_final = [&](const Shape::Rows& side) {
        if (!side.any || side.kids.size() < c.nested.size()) return false;
        for (std::size_t i = 0; i < side.kids.size(); ++i)
            if (!is_final(*c.nested[i].series, side.kids[i])) return false;
        return true;
    };
    return (c.null_count == c.length || is_side_final(shape.valid)) &&
           (c.null_count == 0 || is_side_final(shape.null));
}

// The rows that the scanned rows of the layer `c` name in its child, to scan
// each of those there and not once for each row that names it.
struct Used {
    const dftu_series* c;
    Shape* into;
    Scratch<std::uint64_t> words;
    std::int64_t marked = 0;
};

struct Layers {
    dstd::Deque<Used> used;  // a push moves no entry
    // An error says that the shapes lack rows.
    dstd::Result<void> made;
};

constexpr std::int64_t BLOCK_ROWS = 4096;

// Adds `rows` of `c` to `into`, but leaves rows of a layer in `layers`.
void scan(const dftu_series& c, Extent rows, Shape& into, Layers& layers);

// Scans the rows it is given of one column, those side by side in one scan.
class RunScan {
   public:
    RunScan(const dftu_series& c, Shape& into, Layers& layers)
        : c_(c), into_(into), layers_(layers) {}

    // Whether no further row can change the shape.
    bool add(Extent rows) {
        bool is_done = false;
        if (rows.begin != run_.end || run_.end - run_.begin >= BLOCK_ROWS) {
            finish();
            is_done = is_final(c_, into_);
            run_.begin = rows.begin;
        }
        run_.end = rows.end;
        return is_done;
    }
    void finish() { scan(c_, run_, into_, layers_); }

   private:
    const dftu_series& c_;
    Shape& into_;
    Layers& layers_;
    Extent run_;
};

void scan_used(const Used& used, Layers& layers) {
    const dftu_series& base = *used.c->child();
    RunScan runs(base, *used.into, layers);
    find_row(
        {0, base.length},
        [&](std::int64_t at) {
            return used.words[static_cast<std::size_t>(at / WORD_ROWS)];
        },
        [&](std::int64_t i) { return runs.add({i, i + 1}); });
    runs.finish();
}

void scan_layer(const dftu_series& c, Extent rows, Shape& into,
                Layers& layers) {
    const dftu_series& base = *c.child();
    auto at_layer = std::find_if(
        layers.used.rbegin(), layers.used.rend(),
        [&](const Used& u) { return u.c == &c && u.into == &into; });
    if (at_layer == layers.used.rend()) {
        auto words = Scratch<std::uint64_t>::try_make(
            static_cast<std::size_t>(
                dstd::bits::div_ceil(base.length, WORD_ROWS)),
            0);
        if (!words) {
            layers.made = words.error();
            return;
        }
        layers.used.push_back({&c, &into, std::move(*words)});
        at_layer = layers.used.rbegin();
    }
    Used& used = *at_layer;

    const BaseRows base_row(c);
    bool is_base_final = is_final(base, into);
    std::int64_t i = rows.begin;
    for (; i < rows.end && !is_base_final; ++i) {
        const std::int64_t at = base_row(i);
        if (at < 0)
            into.null.any = true;
        else
            used.words[static_cast<std::size_t>(at / WORD_ROWS)] |=
                std::uint64_t{1} << (at % WORD_ROWS);
        // The first block most often settles all but whether a null comes.
        if (++used.marked == BLOCK_ROWS) {
            scan_used(used, layers);
            is_base_final = is_final(base, into);
        }
    }
    for (; i < rows.end && !into.null.any; ++i) into.null.any = base_row(i) < 0;
}

// The rows of the flat nested column `c` that `word_at` gives, as `side`.
template <class WordAt>
void scan_side(const dftu_series& c, Extent rows, const WordAt& word_at,
               Shape::Rows& side, Layers& layers) {
    side.any = side.any || find_row(rows, word_at, FIRST);
    const auto filled = [&](std::int64_t at) {
        const std::uint64_t word = word_at(at);
        return word == 0 ? word : word & filled_word(c, at);
    };
    if (!find_row(rows, filled, FIRST)) return;
    side.kids.resize(c.nested.size());
    for (std::size_t k = 0; k < c.nested.size(); ++k) {
        const dftu_series& kid = *c.nested[k].series;
        Shape& shape = side.kids[k];
        if (c.type == TypeId::Struct && !is_nested(kid.type) && is_leaf(kid)) {
            const auto held = [&](std::int64_t at) {
                return word_at(at) & valid_word(kid, at);
            };
            shape.null.any = true;
            shape.valid.any = shape.valid.any || find_row(rows, held, FIRST);
            continue;
        }
        RunScan runs(kid, shape, layers);
        find_row(rows, filled, [&](std::int64_t i) {
            return runs.add(items_of(c, {i, i + 1}));
        });
        runs.finish();
    }
}

void scan(const dftu_series& c, Extent rows, Shape& into, Layers& layers) {
    if (!layers.made || rows.begin >= rows.end || is_final(c, into)) return;
    const auto valid = [&](std::int64_t at) { return valid_word(c, at); };
    const auto null = [&](std::int64_t at) { return ~valid_word(c, at); };
    if (!is_nested(c.type)) {
        into.null.any = true;
        if (is_leaf(c))
            into.valid.any =
                c.null_count < c.length && find_row(rows, valid, FIRST);
        else
            for (std::int64_t i = rows.begin; i < rows.end && !into.valid.any;
                 ++i)
                into.valid.any = !dftu_series_is_null(&c, i);
    } else if (c.is_chunked()) {
        const auto* starts =
            reinterpret_cast<const std::int64_t*>(c.data.data());
        for (std::size_t k = 0; k < c.nested.size(); ++k)
            scan(*c.nested[k].series,
                 {std::max(rows.begin, starts[k]) - starts[k],
                  std::min(rows.end, starts[k + 1]) - starts[k]},
                 into, layers);
    } else if (is_layer(c)) {
        scan_layer(c, rows, into, layers);
    } else if (c.encoding == Encoding::Constant) {
        if (find_row(rows, null, FIRST)) into.null.any = true;
        if (find_row(rows, valid, FIRST))
            scan(constant_row(c), {0, 1}, into, layers);
    } else if (c.null_count == 0) {
        const Extent items = items_of(c, rows);
        into.valid.any = true;
        if (items.begin == items.end) return;
        into.valid.kids.resize(c.nested.size());
        for (std::size_t k = 0; k < c.nested.size(); ++k)
            scan(*c.nested[k].series, items, into.valid.kids[k], layers);
    } else {
        scan_side(c, rows, valid, into.valid, layers);
        scan_side(c, rows, null, into.null, layers);
    }
}

// Adds every row of `c` to `into`.
dstd::Result<void> scan_all(const dftu_series& c, Shape& into) {
    Layers layers;
    scan(c, {0, c.length}, into, layers);
    while (layers.made && !layers.used.empty()) {
        const Used used = std::move(layers.used.back());
        layers.used.pop_back();
        scan_used(used, layers);
    }
    return std::move(layers.made);
}

// The rows it takes to hold `shape` in a column of the type of `like`, the
// valid ones first.
struct Height {
    std::int64_t valid = 0;
    std::int64_t null = 0;
    std::int64_t rows() const { return valid + null; }
};

Height height_of(const dftu_series& like, const Shape& shape) {
    // The items of a leaf say nothing, so one row does.
    if (!is_nested(like.type))
        return {shape.valid.any ? 1 : 0,
                shape.null.any && !shape.valid.any ? 1 : 0};
    const dftu_series& c = flat_base(like);
    const std::int64_t width = c.type == TypeId::Struct ? 1 : c.fixed_size();
    const auto side = [&](const Shape::Rows& rows) {
        std::int64_t out = rows.any ? 1 : 0;
        for (std::size_t k = 0; width > 0 && k < rows.kids.size(); ++k)
            out = std::max(
                out, dstd::bits::div_ceil(
                         height_of(*c.nested[k].series, rows.kids[k]).rows(),
                         width));
        return out;
    };
    return {side(shape.valid), side(shape.null)};
}

// `rows` rows of a stand-in that have the shape `shape`, no fewer than its
// height.
struct Segment {
    const Shape* shape;
    std::int64_t rows;
};

// A column of the type of `like` with the shape of each segment and no value
// of `like`: zeros, empty text and lists of as few items as the shape needs.
dstd::Result<Series> stand_in(const dftu_series& like,
                              dstd::Span<const Segment> segments) {
    static const Shape NO_ITEMS;
    const dftu_series& c = flat_base(like);
    std::int64_t total = 0;
    for (const Segment& s : segments) total += s.rows;
    DFTRACER_UTILS_TRY(
        Series out, try_null_column_like(Series{dftu_series_share(&c)}, total));
    if (!out.valid() || total == 0) return out;
    dftu_series& h = *out.handle();
    dstd::Vector<dstd::Vector<Segment>> kids(h.nested.size());
    std::int64_t row = 0;
    std::int64_t item = 0;
    const auto add_rows = [&](const Shape::Rows& side, std::int64_t rows,
                              bool valid) {
        if (rows == 0) return;
        std::int64_t items = rows;
        if (c.type == TypeId::FixedSizeList)
            items *= c.fixed_size();
        else if (c.type != TypeId::Struct)
            items = side.kids.empty()
                        ? 0
                        : height_of(*c.nested[0].series, side.kids[0]).rows();
        for (std::size_t k = 0; k < kids.size(); ++k)
            kids[k].push_back(
                {side.kids.empty() ? &NO_ITEMS : &side.kids[k], items});
        item += items;
        if (valid) h.null_count -= rows;
        for (const std::int64_t end = row + rows; row < end; ++row) {
            if (valid)
                writable(h.validity)[row >> 3] |=
                    static_cast<std::uint8_t>(1u << (row & 7));
            // The first of the rows holds the items of a list.
            if (c.type == TypeId::LargeList)
                reinterpret_cast<std::int64_t*>(writable(h.offsets))[row + 1] =
                    item;
            else if (c.type == TypeId::List || c.type == TypeId::Map)
                reinterpret_cast<std::int32_t*>(writable(h.offsets))[row + 1] =
                    static_cast<std::int32_t>(item);
        }
    };
    for (const Segment& s : segments) {
        const std::int64_t nulls =
            s.shape->valid.any ? height_of(c, *s.shape).null : s.rows;
        add_rows(s.shape->valid, s.rows - nulls, true);
        add_rows(s.shape->null, nulls, false);
    }
    for (std::size_t k = 0; k < kids.size(); ++k) {
        DFTRACER_UTILS_TRY(Series kid, stand_in(*c.nested[k].series, kids[k]));
        if (!kid.valid()) return Series{};
        h.nested[k].series = adopt_series(kid.release());
    }
    if (h.null_count == 0) h.validity = {};
    return out;
}

// Stand-ins for the columns of `like`, each named after its column.
dstd::Result<DataFrame> stand_ins(dstd::StringView who, const DataFrame& like,
                                  dstd::Span<const Shape> shapes) {
    DFTRACER_UTILS_TRY(DataFrame out, try_slice(who, like, 0, 0));
    std::int64_t rows = 1;
    for (std::size_t i = 0; i < shapes.size(); ++i)
        rows = std::max(rows,
                        height_of(*like.columns[i].handle(), shapes[i]).rows());
    for (std::size_t i = 0; i < shapes.size(); ++i) {
        const Segment all{&shapes[i], rows};
        DFTRACER_UTILS_TRY(
            const Series column,
            named(who, stand_in(*like.columns[i].handle(), {&all, 1})));
        out.columns[i] = column.rename(out.names[i]);
    }
    return out;
}

// The shape of a value at each level of the type of `like`.
Shape full_shape(const dftu_series& like) {
    Shape out;
    out.valid.any = true;
    if (is_nested(like.type))
        for (const dftu_nested& kid : flat_base(like).nested)
            out.valid.kids.push_back(full_shape(*kid.series));
    return out;
}

// `rows` null rows of the type of `like`, over a column of no rows.
dstd::Result<Series> null_rows(const dftu_series& like, std::int64_t rows) {
    DFTRACER_UTILS_TRY(
        const Series none,
        try_null_column_like(Series{dftu_series_share(&like)}, 0));
    DFTRACER_UTILS_TRY(
        BufferView at,
        try_make_buffer(static_cast<std::size_t>(rows) * sizeof(std::int64_t)));
    std::memset(writable(at), 0xFF, at.size());
    DFTRACER_UTILS_TRY(
        auto out, try_select_rows({&none, 1}, flat_over(TypeId::Int64,
                                                        std::move(at), rows)));
    return std::move(out[0]);
}

// Sets the top bit of the 64-bit integers of the flat column `c`, which a
// concat of Int64 and UInt64 reads: -1, or the greatest UInt64.
void set_top_bits(dftu_series& c) {
    if (c.length > 0)
        std::memset(writable(c.data), 0xFF,
                    static_cast<std::size_t>(c.length) * sizeof(std::int64_t));
}

// Types of which a concat reads the top bit of a value.
bool is_int64(TypeId t) { return t == TypeId::Int64 || t == TypeId::Uint64; }

bool is_list(TypeId t) {
    return t == TypeId::List || t == TypeId::LargeList ||
           t == TypeId::FixedSizeList;
}

// Whether a list at some level of `type` has 64-bit integers for items.
bool has_int_items(const DataType& type) {
    return std::ranges::any_of(type.fields, [&](const Field& f) {
        return (is_list(type.id) && is_int64(f.type.id)) ||
               has_int_items(f.type);
    });
}

// Sets the top bits of the integer items of the lists in `to`, a stand-in for
// `from`, where an item of `from` has it; all of them with no `from`.
dstd::Result<void> set_item_bits(dftu_series& to, const Series* from) {
    if (!has_int_items(Series{dftu_series_share(&to)}.data_type())) return {};
    if (from && from->handle()->is_chunked()) {
        for (const dftu_nested& chunk : from->handle()->nested) {
            const Series part{dftu_series_share(chunk.series.get())};
            DFTRACER_UTILS_TRY_VOID(set_item_bits(to, &part));
        }
        return {};
    }
    const TypeId type = to.type;
    Series rows;
    if (from) {
        DFTRACER_UTILS_TRY(rows, used_rows(*from));
    }
    for (std::size_t k = 0; k < to.nested.size(); ++k) {
        dftu_series& into = *to.nested[k].series;
        Series items;
        if (from && (type == TypeId::Struct || type == TypeId::FixedSizeList)) {
            items = rows.child(static_cast<std::int64_t>(k));
        } else if (from) {
            DFTRACER_UTILS_TRY(items, shown_items(rows));
        }
        if (from && type == TypeId::FixedSizeList) {
            DFTRACER_UTILS_TRY(
                items,
                try_head(items, rows.length() * rows.handle()->fixed_size()));
        }
        if (!is_list(type) || !is_int64(into.type))
            DFTRACER_UTILS_TRY_VOID(
                set_item_bits(into, from ? &items : nullptr));
        else if (!from || int_top_bit(items))
            set_top_bits(into);
    }
    return {};
}

// How many facts `shape` holds, which only grows as rows are added.
std::size_t fact_count(const Shape& shape) {
    std::size_t out = 0;
    for (const Shape::Rows* side : {&shape.valid, &shape.null}) {
        out += side->any ? 1 : 0;
        for (const Shape& kid : side->kids) out += 1 + fact_count(kid);
    }
    return out;
}

}  // namespace

struct StreamTypes::Column {
    Shape shape;
    std::size_t facts = 0;
    // Of the column, or of each of its fields when they stand as columns.
    dstd::Vector<bool> has_top_bit;
    bool is_fixed = false;
    bool is_spread = false;

    // The column `k` that `has_top_bit[k]` is about.
    TypeId type_at(const Series& c, std::size_t k) const {
        return is_spread ? flat_base(*c.handle()).nested[k].series->type
                         : c.type();
    }
    dstd::Result<bool> add(const Series& c);
};

dstd::Result<bool> StreamTypes::Column::add(const Series& c) {
    if (is_fixed) {
        if (c.length() == 0) return false;
        return !std::exchange(shape.null.any, true);
    }
    DFTRACER_UTILS_TRY_VOID(scan_all(*c.handle(), shape));
    const std::size_t now = fact_count(shape);
    bool is_new = std::exchange(facts, now) != now;
    for (std::size_t k = 0; k < has_top_bit.size(); ++k)
        if (!has_top_bit[k] && is_int64(type_at(c, k)) &&
            int_top_bit(is_spread ? field_rows(*c.handle(), k) : c.share()))
            has_top_bit[k] = is_new = true;
    return is_new;
}

StreamTypes::StreamTypes() = default;
StreamTypes::~StreamTypes() = default;

void StreamTypes::reset(dstd::Span<const Series> columns,
                        dstd::Span<const std::uint8_t> is_fixed,
                        std::size_t spread) {
    columns_.clear();
    columns_.resize(columns.size());
    for (std::size_t i = 0; i < columns.size(); ++i) {
        Column& column = columns_[i];
        column.is_fixed = is_fixed[i] != 0;
        column.is_spread = i == spread;
        column.has_top_bit.resize(
            column.is_spread
                ? static_cast<std::size_t>(columns[i].num_children())
                : 1);
    }
}

dstd::Result<bool> StreamTypes::add(dstd::Span<const Series> columns) {
    bool is_new = false;
    for (std::size_t i = 0; i < columns.size(); ++i) {
        DFTRACER_UTILS_TRY(const bool is_told, columns_[i].add(columns[i]));
        is_new = is_told || is_new;
    }
    return is_new;
}

dstd::Result<dstd::Vector<Series>> StreamTypes::rows(
    dstd::Span<const Series> like) const {
    std::int64_t rows = 0;
    for (std::size_t i = 0; i < like.size(); ++i)
        rows = std::max(rows,
                        height_of(*like[i].handle(), columns_[i].shape).rows());
    dstd::Vector<Series> out;
    for (std::size_t i = 0; i < like.size(); ++i) {
        const Column& column = columns_[i];
        if (column.is_fixed) {
            DFTRACER_UTILS_TRY(Series nulls,
                               null_rows(*like[i].handle(), rows));
            out.push_back(std::move(nulls));
            continue;
        }
        const Segment all{&column.shape, rows};
        DFTRACER_UTILS_TRY(Series rows_of,
                           stand_in(*like[i].handle(), {&all, 1}));
        out.push_back(std::move(rows_of));
        for (std::size_t k = 0; k < column.has_top_bit.size(); ++k) {
            if (!column.has_top_bit[k]) continue;
            dftu_series& made = *out[i].handle();
            set_top_bits(column.is_spread ? *made.nested[k].series : made);
        }
    }
    return out;
}

dstd::Result<DataFrame> no_rows_of(const DataFrame& b) {
    DFTRACER_UTILS_TRY(DataFrame out, try_slice({}, b, 0, 0));
    for (std::size_t i = 0; i < out.columns.size(); ++i) {
        DFTRACER_UTILS_TRY(const Series none,
                           try_null_column_like(b.columns[i], 0));
        out.columns[i] = none.rename(out.names[i]);
    }
    return out;
}

dstd::Result<DataFrame> full_rows(const DataFrame& like) {
    dstd::Vector<Shape> shapes;
    for (const Series& c : like.columns)
        shapes.push_back(full_shape(*c.handle()));
    DFTRACER_UTILS_TRY(DataFrame out, stand_ins("full_rows", like, shapes));
    for (Series& c : out.columns) {
        if (is_int64(c.type())) set_top_bits(*c.handle());
        DFTRACER_UTILS_TRY_VOID(set_item_bits(*c.handle(), nullptr));
    }
    return out;
}

dstd::Result<DataFrame> type_rows(const DataFrame& b) {
    constexpr std::int64_t GRAIN_ROWS = 1 << 17;
    const std::int64_t rows = b.num_rows();
    dstd::Vector<Shape> shapes(b.columns.size());
    dstd::Vector<char> has_top_bit(b.columns.size());
    TaskRefusals refusals;
    parallel_for(static_cast<std::int64_t>(b.columns.size()),
                 GRAIN_ROWS / std::max<std::int64_t>(rows, 1) + 1,
                 [&](std::int64_t begin, std::int64_t end) {
                     for (auto i = static_cast<std::size_t>(begin);
                          i < static_cast<std::size_t>(end); ++i) {
                         const Series& c = b.columns[i];
                         refusals.run([&] {
                             refusals.granted(scan_all(*c.handle(), shapes[i]));
                             has_top_bit[i] =
                                 is_int64(c.type()) && int_top_bit(c);
                         });
                     }
                 });
    DFTRACER_UTILS_TRY_VOID(named("type_rows", refusals.result()));
    DFTRACER_UTILS_TRY(DataFrame out, stand_ins("type_rows", b, shapes));
    if (rows == 0) return try_slice("type_rows", out, 0, 0);
    for (std::size_t i = 0; i < has_top_bit.size(); ++i) {
        if (has_top_bit[i]) set_top_bits(*out.columns[i].handle());
        DFTRACER_UTILS_TRY_VOID(
            named("type_rows",
                  set_item_bits(*out.columns[i].handle(), &b.columns[i])));
    }
    return out;
}

}  // namespace dftracer::utils::dataframe
