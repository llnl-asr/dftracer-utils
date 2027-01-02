// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/null_row.h>
#include <dftracer/utils/dataframe/internal/step_loop.h>
#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/kernels/cast.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/ops/ops_common.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

// The bytes one row of some columns takes once gathered. A text column whose
// values are of about one length counts the longest for each row. Other text
// and nested columns are read row by row.
class RowWidths {
   public:
    void add(const Series& c) {
        if (const auto width = byte_width(c.data_type())) {
            fixed_ += *width;
        } else if (is_bytes_type(c.type())) {
            add_text(ColumnReader(c));
        } else if (is_nested(c.type()) && c.encoding() == Encoding::Flat) {
            nested_.push_back(c.share());
        } else if (c.length() > 0) {
            fixed_ += spill::columns_bytes(dstd::Span<const Series>(&c, 1)) /
                      static_cast<std::uint64_t>(c.length());
        }
    }
    std::uint64_t at(std::int64_t i) const {
        std::uint64_t n = fixed_;
        for (const ColumnReader& c : text_)
            if (!c.is_null(i)) n += c.get_bytes(i).size();
        for (const Series& c : nested_) n += spill::range_gather_bytes(c, i, 1);
        return n;
    }

   private:
    void add_text(ColumnReader c) {
        constexpr std::uint64_t SHORT = 64;
        constexpr std::uint64_t SKEW = 4;
        std::uint64_t longest = 0;
        std::uint64_t total = 0;
        for (std::int64_t i = 0; i < c.size(); ++i) {
            if (c.is_null(i)) continue;
            const std::uint64_t n = c.get_bytes(i).size();
            longest = std::max(longest, n);
            total += n;
        }
        fixed_ += sizeof(std::int64_t);
        const auto rows = static_cast<std::uint64_t>(c.size());
        if (longest <= SHORT || longest * rows <= SKEW * total)
            fixed_ += longest;
        else
            text_.push_back(std::move(c));
    }

    std::uint64_t fixed_ = 0;
    dstd::Vector<ColumnReader> text_;
    dstd::Vector<Series> nested_;
};

// One sorted morsel of the right side, or a compact copy of active rows of an
// interval join, in memory or read back from disk. The views read the columns
// of `cols`.
struct Seg {
    dstd::Vector<Series> cols;
    dstd::Vector<ColumnReader> keys;
    dstd::Optional<ColumnReader> t;   // asof time, or interval lo
    dstd::Optional<ColumnReader> hi;  // interval hi
    RowWidths width;                  // of the output columns
    std::int64_t rows = 0;
    std::int64_t live = 0;
    std::uint64_t values = 0;         // the bytes of the columns
    std::uint64_t bytes = 0;          // those and the objects that hold them
    std::int64_t slot = -1;  // its place in the copy that is being made
    bool copy = false;
    bool held = false;       // the active set of an interval join owns it
    bool pinned = false;     // rows that wait to leave point into it
};
using SegPtr = dstd::SharedPtr<Seg>;

// What a column takes beside its values: its handle, its object and the count
// blocks of its buffers. It is most of a morsel of a few rows.
constexpr std::size_t COLUMN_OBJECT_BYTES =
    sizeof(Series) + sizeof(dftu_series) + 3 * SHARE_BLOCK_BYTES;

void count_bytes(Seg& s, dstd::Span<const Series> cols) {
    // Each column has a view beside it at most.
    constexpr std::size_t COLUMN_AND_VIEW = 2;
    s.values = spill::columns_bytes(cols);
    s.bytes = s.values + sizeof(Seg) + SHARE_BLOCK_BYTES +
              cols.size() * COLUMN_AND_VIEW * COLUMN_OBJECT_BYTES;
}

struct Held {
    SegPtr seg;
    std::int64_t i = -1;
};

struct Ref {
    const Seg* seg = nullptr;
    std::int64_t i = -1;
};

struct Layout {
    dstd::Vector<std::size_t> lby;
    dstd::Vector<std::size_t> rby;
    std::size_t lt = 0;
    std::size_t rt = 0;
    std::size_t rhi = 0;
    bool has_hi = false;
    dstd::Vector<std::size_t> rout;
    dstd::Vector<Field> rfields;
};

// The view of a key or time column, which must have an order.
dstd::Result<ColumnReader> key_reader(const Series& c, dstd::StringView who) {
    if (!ColumnReader::supports(c.type()))
        return invalid_argument<"{}: a column of type {} has no order">(
            who, dstd::String(type_name(c.type())));
    return ColumnReader(c);
}

struct LeftBlock {
    Morsel m;
    dstd::Vector<ColumnReader> by;
    dstd::Optional<ColumnReader> t;
    RowWidths width;
    std::uint64_t bytes = 0;  // of its columns
};

const Field* field_named(dstd::Span<const Field> fs, dstd::StringView n) {
    const auto it = std::find_if(fs.begin(), fs.end(),
                                 [&](const Field& f) { return f.name == n; });
    return it == fs.end() ? nullptr : &*it;
}

// The type checks of the eager ops, over the fields both plans declare. A type
// that is not known yet (Unknown) is checked when the first morsels arrive.
dstd::Result<void> check_field_types(
    dstd::Span<const Field> lf, dstd::Span<const Field> rf,
    dstd::StringView who, dstd::StringView lt_name, dstd::StringView rt_name,
    dstd::Span<const dstd::String> by,
    dstd::Span<const dstd::String> right_also) {
    const auto known = [](const Field* f) {
        return f && f->type.id != TypeId::Unknown;
    };
    const Field* lt = field_named(lf, lt_name);
    const Field* rt = field_named(rf, rt_name);
    // The interval join has a second time, and compares no numbers of
    // different types.
    const bool is_asof = right_also.empty();
    const auto meets = [&](const Field& l, const Field& r) {
        return is_asof && (ops::asof_as_is(l.type.id, r.type.id) ||
                           ops::asof_as_doubles(l.type, r.type));
    };
    if (known(lt) && known(rt) && lt->type.id != rt->type.id &&
        !meets(*lt, *rt))
        return invalid_argument<"{}: point/ts column types differ">(who);
    for (const dstd::String& n : right_also) {
        const Field* f = field_named(rf, n);
        if (known(lt) && known(f) && f->type.id != lt->type.id)
            return invalid_argument<"{}: point/lo/hi types differ">(who);
    }
    for (const dstd::String& n : by) {
        const Field* l = field_named(lf, n);
        const Field* r = field_named(rf, n);
        if (known(l) && known(r) &&
            !ops::key_types_match(l->type.id, r->type.id) && !meets(*l, *r))
            return invalid_argument<"{}: equi column types differ">(who);
        for (const Field* f : {l, r})
            if (known(f) && !ColumnReader::supports(f->type.id))
                return invalid_argument<
                    "{}: column '{}' of type {} has no order">(
                    who, n, dstd::String(type_name(f->type.id)));
    }
    // JSON can hold numbers, which only a column of numbers beside it reads.
    const bool can_meet =
        is_asof && known(lt) && lt->type.is_json() &&
        (!known(rt) || ops::asof_as_doubles(lt->type, rt->type));
    if (known(lt) && !can_meet &&
        (!ColumnReader::supports(lt->type.id) || is_bytes_type(lt->type.id)))
        return invalid_argument<"{}: time columns must be numeric">(who);
    return {};
}

// The names of the left columns, then of the right columns not in `skip`; a
// right name that is taken gets "_right", and a second clash is an error.
dstd::Result<dstd::Vector<dstd::String>> joined_names(
    dstd::Span<const dstd::String> left, dstd::Span<const dstd::String> right,
    dstd::Span<const dstd::String> skip, dstd::StringView who) {
    dstd::Vector<dstd::String> out(left.begin(), left.end());
    const auto taken = [&](dstd::StringView n) {
        return std::find(out.begin(), out.end(), n) != out.end();
    };
    for (const dstd::String& r : right) {
        if (std::find(skip.begin(), skip.end(), r) != skip.end()) continue;
        dstd::String name = r;
        if (taken(name)) {
            name += "_right";
            if (taken(name))
                return invalid_argument<"{}: output column name collision: {}">(
                    who, name);
        }
        out.push_back(std::move(name));
    }
    return out;
}

// `name`, made longer until no column of `taken` has it.
dstd::String free_name(dstd::String name,
                       dstd::Span<const dstd::String> taken) {
    while (std::find(taken.begin(), taken.end(), name) != taken.end())
        name += '_';
    return name;
}

// The rows of a plan as morsels of its columns `names`.
class PlanCursor final : public Cursor {
   public:
    PlanCursor(LazyFrame plan, dstd::Span<const dstd::String> names)
        : plan_(std::move(plan)), names_(names.begin(), names.end()) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (!plan_) co_return dstd::nullopt;
        if (!gen_) gen_.emplace(stream_typed(*plan_, max_rows));
        auto df = co_await gen_->next();
        if (!df) {
            gen_.reset();
            plan_.reset();
            co_return dstd::nullopt;
        }
        if (!*df) co_return df->error();
        co_return ordered(**df);
    }

   private:
    MorselResult ordered(const DataFrame& df) {
        if (map_.empty()) {
            for (const dstd::String& n : names_) {
                const int at = column_index_of(df.names, n);
                if (at < 0)
                    return common::make_error<
                        "asof: the right plan has no '{}' column">(
                        common::ErrorCode::Internal, n);
                map_.push_back(static_cast<std::size_t>(at));
            }
        }
        Morsel out;
        out.rows = df.num_rows();
        out.columns.reserve(map_.size());
        for (std::size_t at : map_)
            out.columns.push_back(df.columns[at].share());
        return MorselResult(std::move(out));
    }

    // The stream reads the plan, so the plan goes after it.
    dstd::Optional<LazyFrame> plan_;
    dstd::Vector<dstd::String> names_;
    dstd::Vector<std::size_t> map_;
    dstd::Optional<coro::AsyncGenerator<dstd::Result<DataFrame>>> gen_;
};

// Adds the columns `at` of `in`, as doubles, after its own columns.
class DoublesCursor final : public MapCursor<DoublesCursor> {
   public:
    DoublesCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<std::size_t> at)
        : MapCursor(std::move(in)), at_(std::move(at)) {}

   private:
    friend class MapCursor<DoublesCursor>;

    MorselResult apply(Morsel m) const {
        for (const std::size_t c : at_) {
            DFTRACER_UTILS_TRY(Series doubles,
                               try_cast(m.columns[c], TypeId::Float64));
            m.columns.push_back(std::move(doubles));
        }
        return MorselResult(std::move(m));
    }

    dstd::Vector<std::size_t> at_;
};

// Puts the types of the next rows of `in` in `types`, which hold those that its
// plan declares. A side of no row keeps them, and only names the unknown ones.
coro::CoroTask<dstd::Result<void>> peek_types(dstd::UniquePtr<Cursor>& in,
                                              std::int64_t max_rows,
                                              dstd::Vector<DataType>& types) {
    dstd::Optional<Morsel> first;
    while (in && (!first || first->rows == 0)) {
        auto task = in->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (m)
            first = std::move(m);
        else
            in.reset();
    }
    if (first) {
        const std::size_t count = std::min(types.size(), first->columns.size());
        for (std::size_t c = 0; c < count; ++c) {
            const DataType got = first->columns[c].data_type();
            if (first->rows > 0 ||
                (types[c].id == TypeId::Unknown && !got.is_untyped()))
                types[c] = got;
        }
        in = dstd::make_unique<ReplayCursor>(std::move(*first), std::move(in));
    }
    co_return dstd::Result<void>{};
}

// Reads the right side in sorted order, one morsel at a time, as Segs.
class RightFeed {
   public:
    // `rows` has the columns of the plan, then those that `lay` names beyond
    // them.
    void open(dstd::UniquePtr<Cursor> rows, const Layout& lay) {
        rows_ = std::move(rows);
        lay_ = lay;
    }

    coro::CoroTask<dstd::Result<bool>> fill(std::int64_t max_rows) {
        while (!seg_ || i_ >= seg_->rows) {
            if (!rows_) {
                if (!has_proto_) {
                    auto proto = empty_proto();
                    if (!proto) co_return proto.error();
                }
                co_return false;
            }
            auto task = rows_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) {
                close();
                continue;
            }
            for (Series& c : m->columns) {
                if (c.is_flat()) continue;
                auto flat = try_materialize(*c.handle());
                if (!flat) co_return flat.error();
                c = std::move(*flat);
            }
            if (!has_proto_) {
                has_proto_ = true;
                for (std::size_t c : lay_.rout) {
                    auto none = try_take(*m->columns[c].handle(),
                                         dstd::Span<const std::int64_t>{});
                    if (!none) co_return none.error();
                    add_proto(std::move(*none));
                }
            }
            if (m->rows == 0) continue;
            auto made = make_seg(std::move(m->columns), m->rows);
            if (!made) co_return made.error();
            seg_ = std::move(*made);
            i_ = 0;
            ++morsels_;
        }
        co_return true;
    }

    const SegPtr& seg() const { return seg_; }
    std::int64_t i() const { return i_; }
    void advance() { ++i_; }
    const dstd::Vector<Series>& proto() const { return proto_; }
    // What the output columns take for a left row with no match.
    std::uint64_t null_row() const { return null_row_; }
    // The morsels read so far, which names the one in seg().
    std::int64_t morsels() const { return morsels_; }
    // Lets the rows and their files go. No row comes after it.
    void close() {
        rows_.reset();
        seg_.reset();
    }

   private:
    dstd::Result<SegPtr> make_seg(dstd::Vector<Series> cols,
                                  std::int64_t rows) const {
        auto s = dstd::make_shared<Seg>();
        s->rows = rows;
        count_bytes(*s, cols);
        for (const std::size_t c : lay_.rby) {
            auto key = key_reader(cols[c], "asof");
            if (!key) return key.error();
            s->keys.push_back(std::move(*key));
        }
        auto time = key_reader(cols[lay_.rt], "asof");
        if (!time) return time.error();
        s->t = std::move(*time);
        if (lay_.has_hi) s->hi.emplace(cols[lay_.rhi]);
        for (std::size_t c : lay_.rout) s->width.add(cols[c]);
        cols.erase(
            cols.begin() + static_cast<std::ptrdiff_t>(lay_.rfields.size()),
            cols.end());
        s->cols = std::move(cols);
        return s;
    }

    void add_proto(Series c) {
        null_row_ = dstd::bits::add_sat<std::uint64_t>(
            null_row_, null_row_bytes(*c.handle()));
        proto_.push_back(std::move(c));
    }

    dstd::Result<void> empty_proto() {
        has_proto_ = true;
        for (std::size_t c : lay_.rout) {
            auto column = null_column_of(lay_.rfields[c], 0, "asof",
                                         "the right side has no rows");
            if (!column) return column.error();
            add_proto(std::move(*column));
        }
        return {};
    }

    dstd::UniquePtr<Cursor> rows_;  // null once they are read
    Layout lay_;
    SegPtr seg_;
    // No column when the output takes none of the right side.
    dstd::Vector<Series> proto_;
    bool has_proto_ = false;
    std::uint64_t null_row_ = 0;
    std::int64_t morsels_ = 0;
    std::int64_t i_ = 0;
};

// The two sides of an ordered join, not sorted yet: `left` has the columns
// `lsch`, and `right` those of `rsch`.
struct Sides {
    dstd::UniquePtr<Cursor> left;
    LazyFrame right;
    dstd::Vector<dstd::String> lsch;
    dstd::Vector<dstd::String> rsch;
    Layout lay;
};

// The shared frame of the two joins: both sides are sorted by (by, time), and
// the left is read row by row, the right through RightFeed. A subclass decides,
// for each left row, which right rows pair with it.
class OrderedJoin : public EndingCursor, protected Offer {
   public:
    OrderedJoin(Sides sides, dstd::Vector<dstd::String> names,
                std::uint64_t budget, dstd::StringView who)
        : loop_(who, budget, *this, true),
          left_(std::move(sides.left)),
          right_(std::move(sides.right)),
          lsch_(std::move(sides.lsch)),
          rsch_(std::move(sides.rsch)),
          lay_(std::move(sides.lay)),
          names_(std::move(names)),
          budget_(budget),
          who_(who),
          share_(output_share(budget)) {}

    std::uint64_t resident_bytes() const override { return loop_.bytes(); }

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return names_;
    }

   protected:
    // An output row's place in out_left_ and in out_ref_.
    static constexpr std::size_t OUTPUT_INDEX_BYTES =
        sizeof(std::int64_t) + sizeof(Ref);

    // Sorts both sides. The types of the rows come first: they have to fit, and
    // an asof join sorts the keys that it compares as doubles as those.
    coro::CoroTask<dstd::Result<void>> build(std::int64_t max_rows) override {
        dstd::Vector<std::size_t> left_keys = lay_.lby;
        left_keys.push_back(lay_.lt);
        dstd::Vector<std::size_t> right_keys = lay_.rby;
        right_keys.push_back(lay_.rt);
        // The interval join takes ties in lo in the order of hi.
        if (lay_.has_hi) right_keys.push_back(lay_.rhi);
        dstd::Vector<std::uint8_t> doubles(right_keys.size(), 0);
        dstd::UniquePtr<Cursor> right;
        dstd::Vector<DataType> left_types(lsch_.size());
        auto peeking = peek_types(left_, max_rows, left_types);
        co_await std::move(peeking).or_fail();
        dstd::Vector<DataType> right_types;
        for (const Field& f : lay_.rfields) right_types.push_back(f.type);
        const auto meets = [&](std::size_t k) {
            return !lay_.has_hi &&
                   ops::asof_as_doubles(left_types[left_keys[k]],
                                        right_types[right_keys[k]]);
        };
        bool is_sorted_by_plan = lay_.has_hi || has_sure_types(*right_);
        for (std::size_t k = 0; k < right_keys.size(); ++k)
            is_sorted_by_plan =
                is_sorted_by_plan && !meets(k) &&
                right_types[right_keys[k]].id != TypeId::Unknown;
        if (!is_sorted_by_plan) {
            right = dstd::make_unique<PlanCursor>(
                with_row_numbers(*right_, free_name("[asof]row", rsch_)),
                rsch_);
            auto peeking_right = peek_types(right, max_rows, right_types);
            co_await std::move(peeking_right).or_fail();
            for (std::size_t k = 0; k < doubles.size(); ++k)
                doubles[k] = meets(k) ? 1 : 0;
        }
        if (auto met = check_key_types(left_types, right_types); !met)
            co_return met.error();
        memory::detail::Scope scope{run_};
        if (left_) {
            auto sorted =
                sort_side(std::move(left_), lsch_, left_keys, doubles);
            if (!sorted) co_return sorted.error();
            left_ = std::move(*sorted);
        }
        if (right) {
            auto sorted =
                sort_side(std::move(right), rsch_, right_keys, doubles);
            if (!sorted) co_return sorted.error();
            right = std::move(*sorted);
        } else if (is_sorted_by_plan) {
            dstd::Vector<dstd::String> by;
            for (const std::size_t at : right_keys) by.push_back(rsch_[at]);
            right = dstd::make_unique<PlanCursor>(
                sort_keeping_ties(*right_, std::move(by)), rsch_);
        }
        right_.reset();
        const std::size_t by_count = lay_.lby.size();
        lay_.lt = left_keys[by_count];
        lay_.rt = right_keys[by_count];
        left_keys.resize(by_count);
        right_keys.resize(by_count);
        lay_.lby = std::move(left_keys);
        lay_.rby = std::move(right_keys);
        feed_.open(std::move(right), lay_);
        co_return dstd::Result<void>{};
    }

    // The checks of the eager op on the types of both sides, also when one has
    // no row.
    dstd::Result<void> check_key_types(
        dstd::Span<const DataType> left_types,
        dstd::Span<const DataType> right_types) const {
        const auto fields = [](dstd::Span<const dstd::String> names,
                               dstd::Span<const DataType> types) {
            dstd::Vector<Field> out;
            for (std::size_t c = 0; c < names.size(); ++c)
                out.push_back(Field{names[c], types[c], true});
            return out;
        };
        dstd::Vector<dstd::String> by;
        for (const std::size_t at : lay_.lby) by.push_back(lsch_[at]);
        dstd::Vector<dstd::String> right_also;
        if (lay_.has_hi) right_also.push_back(rsch_[lay_.rhi]);
        return check_field_types(
            fields(lsch_, left_types), fields(rsch_, right_types), who_,
            lsch_[lay_.lt], rsch_[lay_.rt], by, right_also);
    }

    // `in`, which has the columns `names`, sorted by those at `keys`. Each key
    // that `doubles` names moves to a column of its own at the end.
    CursorResult sort_side(dstd::UniquePtr<Cursor> in,
                           dstd::Span<const dstd::String> names,
                           dstd::Span<std::size_t> keys,
                           dstd::Span<const std::uint8_t> doubles) const {
        dstd::Vector<dstd::String> held(names.begin(), names.end());
        dstd::Vector<dstd::String> by;
        dstd::Vector<std::size_t> cast;
        for (std::size_t k = 0; k < keys.size(); ++k) {
            if (doubles[k] != 0) {
                cast.push_back(keys[k]);
                keys[k] = held.size();
                held.push_back(free_name(dstd::fmt<"[asof]{}">(k), held));
            }
            by.push_back(held[keys[k]]);
        }
        if (!cast.empty())
            in = dstd::make_unique<DoublesCursor>(std::move(in),
                                                  std::move(cast));
        dstd::Vector<bool> descending(by.size(), false);
        return make_sort_merge(std::move(in), std::move(held), std::move(by),
                               std::move(descending), budget_);
    }

    coro::CoroTask<MorselResult> pull(std::int64_t max_rows) override {
        max_rows_ = max_rows;
        auto task = next_output();
        MorselResult out = co_await std::move(task);
        co_return named(who_, std::move(out));
    }

    coro::CoroTask<MorselResult> next_output() {
        for (;;) {
            const bool has_more = lb_ && (busy() || li_ < lb_->m.rows);
            if (has_more && piece_ == 0 && out_left_.empty()) {
                auto asking = take_piece();
                const auto asked = co_await std::move(asking);
                if (!asked) co_return asked.error();
            }
            if (has_more && !full()) {
                auto stepping = step();
                auto stepped = co_await std::move(stepping);
                if (!stepped) co_return stepped.error();
                if (std::exchange(counted_, feed_.morsels()) != feed_.morsels())
                    loop_.hold();
                continue;
            }
            if (!out_left_.empty()) co_return flush();
            if (no_room_) co_return *no_room_;
            if (lb_) {
                lb_.reset();
                continue;
            }
            auto loading = load_left();
            const auto load_left_ok = co_await std::move(loading);
            if (!load_left_ok.has_value()) co_return load_left_ok.error();
            if (!load_left_ok.value()) co_return MorselResult(dstd::nullopt);
        }
    }

    // Lets the inputs, the held rows and every file go.
    void close() override {
        left_.reset();
        right_.reset();
        feed_.close();
        lb_.reset();
        rep_.reset();
        out_left_.release();
        out_ref_.release();
        pinned_ = dstd::Vector<SegPtr>();
        pinned_bytes_ = 0;
        out_bytes_ = 0;
        piece_ = 0;
        loop_.hold();
    }

    // What the rows in hand take: the left ones, those that wait to leave, and
    // `segs`, some of which can be null or the same.
    std::uint64_t in_hand_bytes(dstd::Span<const Seg* const> segs) const {
        std::uint64_t n = pinned_bytes_ +
                          out_left_.capacity() * sizeof(std::int64_t) +
                          out_ref_.capacity() * sizeof(Ref);
        if (lb_) n += lb_->bytes;
        if (rep_ && rep_ != lb_) n += rep_->bytes;
        for (std::size_t k = 0; k < segs.size(); ++k) {
            const auto before = segs.first(k);
            if (segs[k] && !segs[k]->pinned &&
                std::find(before.begin(), before.end(), segs[k]) ==
                    before.end())
                n += segs[k]->bytes;
        }
        return n;
    }
    // Nothing is promised ahead, as the sorts below need the room that is left.
    bool is_settled() const noexcept override { return true; }
    // What is promised for the next output rows.
    std::uint64_t output_work() const { return has_cap(budget_) ? piece_ : 0; }

    // Asks for room for the next output rows. Without a budget nothing is
    // promised.
    virtual coro::CoroTask<dstd::Result<void>> take_piece() {
        loop_.hold();
        if (!has_cap(budget_)) {
            piece_ = share_;
            co_return dstd::Result<void>{};
        }
        auto asking = loop_.take(least_output_piece(loop_.bound()), share_,
                                 "make its rows");
        const auto got = co_await std::move(asking);
        if (!got) co_return got.error();
        piece_ = *got;
        co_return dstd::Result<void>{};
    }

    virtual coro::CoroTask<dstd::Result<void>> step() = 0;
    virtual bool busy() const { return false; }
    // Whether the output leaves before it takes one more row.
    virtual bool full() {
        return out_bytes_ >= piece_ || pinned_bytes_ > share_ ||
               out_left_.size() >= static_cast<std::size_t>(max_rows_) ||
               (out_left_.size() == out_left_.capacity() && !grow_output());
    }
    virtual dstd::Result<void> after_flush() { return {}; }

    // Whether left row `r` starts a new by-group.
    bool starts_group(std::int64_t r) const {
        return !rep_ || ops::compare_keys(lb_->by, r, rep_->by, rep_row_) != 0;
    }

    // Whether left row `r` starts a new by-group; if so the right side moves
    // to the first row whose group is not before it.
    coro::CoroTask<dstd::Result<bool>> enter_group(std::int64_t r) {
        if (!starts_group(r)) co_return false;
        const LeftBlock& L = *lb_;
        rep_ = lb_;
        rep_row_ = r;
        for (;;) {
            auto filling = feed_.fill(max_rows_);
            const auto fill_ok = co_await std::move(filling).or_fail();
            if (!fill_ok) break;
            const Seg& s = *feed_.seg();
            if (ops::compare_keys(L.by, r, s.keys, feed_.i()) <= 0) break;
            feed_.advance();
        }
        co_return true;
    }

    bool same_group(const LeftBlock& L, std::int64_t r, const Seg& s,
                    std::int64_t j) const {
        return ops::keys_match(L.by, r, s.keys, j);
    }

    // Whether right row `j` of `s` is of left row `r`'s group, has a time, and
    // is not after the time of `r`.
    bool right_due(const LeftBlock& L, std::int64_t r, const Seg& s,
                   std::int64_t j) const {
        return same_group(L, r, s, j) && !s.t->is_missing(j) &&
               ops::compare_values(*s.t, j, *L.t, r) <= 0;
    }

    // Doubles the room of the output index. False means there is none: the rows
    // that wait leave first, and with none waiting no_room_ gets the error.
    bool grow_output() {
        constexpr std::size_t FIRST_ROWS = 64;
        const std::size_t rows = std::max(FIRST_ROWS, 2 * out_left_.size());
        auto grown = out_ref_.try_reserve(rows);
        if (grown) grown = out_left_.try_reserve(rows);
        if (!grown && out_left_.empty()) no_room_ = grown.error();
        return grown.has_value();
    }

    // `left_bytes` is what the left row takes in the output.
    void push_row(std::int64_t r, Ref ref, std::uint64_t left_bytes) {
        push(r, ref, left_bytes + ref.seg->width.at(ref.i));
    }

    // A left row with no match, whose right columns are null.
    void push_unmatched(std::int64_t r, std::uint64_t left_bytes) {
        push(r, Ref{}, left_bytes + feed_.null_row());
    }

    void push(std::int64_t r, Ref ref, std::uint64_t bytes) {
        if (left_contig_ && !out_left_.empty() &&
            out_left_[out_left_.size() - 1] + 1 != r)
            left_contig_ = false;
        out_left_.push_back(r);
        out_ref_.push_back(ref);
        out_bytes_ += bytes + OUTPUT_INDEX_BYTES;
    }

    void pin(const SegPtr& seg) {
        if (std::exchange(seg->pinned, true)) return;
        pinned_.push_back(seg);
        pinned_bytes_ += seg->bytes;
    }

    coro::CoroTask<dstd::Result<bool>> load_left() {
        while (left_) {
            auto task = left_->next(max_rows_);
            auto m = co_await std::move(task).or_fail();
            if (!m) co_return false;
            if (m->rows == 0) continue;
            auto b = dstd::make_shared<LeftBlock>();
            b->m = std::move(*m);
            if (auto read = read_keys(*b); !read) co_return read.error();
            dstd::Vector<Series>& cols = b->m.columns;
            cols.erase(cols.begin() + static_cast<std::ptrdiff_t>(lsch_.size()),
                       cols.end());
            for (const Series& c : cols) b->width.add(c);
            b->bytes = spill::columns_bytes(cols);
            lb_ = std::move(b);
            li_ = 0;
            bool filled = false;
            if (!checked_) {
                auto filling = feed_.fill(max_rows_);
                filled = co_await std::move(filling).or_fail();
            }
            if (filled) {
                auto typed = check_types(*lb_, *feed_.seg());
                if (!typed) co_return typed.error();
                checked_ = true;
            }
            co_return true;
        }
        co_return false;
    }

    dstd::Result<void> read_keys(LeftBlock& b) const {
        for (const std::size_t c : lay_.lby) {
            auto key = key_reader(b.m.columns[c], who_);
            if (!key) return key.error();
            b.by.push_back(std::move(*key));
        }
        auto time = key_reader(b.m.columns[lay_.lt], who_);
        if (!time) return time.error();
        b.t = std::move(*time);
        return {};
    }

    bool types_fit(TypeId l, TypeId r) const {
        return lay_.has_hi ? ops::key_types_match(l, r) : ops::asof_as_is(l, r);
    }

    dstd::Result<void> check_types(const LeftBlock& L, const Seg& s) const {
        if (!types_fit(L.t->type(), s.t->type()))
            return invalid_argument<"{}: point/ts column types differ">(who_);
        if (s.hi && L.t->type() != s.hi->type())
            return invalid_argument<"{}: point/lo/hi types differ">(who_);
        for (std::size_t k = 0; k < L.by.size(); ++k)
            if (!types_fit(L.by[k].type(), s.keys[k].type()))
                return invalid_argument<"{}: equi column types differ">(who_);
        if (L.t->is_bytes())
            return invalid_argument<"{}: time columns must be numeric">(who_);
        return {};
    }

    // The output rows, or as many of the first ones as the hard cap has room
    // for.
    MorselResult flush() {
        std::size_t n = out_left_.size();
        auto out = gather_output(n);
        while (!out && n > 1 && out.error().is(dstd::Condition::OutOfMemory)) {
            n /= 2;
            out = gather_output(n);
        }
        if (!out) return out.error();
        std::copy(out_left_.begin() + n, out_left_.end(), out_left_.begin());
        std::copy(out_ref_.begin() + n, out_ref_.end(), out_ref_.begin());
        out_left_.resize(out_left_.size() - n);
        out_ref_.resize(out_ref_.size() - n);
        out_bytes_ = 0;
        if (!out_left_.empty()) {
            for (std::size_t k = 0; k < out_left_.size(); ++k) {
                const Ref& ref = out_ref_[k];
                out_bytes_ +=
                    OUTPUT_INDEX_BYTES + lb_->width.at(out_left_[k]) +
                    (ref.seg ? ref.seg->width.at(ref.i) : feed_.null_row());
            }
            return MorselResult(std::move(*out));
        }
        for (const SegPtr& seg : pinned_) seg->pinned = false;
        pinned_.clear();
        pinned_bytes_ = 0;
        left_contig_ = true;
        piece_ = 0;
        auto flushed = after_flush();
        if (!flushed) return flushed.error();
        loop_.hold();
        return MorselResult(std::move(*out));
    }

    dstd::Result<Morsel> gather_output(std::size_t n) const {
        const auto left = dstd::Span<const std::int64_t>(out_left_).first(n);
        const auto right = dstd::Span<const Ref>(out_ref_).first(n);
        Morsel out;
        out.rows = static_cast<std::int64_t>(n);
        const Morsel& lm = lb_->m;
        if (left_contig_) {
            auto part = try_slice_morsel(lm, left.front(), out.rows);
            if (!part) return part.error();
            out.columns = std::move(part->columns);
        } else {
            DFTRACER_UTILS_TRY(out.columns,
                               try_take_all(lm.columns, left.data(), out.rows));
        }
        auto gathered = gather(right, lay_.rout);
        if (!gathered) return gathered.error();
        for (Series& c : *gathered) out.columns.push_back(std::move(c));
        return out;
    }

    // The right rows of an output or a page by the segment they are in.
    struct Groups {
        dstd::Vector<const Seg*> segs;
        dstd::Vector<std::int64_t> counts;  // the rows in each segment
        IdVector which;                     // -1 for a row with no match
    };

    static dstd::Result<Groups> group_rows(dstd::Span<const Ref> refs) {
        Groups g;
        DFTRACER_UTILS_TRY_VOID(g.which.try_assign(refs.size(), -1));
        const Seg* last = nullptr;
        std::int32_t last_id = -1;
        std::int64_t matched = 0;
        // The rows before the run of `last`, so a run adds to its count once.
        std::int64_t counted = 0;
        for (std::size_t j = 0; j < refs.size(); ++j) {
            const Seg* s = refs[j].seg;
            if (!s) continue;
            if (s != last) {
                if (last)
                    g.counts[static_cast<std::size_t>(last_id)] +=
                        matched - counted;
                counted = matched;
                const auto it = std::find(g.segs.begin(), g.segs.end(), s);
                last_id = static_cast<std::int32_t>(it - g.segs.begin());
                if (it == g.segs.end()) {
                    g.segs.push_back(s);
                    g.counts.push_back(0);
                }
                last = s;
            }
            g.which[j] = last_id;
            ++matched;
        }
        if (last)
            g.counts[static_cast<std::size_t>(last_id)] += matched - counted;
        return g;
    }

    // Column `col` of the rows of each segment, one segment after the other:
    // those of segment `s` end at `ends[s]` in `rows`.
    // With `flat` the pieces are made FLAT.
    template <class Segs>
    static dstd::Result<Series> join_pieces(const Segs& segs, std::size_t col,
                                            dstd::Span<const std::int64_t> rows,
                                            dstd::Span<const std::int64_t> ends,
                                            bool flat) {
        dstd::Vector<Series> pieces;
        pieces.reserve(segs.size());
        std::int64_t at = 0;
        for (std::size_t s = 0; s < segs.size(); ++s) {
            const dftu_series& from = *segs[s]->cols[col].handle();
            const auto of_seg =
                rows.subspan(static_cast<std::size_t>(at),
                             static_cast<std::size_t>(ends[s] - at));
            DFTRACER_UTILS_TRY(Series piece, flat ? try_take_flat(from, of_seg)
                                                  : try_take(from, of_seg));
            pieces.push_back(std::move(piece));
            at = ends[s];
        }
        if (pieces.size() == 1) return std::move(pieces.front());
        dstd::Vector<const Series*> ptrs;
        for (const Series& p : pieces) ptrs.push_back(&p);
        return concat_columns(ptrs);
    }

    // The rows `refs` of the columns `cols`, which are the output columns, or
    // any others when every row has a match.
    dstd::Result<dstd::Vector<Series>> gather(
        dstd::Span<const Ref> refs, dstd::Span<const std::size_t> cols) const {
        const std::size_t n = refs.size();
        DFTRACER_UTILS_TRY(const Groups g, group_rows(refs));
        const dstd::Vector<const Seg*>& segs = g.segs;
        // The rows to take, of one segment after the other.
        RowVector rows;
        DFTRACER_UTILS_TRY_VOID(rows.try_resize(n));
        dstd::Vector<Series> out;
        out.reserve(cols.size());
        if (segs.size() <= 1) {
            for (std::size_t j = 0; j < n; ++j)
                rows[j] = g.which[j] < 0 ? -1 : refs[j].i;
            for (std::size_t k = 0; k < cols.size(); ++k) {
                const Series& from =
                    segs.empty() ? feed_.proto()[k] : segs[0]->cols[cols[k]];
                DFTRACER_UTILS_TRY(Series taken,
                                   try_take(*from.handle(), rows));
                out.push_back(std::move(taken));
            }
            return out;
        }
        // Where the next row of each segment goes, and last where they end.
        dstd::Vector<std::int64_t> place(segs.size(), 0);
        for (std::size_t s = 1; s < segs.size(); ++s)
            place[s] = place[s - 1] + g.counts[s - 1];
        // The place of each output row in `rows`.
        RowVector order;
        DFTRACER_UTILS_TRY_VOID(order.try_assign(n, -1));
        for (std::size_t j = 0; j < n; ++j) {
            if (g.which[j] < 0) continue;
            order[j] = place[static_cast<std::size_t>(g.which[j])]++;
            rows[static_cast<std::size_t>(order[j])] = refs[j].i;
        }
        for (const std::size_t col : cols) {
            DFTRACER_UTILS_TRY(Series joined,
                               join_pieces(segs, col, rows, place, false));
            DFTRACER_UTILS_TRY(Series taken, try_take(*joined.handle(), order));
            out.push_back(std::move(taken));
        }
        return out;
    }

    memory::Pool& run_ = memory::detail::current_pool();
    StepLoop loop_;
    dstd::UniquePtr<Cursor> left_;
    dstd::Optional<LazyFrame> right_;  // until the sides are sorted
    RightFeed feed_;
    dstd::Vector<dstd::String> lsch_;
    dstd::Vector<dstd::String> rsch_;
    Layout lay_;
    dstd::Vector<dstd::String> names_;
    std::uint64_t budget_;
    dstd::StringView who_;
    // The most that the output rows may take, and the right morsels they point
    // into.
    std::uint64_t share_;
    // What the output rows in hand may take, or 0 until that is asked for.
    std::uint64_t piece_ = 0;
    std::int64_t counted_ = 0;  // the last feed morsel that loop_ knows
    std::int64_t max_rows_ = 0;

    dstd::SharedPtr<LeftBlock> lb_;
    std::int64_t li_ = 0;
    dstd::SharedPtr<LeftBlock> rep_;
    std::int64_t rep_row_ = 0;
    bool checked_ = false;

    RowVector out_left_;
    dstd::RawBuffer<Ref> out_ref_;
    // Why the output index has no room for its first rows.
    dstd::Optional<dstd::Error> no_room_;
    bool left_contig_ = true;
    dstd::Vector<SegPtr> pinned_;
    std::uint64_t pinned_bytes_ = 0;
    std::uint64_t out_bytes_ = 0;
};

// Each left row takes the one right row nearest to it in time within its
// by-group. The right rows at or before the left time are consumed as the left
// time grows, and only the first and the last row of the latest equal-time run
// are kept.
class AsofCursor final : public OrderedJoin {
   public:
    AsofCursor(Sides sides, dstd::Vector<dstd::String> names,
               std::uint64_t budget, AsofDirection direction,
               dstd::Optional<double> tolerance)
        : OrderedJoin(std::move(sides), std::move(names), budget, "asof"),
          direction_(direction),
          tolerance_(tolerance) {}

   protected:
    coro::CoroTask<dstd::Result<void>> step() override {
        const LeftBlock& L = *lb_;
        const std::int64_t r = li_++;
        const std::uint64_t left_bytes = L.width.at(r);
        auto entering = enter_group(r);
        const auto enter_group_ok = co_await std::move(entering).or_fail();
        if (enter_group_ok) {
            have_back_ = false;
            back_first_ = back_last_ = Held{};
        }
        if (L.t->is_missing(r)) {
            push_unmatched(r, left_bytes);
            co_return dstd::Result<void>{};
        }
        const ColumnReader& lt = *L.t;
        for (;;) {
            auto filling = feed_.fill(max_rows_);
            const auto fill_ok = co_await std::move(filling).or_fail();
            if (!fill_ok) break;
            const SegPtr& s = feed_.seg();
            const std::int64_t j = feed_.i();
            if (!right_due(L, r, *s, j)) break;
            if (!have_back_ ||
                back_last_.seg->t->compare(back_last_.i, *s->t, j) != 0)
                back_first_ = Held{s, j};
            back_last_ = Held{s, j};
            have_back_ = true;
            feed_.advance();
        }
        Held fwd;
        if (direction_ != AsofDirection::Backward) {
            if (have_back_ && ops::compare_values(*back_last_.seg->t,
                                                  back_last_.i, lt, r) == 0) {
                fwd = back_first_;
            } else {
                auto filling = feed_.fill(max_rows_);
                const bool filled = co_await std::move(filling).or_fail();
                if (filled) {
                    const SegPtr& s = feed_.seg();
                    const std::int64_t j = feed_.i();
                    if (same_group(L, r, *s, j) && !s->t->is_missing(j))
                        fwd = Held{s, j};
                }
            }
        }
        const Held* cand = nullptr;
        if (direction_ == AsofDirection::Backward) {
            if (have_back_) cand = &back_last_;
        } else if (direction_ == AsofDirection::Forward) {
            if (fwd.seg) cand = &fwd;
        } else if (!have_back_) {
            if (fwd.seg) cand = &fwd;
        } else if (!fwd.seg) {
            cand = &back_last_;
        } else {
            cand = ops::closer_or_equal(lt, r, *back_last_.seg->t, back_last_.i,
                                        *fwd.seg->t, fwd.i)
                       ? &back_last_
                       : &fwd;
        }
        if (cand && (!tolerance_ ||
                     ops::within(lt, r, *cand->seg->t, cand->i, *tolerance_))) {
            pin(cand->seg);
            push_row(r, Ref{cand->seg.get(), cand->i}, left_bytes);
        } else {
            push_unmatched(r, left_bytes);
        }
        co_return dstd::Result<void>{};
    }

    Holder::Room held() const noexcept override {
        const Seg* const segs[] = {feed_.seg().get(), back_first_.seg.get(),
                                   back_last_.seg.get()};
        return {in_hand_bytes(segs), 0, output_work()};
    }
    std::uint64_t next_spill() const noexcept override { return 0; }
    dstd::Result<void> spill() override { return {}; }

    void close() override {
        have_back_ = false;
        back_first_ = Held{};
        back_last_ = Held{};
        OrderedJoin::close();
    }

   private:
    AsofDirection direction_;
    dstd::Optional<double> tolerance_;
    bool have_back_ = false;
    Held back_first_;
    Held back_last_;
};

// Each left point pairs with every right interval [lo, hi] that holds it in
// its by-group, in feed order (lo, hi, right position). The active set is the
// intervals that have started and not ended. Past its share of the budget it
// goes to a run file, which each later point reads page by page.
class IntervalCursor final : public OrderedJoin {
   public:
    IntervalCursor(Sides sides, dstd::Vector<dstd::String> names,
                   std::uint64_t budget, bool outer)
        : OrderedJoin(std::move(sides), std::move(names), budget, "interval"),
          outer_(outer),
          kept_(lay_.rout) {
        kept_.push_back(lay_.rhi);
    }

   protected:
    Holder::Room held() const noexcept override {
        const Seg* const segs[] = {
            feed_.seg().get(), page_ && !page_->held ? page_.get() : nullptr};
        std::uint64_t all = in_hand_bytes(segs) + open_bytes();
        if (run_) all += run_->writer.buffer_bytes();
        if (reader_) all += reader_->buffer_bytes();
        return {all, next_spill(), 0};
    }
    // The rows that a point is emitting stay where they are, but those that
    // wait for the end of the scan can follow the others on disk.
    std::uint64_t next_spill() const noexcept override {
        return emitting_ && !scanning_ ? 0 : open_bytes();
    }
    // Pairs that wait to leave point into the open rows, so they go first and
    // relieve() then writes the rows.
    dstd::Result<void> spill() override {
        if (out_left_.empty()) return spill_active();
        relieve_ = spill_due_ = true;
        return {};
    }

    // Nothing is promised for the output: with no room for it, fewer rows leave
    // at a time.
    coro::CoroTask<dstd::Result<void>> take_piece() override {
        piece_ = share_;
        // A request for the rows of a group must not reach those of the next.
        if (!busy() && starts_group(li_)) leave_group();
        loop_.hold();
        co_return loop_.answer_request();
    }

    void close() override {
        active_.release();
        ordered_.release();
        chunks_ = dstd::Vector<SegPtr>();
        chunk_bytes_ = morsel_bytes_ = 0;
        scanning_ = emitting_ = false;
        drop_run();
        OrderedJoin::close();
    }

    bool busy() const override { return scanning_ || emitting_; }

    // Pairs point into the morsels the feed left, so only a flush lets a
    // sweep copy their rows out or write them.
    bool full() override {
        return OrderedJoin::full() || (!out_left_.empty() && wants_flush());
    }

    dstd::Result<void> after_flush() override { return relieve(); }

    coro::CoroTask<dstd::Result<void>> step() override {
        if (scanning_) {
            auto scanning = scan_run();
            auto scanned = co_await std::move(scanning);
            if (!scanned || scanning_) co_return scanned;
        }
        if (emitting_) {
            emit_more();
            co_return dstd::Result<void>{};
        }
        if (out_left_.empty() &&
            (relieve_ || chunks_.size() > sweep_at_ || left_bytes() > share_)) {
            auto relieved = relieve();
            if (!relieved) co_return relieved;
            sweep_at_ = 2 * chunks_.size() + 64;
        }
        const LeftBlock& L = *lb_;
        const std::int64_t r = li_;
        auto entering = enter_group(r);
        const auto enter_group_ok = co_await std::move(entering).or_fail();
        if (enter_group_ok) leave_group();
        const bool has_point = !L.t->is_missing(r);
        if (has_point) {
            while (!active_.empty() &&
                   active_[0].seg->hi->compare(active_[0].i, *L.t, r) < 0) {
                std::pop_heap(active_.begin(), active_.end(), hi_greater);
                const std::size_t last = active_.size() - 1;
                --active_[last].seg->live;
                active_.resize(last);
                dirty_ = true;
            }
            auto admitting = admit(L, r);
            const auto admitted = co_await std::move(admitting).or_fail();
            // The rows wait for room, and the point comes again after it.
            if (!admitted) co_return dstd::Result<void>{};
            if (run_ && 2 * run_->live < run_->rows) {
                if (!out_left_.empty()) {
                    relieve_ = true;
                    co_return dstd::Result<void>{};
                }
                auto compacting = compact(L, r);
                auto compacted = co_await std::move(compacting);
                if (!compacted) co_return compacted;
            }
        }
        ++li_;
        emit_row_ = r;
        emit_bytes_ = L.width.at(r);
        if (!has_point || (active_.empty() && !run_)) {
            if (outer_) push_unmatched(r, emit_bytes_);
            co_return dstd::Result<void>{};
        }
        if (dirty_) {
            auto sized = ordered_.try_resize(active_.size());
            if (!sized) co_return sized;
            std::copy(active_.begin(), active_.end(), ordered_.begin());
            std::sort(ordered_.begin(), ordered_.end(), earlier);
            dirty_ = false;
        }
        emit_pos_ = 0;
        emitting_ = true;
        matched_ = !active_.empty();
        if (run_) {
            auto opened = open_scan(0);
            if (!opened) co_return opened;
            scan_live_ = 0;
            scanning_ = true;
            auto scanning = scan_run();
            auto scanned = co_await std::move(scanning);
            if (!scanned || scanning_) co_return scanned;
        }
        emit_more();
        co_return dstd::Result<void>{};
    }

   private:
    struct Entry {
        Seg* seg;
        std::int64_t i;
        std::int64_t pos;
    };

    // The active rows on disk, in feed order and all before those in memory.
    struct Run {
        spill::Writer writer;
        std::int64_t rows = 0;
        // The rows the last scan found live and those written after it.
        std::int64_t live = 0;
    };

    // The size of a page on disk, that of a sort run.
    static constexpr std::uint64_t PAGE_BYTES = 128 * 1024;
    // An entry is in active_ and in ordered_.
    static constexpr std::uint64_t ENTRY_BYTES = 2 * sizeof(Entry);

    // Lambdas, as a sort does not inline a call through a function pointer.
    static constexpr auto hi_greater = [](const Entry& x, const Entry& y) {
        return x.seg->hi->compare(x.i, *y.seg->hi, y.i) > 0;
    };
    static constexpr auto earlier = [](const Entry& x, const Entry& y) {
        return x.pos < y.pos;
    };

    bool wants_flush() const { return relieve_ || left_bytes() > share_; }

    void emit_more() {
        // As full(), but no pair that is added here changes this part of it.
        const bool flush_first = wants_flush();
        while (emit_pos_ < ordered_.size() && !OrderedJoin::full() &&
               !(flush_first && !out_left_.empty())) {
            const Entry& e = ordered_[emit_pos_++];
            push_row(emit_row_, Ref{e.seg, e.i}, emit_bytes_);
        }
        if (emit_pos_ < ordered_.size()) return;
        emitting_ = false;
        if (!matched_ && outer_) push_unmatched(emit_row_, emit_bytes_);
    }

    std::uint64_t feed_bytes() const {
        return feed_.seg() && feed_.seg()->held ? feed_.seg()->bytes : 0;
    }

    // The right morsels the feed left that active rows still point into.
    std::uint64_t left_bytes() const { return morsel_bytes_ - feed_bytes(); }

    // What a spill of the active rows frees.
    std::uint64_t open_bytes() const {
        return chunk_bytes_ - feed_bytes() + active_.capacity() * ENTRY_BYTES;
    }

    // Whether a copy of the live rows of `c` frees memory.
    bool is_worth_copy(const SegPtr& c) const {
        return c != feed_.seg() && (!c->copy || 2 * c->live < c->rows);
    }

    // The part of the chunks that pass `test` that a copy keeps.
    template <class Test>
    std::uint64_t live_bytes(Test test) const {
        std::uint64_t n = 0;
        for (const SegPtr& c : chunks_)
            if (test(c))
                n += c->values / static_cast<std::uint64_t>(c->rows) *
                     static_cast<std::uint64_t>(c->live);
        return n;
    }

    void hold(const SegPtr& s) {
        if (s->held) return;
        s->held = true;
        chunk_bytes_ += s->bytes;
        if (!s->copy) morsel_bytes_ += s->bytes;
        chunks_.push_back(s);
    }

    template <class Drop>
    void drop_chunks(Drop drop) {
        const auto keep = std::remove_if(chunks_.begin(), chunks_.end(),
                                         [&](const SegPtr& c) {
                                             if (!drop(*c)) return false;
                                             c->held = false;
                                             chunk_bytes_ -= c->bytes;
                                             if (!c->copy)
                                                 morsel_bytes_ -= c->bytes;
                                             return true;
                                         });
        chunks_.erase(keep, chunks_.end());
    }

    // Ends the intervals of the last by-group.
    void leave_group() {
        for (const SegPtr& c : chunks_) c->live = 0;
        active_.clear();
        ordered_.clear();
        dirty_ = true;
        drop_run();
        if (out_left_.empty() && chunk_bytes_ > feed_bytes()) {
            drop_dead_chunks();
            loop_.hold();
        }
    }

    void drop_dead_chunks() {
        drop_chunks([](const Seg& c) { return c.live == 0; });
    }

    // Drops the dead rows of the right morsels the feed left, or writes the
    // active rows to disk when they need more than their share. Runs only with
    // no pending pairs.
    dstd::Result<void> relieve() {
        relieve_ = false;
        bool must_spill = std::exchange(spill_due_, false);
        drop_dead_chunks();
        // Entries of rows that ended give their room back before a spill.
        if (!emitting_ && open_bytes() > share_ &&
            2 * active_.size() < active_.capacity()) {
            ordered_.release();
            dirty_ = true;
            // The old entries are more than both new lists take, and go before
            // the second one is made.
            dstd::RawBuffer<Entry> kept;
            if (kept.try_resize(active_.size())) {
                std::copy(active_.begin(), active_.end(), kept.begin());
                active_ = std::move(kept);
            }
            // The next point fills it.
            if (!ordered_.try_reserve(active_.size())) must_spill = true;
        }
        must_spill = must_spill ||
                     (open_bytes() > share_ &&
                      active_.size() * ENTRY_BYTES +
                              live_bytes([](const SegPtr&) { return true; }) >
                          share_ / 2);
        if (must_spill && can_write()) return spill_active();
        auto copied = copy_active();
        if (!copied) return copied;
        if (is_over_share()) return spill_active();
        loop_.hold();
        return {};
    }

    // With no disk the open rows stay in memory, past their share.
    bool can_write() { return next_spill() != 0 && loop_.can_spill(); }
    bool is_over_share() { return open_bytes() > share_ && can_write(); }

    // Copies the active rows of the morsels the feed left, and of mostly dead
    // copies, into one copy. Without spare room they stay where they are.
    dstd::Result<void> copy_active() {
        const auto is_worth = [&](const SegPtr& c) { return is_worth_copy(c); };
        loop_.hold();
        if (!loop_.add_spare(live_bytes(is_worth))) return {};
        dstd::Vector<Seg*> from;
        for (const SegPtr& c : chunks_)
            if (is_worth(c)) {
                c->slot = static_cast<std::int64_t>(from.size());
                from.push_back(c.get());
            }
        if (from.empty()) return {};
        auto copied = copy_from(from);
        for (Seg* s : from) s->slot = -1;
        if (copied) {
            drop_dead_chunks();
            hold(*copied);
        }
        if (!copied && !copied.error().is(dstd::Condition::OutOfMemory))
            return copied.error();
        return {};
    }

    // The copy, with the active rows moved to it.
    dstd::Result<SegPtr> copy_from(dstd::Span<Seg* const> from) {
        std::int64_t total = 0;
        for (const Seg* s : from) total += s->live;
        // The rows of one segment after the other, and where those of each end.
        RowVector rows;
        DFTRACER_UTILS_TRY_VOID(
            rows.try_resize(static_cast<std::size_t>(total)));
        dstd::Vector<std::int64_t> ends(from.size(), 0);
        for (std::size_t k = 1; k < from.size(); ++k)
            ends[k] = ends[k - 1] + from[k - 1]->live;
        for (const Entry& e : active_)
            if (e.seg->slot >= 0)
                rows[static_cast<std::size_t>(
                    ends[static_cast<std::size_t>(e.seg->slot)]++)] = e.i;
        const auto first_of = [&](std::size_t k) {
            return rows.begin() + (k == 0 ? 0 : ends[k - 1]);
        };
        for (std::size_t k = 0; k < from.size(); ++k)
            std::sort(first_of(k), rows.begin() + ends[k]);
        dstd::Vector<Series> cols;
        for (const std::size_t col : kept_) {
            // A text view would keep the text of the dead rows too.
            DFTRACER_UTILS_TRY(Series joined,
                               join_pieces(from, col, rows, ends, true));
            cols.push_back(std::move(joined));
        }
        SegPtr c = make_copy(std::move(cols), total);
        c->live = total;
        const auto move = [&](Entry& e) {
            if (e.seg->slot < 0) return;
            const auto k = static_cast<std::size_t>(e.seg->slot);
            e.i = std::lower_bound(first_of(k), rows.begin() + ends[k], e.i) -
                  rows.begin();
            e.seg = c.get();
        };
        for (Entry& e : active_) move(e);
        if (emitting_) {
            for (Entry& e : ordered_) move(e);
        } else {
            ordered_.clear();
            dirty_ = true;
        }
        for (Seg* s : from) s->live = 0;
        return c;
    }

    // A Seg over the kept columns only.
    SegPtr make_copy(dstd::Vector<Series> kept, std::int64_t rows) const {
        auto s = dstd::make_shared<Seg>();
        s->rows = rows;
        s->copy = true;
        count_bytes(*s, kept);
        s->cols.resize(lay_.rfields.size());
        for (std::size_t k = 0; k < kept_.size(); ++k)
            s->cols[kept_[k]] = std::move(kept[k]);
        s->hi.emplace(s->cols[lay_.rhi]);
        for (std::size_t c : lay_.rout) s->width.add(s->cols[c]);
        return s;
    }

    // Appends every active row in memory to the run, oldest first.
    dstd::Result<void> spill_active() {
        if (!active_.empty()) {
            if (!run_) {
                auto writer = spill::Writer::create();
                if (!writer) return writer.error();
                writer->set_promise(&loop_.promise());
                run_.emplace(Run{std::move(*writer)});
            }
            std::sort(active_.begin(), active_.end(), earlier);
            // The page takes the room that ordered_ gives back.
            ordered_.release();
            dstd::RawBuffer<Ref> page;
            DFTRACER_UTILS_TRY_VOID(page.try_reserve(std::min<std::size_t>(
                active_.size(), PAGE_BYTES / sizeof(Ref) + 1)));
            std::uint64_t bytes = 0;
            for (const Entry& e : active_) {
                page.push_back(Ref{e.seg, e.i});
                bytes += e.seg->width.at(e.i) + sizeof(Ref);
                if (bytes < PAGE_BYTES) continue;
                auto wrote = write_page(page);
                if (!wrote) return wrote;
                page.clear();
                bytes = 0;
            }
            auto wrote = write_page(page);
            if (!wrote) return wrote;
        }
        active_.release();
        ordered_.release();
        dirty_ = true;
        drop_chunks([](Seg& c) {
            c.live = 0;
            return true;
        });
        loop_.hold();
        return {};
    }

    dstd::Result<void> write_page(dstd::Span<const Ref> rows) {
        if (rows.empty()) return {};
        auto cols = gather(rows, kept_);
        if (!cols && rows.size() > 1 &&
            cols.error().is(dstd::Condition::OutOfMemory)) {
            const std::size_t half = rows.size() / 2;
            auto wrote = write_page(rows.first(half));
            return wrote ? write_page(rows.subspan(half)) : wrote;
        }
        if (!cols) return cols.error();
        const auto n = static_cast<std::int64_t>(rows.size());
        auto wrote = run_->writer.write(*cols, n);
        if (!wrote) return wrote;
        run_->rows += n;
        run_->live += n;
#if DFTRACER_UTILS_TEST_PROBES
        g_interval_pages_written.fetch_add(1, std::memory_order_relaxed);
#endif
        return {};
    }

    void drop_run() {
        page_.reset();
        reader_.reset();
        run_.reset();
    }

    // Opens the run as it is now, for a read from `pos` on.
    dstd::Result<void> open_scan(std::uint64_t pos) {
        page_.reset();
        const spill::Writer& writer = run_->writer;
        if (!reader_ || read_size_ != writer.bytes()) {
            // The next page opens the file again.
            if (auto closed = run_->writer.close(); !closed) return closed;
            auto reader = spill::Reader::open(writer.file());
            if (!reader) return reader.error();
            if (reader_) (*reader)->take_buffer(*reader_);
            reader_ = std::move(*reader);
            reader_->set_promise(&loop_.promise());
            read_size_ = writer.bytes();
        }
        return reader_->seek(pos);
    }

    // Asks for what `need` says, which is nothing when its `want` is 0. The
    // open rows go to disk when there is no room, and then it asks again. False
    // when pairs that wait to leave have to go before that.
    coro::CoroTask<dstd::Result<bool>> ask_open(
        dstd::FunctionRef<StepLoop::Ask()> need) {
        const auto price =
            [&]() -> dstd::Result<dstd::Optional<StepLoop::Ask>> {
            const StepLoop::Ask ask = need();
            if (spill_due_ || ask.want == 0)
                return dstd::Optional<StepLoop::Ask>{};
            return dstd::Optional<StepLoop::Ask>(ask);
        };
        const auto go_on = [&](bool has_waited) -> dstd::Result<bool> {
            DFTRACER_UTILS_TRY(const auto got, loop_.step(price, has_waited));
            return got || spill_due_ || need().want == 0;
        };
        loop_.hold();
        auto asking = loop_.run(go_on);
        const auto asked = co_await std::move(asking);
        if (!asked) co_return asked.error();
        co_return !spill_due_;
    }

    // Reads the next page into page_. False when pairs that wait to leave have
    // to go first, as there is no room beside them.
    coro::CoroTask<dstd::Result<bool>> read_page() {
        page_.reset();
        const auto bytes = reader_->next_bytes();
        if (!bytes) co_return bytes.error();
        const auto need = [&] {
            return StepLoop::Ask{*bytes, *bytes, "read its open rows"};
        };
        for (;;) {
            auto asking = ask_open(need);
            auto asked = co_await std::move(asking);
            if (asked.has_value()) {
                if (!*asked) co_return false;
                auto reading = reader_->next(max_rows_);
                auto read = co_await std::move(reading);
                if (read) {
#if DFTRACER_UTILS_TEST_PROBES
                    g_interval_pages_read.fetch_add(1,
                                                    std::memory_order_relaxed);
#endif
                    page_ =
                        make_copy(std::move((*read)->columns), (*read)->rows);
                    page_i_ = 0;
                    loop_.hold();
                    co_return true;
                }
                asked = read.error();
            }
            if (!asked.error().is(dstd::Condition::OutOfMemory))
                co_return asked.error();
            if (!out_left_.empty()) {
                relieve_ = true;
                co_return false;
            }
            if (next_spill() == 0) co_return asked.error();
            auto spilled = spill_active();
            if (!spilled) co_return spilled.error();
        }
    }

    // Pairs the point with the rows on disk until the output is full or the run
    // ends.
    coro::CoroTask<dstd::Result<void>> scan_run() {
        const ColumnReader& point = *lb_->t;
        for (;;) {
            if (!page_ || page_i_ >= page_->rows) {
                // The last page goes before the next one is read, also when
                // only the rows waiting to leave still hold it.
                page_.reset();
                if (full()) co_return dstd::Result<void>{};
                if (!reader_->has_next()) {
                    if (run_->writer.bytes() == read_size_) break;
                    // Open rows went to disk since the scan began.
                    auto opened = open_scan(read_size_);
                    if (!opened) co_return opened;
                }
                auto reading = read_page();
                const auto read = co_await std::move(reading).or_fail();
                if (!read) co_return dstd::Result<void>{};
            }
            for (; page_i_ < page_->rows; ++page_i_) {
                if (page_->hi->compare(page_i_, point, emit_row_) < 0) continue;
                if (full()) co_return dstd::Result<void>{};
                pin(page_);
                push_row(emit_row_, Ref{page_.get(), page_i_}, emit_bytes_);
                ++scan_live_;
            }
        }
        scanning_ = false;
        run_->live = scan_live_;
        matched_ = matched_ || scan_live_ > 0;
        if (scan_live_ == 0) drop_run();
        co_return dstd::Result<void>{};
    }

    // Takes the live rows of the run through the active set again, so what is
    // left of them is in memory or in a new run. Runs only with no pending
    // pairs.
    coro::CoroTask<dstd::Result<void>> compact(const LeftBlock& L,
                                               std::int64_t r) {
        // The rows in memory are later than those on disk.
        auto spilled = spill_active();
        if (!spilled) co_return spilled;
        auto opened = open_scan(0);
        if (!opened) co_return opened;
        // The reader holds the old run until every row of it is taken.
        run_.reset();
        while (reader_->has_next()) {
            auto reading = read_page();
            const auto read = co_await std::move(reading);
            if (!read.has_value()) co_return read.error();
            for (std::int64_t i = 0; i < page_->rows; ++i) {
                if (page_->hi->compare(i, *L.t, r) < 0) continue;
                if (active_.size() == active_.capacity()) {
                    auto growing = grow_active();
                    const auto grown = co_await std::move(growing);
                    if (!grown.has_value()) co_return grown.error();
                }
                add_active(page_, i);
            }
            if (is_over_share()) {
                auto relieved = relieve();
                if (!relieved) co_return relieved;
            }
        }
        page_.reset();
        reader_.reset();
#if DFTRACER_UTILS_TEST_PROBES
        g_interval_compactions.fetch_add(1, std::memory_order_relaxed);
#endif
        co_return dstd::Result<void>{};
    }

    // Makes room for one more entry, if need be by a write of the active rows.
    // False when pairs that wait to leave have to go before that.
    coro::CoroTask<dstd::Result<bool>> grow_active() {
        constexpr std::size_t FIRST_ENTRIES = 64;
        // Within what the rows leave of the share.
        const auto entries = [&] {
            const std::size_t n = std::max(FIRST_ENTRIES, 2 * active_.size());
            if (active_.empty() || !loop_.can_spill()) return n;
            const std::uint64_t used = chunk_bytes_ - feed_bytes();
            return static_cast<std::size_t>(std::min<std::uint64_t>(
                n, used < share_ ? (share_ - used) / ENTRY_BYTES : 0));
        };
        const auto need = [&] {
            const std::uint64_t bytes = entries() * ENTRY_BYTES;
            return StepLoop::Ask{bytes, bytes, "keep its open rows"};
        };
        while (active_.size() == active_.capacity()) {
            if (active_.empty() || entries() > active_.size()) {
                auto asking = ask_open(need);
                const auto asked = co_await std::move(asking);
                if (!asked.has_value()) co_return asked.error();
                if (!*asked) co_return false;
                const std::size_t n = entries();
                auto grown = active_.try_reserve(n);
                if (grown) grown = ordered_.try_reserve(n);
                if (grown) break;
                if (active_.empty() || !loop_.can_spill())
                    co_return grown.error();
            }
            auto spilled = spill();
            if (!spilled) co_return spilled.error();
            if (spill_due_) co_return false;
        }
        loop_.hold();
        co_return true;
    }

    // Makes row `i` of `s` active, for which there is an entry.
    void add_active(const SegPtr& s, std::int64_t i) {
        hold(s);
        ++s->live;
        active_.push_back(Entry{s.get(), i, seq_++});
        std::push_heap(active_.begin(), active_.end(), hi_greater);
        dirty_ = true;
    }

    // Moves every right row with lo <= the point into the active set. False
    // when the set needs a relieve() first, with the feed at the row it stopped
    // before.
    coro::CoroTask<dstd::Result<bool>> admit(const LeftBlock& L,
                                             std::int64_t r) {
        // Room for one more morsel like this one.
        const auto need = [&] {
            return StepLoop::Ask{1, feed_.seg()->bytes, "keep its open rows"};
        };
        for (;;) {
            auto filling = feed_.fill(max_rows_);
            const auto fill_ok = co_await std::move(filling).or_fail();
            if (feed_.morsels() != admitted_ || !fill_ok) {
                relieve_ = is_over_share();
                if (relieve_) co_return false;
            }
            if (!fill_ok) break;
            if (feed_.morsels() != admitted_) {
                auto asking = ask_open(need);
                const auto asked = co_await std::move(asking).or_fail();
                if (!asked) co_return false;
                admitted_ = feed_.morsels();
            }
            const SegPtr& s = feed_.seg();
            const std::int64_t j = feed_.i();
            if (!right_due(L, r, *s, j)) break;
            // The points come in order, so a row that ended never matches.
            if (!s->hi->is_missing(j) && s->hi->compare(j, *L.t, r) >= 0) {
                if (active_.size() == active_.capacity()) {
                    auto growing = grow_active();
                    const auto grown = co_await std::move(growing).or_fail();
                    if (!grown) co_return false;
                }
                add_active(s, j);
            }
            feed_.advance();
        }
        co_return true;
    }

    bool outer_;
    dstd::Vector<std::size_t> kept_;  // the columns a copy or a page has
    dstd::RawBuffer<Entry> active_;
    dstd::RawBuffer<Entry> ordered_;
    dstd::Vector<SegPtr> chunks_;
    std::uint64_t chunk_bytes_ = 0;   // of all chunks_
    std::uint64_t morsel_bytes_ = 0;  // of those that are feed morsels
    std::size_t sweep_at_ = 64;
    std::int64_t seq_ = 0;
    std::int64_t admitted_ = 0;  // the last feed morsel that admit() let in
    bool dirty_ = true;
    bool relieve_ = false;       // admission waits for a relieve()
    bool spill_due_ = false;     // the relieve() must write the rows

    bool emitting_ = false;
    bool matched_ = false;
    std::int64_t emit_row_ = 0;
    std::uint64_t emit_bytes_ = 0;
    std::size_t emit_pos_ = 0;

    dstd::Optional<Run> run_;
    dstd::UniquePtr<spill::Reader> reader_;
    std::uint64_t read_size_ = 0;  // the bytes of the run that reader_ sees
    bool scanning_ = false;
    SegPtr page_;
    std::int64_t page_i_ = 0;
    std::int64_t scan_live_ = 0;
};

constexpr const char* ASOF_WHO = "asof";
constexpr const char* INTERVAL_WHO = "interval";

}  // namespace

namespace lazy_internal {

CursorResult make_ordered_join(dstd::UniquePtr<Cursor>& in,
                               dstd::Span<const dstd::String> sch,
                               dstd::StringView name,
                               const OwnedFrameOpArgs& args_ref,
                               const LazyFrame& other, std::uint64_t budget) {
    const OwnedFrameOpArgs* args = &args_ref;
    if (sch.empty() || has_rest(sch)) return no_cursor();
    if (auto loaded = load_schema(other); !loaded) return loaded.error();
    const dstd::Vector<dstd::String> rsch = other.schema();
    if (rsch.empty() || has_rest(rsch)) return no_cursor();

    const bool asof = name == ASOF_OP;
    const char* who = asof ? ASOF_WHO : INTERVAL_WHO;
    Layout lay;
    dstd::Vector<dstd::String> by;
    dstd::Vector<dstd::String> skip;
    dstd::String ltime, rtime;
    dstd::String rhi;
    if (asof) {
        ltime = rtime = args->strings_at(2).front();
        by = args->strings_at(3);
        skip = by;
        skip.push_back(rtime);
    } else {
        ltime = args->strings_at(2).front();
        rtime = args->strings_at(3).front();
        rhi = args->strings_at(4).front();
        by = args->strings_at(5);
        skip = by;
        skip.push_back(rtime);
        skip.push_back(rhi);
        lay.has_hi = true;
    }
    for (const dstd::String& n : by) {
        auto left_at = require_col(sch, n, who);
        if (!left_at) return left_at.error();
        lay.lby.push_back(static_cast<std::size_t>(*left_at));
        auto right_at = require_col(rsch, n, who);
        if (!right_at) return right_at.error();
        lay.rby.push_back(static_cast<std::size_t>(*right_at));
    }
    auto time_at = require_col(sch, ltime, who);
    if (!time_at) return time_at.error();
    lay.lt = static_cast<std::size_t>(*time_at);
    auto rtime_at = require_col(rsch, rtime, who);
    if (!rtime_at) return rtime_at.error();
    lay.rt = static_cast<std::size_t>(*rtime_at);
    if (lay.has_hi) {
        auto hi_at = require_col(rsch, rhi, who);
        if (!hi_at) return hi_at.error();
        lay.rhi = static_cast<std::size_t>(*hi_at);
    }
    for (std::size_t c = 0; c < rsch.size(); ++c)
        if (std::find(skip.begin(), skip.end(), rsch[c]) == skip.end())
            lay.rout.push_back(c);
    lay.rfields = other.output_schema().fields;
    if (lay.rfields.size() != rsch.size()) return no_cursor();
    auto joined = joined_names(sch, rsch, skip, who);
    if (!joined) return joined.error();
    const dstd::Vector<dstd::String> names = std::move(*joined);

    Sides sides{std::move(in), other,
                dstd::Vector<dstd::String>(sch.begin(), sch.end()), rsch,
                std::move(lay)};
    if (asof) {
        const auto direction = static_cast<AsofDirection>(args->i32_at(4));
        dstd::Optional<double> tol;
        const double t = args->f64_at(5);
        if (t >= 0) tol = t;
        return dstd::make_unique<AsofCursor>(std::move(sides), names, budget,
                                             direction, tol);
    }
    return dstd::make_unique<IntervalCursor>(std::move(sides), names, budget,
                                             args->i32_at(6) != 0);
}

namespace {

using SideNames =
    dstd::Pair<dstd::Vector<dstd::String>, dstd::Vector<dstd::String>>;

// The columns of both plans; none for one whose data names them.
dstd::Result<SideNames> read_names(const LazyFrame& left,
                                   const LazyFrame& other) {
    if (auto loaded = load_both(detail::load_names, left, other); !loaded)
        return loaded.error();
    return SideNames{detail::declared_names(left),
                     detail::declared_names(other)};
}

/// The columns of the join of two plans with the columns @p held, once both
/// have each key of @p by and the types of the keys fit.
dstd::Result<dstd::Vector<dstd::String>> check_sides(
    const LazyFrame& left, const LazyFrame& other, const SideNames& held,
    dstd::StringView who, dstd::StringView ltime, dstd::StringView rtime,
    dstd::Span<const dstd::String> by,
    dstd::Span<const dstd::String> right_also,
    dstd::Span<const dstd::String> skip) {
    for (const dstd::String& n : by) {
        auto left_by = require_col(held.first, n, who);
        if (!left_by) return left_by.error();
        auto right_by = require_col(held.second, n, who);
        if (!right_by) return right_by.error();
    }
    if (auto loaded = load_both(load_schema, left, other); !loaded)
        return loaded.error();
    auto typed = check_field_types(left.output_schema().fields,
                                   other.output_schema().fields, who, ltime,
                                   rtime, by, right_also);
    if (!typed) return typed.error();
    return joined_names(held.first, held.second, skip, who);
}

}  // namespace

dstd::Result<LazyFrame> compose_asof(const LazyFrame& left, LazyFrame other,
                                     dstd::StringView on,
                                     dstd::Span<const dstd::String> by,
                                     AsofDirection direction,
                                     dstd::Optional<double> tolerance) {
    if (tolerance && !(*tolerance >= 0))
        return invalid_argument<"asof: tolerance must not be negative">();
    auto held = read_names(left, other);
    if (!held) return held.error();
    const auto& [lnames, rnames] = *held;
    dstd::Vector<dstd::String> skip(by.begin(), by.end());
    skip.emplace_back(on);
    dstd::Vector<dstd::String> names;
    if (!lnames.empty() && !rnames.empty()) {
        auto left_on = require_col(lnames, on, ASOF_WHO);
        if (!left_on) return left_on.error();
        auto right_on = require_col(rnames, on, ASOF_WHO);
        if (!right_on) return right_on.error();
        auto joined =
            check_sides(left, other, *held, ASOF_WHO, on, on, by, {}, skip);
        if (!joined) return joined.error();
        names = std::move(*joined);
    }
    dstd::Vector<const char*> by_ptrs;
    for (const dstd::String& n : by) by_ptrs.push_back(n.c_str());
    OpArgs args;
    args.str(2, on)
        .strlist(3, by_ptrs)
        .i32(4, static_cast<std::int32_t>(direction))
        .f64(5, tolerance ? *tolerance : -1.0);
    LazyFrame out = left.frame_op(ASOF_OP, std::move(args), {std::move(other)},
                                  std::move(names));
    if (auto built = out.status(); !built) return built.error();
    return out;
}

dstd::Result<LazyFrame> compose_interval(const LazyFrame& left, LazyFrame other,
                                         dstd::StringView point,
                                         dstd::StringView lo,
                                         dstd::StringView hi,
                                         dstd::Span<const dstd::String> by,
                                         bool outer) {
    auto held = read_names(left, other);
    if (!held) return held.error();
    const auto& [lnames, rnames] = *held;
    dstd::Vector<dstd::String> skip(by.begin(), by.end());
    skip.emplace_back(lo);
    skip.emplace_back(hi);
    dstd::Vector<dstd::String> names;
    const dstd::String hi_name(hi);
    if (!lnames.empty() && !rnames.empty()) {
        auto point_at = require_col(lnames, point, INTERVAL_WHO);
        if (!point_at) return point_at.error();
        auto lo_at = require_col(rnames, lo, INTERVAL_WHO);
        if (!lo_at) return lo_at.error();
        auto hi_at = require_col(rnames, hi, INTERVAL_WHO);
        if (!hi_at) return hi_at.error();
        auto joined =
            check_sides(left, other, *held, INTERVAL_WHO, point, lo, by,
                        dstd::Span<const dstd::String>(&hi_name, 1), skip);
        if (!joined) return joined.error();
        names = std::move(*joined);
    }
    dstd::Vector<const char*> by_ptrs;
    for (const dstd::String& n : by) by_ptrs.push_back(n.c_str());
    OpArgs args;
    args.str(2, point)
        .str(3, lo)
        .str(4, hi)
        .strlist(5, by_ptrs)
        .i32(6, outer ? 1 : 0);
    LazyFrame out = left.frame_op(INTERVAL_OP, std::move(args),
                                  {std::move(other)}, std::move(names));
    if (auto built = out.status(); !built) return built.error();
    return out;
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
