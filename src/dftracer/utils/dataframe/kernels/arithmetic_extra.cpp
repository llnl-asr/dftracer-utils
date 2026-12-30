// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/internal/float_divmod.h>
#include <dftracer/utils/dataframe/internal/numpy_types.h>
#include <dftracer/utils/dataframe/kernels/kernels.h>
#include <dftracer/utils/dataframe/kernels/nan_rows.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/vector.h>

#include <cmath>
#include <cstdint>
#include <cstring>
#include <type_traits>

// floordiv, mod and pow (Python semantics: floor toward -inf, a remainder with
// the divisor's sign; a zero divisor is null, or 0 in the _or_zero forms,
// except that a floor division by zero with a float operand gives numpy's and
// pandas' inf or NaN), ffill / bfill, and
// the String -> number parse cast. The result takes numpy's type (Int8 for
// two Bool columns); the loop runs over Int64, Uint64, Float64 or Float32 (for
// Float32 and Float16, as numpy's half loops compute in float) and the result
// is cast down to that type, which wraps an integer as numpy's does.

namespace dftracer::utils::dataframe {

namespace {

enum class ExtraOp { FloorDiv, Mod, Pow };

// What a floor division by zero gives: null, 0 as pandas' nullable integer
// arrays give, or numpy's inf or NaN. A float remainder by zero is always null.
enum class ZeroDivisor { Null, Zero, Ieee };

dftu_series* alloc_flat(TypeId type, std::int64_t n) {
    auto* out = new dftu_series();
    out->type = type;
    out->encoding = Encoding::Flat;
    out->length = n;
    out->null_count = 0;
    out->data = new_buffer(buffer_bytes(type, n));
    return out;
}

// The Int64 minimum over -1 wraps to itself as numpy's does; C++ leaves it
// undefined.
std::int64_t floordiv_i(std::int64_t a, std::int64_t b) {
    if (b == -1)
        return static_cast<std::int64_t>(0 - static_cast<std::uint64_t>(a));
    std::int64_t q = a / b;
    if ((a % b != 0) && ((a < 0) != (b < 0))) --q;
    return q;
}

std::int64_t mod_i(std::int64_t a, std::int64_t b) {
    if (b == -1) return 0;
    std::int64_t r = a % b;
    if (r != 0 && ((r < 0) != (b < 0))) r += b;
    return r;
}

bool pow_i(std::int64_t a, std::int64_t b, std::int64_t& out) {
    if (b < 0) return false;
    // Unsigned products wrap as numpy's int64 power does, with no signed
    // overflow.
    std::uint64_t r = 1;
    std::uint64_t base = static_cast<std::uint64_t>(a);
    while (b > 0) {
        if (b & 1) r *= base;
        b >>= 1;
        if (b) base *= base;
    }
    out = static_cast<std::int64_t>(r);
    return true;
}

std::uint64_t pow_u(std::uint64_t base, std::uint64_t b) {
    std::uint64_t r = 1;
    while (b > 0) {
        if (b & 1) r *= base;
        b >>= 1;
        if (b) base *= base;
    }
    return r;
}

// The type a loop runs in for a `result` typed op.
TypeId loop_type(TypeId result) {
    if (is_signed_int_id(result)) return TypeId::Int64;
    if (is_unsigned_int_id(result)) return TypeId::Uint64;
    return result == TypeId::Float64 ? TypeId::Float64 : TypeId::Float32;
}

dftu_series* to(const dftu_series* v, TypeId t) {
    if (v->type == t && v->encoding == Encoding::Flat)
        return dftu_series_share(v);
    dftu_series* flat = dftu_series_materialize(v);
    if (!flat) return nullptr;
    if (flat->type == t) return flat;
    dftu_series* out = dftu_series_cast(flat, static_cast<dftu_dtype>(t));
    dftu_series_free(flat);
    return out;
}

// `x OP y`, false for a null.
template <class T, ExtraOp OP>
bool extra_cell(T x, T y, ZeroDivisor zero, T& out) {
    if constexpr (OP == ExtraOp::Pow) {
        if constexpr (std::is_same_v<T, std::int64_t>)
            return pow_i(x, y, out);
        else if constexpr (std::is_same_v<T, std::uint64_t>)
            out = pow_u(x, y);
        else
            out = std::pow(x, y);
        return true;
    }
    if (y == T{0}) {
        if constexpr (std::is_floating_point_v<T> && OP == ExtraOp::FloorDiv)
            if (zero == ZeroDivisor::Ieee) {
                out = x / y;
                return true;
            }
        // pandas' NaN of a float remainder is its missing value.
        return zero == ZeroDivisor::Zero && std::is_integral_v<T>;
    }
    // A positive divisor floors as it truncates.
    if constexpr (std::is_same_v<T, std::uint64_t>)
        out = OP == ExtraOp::FloorDiv ? x / y : x % y;
    else if constexpr (std::is_same_v<T, std::int64_t>)
        out = OP == ExtraOp::FloorDiv ? floordiv_i(x, y) : mod_i(x, y);
    else
        out = OP == ExtraOp::FloorDiv ? float_floordiv(x, y) : float_mod(x, y);
    return true;
}

// One operand of the loop: a column's cells, or one value for every row.
template <class T>
struct ColumnCells {
    const dftu_series& column;
    const T* cells;
    explicit ColumnCells(const dftu_series& c)
        : column(c), cells(reinterpret_cast<const T*>(c.data.data())) {}
    T operator[](std::int64_t i) const { return cells[i]; }
    bool is_null(std::int64_t i) const { return !own_valid(column, i); }
};
template <class T>
struct OneValue {
    T value;
    T operator[](std::int64_t) const { return value; }
    static bool is_null(std::int64_t) { return false; }
};

// The row loop, chunked in parallel, the validity bitmap allocated up front
// (chunks are byte aligned, so no two write one byte) and dropped again when
// nothing is null. Without MAY_NULL no row may be null.
template <class T, ExtraOp OP, bool MAY_NULL, class A, class B>
void run_extra(dftu_series& out, A a, B b, ZeroDivisor zero) {
    const std::int64_t n = out.length;
    auto* po = reinterpret_cast<T*>(writable(out.data));
    std::uint8_t* valid = nullptr;
    if constexpr (MAY_NULL) {
        out.validity = new_buffer(buffer_bytes(TypeId::Bool, n));
        std::memset(writable(out.validity), 0xff, out.validity.size());
        valid = writable(out.validity);
    }
    constexpr std::int64_t GRAIN = std::int64_t{1} << 16;
    const std::int64_t nulls = parallel_reduce<std::int64_t>(
        n, GRAIN, 0,
        [&](std::int64_t lo, std::int64_t hi) {
            std::int64_t k = 0;
            for (std::int64_t i = lo; i < hi; ++i) {
                T cell{};
                if constexpr (MAY_NULL) {
                    if (a.is_null(i) || b.is_null(i) ||
                        !extra_cell<T, OP>(a[i], b[i], zero, cell)) {
                        valid[i >> 3] &=
                            static_cast<std::uint8_t>(~(1u << (i & 7)));
                        ++k;
                    }
                } else {
                    extra_cell<T, OP>(a[i], b[i], zero, cell);
                }
                po[i] = cell;
            }
            return k;
        },
        [](std::int64_t x, std::int64_t y) { return x + y; });
    out.null_count = nulls;
    if (nulls == 0) out.validity = {};
}

template <class T, class A, class B>
void run_extra_op(dftu_series& out, A a, B b, ExtraOp op, ZeroDivisor zero,
                  bool may_null) {
    const auto run = [&]<ExtraOp OP>() {
        if (may_null)
            run_extra<T, OP, true>(out, a, b, zero);
        else
            run_extra<T, OP, false>(out, a, b, zero);
    };
    switch (op) {
        case ExtraOp::FloorDiv:
            return run.template operator()<ExtraOp::FloorDiv>();
        case ExtraOp::Mod:
            return run.template operator()<ExtraOp::Mod>();
        case ExtraOp::Pow:
            return run.template operator()<ExtraOp::Pow>();
    }
}

// `fn(T{})` for the cell type of the loop type `t`.
template <class Fn>
void with_loop_type(TypeId t, Fn fn) {
    if (t == TypeId::Int64)
        fn(std::int64_t{});
    else if (t == TypeId::Uint64)
        fn(std::uint64_t{});
    else if (t == TypeId::Float64)
        fn(double{});
    else
        fn(float{});
}

// `out`, computed in a loop type, as `result`; frees `out`.
dftu_series* as_result(dftu_series* out, TypeId result) {
    if (!out || out->type == result) return out;
    dftu_series* cast = dftu_series_cast(out, static_cast<dftu_dtype>(result));
    dftu_series_free(out);
    return cast;
}

dftu_series* extra_binop(const dftu_series* a, const dftu_series* b, ExtraOp op,
                         ZeroDivisor zero) {
    if (!a || !b || a->length != b->length) return nullptr;
    const auto operand = [](TypeId t) {
        return is_arithmetic_type(t) || t == TypeId::Bool;
    };
    if (!operand(a->type) || !operand(b->type)) return nullptr;
    TypeId result = numpy_result_type(a->type, b->type);
    if (result == TypeId::Bool) result = TypeId::Int8;
    const TypeId t = loop_type(result);
    dftu_series* fa = to(a, t);
    dftu_series* fb = to(b, t);
    dftu_series* out = nullptr;
    if (fa && fb) {
        // Two integers that meet as Float64 are still null by a zero.
        if (is_float_id(a->type) || is_float_id(b->type))
            zero = ZeroDivisor::Ieee;
        out = alloc_flat(t, fa->length);
        // A divisor column may hold a zero anywhere, so the bitmap is always
        // needed here (pow over Int64 may overflow too).
        with_loop_type(t, [&](auto tag) {
            using T = decltype(tag);
            run_extra_op<T>(*out, ColumnCells<T>(*fa), ColumnCells<T>(*fb), op,
                            zero, true);
        });
    }
    if (fa) dftu_series_free(fa);
    if (fb) dftu_series_free(fb);
    return as_result(out, result);
}

// The scalar forms, with numpy's weak-scalar rule: an int keeps the column's
// type (Int64 for Bool), a float keeps a float column and makes any other
// Float64. The divisor is a constant, so the loop needs no broadcast column
// and, with a non-zero divisor over a column without nulls, no bitmap.
dftu_series* extra_scalar(const dftu_series* a, dftu_scalar s, ExtraOp op,
                          ZeroDivisor zero, bool reverse) {
    if (!a || !(is_arithmetic_type(a->type) || a->type == TypeId::Bool))
        return nullptr;
    if (s.kind != DFTU_SCALAR_TAG_F64 && s.kind != DFTU_SCALAR_TAG_I64 &&
        s.kind != DFTU_SCALAR_TAG_U64)
        return nullptr;
    const TypeId col = numpy_result_type(a->type, a->type);
    const TypeId result = s.kind == DFTU_SCALAR_TAG_F64
                              ? (is_float_id(col) ? col : TypeId::Float64)
                          : col == TypeId::Bool ? TypeId::Int64
                                                : col;
    const TypeId t = loop_type(result);
    double d = s.kind == DFTU_SCALAR_TAG_F64   ? s.value.d
               : s.kind == DFTU_SCALAR_TAG_U64 ? static_cast<double>(s.value.u)
                                               : static_cast<double>(s.value.i);
    if (result == TypeId::Float16)
        d = static_cast<double>(half_to_float(double_to_half(d)));
    const std::uint64_t u = s.kind == DFTU_SCALAR_TAG_U64
                                ? s.value.u
                                : static_cast<std::uint64_t>(s.value.i);
    const std::int64_t i64 = s.kind == DFTU_SCALAR_TAG_U64
                                 ? static_cast<std::int64_t>(s.value.u)
                                 : s.value.i;
    dftu_series* fa = to(a, t);
    if (!fa) return nullptr;
    dftu_series* out = alloc_flat(t, a->length);
    if (is_float_id(result)) zero = ZeroDivisor::Ieee;
    const bool has_nulls = static_cast<bool>(fa->validity.block());
    with_loop_type(t, [&](auto tag) {
        using T = decltype(tag);
        T y{};
        if constexpr (std::is_same_v<T, std::int64_t>)
            y = i64;
        else if constexpr (std::is_same_v<T, std::uint64_t>)
            y = u;
        else
            y = static_cast<T>(d);
        const ColumnCells<T> column(*fa);
        if (reverse)
            return run_extra_op<T>(*out, OneValue<T>{y}, column, op, zero,
                                   true);
        const bool may_null =
            has_nulls ||
            (op == ExtraOp::Pow
                 ? std::is_same_v<T, std::int64_t>
                 : y == T{0} && (std::is_integral_v<T> || op == ExtraOp::Mod));
        run_extra_op<T>(*out, column, OneValue<T>{y}, op, zero, may_null);
    });
    dftu_series_free(fa);
    return as_result(out, result);
}

// The row each position takes its value from under a forward (or backward)
// fill: itself when it is not null, else the nearest such row before (after)
// it, itself again when there is none. A NaN is a value.
dftu_series* fill_along(const dftu_series* in, bool forward) {
    if (!in) return nullptr;
    const std::int64_t n = in->length;
    using namespace dftracer::utils::dataframe;
    if (cell_null_count(*in) == 0) return dftu_series_share(in);
    dstd::Vector<std::int64_t> idx(static_cast<std::size_t>(n), -1);
    std::int64_t last = -1;
    for (std::int64_t k = 0; k < n; ++k) {
        const std::int64_t i = forward ? k : n - 1 - k;
        if (!cell_is_null(in, i)) last = i;
        idx[static_cast<std::size_t>(i)] = last < 0 ? i : last;
    }
    return dftu_series_take(in, idx.data(), n);
}

}  // namespace

Series ffill(const Series& v) { return Series{dftu_series_ffill(v.handle())}; }
Series bfill(const Series& v) { return Series{dftu_series_bfill(v.handle())}; }

}  // namespace dftracer::utils::dataframe

#define DFTRACER_UTILS_EXTRA_COLUMN_ENTRY(name, op, zero)            \
    dftu_series* dftu_series_##name(const dftu_series* a,            \
                                    const dftu_series* b) {          \
        DFTU_FLAT_OPERAND(a, flat_a, dftu_series_##name(flat_a, b)); \
        DFTU_FLAT_OPERAND(b, flat_b, dftu_series_##name(a, flat_b)); \
        return dftracer::utils::dataframe::extra_binop(              \
            a, b, dftracer::utils::dataframe::ExtraOp::op,           \
            dftracer::utils::dataframe::ZeroDivisor::zero);          \
    }
#define DFTRACER_UTILS_EXTRA_SCALAR_ENTRY(name, op, zero)                   \
    dftu_series* dftu_series_##name##_scalar(                               \
        const dftu_series* a, dftu_scalar s, std::int32_t reverse) {        \
        DFTU_PER_CHUNK(a, dftu_series_##name##_scalar, s, reverse);         \
        DFTU_DICTIONARY_ELEMENTWISE(a, dftu_series_##name##_scalar, s,      \
                                    reverse);                               \
        DFTU_FLAT_OPERAND(a, flat_a,                                        \
                          dftu_series_##name##_scalar(flat_a, s, reverse)); \
        return dftracer::utils::dataframe::extra_scalar(                    \
            a, s, dftracer::utils::dataframe::ExtraOp::op,                  \
            dftracer::utils::dataframe::ZeroDivisor::zero, reverse != 0);   \
    }

DFTRACER_UTILS_EXTRA_COLUMN_ENTRY(floordiv, FloorDiv, Null)
DFTRACER_UTILS_EXTRA_COLUMN_ENTRY(mod, Mod, Null)
DFTRACER_UTILS_EXTRA_COLUMN_ENTRY(pow, Pow, Null)
DFTRACER_UTILS_EXTRA_COLUMN_ENTRY(floordiv_or_zero, FloorDiv, Zero)
DFTRACER_UTILS_EXTRA_COLUMN_ENTRY(mod_or_zero, Mod, Zero)
DFTRACER_UTILS_EXTRA_SCALAR_ENTRY(floordiv, FloorDiv, Null)
DFTRACER_UTILS_EXTRA_SCALAR_ENTRY(mod, Mod, Null)
DFTRACER_UTILS_EXTRA_SCALAR_ENTRY(pow, Pow, Null)
DFTRACER_UTILS_EXTRA_SCALAR_ENTRY(floordiv_or_zero, FloorDiv, Zero)
DFTRACER_UTILS_EXTRA_SCALAR_ENTRY(mod_or_zero, Mod, Zero)

#undef DFTRACER_UTILS_EXTRA_COLUMN_ENTRY
#undef DFTRACER_UTILS_EXTRA_SCALAR_ENTRY

dftu_series* dftu_series_ffill(const dftu_series* v) {
    return dftracer::utils::dataframe::fill_along(v, true);
}
dftu_series* dftu_series_bfill(const dftu_series* v) {
    return dftracer::utils::dataframe::fill_along(v, false);
}
