// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_FRAME_SERIES_DETAIL_H
#define DFTRACER_UTILS_PYTHON_FRAME_SERIES_DETAIL_H

#include <Python.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/kernels/reduce.h>
#include <dftracer/utils/dataframe/kernels/stats.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/python/core/call.h>
#include <dftracer/utils/python/core/errors.h>
#include <dftracer/utils/python/core/type_helpers.h>

#include <cstddef>
#include <cstdint>
#include <utility>

// Private seam shared by the Series extension translation units (series.cpp
// plus series/{arith,math,window,stats,reduce,string,arrow}.cpp). series.cpp
// owns the SeriesType type object and defines make_series; every
// family TU calls them and defines the method bodies referenced by the
// PyMethodDef table back in series.cpp.
namespace dftracer::utils::python::frame::series_detail {

using core::as_native;
using core::as_native_or_null;
using core::guard;
using core::guard_as;
using core::parse_kw;
using core::release_gil;
using dataframe::Series;
using dataframe::TypeId;

// A column that a call may read with the GIL released: one of its own, which no
// other thread can reach, or the one in a Series object (see Held), which must
// be read with the GIL held.
class HeldSeries : public Series {
   public:
    HeldSeries() = default;
    explicit HeldSeries(Series&& own) : Series(std::move(own)), is_own_(true) {}

    bool is_own() const { return is_own_; }

   private:
    bool is_own_ = false;
};

// Calls `Method` of Series on a held column. The reference to the base comes
// first: GCC 12 warns of aliasing for such a pointer called on a HeldSeries.
template <auto Method, class... Args>
auto call_method(const HeldSeries& a, Args... args) {
    const Series& column = a;
    return (column.*Method)(args...);
}

struct SeriesObject {
    PyObject_HEAD PyObject* weaklist;
    HeldSeries col;
    // Buffer-protocol shape[0] and strides[0]; a column is immutable, so these
    // are constant and every export can point at them (no per-export alloc).
    Py_ssize_t buf_shape;
    Py_ssize_t buf_stride;
    // Live buffer exports: `_replace` refuses while a reader points into the
    // column's buffers.
    Py_ssize_t exports;
};

// What s.str, s.dt and s.list hold: the Series they read. Defined in
// series/accessor.cpp.
struct AccessorObject {
    static constexpr const char* SERIES_DOC = "The Series this accessor reads.";
    PyObject_HEAD PyObject* weaklist;
    PyObject* series;
};

// The type slots that Accessor and Window objects share: a Series reference
// that dies with the object, and the weak-reference list.
template <class T>
void holder_dealloc(T* self) {
    if (self->weaklist)
        PyObject_ClearWeakRefs(reinterpret_cast<PyObject*>(self));
    Py_XDECREF(self->series);
    Py_TYPE(self)->tp_free(reinterpret_cast<PyObject*>(self));
}

template <class T>
PyObject* holder_series(PyObject* self, void*) {
    PyObject* series = reinterpret_cast<T*>(self)->series;
    Py_INCREF(series);
    return series;
}

template <class T>
PyObject* holder_new(PyTypeObject* type, PyObject* series) {
    auto* self = reinterpret_cast<T*>(type->tp_alloc(type, 0));
    if (!self) return nullptr;
    Py_INCREF(series);
    self->series = series;
    return reinterpret_cast<PyObject*>(self);
}

template <class T>
PyGetSetDef* holder_getset() {
    static PyGetSetDef defs[] = {
        {"_s", holder_series<T>, nullptr, T::SERIES_DOC, nullptr},
        {nullptr, nullptr, nullptr, nullptr, nullptr}};
    return defs;
}

template <class T>
void fill_holder_type(PyTypeObject& t, const char* name, const char* doc,
                      PyMethodDef* methods, unsigned long flags) {
    t = {};
    t.ob_base = {PyObject_HEAD_INIT(nullptr) 0};
    t.tp_name = name;
    t.tp_basicsize = sizeof(T);
    t.tp_weaklistoffset = WEAKLIST_OFFSET;
    t.tp_flags = flags;
    t.tp_doc = doc;
    t.tp_dealloc = reinterpret_cast<destructor>(holder_dealloc<T>);
    t.tp_methods = methods;
    t.tp_getset = holder_getset<T>();
}

int init_accessors(PyObject* m);

// The window types s.rolling(n) and s.ewm(alpha) build, and the module
// function _ewm_alpha. Defined in series/window.cpp.
int init_windows(PyObject* m);

}  // namespace dftracer::utils::python::frame::series_detail

template <>
struct dftracer::utils::python::core::NativeTraits<
    dftracer::utils::dataframe::Series> {
    static PyTypeObject* type();
    static constexpr const char* EXPECTED = "expected a Series";
    static dftracer::utils::dataframe::Series* get(PyObject* o) {
        return &reinterpret_cast<dftracer::utils::python::frame::series_detail::
                                     SeriesObject*>(o)
                    ->col;
    }
};

namespace dftracer::utils::python::frame::series_detail {

// The column behind a Series object. Another thread can swap its name or its
// handle once the GIL is released, so a column long enough for that is read
// through a share; a shorter one is read in place. With `share_always` every
// length is, for a call that releases the GIL for another column too.
class Held {
   public:
    enum Mode { Required, Optional };

    explicit Held(PyObject* o, Mode mode = Required, bool share_always = false)
        : p_(static_cast<HeldSeries*>(mode == Required
                                          ? as_native<Series>(o)
                                          : as_native_or_null<Series>(o))) {
        if (p_ && (share_always || p_->length() >= core::GIL_RELEASE_ROWS)) {
            copy_ = HeldSeries(p_->share());
            p_ = &copy_;
        }
    }
    Held(const Held&) = delete;
    Held& operator=(const Held&) = delete;

    HeldSeries* get() const { return p_; }

   private:
    HeldSeries* p_;
    HeldSeries copy_;
};

// The columns that a call reads, each of them, as `{*a, *b}` for more than one.
class HeldRows {
   public:
    template <class... More>
    HeldRows(const HeldSeries& a, const More&... more)
        : count_((a.length() + ... + more.length())),
          is_own_((a.is_own() && ... && more.is_own())) {
        static_assert((std::is_same_v<More, HeldSeries> && ...));
    }

    // The rows to release the GIL for: 0 when a column is read in place.
    std::int64_t count() const { return is_own_ ? count_ : 0; }

   private:
    std::int64_t count_;
    bool is_own_;
};

// Runs `fn`, which reads the columns `a`, with the GIL released when they are
// long.
template <class Fn>
auto without_gil(const HeldRows& a, Fn&& fn) {
    return core::without_gil(a.count(), fn);
}

// Runs a kernel over `a` with the GIL released when `a` is long. The body
// touches no Python object. A zone failure that an earlier call left on this
// thread is dropped, so raise_tz_failure() gives none but this kernel's. The
// error that `fn` gives, or that a C entry in it leaves with a NULL, is set as
// the Python error, and the result is invalid then.
template <class Fn>
Series kernel(const HeldRows& a, Fn&& fn) {
    dftu_tz_take_error(nullptr);
    auto out = without_gil(a, [&] {
        dataframe::RefusalScope refusals;
        dstd::Result<Series> made = fn();
        if (made && !made->valid())
            if (auto refused = refusals.take())
                made = dstd::Unexpected(std::move(*refused));
        return made;
    });
    if (out) return *std::move(out);
    core::set_py_error(out.error());
    return Series{};
}

// Runs `fn`, whose C entry gives a number or a scalar, with the GIL released
// when `a` is long. Nullopt when the entry left a refusal, which is set as the
// Python error.
template <class Fn>
auto counted(const HeldRows& a, Fn&& fn) {
    dstd::Optional<dstd::Error> refused;
    auto made = without_gil(a, [&] {
        dataframe::RefusalScope refusals;
        auto out = fn();
        refused = refusals.take();
        return out;
    });
    if (!refused) return dstd::Optional<decltype(made)>(std::move(made));
    core::set_py_error(*refused);
    return dstd::Optional<decltype(made)>();
}

// The Python error of a reduction that gave none: a MemoryError for a refused
// allocation, else a TypeError.
inline PyObject* reduction_error(const dstd::Error& error) {
    core::set_py_error_as(PyExc_TypeError, error);
    return nullptr;
}

// Sets the Python error for the invalid result of a kernel, unless the kernel
// has set one; gives nullptr.
template <class... Args>
PyObject* invalid_result(PyObject* type, const char* format, Args... args) {
    if (!PyErr_Occurred()) PyErr_Format(type, format, args...);
    return nullptr;
}

// Whether `made` is an error, which is then the Python error, with the name of
// `op`.
template <class T>
bool refused(dstd::StringView op, const dstd::Result<T>& made) {
    if (made.has_value()) return false;
    core::set_py_error(
        dataframe::named(op, dstd::Result<void>(dstd::Unexpected(made.error())))
            .error());
    return true;
}

// `made`, a column just built, with a null in each row that `is_null(row)`
// says.
template <class IsNull>
dstd::Result<Series> with_nulls(Series made, IsNull is_null) {
    const std::int64_t n = made.length();
    std::int64_t nulls = 0;
    for (std::int64_t i = 0; i < n; ++i) nulls += is_null(i) ? 1 : 0;
    if (nulls == 0) return made;
    DFTRACER_UTILS_TRY(dataframe::BufferView bits,
                       dataframe::try_make_bitmap(n));
    std::uint8_t* const valid = dataframe::writable(bits);
    for (std::int64_t i = 0; i < n; ++i)
        if (!is_null(i))
            valid[i >> 3] |= static_cast<std::uint8_t>(1U << (i & 7));
    made.handle()->validity = std::move(bits);
    made.handle()->null_count = nulls;
    return made;
}

// Defined in series.cpp (owns the SeriesType type object).
PyObject* make_series(Series&& col);

// The column behind `self`, held for a kernel (see Held), is the argument of
// `fn`; null with the Python error set when `self` is no Series.
template <class Fn>
PyObject* with_held(PyObject* self, Fn fn) {
    Held held(self);
    HeldSeries* a = held.get();
    if (!a) return nullptr;
    return fn(*a);
}

// The same for two columns of one call, `fn(a, b)`.
template <class Fn>
PyObject* with_two_held(PyObject* self, PyObject* other, Fn fn) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        Held held(other, Held::Required, a.is_own());
        HeldSeries* b = held.get();
        if (!b) return nullptr;
        return fn(a, *b);
    });
}

// The Series behind `self`, read in place, is the argument of `fn`; null with
// the Python error set when `self` is no Series.
template <class Fn>
PyObject* with_series(PyObject* self, Fn fn) {
    Series* a = as_native<Series>(self);
    if (!a) return nullptr;
    return fn(*a);
}

// The result of a kernel as a Series object, or a ValueError with `message`
// when the kernel refused its column.
inline PyObject* series_or_error(Series&& out, const char* message) {
    if (!out.valid())
        return invalid_result(core::g_dft_value_error, "%s", message);
    return make_series(std::move(out));
}

// Read a Python str as a string_view; the buffer stays owned by `arg`.
inline bool as_str_view(PyObject* arg, dstd::StringView* out) {
    Py_ssize_t len = 0;
    const char* data = PyUnicode_AsUTF8AndSize(arg, &len);
    if (!data) return false;
    *out = dstd::StringView(data, static_cast<std::size_t>(len));
    return true;
}

// A kernel of one str argument that has no refusal.
template <Series (Series::*Method)(dstd::StringView) const>
PyObject* str_kernel(PyObject* self, PyObject* arg) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        dstd::StringView s;
        if (!as_str_view(arg, &s)) return nullptr;
        return make_series(
            kernel(a, [&] { return call_method<Method>(a, s); }));
    });
}

// A kernel of one str argument that refuses a column with `Refusal`.
template <Series (Series::*Method)(dstd::StringView) const,
          core::detail::FormatString Refusal>
PyObject* str_checked_kernel(PyObject* self, PyObject* arg) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        dstd::StringView s;
        if (!as_str_view(arg, &s)) return nullptr;
        return series_or_error(
            kernel(a, [&] { return call_method<Method>(a, s); }), Refusal.text);
    });
}

// A kernel of a (pattern, replacement) pair of str arguments.
template <Series (Series::*Method)(dstd::StringView, dstd::StringView) const>
PyObject* str_pair_kernel(PyObject* self, PyObject* args) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        PyObject* pat = nullptr;
        PyObject* repl = nullptr;
        if (!PyArg_ParseTuple(args, "OO", &pat, &repl)) return nullptr;
        dstd::StringView p, r;
        if (!as_str_view(pat, &p) || !as_str_view(repl, &r)) return nullptr;
        return make_series(
            kernel(a, [&] { return call_method<Method>(a, p, r); }));
    });
}

// Raises a ValueError with the reason and the offset when @p pattern does not
// compile for a column of the type of @p a; false, with no error, when it does.
bool raise_pattern_failure(const Series& a, dstd::StringView pattern);

// The result of a regex kernel over @p a as a Series object. A kernel that
// refused gives the ValueError of raise_pattern_failure, else @p message.
PyObject* regex_result(Series&& out, const Series& a, dstd::StringView pattern,
                       const char* message);

// A regex kernel of one pattern.
template <Series (Series::*Method)(dstd::StringView) const,
          core::detail::FormatString Refusal>
PyObject* regex_kernel(PyObject* self, PyObject* arg) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        dstd::StringView pattern;
        if (!as_str_view(arg, &pattern)) return nullptr;
        return regex_result(
            kernel(a, [&] { return call_method<Method>(a, pattern); }), a,
            pattern, Refusal.text);
    });
}

// A kernel of a width and a fill of one character.
template <Series (Series::*Method)(std::int64_t, dstd::StringView) const>
PyObject* str_pad(PyObject* self, PyObject* args, PyObject* kwds) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        long long width = 0;
        PyObject* fill = nullptr;
        if (!parse_kw<"L|O">(args, kwds, {"width", "fill"}, &width, &fill))
            return nullptr;
        dstd::StringView text = " ";
        if (fill) {
            if (!as_str_view(fill, &text)) return nullptr;
            if (PyUnicode_GetLength(fill) != 1) {
                PyErr_SetString(PyExc_TypeError,
                                "the fill must be one character");
                return nullptr;
            }
        }
        return series_or_error(
            kernel(a,
                   [&] {
                       return call_method<Method>(
                           a, static_cast<std::int64_t>(width), text);
                   }),
            "cannot pad: not a String column, a fill of more than one byte "
            "for a Binary column, or a result over 2 GiB");
    });
}

// @p out under the name of @p source, as the Series methods give it; @p out
// unchanged when it is invalid.
Series named_like(Series out, const Series& source);
// @p out under the name @p a and @p b share, else unnamed (the pandas rule).
Series named_like(Series out, const Series& a, const Series& b);

// Defined in series/reduce.cpp.
PyObject* scalar_to_py(dftu_scalar v);

// Whether `a` and `b` count two kinds of time, with the ValueError that an
// expression raises for them set.
bool refuses_two_kinds_of_time(TypeId a, TypeId b);

// No-argument reducers that call a Series member and wrap the result. Method is
// the member (returning dftu_scalar / double / int64), bound as a template
// argument so each stays one PyMethodDef line.
//
// A reducer that refuses its column (sum of a string, ...) returns an error
// from the C++ member; it reaches Python as a TypeError that carries the
// refusal's message.
// A column with no valid value reduces to None. The engine says so by a NULL
// scalar (min, max) or a NaN (mean, median, quantile, variance, stddev);
// reduced_float is the one place the NaN becomes None, as a NaN over present
// values stays a float.
// `name` is the reduction: a TypeError names it and a type with no numbers.
inline PyObject* reduced_float(const Series& a, dstd::StringView name,
                               double v) {
    if (!dataframe::has_numbers(a.type()))
        return scalar_to_py(dataframe::refused_reduction(name, a.type()));
    if (v != v && a.count() == 0) Py_RETURN_NONE;
    return PyFloat_FromDouble(v);
}

template <auto Method, class ToPython>
PyObject* series_reduce(PyObject* self, ToPython&& to_python) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    const auto out = without_gil(*a, [&] { return call_method<Method>(*a); });
    if (!out) return reduction_error(out.error());
    return to_python(*a, *out);
}
template <auto Method>
PyObject* series_reduce_scalar(PyObject* self, PyObject*) {
    return series_reduce<Method>(
        self, [](const Series&, dftu_scalar v) { return scalar_to_py(v); });
}
template <auto Method>
PyObject* series_reduce_f64(PyObject* self, PyObject*) {
    return series_reduce<Method>(self, [](const Series& a, double v) {
        return reduced_float(a, "mean", v);
    });
}
// series/arith.cpp
PyObject* Series_add(PyObject* self, PyObject* other);
PyObject* Series_sub(PyObject* self, PyObject* other);
PyObject* Series_mul(PyObject* self, PyObject* other);
PyObject* Series_div(PyObject* self, PyObject* other);
PyObject* Series_add_scalar(PyObject* self, PyObject* v);
PyObject* Series_sub_scalar(PyObject* self, PyObject* v);
PyObject* Series_mul_scalar(PyObject* self, PyObject* v);
PyObject* Series_div_scalar(PyObject* self, PyObject* v);
PyObject* Series_floordiv(PyObject* self, PyObject* args);
PyObject* Series_mod(PyObject* self, PyObject* args);
PyObject* Series_pow(PyObject* self, PyObject* args);
PyObject* Series_nb_add(PyObject* a, PyObject* b);
PyObject* Series_nb_sub(PyObject* a, PyObject* b);
PyObject* Series_nb_mul(PyObject* a, PyObject* b);
PyObject* Series_nb_true_divide(PyObject* a, PyObject* b);
PyObject* Series_nb_floor_divide(PyObject* a, PyObject* b);
PyObject* Series_nb_remainder(PyObject* a, PyObject* b);
PyObject* Series_nb_power(PyObject* a, PyObject* b, PyObject* modulus);
PyObject* Series_richcompare(PyObject* self, PyObject* other, int op);
PyObject* Series_cast(PyObject* self, PyObject* target);
PyObject* Series_prim(PyObject* self, PyObject* code);
PyObject* Series_compare(PyObject* self, PyObject* args);
PyObject* Series_logical(PyObject* self, PyObject* args);

// series/math.cpp

// series/window.cpp
PyObject* Series_rolling(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_ewm(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_rolling_sum(PyObject* self, PyObject* arg);
PyObject* Series_rolling_mean(PyObject* self, PyObject* arg);
PyObject* Series_rolling_min(PyObject* self, PyObject* arg);
PyObject* Series_rolling_max(PyObject* self, PyObject* arg);
PyObject* Series_rolling_quantile(PyObject* self, PyObject* args);
PyObject* Series_ewm_mean(PyObject* self, PyObject* arg);
PyObject* Series_ewm_std(PyObject* self, PyObject* arg);
PyObject* Series_cut(PyObject* self, PyObject* other);
PyObject* Series_qcut(PyObject* self, PyObject* arg);

// series/stats.cpp
PyObject* Series_quantile(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_median(PyObject* self, PyObject*);
PyObject* Series_variance(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_stddev(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_value_counts(PyObject* self, PyObject*);
PyObject* Series_is_sorted(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_is_in(PyObject* self, PyObject* other);
PyObject* Series_sort(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_head(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_tail(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_shift(PyObject* self, PyObject* arg);
PyObject* Series_top_k(PyObject* self, PyObject* arg);
PyObject* Series_bottom_k(PyObject* self, PyObject* arg);
PyObject* Series_sample(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_rank(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_search_sorted(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_unique(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_duplicated(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_take(PyObject* self, PyObject* seq);
PyObject* Series_filter(PyObject* self, PyObject* other);
PyObject* Series_where(PyObject* self, PyObject* args);
PyObject* Series_argsort(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_arg_sort(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_dictionary_encode(PyObject* self, PyObject*);
PyObject* Series_materialize(PyObject* self, PyObject*);
PyObject* Series_arg_true(PyObject* self, PyObject*);
PyObject* Series_arg_topk(PyObject* self, PyObject* args);
PyObject* Series_share(PyObject* self, PyObject*);
PyObject* Series_slice(PyObject* self, PyObject* args);
PyObject* Series_is_null(PyObject* self, PyObject* arg);
PyObject* Series_num_children(PyObject* self, PyObject*);
PyObject* Series_child(PyObject* self, PyObject* arg);

// series/reduce.cpp
PyObject* Series_all(PyObject* self, PyObject*);
PyObject* Series_any(PyObject* self, PyObject*);
PyObject* Series_dot(PyObject* self, PyObject* other);

// series/string.cpp
PyObject* Series_str_slice(PyObject* self, PyObject* args);
PyObject* Series_str_split(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_str_slice_stop(PyObject* self, PyObject* args);
PyObject* Series_str_zfill(PyObject* self, PyObject* arg);
PyObject* Series_str_extract(PyObject* self, PyObject* args);
PyObject* Series_str_findall(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_str_regex_replace(PyObject* self, PyObject* args);
PyObject* Series_list_get(PyObject* self, PyObject* arg);
PyObject* Series_str_case(PyObject* self, PyObject* arg);
PyObject* Series_str_is(PyObject* self, PyObject* arg);
PyObject* Series_str_repeat(PyObject* self, PyObject* arg);
PyObject* Series_str_cat(PyObject* self, PyObject* other);
PyObject* Series_str_partition(PyObject* self, PyObject* args, PyObject* kwds);
PyObject* Series_str_normalize(PyObject* self, PyObject* arg);
PyObject* Series_str_translate(PyObject* self, PyObject* args);
PyObject* Series_str_wrap(PyObject* self, PyObject* args);
PyObject* Series_dt_part(PyObject* self, PyObject* args);
PyObject* Series_dt_format(PyObject* self, PyObject* args);
PyObject* Series_dt_round(PyObject* self, PyObject* args);
PyObject* Series_dt_as_unit(PyObject* self, PyObject* args);
/// Sets the Python error of this thread's last time zone failure and returns
/// true; false when there was none.
bool raise_tz_failure();
PyObject* Series_with_timezone(PyObject* self, PyObject* arg);
PyObject* Series_tz_localize(PyObject* self, PyObject* args, PyObject* kwds);

// series/arrow.cpp
PyObject* Series_arrow_c_array(PyObject* self, PyObject* args);
PyObject* Series_arrow_c_stream(PyObject* self, PyObject* args);
Series import_arrow_column(PyObject* obj);
PyObject* vec_from_arrow(PyObject* self, PyObject* obj);
PyObject* vec_from_numpy(PyObject* self, PyObject* obj);

// series/convert.cpp
PyObject* Series_to_pylist(PyObject* self, PyObject* args);
PyObject* Series_np_parts(PyObject* self, PyObject* args);
PyObject* Series_str_into(PyObject* self, PyObject* args);
PyObject* Series_item(PyObject* self, PyObject* arg);
PyObject* Series_item_unlabelled(PyObject* self, PyObject* arg);
PyObject* vec_from_list(PyObject* self, PyObject* args);

// series/typed.cpp
// `s` made flat for the op `op`, a share of one that is; invalid with the
// Python error set when a hard limit has no room for it.
Series flat_copy(const HeldSeries& s, dstd::StringView op);
// `s` (or its materialization) read as `type` with the given parameters,
// sharing its buffers; an invalid Series when the widths differ.
Series retype_series(const HeldSeries& s, TypeId type, dataframe::TimeUnit unit,
                     dftracer::utils::dstd::StringView zone, int precision,
                     int scale, int width);
PyObject* Series_physical(PyObject* self, PyObject*);
PyObject* Series_dictionary_parts(PyObject* self, PyObject*);
PyObject* Series_null_bytes(PyObject* self, PyObject*);
PyObject* Series_plain_text(PyObject* self, PyObject*);
PyObject* Series_nulls_like(PyObject* self, PyObject* arg);
PyObject* Series_joined_dictionary(PyObject* self, PyObject*);
/// The lookup table of @ref null_mask_bytes: 8 mask bytes per validity byte.
const std::uint64_t* null_expand_table();
/// @p n bytes into @p dst, 1 where the validity bit is 0.
void expand_null_bytes(const std::uint8_t* valid, std::int64_t n,
                       std::uint8_t* dst);
/// `n` bytes, 1 where the validity bit is 0, as a new bytearray.
PyObject* null_mask_bytes(const std::uint8_t* valid, std::int64_t n);
PyObject* series_from_dictionary(PyObject* self, PyObject* args);
PyObject* Series_get_nbytes(PyObject* self, void*);
PyObject* Series_to_bytes(PyObject* self, PyObject*);
PyObject* series_retype(PyObject* self, PyObject* args);
PyObject* series_list_of(PyObject* self, PyObject* args);
PyObject* series_from_bytes(PyObject* self, PyObject* obj);
PyObject* series_nulls(PyObject* self, PyObject* args);
PyObject* series_positions(PyObject* self, PyObject* args);
PyObject* number_rows(PyObject* self, PyObject* args);
PyObject* group_distinct(PyObject* self, PyObject* args);
PyObject* unstack_positions(PyObject* self, PyObject* args);
PyObject* unstack_columns(PyObject* self, PyObject* args);
PyObject* tz_set_search_path(PyObject* self, PyObject* arg);

}  // namespace dftracer::utils::python::frame::series_detail

#endif  // DFTRACER_UTILS_PYTHON_FRAME_SERIES_DETAIL_H
