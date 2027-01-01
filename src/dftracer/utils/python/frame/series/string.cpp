// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/duql/pattern_engine.h>
#include <dftracer/utils/python/core/errors.h>
#include <dftracer/utils/python/frame/series_detail.h>

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace dftracer::utils::python::frame::series_detail {

namespace {

// A slice method that takes two integers; `second` is the default of the last.
template <Series (Series::*Method)(std::int64_t, std::int64_t) const>
PyObject* str_slice_with(PyObject* self, PyObject* args, const char* format,
                         long long second) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        long long first = 0;
        if (!PyArg_ParseTuple(args, format, &first, &second)) return nullptr;
        return make_series(kernel(a, [&] {
            return call_method<Method>(a, static_cast<std::int64_t>(first),
                                       static_cast<std::int64_t>(second));
        }));
    });
}

}  // namespace

bool raise_pattern_failure(const Series& a, dstd::StringView pattern) {
    const bool bytes =
        dataframe::narrow_varwidth_type(a.type()) == TypeId::Binary;
    const auto re = duql::compile_regex(pattern, false, false, bytes);
    if (re) return false;
    const dstd::String text =
        dstd::fmt<"Invalid pattern at offset {}: {} in '{}'">(
            re.error().offset, re.error().message, pattern);
    PyErr_SetString(core::g_dft_value_error, text.c_str());
    return true;
}

PyObject* regex_result(Series&& out, const Series& a, dstd::StringView pattern,
                       const char* message) {
    if (!out.valid() && !PyErr_Occurred() && raise_pattern_failure(a, pattern))
        return nullptr;
    return series_or_error(std::move(out), message);
}

PyObject* Series_str_slice(PyObject* self, PyObject* args) {
    return str_slice_with<&Series::str_slice>(self, args, "L|L", -1);
}
PyObject* Series_str_slice_stop(PyObject* self, PyObject* args) {
    return str_slice_with<&Series::str_slice_stop>(self, args, "LL", 0);
}
PyObject* Series_str_zfill(PyObject* self, PyObject* arg) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        long long width = PyLong_AsLongLong(arg);
        if (width == -1 && PyErr_Occurred()) return nullptr;
        return make_series(kernel(
            a, [&] { return a.str_zfill(static_cast<std::int64_t>(width)); }));
    });
}
PyObject* Series_str_extract(PyObject* self, PyObject* args) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        PyObject* pat = nullptr;
        long long group = 1;
        if (!PyArg_ParseTuple(args, "O|L", &pat, &group)) return nullptr;
        dstd::StringView pattern;
        if (!as_str_view(pat, &pattern)) return nullptr;
        if (group < 0) {
            PyErr_SetString(PyExc_ValueError,
                            "str_extract: group must be >= 0");
            return nullptr;
        }
        return regex_result(
            kernel(a,
                   [&] {
                       return a.str_extract(pattern,
                                            static_cast<std::int64_t>(group));
                   }),
            a, pattern,
            "str_extract: not a String column, or the pattern has no such "
            "group");
    });
}
PyObject* Series_str_findall(PyObject* self, PyObject* args, PyObject* kwds) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        PyObject* pat = nullptr;
        long long group = 0;
        if (!parse_kw<"O|L">(args, kwds, {"pattern", "group"}, &pat, &group))
            return nullptr;
        dstd::StringView pattern;
        if (!as_str_view(pat, &pattern)) return nullptr;
        return regex_result(
            kernel(a,
                   [&] {
                       return a.str_findall(pattern,
                                            static_cast<std::int64_t>(group));
                   }),
            a, pattern,
            "str_findall: not a String column, or the pattern has no such "
            "group");
    });
}
PyObject* Series_str_regex_replace(PyObject* self, PyObject* args) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        PyObject *pat = nullptr, *to = nullptr;
        if (!PyArg_ParseTuple(args, "OO", &pat, &to)) return nullptr;
        dstd::StringView pattern, repl;
        if (!as_str_view(pat, &pattern) || !as_str_view(to, &repl))
            return nullptr;
        return regex_result(
            kernel(a, [&] { return a.str_regex_replace(pattern, repl); }), a,
            pattern,
            "str_regex_replace: not a String column, or the replacement is "
            "invalid");
    });
}

// A kernel of one integer argument that refuses a column with `refusal`.
template <class Call>
PyObject* int_kernel(PyObject* self, PyObject* arg, const char* refusal,
                     Call call) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        const long long value = PyLong_AsLongLong(arg);
        if (value == -1 && PyErr_Occurred()) return nullptr;
        return series_or_error(kernel(a, [&] { return call(a, value); }),
                               refusal);
    });
}

PyObject* Series_list_get(PyObject* self, PyObject* arg) {
    return int_kernel(self, arg, "list_get: not a List column",
                      [](const Series& a, long long index) {
                          return a.list_get(static_cast<std::int64_t>(index));
                      });
}

// A kernel of one small integer code, checked against its range.
template <class Call>
PyObject* code_kernel(PyObject* self, PyObject* arg, long first, long last,
                      const char* range_error, const char* refusal, Call call) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        const long code = PyLong_AsLong(arg);
        if (code == -1 && PyErr_Occurred()) return nullptr;
        if (code < first || code > last) {
            PyErr_SetString(PyExc_ValueError, range_error);
            return nullptr;
        }
        return series_or_error(
            kernel(a, [&] { return call(a, static_cast<std::int32_t>(code)); }),
            refusal);
    });
}

PyObject* Series_str_case(PyObject* self, PyObject* arg) {
    return code_kernel(
        self, arg, DFTU_STR_CAPITALIZE, DFTU_STR_CASEFOLD,
        "str_case: code must be 0 (capitalize), 1 (title), "
        "2 (swapcase) or 3 (casefold)",
        "str_case: not a String column",
        [](const Series& a, std::int32_t code) { return a.str_case(code); });
}
PyObject* Series_str_is(PyObject* self, PyObject* arg) {
    return code_kernel(
        self, arg, DFTU_STR_ALNUM, DFTU_STR_TITLE,
        "str_is: code must be 0..8 (alnum, alpha, digit, "
        "decimal, numeric, space, lower, upper, title)",
        "str_is: not a String column",
        [](const Series& a, std::int32_t code) { return a.str_is(code); });
}
PyObject* Series_str_normalize(PyObject* self, PyObject* arg) {
    return code_kernel(self, arg, DFTU_NORM_NFC, DFTU_NORM_NFKD,
                       "str_normalize: form must be 0 (NFC) to 3 (NFKD)",
                       "str_normalize: not a String column",
                       [](const Series& a, std::int32_t form) {
                           return a.str_normalize(form);
                       });
}
PyObject* Series_str_repeat(PyObject* self, PyObject* arg) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        const long long n = PyLong_AsLongLong(arg);
        if (n == -1 && PyErr_Occurred()) return nullptr;
        if (n < 0) {
            PyErr_SetString(PyExc_ValueError, "str_repeat: n must be >= 0");
            return nullptr;
        }
        return series_or_error(
            kernel(a,
                   [&] { return a.str_repeat(static_cast<std::int64_t>(n)); }),
            "str_repeat: not a String column");
    });
}
PyObject* Series_str_cat(PyObject* self, PyObject* other) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        Held held_b(other, Held::Required, a.is_own());
        HeldSeries* b = held_b.get();
        if (!b) return nullptr;
        return series_or_error(
            kernel({a, *b}, [&] { return a.str_cat(*b); }),
            "str_cat: both must be String columns of one length "
            "with the same row labels");
    });
}
PyObject* Series_str_split(PyObject* self, PyObject* args, PyObject* kwds) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        PyObject* sep_obj = nullptr;
        long long n = 0;
        int from_right = 0;
        if (!parse_kw<"O|Lp">(args, kwds, {"sep", "n", "from_right"}, &sep_obj,
                              &n, &from_right))
            return nullptr;
        dstd::StringView sep;
        if (!as_str_view(sep_obj, &sep)) return nullptr;
        return series_or_error(kernel(a,
                                      [&] {
                                          return a.str_split(
                                              sep, static_cast<std::int64_t>(n),
                                              from_right != 0);
                                      }),
                               "str_split: not a String column");
    });
}
PyObject* Series_str_partition(PyObject* self, PyObject* args, PyObject* kwds) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        PyObject* sep_obj = nullptr;
        int from_right = 0;
        if (!parse_kw<"O|p">(args, kwds, {"sep", "from_right"}, &sep_obj,
                             &from_right))
            return nullptr;
        dstd::StringView sep;
        if (!as_str_view(sep_obj, &sep)) return nullptr;
        if (sep.empty()) {
            PyErr_SetString(PyExc_ValueError, "str_partition: empty separator");
            return nullptr;
        }
        return series_or_error(
            kernel(a, [&] { return a.str_partition(sep, from_right != 0); }),
            "str_partition: not a String column");
    });
}
PyObject* Series_str_translate(PyObject* self, PyObject* args) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        PyObject* from_obj = nullptr;
        PyObject* to_obj = nullptr;
        if (!PyArg_ParseTuple(args, "OO", &from_obj, &to_obj)) return nullptr;
        Held held_from(from_obj, Held::Required, a.is_own());
        HeldSeries* from = held_from.get();
        if (!from) return nullptr;
        Held held_to(to_obj, Held::Required, a.is_own());
        HeldSeries* to = held_to.get();
        if (!to) return nullptr;
        return series_or_error(
            kernel({a, *from, *to},
                   [&] { return a.str_translate(*from, *to); }),
            "str_translate: not a String column, or the table is "
            "not one distinct codepoint per key");
    });
}
PyObject* Series_str_wrap(PyObject* self, PyObject* args) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        long long width = 0;
        int flags = 0;
        if (!PyArg_ParseTuple(args, "Li", &width, &flags)) return nullptr;
        if (width < 1) {
            PyErr_SetString(PyExc_ValueError, "str_wrap: width must be >= 1");
            return nullptr;
        }
        return series_or_error(kernel(a,
                                      [&] {
                                          return a.str_wrap(
                                              static_cast<std::int64_t>(width),
                                              flags);
                                      }),
                               "str_wrap: not a String column, or bad flags");
    });
}

// Sets the Python error of the last time zone failure of this thread and
// returns true; false when there was none. A name that is in no zone
// directory is a KeyError, as zoneinfo and pytz; every other failure is a
// ValueError, as pandas' AmbiguousTimeError, NonExistentTimeError and
// OutOfBoundsDatetime.
bool raise_tz_failure() {
    const char* text = nullptr;
    const std::int32_t kind = dftu_tz_take_error(&text);
    if (kind == DFTU_TZ_ERROR_NONE) return false;
    if (kind == DFTU_TZ_ERROR_UNKNOWN_ZONE)
        PyErr_SetString(PyExc_KeyError, text);
    else
        PyErr_SetString(core::g_dft_value_error, text);
    return true;
}

namespace {

// The result of a date or time kernel: the time zone failure when there was
// one, else a ValueError with `refusal` for a column the kernel refused.
PyObject* time_series_or_error(Series&& out, const char* refusal) {
    if (!out.valid() && raise_tz_failure()) return nullptr;
    return series_or_error(std::move(out), refusal);
}

bool is_time_unit(int unit) {
    return unit >= DFTU_TIME_UNIT_SECOND && unit <= DFTU_TIME_UNIT_NANO;
}

}  // namespace

PyObject* Series_dt_part(PyObject* self, PyObject* args) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        int part = 0;
        int unit = DFTU_TIME_UNIT_MICRO;
        if (!PyArg_ParseTuple(args, "i|i", &part, &unit)) return nullptr;
        if (part < DFTU_DT_YEAR || part > DFTU_DT_EPOCH_DAYS) {
            PyErr_SetString(PyExc_ValueError, "dt_part: code must be 0..16");
            return nullptr;
        }
        if (!is_time_unit(unit)) {
            PyErr_SetString(PyExc_ValueError, "dt_part: unit must be 0..3");
            return nullptr;
        }
        return time_series_or_error(
            kernel(a, [&] { return a.dt_part(part, unit); }),
            "dt_part: not a Timestamp, Date, Duration or Int64 column");
    });
}
PyObject* Series_dt_format(PyObject* self, PyObject* args) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        PyObject* fmt_obj = nullptr;
        int unit = DFTU_TIME_UNIT_MICRO;
        if (!PyArg_ParseTuple(args, "O|i", &fmt_obj, &unit)) return nullptr;
        dstd::StringView fmt;
        if (!as_str_view(fmt_obj, &fmt)) return nullptr;
        if (!is_time_unit(unit)) {
            PyErr_SetString(PyExc_ValueError, "dt_format: unit must be 0..3");
            return nullptr;
        }
        Series out = kernel(a, [&] {
            return a.dt_format(fmt, static_cast<dataframe::TimeUnit>(unit));
        });
        if (!out.valid() && !PyErr_Occurred() && !raise_tz_failure()) {
            dstd::String msg = "dt_format: invalid format '";
            msg.append(fmt);
            msg.append("' or not a Timestamp, Date or Int64 column");
            PyErr_SetString(core::g_dft_value_error, msg.c_str());
        }
        return out.valid() ? make_series(std::move(out)) : nullptr;
    });
}
PyObject* Series_dt_round(PyObject* self, PyObject* args) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        long long every = 0;
        int mode = 0;
        if (!PyArg_ParseTuple(args, "Li", &every, &mode)) return nullptr;
        if (every <= 0) {
            PyErr_SetString(PyExc_ValueError,
                            "dt_round: every must be positive");
            return nullptr;
        }
        if (mode < DFTU_DT_FLOOR || mode > DFTU_DT_ROUND) {
            PyErr_SetString(PyExc_ValueError,
                            "dt_round: mode must be 0 (floor), 1 (ceil) or 2 "
                            "(round)");
            return nullptr;
        }
        return time_series_or_error(
            kernel(a,
                   [&] {
                       return a.dt_round(static_cast<std::int64_t>(every),
                                         mode);
                   }),
            "dt_round: not a Timestamp, Duration or Int64 column");
    });
}

PyObject* Series_dt_as_unit(PyObject* self, PyObject* args) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        int unit = 0;
        int mode = DFTU_DT_UNIT_FLOOR;
        if (!PyArg_ParseTuple(args, "i|i", &unit, &mode)) return nullptr;
        if (!is_time_unit(unit)) {
            PyErr_SetString(PyExc_ValueError, "dt_as_unit: unit must be 0..3");
            return nullptr;
        }
        if (mode < DFTU_DT_UNIT_FLOOR || mode > DFTU_DT_UNIT_POLARS) {
            PyErr_SetString(PyExc_ValueError,
                            "dt_as_unit: mode must be 0 (floor) or 1 (polars)");
            return nullptr;
        }
        const dataframe::TypeId id = a.type();
        if (id != dataframe::TypeId::Timestamp &&
            id != dataframe::TypeId::Duration) {
            PyErr_SetString(core::g_dft_value_error,
                            "dt_as_unit: not a Timestamp or Duration column");
            return nullptr;
        }
        return series_or_error(
            kernel(a,
                   [&] {
                       return a.dt_as_unit(
                           static_cast<dataframe::TimeUnit>(unit), mode);
                   }),
            "dt_as_unit: a value does not fit 64 bits in the finer unit");
    });
}

PyObject* Series_with_timezone(PyObject* self, PyObject* arg) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        dstd::StringView tz;
        if (!as_str_view(arg, &tz)) return nullptr;
        return time_series_or_error(
            kernel(a, [&] { return a.with_timezone(tz); }),
            "with_timezone: not a Timestamp column");
    });
}

PyObject* Series_tz_localize(PyObject* self, PyObject* args, PyObject* kwds) {
    return with_held(self, [&](HeldSeries& a) -> PyObject* {
        PyObject* tz_obj = nullptr;
        int ambiguous = DFTU_TZ_AMBIGUOUS_RAISE;
        int nonexistent = DFTU_TZ_NONEXISTENT_RAISE;
        long long shift = 0;
        if (!core::parse_kw<"O|iiL:dt_tz_localize">(
                args, kwds, {"tz", "ambiguous", "nonexistent", "shift"},
                &tz_obj, &ambiguous, &nonexistent, &shift))
            return nullptr;
        dstd::StringView tz;
        if (!as_str_view(tz_obj, &tz)) return nullptr;
        if (ambiguous < DFTU_TZ_AMBIGUOUS_RAISE ||
            ambiguous > DFTU_TZ_AMBIGUOUS_INFER ||
            nonexistent < DFTU_TZ_NONEXISTENT_RAISE ||
            nonexistent > DFTU_TZ_NONEXISTENT_SHIFT) {
            PyErr_SetString(
                PyExc_ValueError,
                "dt_tz_localize: ambiguous must be 0..4 and nonexistent "
                "0..4");
            return nullptr;
        }
        if (a.type() != dataframe::TypeId::Timestamp) {
            PyErr_SetString(core::g_dft_value_error,
                            "dt_tz_localize: not a Timestamp column");
            return nullptr;
        }
        return time_series_or_error(
            kernel(a,
                   [&] {
                       return a.tz_localize(tz, ambiguous, nonexistent,
                                            static_cast<std::int64_t>(shift));
                   }),
            "dt_tz_localize failed");
    });
}

}  // namespace dftracer::utils::python::frame::series_detail
