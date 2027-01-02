// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/kernels/rows.h>
#include <dftracer/utils/dstd/compiler.h>
#include <dftracer/utils/python/core/api_methods.h>
#include <dftracer/utils/python/core/errors.h>
#include <dftracer/utils/python/core/scalar_helpers.h>
#include <dftracer/utils/python/frame/series_detail.h>

#include <array>
#include <cstdint>

namespace dftracer::utils::python::core::api {

namespace {

using dataframe::Series;
using frame::series_detail::counted;
using frame::series_detail::Held;
using frame::series_detail::HeldSeries;
using frame::series_detail::kernel;
using frame::series_detail::make_series;
using frame::series_detail::named_like;
using frame::series_detail::scalar_to_py;
using frame::series_detail::without_gil;

const char* args_name(Args a) {
    switch (a) {
        case Args::None:
            return "NONE";
        case Args::Scalar:
            return "SCALAR";
        case Args::Number2:
            return "NUMBER2";
        case Args::Str:
            return "STR";
        case Args::Str2:
            return "STR2";
        case Args::Int:
            return "INT";
    }
    return "";
}

const char* result_name(Result r) {
    switch (r) {
        case Result::Same:
            return "SAME";
        case Result::Bool:
            return "BOOL";
        case Result::Int:
            return "INT";
        case Result::Float:
            return "FLOAT";
        case Result::Str:
            return "STR";
        case Result::Any:
            return "ANY";
        case Result::I64:
            return "I64";
        case Result::F64:
            return "F64";
        case Result::Scalar:
            return "SCALAR";
        case Result::Element:
            return "ELEMENT";
    }
    return "";
}

std::size_t arg_count(Args a) {
    switch (a) {
        case Args::None:
            return 0;
        case Args::Scalar:
            return 1;
        case Args::Number2:
        case Args::Str2:
            return 2;
        case Args::Str:
        case Args::Int:
            return 1;
    }
    return 0;
}

dftu_op_tok arg_token(Args a) {
    switch (a) {
        case Args::Str:
        case Args::Str2:
            return DFTU_TOK_STR;
        case Args::Int:
            return DFTU_TOK_I64;
        default:
            return DFTU_TOK_SCALAR;
    }
}

// The function of a row's registry op, found on first use and checked once
// against the tokens of the row: a series in, `arg_count` scalars, a series
// out. Null, with a Python error set, when the op does not match.
std::array<dftu_op_generic_fn, ROW_COUNT> g_bound{};

DFTRACER_UTILS_NOINLINE dftu_op_generic_fn bind_fn(std::size_t id) {
    const Row& row = ROWS[id];
    const dftu_op_desc* d = dftu_op_find(row.op);
    dftu_op_tok want_result = DFTU_TOK_SERIES;
    switch (row.result) {
        case Result::I64:
            want_result = DFTU_TOK_I64;
            break;
        case Result::F64:
            want_result = DFTU_TOK_F64;
            break;
        case Result::Scalar:
        case Result::Element:
            want_result = DFTU_TOK_SCALAR;
            break;
        default:
            break;
    }
    bool ok = d && DFTU_OP_SIG_RET(d->sig) == want_result &&
              DFTU_OP_SIG_ARG(d->sig, 0) == DFTU_TOK_SERIES;
    const std::size_t n = arg_count(row.args);
    for (std::size_t i = 0; ok && i < 3; ++i) {
        const dftu_op_tok want = i < n ? arg_token(row.args) : DFTU_TOK_NONE;
        ok = DFTU_OP_SIG_ARG(d->sig, i + 1) == want;
    }
    if (!ok) {
        PyErr_Format(PyExc_RuntimeError,
                     "api.def row %s.%s does not match the signature of op %s",
                     row.cls, row.name, row.op);
        return nullptr;
    }
    g_bound[id] = d->fn;
    return d->fn;
}

inline dftu_op_generic_fn bound_fn(std::size_t id) {
    if (dftu_op_generic_fn fn = g_bound[id]) return fn;
    return bind_fn(id);
}

}  // namespace

namespace {

// The Python object for the column a row's op returned: the error the row names
// when the op refused the column, and under the name of the source.
PyObject* finish(const Row& row, Series&& out, const Series& source) {
    if (!out.valid() && frame::series_detail::raise_tz_failure())
        return nullptr;
    if (!out.valid() && row.err[0] != '\0')
        return frame::series_detail::invalid_result(core::g_dft_value_error,
                                                    "%s", row.err);
    return make_series(named_like(std::move(out), source));
}

bool takes_regex(const Row& row) {
    const dstd::StringView op = row.op;
    return op == "dftu.series.str_matches" ||
           op == "dftu.series.str_count_matches";
}

// A str argument as the C ABI takes it; the bytes belong to the Python object.
struct StrArg {
    const char* data = nullptr;
    std::int32_t size = 0;

    bool set(PyObject* o) {
        Py_ssize_t n = 0;
        data = PyUnicode_AsUTF8AndSize(o, &n);
        size = static_cast<std::int32_t>(n);
        return data != nullptr;
    }
};

// An element of a Bool column is a bool, as it is a bool in `to_list`.
PyObject* element_to_py(const dftu_scalar& v, const Series& source) {
    if (v.kind == DFTU_SCALAR_TAG_I64 &&
        source.type() == dataframe::TypeId::Bool)
        return PyBool_FromLong(v.value.i != 0);
    return scalar_to_py(v);
}

}  // namespace

PyObject* run_value_noargs(std::size_t id, PyObject* self) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    if (dstd::StringView(ROWS[id].name) == "n_unique") {
        const auto count = without_gil(*a, [&] {
            return dataframe::named("n_unique", dataframe::try_nunique(*a));
        });
        if (count) return PyLong_FromLongLong(*count);
        core::set_py_error(count.error());
        return nullptr;
    }
    if (dstd::StringView(ROWS[id].name) == "mode") {
        const auto top = without_gil(*a, [&] {
            return dataframe::named("mode", dataframe::try_mode(*a->handle()));
        });
        if (top) return element_to_py(*top, *a);
        core::set_py_error(top.error());
        return nullptr;
    }
    dftu_op_generic_fn op = bound_fn(id);
    if (!op) return nullptr;
    switch (ROWS[id].result) {
        case Result::I64: {
            auto fn =
                reinterpret_cast<std::int64_t (*)(const dftu_series*)>(op);
            const auto out = counted(*a, [&] { return fn(a->handle()); });
            return out ? PyLong_FromLongLong(*out) : nullptr;
        }
        case Result::F64: {
            if (!dataframe::has_numbers(a->type())) {
                const dstd::StringView name = ROWS[id].name;
                return scalar_to_py(dataframe::refused_reduction(
                    name.substr(0, name.find('_')), a->type()));
            }
            auto fn = reinterpret_cast<double (*)(const dftu_series*)>(op);
            const auto out = counted(*a, [&] { return fn(a->handle()); });
            return out ? PyFloat_FromDouble(*out) : nullptr;
        }
        default: {
            auto fn = reinterpret_cast<dftu_scalar (*)(const dftu_series*)>(op);
            const dftu_scalar v =
                without_gil(*a, [&] { return fn(a->handle()); });
            return ROWS[id].result == Result::Element ? element_to_py(v, *a)
                                                      : scalar_to_py(v);
        }
    }
}

PyObject* run_op_noargs(std::size_t id, PyObject* self) {
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    // The row-selecting ops move the labels with the rows.
    if (a->has_index()) {
        const dstd::StringView name = ROWS[id].name;
        if (name == "drop_nulls")
            return make_series(
                kernel(*a, [&] { return dataframe::try_drop_nulls(*a); }));
        if (name == "drop_nans")
            return make_series(
                kernel(*a, [&] { return dataframe::try_drop_nans(*a); }));
        if (name == "reverse")
            return make_series(
                kernel(*a, [&] { return dataframe::try_reverse(*a); }));
    }
    dftu_op_generic_fn op = bound_fn(id);
    if (!op) return nullptr;
    auto fn = reinterpret_cast<dftu_series* (*)(const dftu_series*)>(op);
    return finish(ROWS[id], kernel(*a, [&] { return Series{fn(a->handle())}; }),
                  *a);
}

PyObject* run_op(std::size_t id, PyObject* self, PyObject* args, PyObject* kw) {
    const Row& row = ROWS[id];
    Held held_a(self);
    HeldSeries* a = held_a.get();
    if (!a) return nullptr;
    dftu_op_generic_fn op = bound_fn(id);
    if (!op) return nullptr;
    auto one_arg = [&](PyObject*& value) {
        if (!kw && PyTuple_GET_SIZE(args) == 1) {
            value = PyTuple_GET_ITEM(args, 0);
            return true;
        }
        const char* const names[1] = {row.kw[0]};
        return parse_kw_for<"O">(row.name, args, kw, names, &value);
    };
    auto two_args = [&](PyObject*& first, PyObject*& second) {
        if (!kw && PyTuple_GET_SIZE(args) == 2) {
            first = PyTuple_GET_ITEM(args, 0);
            second = PyTuple_GET_ITEM(args, 1);
            return true;
        }
        const char* const names[2] = {row.kw[0], row.kw[1]};
        return parse_kw_for<"OO">(row.name, args, kw, names, &first, &second);
    };
    switch (row.args) {
        case Args::None:
            return run_op_noargs(id, self);
        case Args::Scalar: {
            PyObject* value = nullptr;
            if (!one_arg(value)) return nullptr;
            dftu_scalar s{};
            if (!py_to_op_scalar(row.op, value, &s)) return nullptr;
            auto fn = reinterpret_cast<dftu_series* (*)(const dftu_series*,
                                                        dftu_scalar)>(op);
            return finish(
                row, kernel(*a, [&] { return Series{fn(a->handle(), s)}; }),
                *a);
        }
        case Args::Number2: {
            PyObject* lo = nullptr;
            PyObject* hi = nullptr;
            if (!two_args(lo, hi)) return nullptr;
            dftu_scalar slo{}, shi{};
            if (!py_to_scalar(lo, &slo) || !py_to_scalar(hi, &shi))
                return nullptr;
            auto fn =
                reinterpret_cast<dftu_series* (*)(const dftu_series*,
                                                  dftu_scalar, dftu_scalar)>(
                    op);
            return finish(
                row,
                kernel(*a, [&] { return Series{fn(a->handle(), slo, shi)}; }),
                *a);
        }
        case Args::Str: {
            PyObject* value = nullptr;
            if (!one_arg(value)) return nullptr;
            StrArg s;
            if (!s.set(value)) return nullptr;
            auto fn =
                reinterpret_cast<dftu_series* (*)(const dftu_series*,
                                                  const char*, std::int32_t)>(
                    op);
            Series out = kernel(
                *a, [&] { return Series{fn(a->handle(), s.data, s.size)}; });
            if (!out.valid() && takes_regex(row) &&
                frame::series_detail::raise_pattern_failure(
                    *a,
                    dstd::StringView(s.data, static_cast<std::size_t>(s.size))))
                return nullptr;
            return finish(row, std::move(out), *a);
        }
        case Args::Str2: {
            PyObject* first = nullptr;
            PyObject* second = nullptr;
            if (!two_args(first, second)) return nullptr;
            StrArg s1, s2;
            if (!s1.set(first) || !s2.set(second)) return nullptr;
            auto fn = reinterpret_cast<
                dftu_series* (*)(const dftu_series*, const char*, std::int32_t,
                                 const char*, std::int32_t)>(op);
            return finish(
                row,
                kernel(*a,
                       [&] {
                           return Series{fn(a->handle(), s1.data, s1.size,
                                            s2.data, s2.size)};
                       }),
                *a);
        }
        case Args::Int: {
            PyObject* value = nullptr;
            if (!one_arg(value)) return nullptr;
            const long long n = PyLong_AsLongLong(value);
            if (n == -1 && PyErr_Occurred()) return nullptr;
            auto fn = reinterpret_cast<dftu_series* (*)(const dftu_series*,
                                                        std::int64_t)>(op);
            return finish(
                row,
                kernel(*a,
                       [&] {
                           return Series{
                               fn(a->handle(), static_cast<std::int64_t>(n))};
                       }),
                *a);
        }
    }
    return nullptr;
}

PyObject* rows_as_tuple() {
    PyObject* out = PyTuple_New(ROW_COUNT);
    if (!out) return nullptr;
    for (std::size_t i = 0; i < ROW_COUNT; ++i) {
        const Row& r = ROWS[i];
        const std::size_t n = arg_count(r.args);
        PyObject* kws = PyTuple_New(static_cast<Py_ssize_t>(n));
        if (!kws) {
            Py_DECREF(out);
            return nullptr;
        }
        for (std::size_t k = 0; k < n; ++k)
            PyTuple_SET_ITEM(kws, static_cast<Py_ssize_t>(k),
                             PyUnicode_FromString(r.kw[k]));
        PyObject* row =
            Py_BuildValue("(ssssssOOss)", r.cls, r.name, r.op,
                          args_name(r.args), result_name(r.result), "KEEP",
                          r.on_expr ? Py_True : Py_False, kws, r.err, r.doc);
        Py_DECREF(kws);
        if (!row) {
            Py_DECREF(out);
            return nullptr;
        }
        PyTuple_SET_ITEM(out, static_cast<Py_ssize_t>(i), row);
    }
    return out;
}

}  // namespace dftracer::utils::python::core::api
