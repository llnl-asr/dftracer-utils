// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_FRAME_COLUMNAR_EVAL_H
#define DFTRACER_UTILS_PYTHON_FRAME_COLUMNAR_EVAL_H

#include <Python.h>

namespace dftracer::utils::dataframe {
class Expr;
class Series;
}  // namespace dftracer::utils::dataframe

namespace dftracer::utils::python::frame {

// Register the `vec_eval(program, columns)` module function, which fuses and
// evaluates a compiled columnar expression in one parallel chunked pass.
// Returns 0 on success, -1 with the Python error set on failure.
int init_columnar_eval(PyObject* m);

// Rebuild a dataframe::Expr from a Python post-order AST list (the expr.py
// serialization). Returns false with a Python error set on a malformed AST.
// Only defined in the arrow-enabled build (returns false otherwise).
bool build_expr_from_ast(PyObject* ast, dftracer::utils::dataframe::Expr* out);

// The value list of an is_in as a Series: all strs (String); otherwise numbers,
// where a bool is 0 or 1. Ints alone are Int64, or Uint64 when one is above
// the int64 range; a float among them makes Float64. An empty list is an
// empty Int64, which matches nothing. Returns false with a Python error set.
bool is_in_series(PyObject* list, dftracer::utils::dataframe::Series* out);

}  // namespace dftracer::utils::python::frame

#endif  // DFTRACER_UTILS_PYTHON_FRAME_COLUMNAR_EVAL_H
