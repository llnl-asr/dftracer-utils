// SPDX-License-Identifier: MIT
#include <dftracer/utils/arrow/arrow.h>
#include <dftracer/utils/arrow/stream.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/python/core/arrow_helpers.h>
#include <dftracer/utils/python/frame/series_detail.h>
#include <dftracer/utils/python/runtime/task_handle.h>
#include <nanoarrow/nanoarrow.h>

#include <cstdint>
#include <exception>
#include <new>
#include <utility>

namespace dftracer::utils::python::frame::series_detail {

PyObject* Series_arrow_c_array(PyObject* self, PyObject* /*args*/) {
    Series* a = as_native<Series>(self);
    if (!a) return nullptr;
    return core::array_capsules(arrow::to_arrow(*a));
}

// Import one Arrow array (any object with __arrow_c_array__) into a
// dataframe::Series. Returns an invalid Series with a Python error set on
// failure.
Series import_arrow_column(PyObject* obj) {
    PyObject* capsules = PyObject_CallMethod(obj, "__arrow_c_array__", nullptr);
    if (!capsules) return Series{};
    if (!PyTuple_Check(capsules) || PyTuple_GET_SIZE(capsules) != 2) {
        Py_DECREF(capsules);
        PyErr_SetString(PyExc_TypeError,
                        "__arrow_c_array__ must return (schema, array)");
        return Series{};
    }
    auto* schema = static_cast<ArrowSchema*>(
        PyCapsule_GetPointer(PyTuple_GET_ITEM(capsules, 0), "arrow_schema"));
    auto* array = static_cast<ArrowArray*>(
        PyCapsule_GetPointer(PyTuple_GET_ITEM(capsules, 1), "arrow_array"));
    if (!schema || !array) {
        Py_DECREF(capsules);
        return Series{};
    }
    Series col;
    guard([&] {
        // Batch::adopt takes both structs, so both capsules' destructors become
        // no-ops; the batch releases the schema and the array.
        auto imported =
            arrow::series_from_arrow(arrow::Batch::adopt(schema, array));
        if (!imported) {
            core::set_py_error(imported.error());
            return false;
        }
        col = std::move(*imported);
        return true;
    });
    Py_DECREF(capsules);
    // Text is held as 16-byte views into the Arrow buffers (see
    // dataframe_from_arrow_stream).
    if (Series views = dataframe::text_views(col); views.valid()) return views;
    return col;
}

namespace {

// A ChunkedArray has only __arrow_c_stream__: each batch becomes a chunk.
Series import_arrow_stream(PyObject* obj) {
    auto moved = core::take_arrow_stream(obj);
    if (!moved) return Series{};
    auto imported = arrow::series_from_arrow_stream(moved.get());
    if (!imported) {
        core::set_py_error(imported.error());
        return Series{};
    }
    return std::move(*imported);
}

}  // namespace

PyObject* vec_from_arrow(PyObject* /*self*/, PyObject* obj) {
    Series col = !PyObject_HasAttrString(obj, "__arrow_c_array__") &&
                         PyObject_HasAttrString(obj, "__arrow_c_stream__")
                     ? import_arrow_stream(obj)
                     : import_arrow_column(obj);
    if (!col.valid()) return nullptr;
    return make_series(std::move(col));
}

namespace {

// Map a native-byte-order buffer-protocol format code to a fixed-width TypeId.
// Rejects explicit non-native byte order (we borrow the raw bytes) and any
// non-numeric or composite format. `itemsize` disambiguates 'l'/'L' (int vs
// long) across platforms.
bool numpy_format_type(const char* fmt, Py_ssize_t itemsize, TypeId* out) {
    if (!fmt || !*fmt) return false;
    char order = *fmt;
    if (order == '@' || order == '=' || order == '<' || order == '>' ||
        order == '!') {
        if (order != '@' && order != '=') return false;
        ++fmt;
    }
    if (fmt[0] == '\0' || fmt[1] != '\0') return false;  // one type code only
    struct Code {
        char format;
        Py_ssize_t size;
        TypeId type;
    };
    static constexpr Code CODES[] = {
        {'b', 1, TypeId::Int8},    {'B', 1, TypeId::Uint8},
        {'h', 2, TypeId::Int16},   {'H', 2, TypeId::Uint16},
        {'i', 4, TypeId::Int32},   {'I', 4, TypeId::Uint32},
        {'l', 8, TypeId::Int64},   {'l', 4, TypeId::Int32},
        {'L', 8, TypeId::Uint64},  {'L', 4, TypeId::Uint32},
        {'q', 8, TypeId::Int64},   {'Q', 8, TypeId::Uint64},
        {'f', 4, TypeId::Float32}, {'d', 8, TypeId::Float64},
        {'e', 2, TypeId::Float16}, {'?', 1, TypeId::Bool}};
    for (const Code& code : CODES) {
        if (code.format == fmt[0] && code.size == itemsize) {
            *out = code.type;
            return true;
        }
    }
    return false;
}

// Drop a borrowed numpy buffer once the column's last reference is gone. Runs
// from Series destruction, which may be off the interpreter thread. After the
// interpreter exits the array is left to the process exit.
void numpy_buffer_release(void* ctx) {
    if (ctx == nullptr) return;
    dstd::UniquePtr<Py_buffer> view(static_cast<Py_buffer*>(ctx));
    dftracer::utils::python::runtime::with_gil(
        [&] { PyBuffer_Release(view.get()); });
}

}  // namespace

// Import a 1-D C-contiguous numeric numpy array (anything exposing the buffer
// protocol) into a native Series with NO pyarrow. Zero-copy borrow: the
// column's data buffer points straight at the numpy memory and holds the
// Py_buffer alive until the column is freed. On any unsupported case a Python
// error is set and NULL returned, so the Python wrapper falls back to Arrow.
PyObject* vec_from_numpy(PyObject* /*self*/, PyObject* call_args) {
    PyObject* obj = nullptr;
    PyObject* mask_obj = Py_None;
    if (!PyArg_ParseTuple(call_args, "O|O", &obj, &mask_obj)) return nullptr;
    auto view_owner = dftracer::utils::dstd::make_unique<Py_buffer>();
    Py_buffer* view = view_owner.get();
    if (PyObject_GetBuffer(obj, view,
                           PyBUF_FORMAT | PyBUF_ND | PyBUF_STRIDES) != 0) {
        return nullptr;  // no buffer protocol; error already set
    }
    TypeId type = TypeId::Int64;
    const bool contiguous =
        view->strides == nullptr || view->strides[0] == view->itemsize;
    if (view->ndim != 1 ||
        !numpy_format_type(view->format, view->itemsize, &type) ||
        !contiguous) {
        PyBuffer_Release(view);
        PyErr_SetString(
            PyExc_TypeError,
            "_series_from_numpy needs a 1-D C-contiguous fixed-width "
            "numeric array");
        return nullptr;
    }
    const std::int64_t n = view->shape ? view->shape[0] : 0;

    // A byte per row, nonzero where null.
    Py_buffer mask{};
    if (mask_obj != Py_None &&
        PyObject_GetBuffer(mask_obj, &mask, PyBUF_SIMPLE) != 0) {
        PyBuffer_Release(view);
        return nullptr;
    }
    const auto with_mask = [&](Series column) -> PyObject* {
        if (mask_obj != Py_None && column.valid()) {
            const auto* nulls = static_cast<const std::uint8_t*>(mask.buf);
            auto made = with_nulls(std::move(column), [nulls](std::int64_t i) {
                return nulls[i] != 0;
            });
            column = refused("Series", made) ? Series{} : std::move(*made);
        }
        if (mask_obj != Py_None) PyBuffer_Release(&mask);
        return column.valid()
                   ? make_series(std::move(column))
                   : invalid_result(PyExc_RuntimeError,
                                    "cannot make a column of the array");
    };
    if (mask_obj != Py_None && mask.len != n) {
        PyBuffer_Release(&mask);
        PyBuffer_Release(view);
        PyErr_SetString(PyExc_ValueError, "mask and array differ in length");
        return nullptr;
    }
    if (type == TypeId::Bool) {  // one byte per bool -> bit-packed
        auto packed = dataframe::MarkedBits::try_make(n);
        if (!refused("Series", packed)) {
            const auto* bytes = static_cast<const std::uint8_t*>(view->buf);
            for (std::int64_t i = 0; i < n; ++i) packed->set(i, bytes[i] != 0);
        }
        PyBuffer_Release(view);
        return with_mask(packed ? packed->finish() : Series{});
    }
    // An empty array has no memory to borrow (the release would not run on a
    // null/zero-length buffer), so copy the (empty) column and free the view.
    if (n == 0 || view->buf == nullptr) {
        PyBuffer_Release(view);
        return with_mask(Series::flat(type, nullptr, 0, nullptr));
    }
    // The column borrows the data, so its release gives the Py_buffer back.
    return with_mask(Series{dftu_series_new_flat_borrowed(
        static_cast<dftu_dtype>(type), view->buf, n, nullptr,
        numpy_buffer_release, view_owner.release())});
}

}  // namespace dftracer::utils::python::frame::series_detail
