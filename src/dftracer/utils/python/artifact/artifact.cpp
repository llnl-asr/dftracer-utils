// SPDX-License-Identifier: MIT
#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <dftracer/utils/artifact/artifact.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/python/artifact/artifact.h>
#include <dftracer/utils/python/core/call.h>
#include <dftracer/utils/python/core/errors.h>
#include <dftracer/utils/python/core/in_use.h>
#include <dftracer/utils/python/core/list_helpers.h>
#include <dftracer/utils/python/core/method.h>
#include <dftracer/utils/python/core/runtime_mixin.h>
#include <dftracer/utils/python/core/type_helpers.h>
#include <dftracer/utils/python/frame/dataframe.h>
#include <dftracer/utils/python/frame/lazyframe.h>

#include <atomic>
#include <cstdint>
#include <new>
#include <utility>

using namespace dftracer::utils;

using artifact::File;
using artifact::Item;
using artifact::OpenOptions;
using artifact::TableOptions;
using artifact::Writer;
using python::core::InUse;
using python::core::parse_kw;
using python::core::py_unwrap;
using python::core::release_gil;

namespace {

struct FileObject {
    PyObject_HEAD dstd::Optional<File> file;
};

struct WriterObject {
    PyObject_HEAD dstd::Optional<Writer> writer;
    std::atomic<bool> busy;
};

PyTypeObject FileType = {.ob_base = PyVarObject_HEAD_INIT(NULL, 0)};
PyTypeObject WriterType = {.ob_base = PyVarObject_HEAD_INIT(NULL, 0)};

struct Text {
    const char *data = nullptr;
    Py_ssize_t size = 0;

    dstd::StringView view() const {
        return dstd::StringView(data, static_cast<std::size_t>(size));
    }
};

bool as_count(PyObject *obj, dstd::Optional<std::uint64_t> &out) {
    if (obj == Py_None) return true;
    const unsigned long long value = PyLong_AsUnsignedLongLong(obj);
    if (value == static_cast<unsigned long long>(-1) && PyErr_Occurred())
        return false;
    out = value;
    return true;
}

/// The object of the File or the Writer that `open` gives.
template <class Object, class T, class Open>
PyObject *open_object(PyTypeObject *type, dstd::Optional<T> Object::*member,
                      Open open) {
    dstd::Optional<T> opened;
    if (!run_blocking([&] { opened.emplace(py_unwrap(open())); }))
        return nullptr;
    auto *self = reinterpret_cast<Object *>(type->tp_alloc(type, 0));
    if (!self) {
        release_gil([&] { opened.reset(); });
        return nullptr;
    }
    new (&(self->*member)) dstd::Optional<T>(std::move(opened));
    return reinterpret_cast<PyObject *>(self);
}

/* File */

PyObject *File_new(PyTypeObject *type, PyObject *args, PyObject *kwds) {
    const char *path = nullptr;
    int trusted = 0;
    if (!parse_kw<"yp">(args, kwds, {"path", "trusted"}, &path, &trusted))
        return nullptr;
    const OpenOptions options{.is_trusted = trusted != 0};
    return open_object(type, &FileObject::file,
                       [&] { return File::open(path, options); });
}

void File_dealloc(FileObject *self) {
    using Held = dstd::Optional<File>;
    release_gil([&] { self->file.~Held(); });
    Py_TYPE(self)->tp_free(reinterpret_cast<PyObject *>(self));
}

PyObject *item_tuple(const Item &item) {
    PyObject *num_partitions =
        item.num_partitions ? PyLong_FromUnsignedLongLong(*item.num_partitions)
                            : Py_NewRef(Py_None);
    if (!num_partitions) return nullptr;
    const auto size = [](dstd::StringView text) {
        return static_cast<Py_ssize_t>(text.size());
    };
    return Py_BuildValue("(s#s#KKKLKNs#s#)", item.name.data(), size(item.name),
                         item.kind_name.data(), size(item.kind_name),
                         static_cast<unsigned long long>(item.rows),
                         static_cast<unsigned long long>(item.columns),
                         static_cast<unsigned long long>(item.size),
                         static_cast<long long>(item.created_us),
                         static_cast<unsigned long long>(item.partition_count),
                         num_partitions, item.engine.data(), size(item.engine),
                         item.meta.data(), size(item.meta));
}

PyObject *File_items(FileObject *self, PyObject *) {
    return list_from(self->file->items(), item_tuple);
}

PyObject *File_table(FileObject *self, PyObject *args) {
    Text name;
    if (!PyArg_ParseTuple(args, "s#:table", &name.data, &name.size))
        return nullptr;
    dstd::Optional<dataframe::LazyFrame> plan;
    if (!run_blocking(
            [&] { plan.emplace(py_unwrap(self->file->table(name.view()))); }))
        return nullptr;
    return python::frame::wrap_lazyframe(std::move(*plan));
}

PyObject *File_read(FileObject *self, PyObject *args) {
    Text name;
    if (!PyArg_ParseTuple(args, "s#:read", &name.data, &name.size))
        return nullptr;
    dstd::Vector<std::uint8_t> bytes;
    if (!run_blocking_r(
            [&] { return py_unwrap(self->file->bytes(name.view())); }, bytes))
        return nullptr;
    return PyBytes_FromStringAndSize(
        reinterpret_cast<const char *>(bytes.data()),
        static_cast<Py_ssize_t>(bytes.size()));
}

PyMethodDef File_methods[] = {
    {"items", DFTRACER_UTILS_PYCFUNCTION(File_items), METH_NOARGS,
     "One (name, kind, rows, columns, size, created_us, partition_count,\n"
     "num_partitions, engine, meta) per item."},
    {"table", DFTRACER_UTILS_PYCFUNCTION(File_table), METH_VARARGS,
     "table(name)\n\nThe table as a plan, which keeps the file open."},
    {"read", DFTRACER_UTILS_PYCFUNCTION(File_read), METH_VARARGS,
     "read(name)\n\nThe bytes of an item that is no table."},
    {NULL, NULL, 0, NULL}};

/* Writer */

PyObject *Writer_new(PyTypeObject *type, PyObject *args, PyObject *kwds) {
    const char *path = nullptr;
    if (!parse_kw<"y">(args, kwds, {"path"}, &path)) return nullptr;
    PyObject *self = open_object(type, &WriterObject::writer,
                                 [&] { return Writer::open(path); });
    if (self)
        new (&reinterpret_cast<WriterObject *>(self)->busy)
            std::atomic<bool>(false);
    return self;
}

void Writer_dealloc(WriterObject *self) {
    using Held = dstd::Optional<Writer>;
    release_gil([&] { self->writer.~Held(); });
    Py_TYPE(self)->tp_free(reinterpret_cast<PyObject *>(self));
}

/// Runs @p change on the open writer with the GIL released.
template <class Change>
PyObject *change_writer(WriterObject *self, Change change) {
    InUse use(self->busy);
    if (!use.held()) {
        PyErr_SetString(python::core::g_dft_error,
                        "the artifact writer is in use by another thread");
        return nullptr;
    }
    if (!run_blocking([&] { py_unwrap(change(*self->writer)); }))
        return nullptr;
    Py_RETURN_NONE;
}

PyObject *Writer_add_table(WriterObject *self, PyObject *args, PyObject *kwds) {
    Text name;
    Text meta;
    PyObject *table = nullptr;
    PyObject *partition = nullptr;
    PyObject *num_partitions = nullptr;
    if (!parse_kw<"s#Os#OO:add_table">(
            args, kwds,
            {"name", "table", "meta", "partition", "num_partitions"},
            &name.data, &name.size, &table, &meta.data, &meta.size, &partition,
            &num_partitions))
        return nullptr;
    TableOptions options;
    options.meta = meta.view();
    if (!as_count(partition, options.partition) ||
        !as_count(num_partitions, options.num_partitions))
        return nullptr;
    if (PyObject_TypeCheck(table, python::frame::lazyframe_binding().base)) {
        const dataframe::LazyFrame *held = python::frame::lazyframe_of(table);
        if (!held) return nullptr;
        // Another thread can drop the plan object, and the copy holds the
        // Python functions of the plan until the GIL is back.
        const dataframe::LazyFrame plan = *held;
        return change_writer(self, [&](Writer &writer) {
            return writer.add_table(name.view(), plan, options);
        });
    }
    dataframe::DataFrame frame;
    if (!python::frame::unwrap_dataframe(table, frame)) return nullptr;
    return change_writer(self, [&](Writer &writer) {
        return writer.add_table(name.view(), frame, options);
    });
}

PyObject *Writer_add_note(WriterObject *self, PyObject *args) {
    Text name;
    Text text;
    if (!PyArg_ParseTuple(args, "s#s#:add_note", &name.data, &name.size,
                          &text.data, &text.size))
        return nullptr;
    return change_writer(self, [&](Writer &writer) {
        return writer.add_note(name.view(), text.view());
    });
}

PyObject *Writer_add_blob(WriterObject *self, PyObject *args) {
    Text name;
    Text media_type;
    PyObject *data = nullptr;
    // Only bytes: another thread can change the content of any other buffer
    // while the GIL is away.
    if (!PyArg_ParseTuple(args, "s#Ss#:add_blob", &name.data, &name.size, &data,
                          &media_type.data, &media_type.size))
        return nullptr;
    const dstd::Span<const std::uint8_t> blob(
        reinterpret_cast<const std::uint8_t *>(PyBytes_AS_STRING(data)),
        static_cast<std::size_t>(PyBytes_GET_SIZE(data)));
    return change_writer(self, [&](Writer &writer) {
        return writer.add_blob(name.view(), blob, media_type.view());
    });
}

PyObject *Writer_remove(WriterObject *self, PyObject *args) {
    Text name;
    if (!PyArg_ParseTuple(args, "s#:remove", &name.data, &name.size))
        return nullptr;
    return change_writer(
        self, [&](Writer &writer) { return writer.remove(name.view()); });
}

PyObject *Writer_commit(WriterObject *self, PyObject *) {
    return change_writer(self, [](Writer &writer) { return writer.commit(); });
}

PyMethodDef Writer_methods[] = {
    {"add_table", DFTRACER_UTILS_PYCFUNCTION(Writer_add_table),
     METH_VARARGS | METH_KEYWORDS,
     "add_table(name, table, meta, partition, num_partitions)\n\n"
     "Add a DataFrame, or the rows of a LazyFrame. meta is JSON text."},
    {"add_note", DFTRACER_UTILS_PYCFUNCTION(Writer_add_note), METH_VARARGS,
     "add_note(name, text)"},
    {"add_blob", DFTRACER_UTILS_PYCFUNCTION(Writer_add_blob), METH_VARARGS,
     "add_blob(name, data, media_type)"},
    {"remove", DFTRACER_UTILS_PYCFUNCTION(Writer_remove), METH_VARARGS,
     "remove(name)\n\nTake the item out of the list."},
    {"commit", DFTRACER_UTILS_PYCFUNCTION(Writer_commit), METH_NOARGS,
     "Make every change visible at once."},
    {NULL, NULL, 0, NULL}};

PyObject *compact_py(PyObject *, PyObject *args) {
    const char *path = nullptr;
    if (!PyArg_ParseTuple(args, "y:_artifact_compact", &path)) return nullptr;
    if (!run_blocking(
            [&] { py_unwrap(artifact::compact(dstd::PathView(path))); }))
        return nullptr;
    Py_RETURN_NONE;
}

PyObject *verify_py(PyObject *, PyObject *args) {
    const char *path = nullptr;
    if (!PyArg_ParseTuple(args, "y:_artifact_verify", &path)) return nullptr;
    artifact::Report report;
    if (!run_blocking_r(
            [&] { return py_unwrap(artifact::verify(dstd::PathView(path))); },
            report))
        return nullptr;
    return pair_steal(str_list_from(report.items), [&] {
        return list_from(report.problems, [](const auto &problem) {
            // The text can hold a path that is no UTF-8.
            PyObject *text = fs_name_str(problem.text);
            if (!text) return static_cast<PyObject *>(nullptr);
            return Py_BuildValue("(s#N)", problem.item.data(),
                                 static_cast<Py_ssize_t>(problem.item.size()),
                                 text);
        });
    });
}

PyMethodDef VERIFY_DEF = {
    "_artifact_verify", verify_py, METH_VARARGS,
    "_artifact_verify(path) -> (items, problems)\n\nThe names of the items "
    "that were checked, and an (item, text) pair per problem."};

PyMethodDef COMPACT_DEF = {
    "_artifact_compact", compact_py, METH_VARARGS,
    "_artifact_compact(path) -> None\n\nWrite the artifact file again without "
    "the bytes that no item uses."};

}  // namespace

int dftracer::utils::python::artifact::init_artifact(PyObject *m) {
    FileType.tp_name = "dftracer.utils.dftracer_utils_ext.ArtifactFile";
    FileType.tp_basicsize = sizeof(FileObject);
    FileType.tp_dealloc = reinterpret_cast<destructor>(File_dealloc);
    FileType.tp_flags = Py_TPFLAGS_DEFAULT;
    FileType.tp_doc =
        "ArtifactFile(path, trusted)\n"
        "--\n"
        "\n"
        "The artifact file at the bytes path, as it is now. With trusted a\n"
        "filter skips what the bounds in the file rule out. Use\n"
        "dftracer.utils.Artifact, which wraps it.\n";
    FileType.tp_methods = File_methods;
    FileType.tp_new = File_new;

    WriterType.tp_name = "dftracer.utils.dftracer_utils_ext.ArtifactWriter";
    WriterType.tp_basicsize = sizeof(WriterObject);
    WriterType.tp_dealloc = reinterpret_cast<destructor>(Writer_dealloc);
    WriterType.tp_flags = Py_TPFLAGS_DEFAULT;
    WriterType.tp_doc =
        "ArtifactWriter(path)\n"
        "--\n"
        "\n"
        "The items of one commit to the artifact file at the bytes path.\n"
        "Dropped without a commit, it changes nothing.\n";
    WriterType.tp_methods = Writer_methods;
    WriterType.tp_new = Writer_new;

    if (register_type(m, &FileType, "ArtifactFile") < 0) return -1;
    if (register_type(m, &WriterType, "ArtifactWriter") < 0) return -1;
    if (add_function(m, COMPACT_DEF) < 0) return -1;
    return add_function(m, VERIFY_DEF);
}
