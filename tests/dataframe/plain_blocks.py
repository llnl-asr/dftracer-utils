# SPDX-License-Identifier: MIT
"""plain_blocks.py <extension> <list> [<part>/<parts>]: no method of Series and
DataFrame asks for memory by its input in a way that ends the process when it is
refused, neither the native ones nor those of the public classes ("public." in
front), and none of the calls that read a Python list or buffer ("python." in
front). The list has the places that still do, as test_plain_blocks.cpp says.
Needs an extension built with DFTRACER_UTILS_TEST_PROBES.
"""

import array
import ast
import collections
import datetime
import functools
import importlib.util
import inspect
import os
import sys
import types
from pathlib import Path

# The threads of a pool take the parts of an operation in any order, and the
# places that ask then differ from run to run.
os.environ["DFTRACER_UTILS_THREADS"] = "1"

ROOT = Path(__file__).resolve().parents[2]
# Past 4 << 17 rows the engine takes no other path.
TINY, FEW, SOME, MANY, MOST = 100, 100_000, 250_000, 540_000, 800_000
LEAST_BYTES = 64 << 10
# What small blocks grow by from FEW rows when they follow the rows. A bitmap
# grows by more.
LEAST_GROWTH = {SOME: 16 << 10, MANY: 40 << 10, MOST: 64 << 10}
# The sum of a place that counts, the same bytes a row in both.
LEAST_PLACE = {MANY: 43 << 10, MOST: 64 << 10}
# The slowest methods. They ask for memory at the same places with SOME rows as
# with MANY, so they get the smaller input.
SLOW = {
    "DataFrame.asof",
    "DataFrame.compare_agg",
    "DataFrame.gap_fill",
    "DataFrame.interval",
    "DataFrame.window",
    "public.DataFrame.compare_agg",
    "public.DataFrame.corr",
    "public.DataFrame.corrwith",
    "public.DataFrame.cov",
    "public.DataFrame.dot",
    "public.DataFrame.duplicated",
    "public.DataFrame.gap_fill",
    "public.DataFrame.interval",
    "public.DataFrame.is_duplicated",
    "public.DataFrame.is_unique",
}
# Their small blocks grow in steps, which only the most rows tell from a growth
# with the rows.
STEPPED = {"public.DataFrame.nunique", "public.DataFrame.union"}
# As in test_plain_blocks.cpp.
IS_EACH_PLACE_KNOWN = sys.platform == "darwin"


def load(extension):
    name = "dftracer.utils.dftracer_utils_ext"
    spec = importlib.util.spec_from_file_location(name, extension)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    sys.path.insert(0, str(ROOT / "python"))
    return module


ext = load(sys.argv[1])

from dftracer.utils import DataFrame, Series, col  # noqa: E402

EPOCH = datetime.datetime(2020, 1, 1)


@functools.lru_cache
def mixed(rows):
    """A permutation of the rows."""
    return [i * 7919 % rows for i in range(rows)]


def chunked(column):
    n = len(column)
    return DataFrame({"x": column}).lazy().collect(batch_size=n // 4)["x"]


def times(n):
    return [EPOCH + datetime.timedelta(seconds=v) for v in range(n)]


def floats(n):
    """Floats with nulls and NaNs."""
    return [
        None if i % 31 == 5 else float("nan") if i % 37 == 11 else v % 1000 / 8
        for i, v in enumerate(mixed(n))
    ]


KINDS = {
    "int": lambda n: Series(mixed(n)),
    "few_ints": lambda n: Series([v % 7 for v in mixed(n)]),
    "float_nulls": lambda n: Series(floats(n)),
    "text": lambda n: Series([f"{v:x}-a" for v in mixed(n)]),
    "few_texts": lambda n: Series([f"{v % 7} a" for v in mixed(n)]),
    "long_text": lambda n: Series([f"a text of more than 32 bytes, row {v}" for v in mixed(n)]),
    "bool": lambda n: Series([v % 3 == 0 for v in mixed(n)]),
    "time": lambda n: Series([EPOCH + datetime.timedelta(seconds=v) for v in mixed(n)]),
    "view": lambda n: Series(mixed(n + 1)).filter(Series([True] * n + [False])),
    "text_view": lambda n: Series(
        [f"a text of more than 32 bytes, row {v}" for v in mixed(n + 1)]
    ).filter(Series([True] * n + [False])),
    "chunked": lambda n: chunked(Series(mixed(n))),
    "dictionary": lambda n: Series([f"{v % 7} a" for v in mixed(n)]).dictionary_encode(),
    "list": lambda n: Series([[v] * (v % 4) for v in mixed(n)]),
    "text_list": lambda n: Series([[f"{v:x}-a"] for v in mixed(n)]),
    "struct": lambda n: Series([{"a": v, "b": str(v)} for v in mixed(n)]),
    "indexed": lambda n: Series(mixed(n), index=[str(v) for v in mixed(n)]),
    "time_indexed": lambda n: Series(mixed(n), index=times(n)),
    "half": lambda n: Series(floats(n)).cast("float16"),
    "chunked_text_nulls": lambda n: chunked(
        Series([None if v % 2 else f"a text of more than 32 bytes, row {v}" for v in mixed(n)])
    ),
    "one_long_text": lambda n: Series(["a\u00e9 1" * n] + ["a 1"] * (n - 1)),
}
# The layouts for the methods of the public classes, most of which call native
# ones. The first table has no row labels, so an operation makes them.
PUBLIC_KINDS = (
    "int",
    "float_nulls",
    "text",
    "bool",
    "time",
    "list",
    "indexed",
    "time_indexed",
)


class Input:
    """A column of one layout, and the table that has it as "x"."""

    def __init__(self, kind, n):
        self.n = n
        self.x = KINDS[kind](n)
        plain = self.x.reset_index(drop=True) if self.x.index_names() else self.x
        self.mask = Series([i % 3 != 1 for i in range(n)])
        self.rows = list(range(n - 1, -1, -1))
        self.items = self.x.to_list()
        self.table = DataFrame(
            {
                "id": mixed(n),
                "k": [v % (n // 20 + 1) for v in mixed(n)],
                "few": [v % 7 for v in mixed(n)],
                "ts": [i * 10 for i in range(n)],
                "end": [i * 10 + 5 for i in range(n)],
                "x": plain,
            }
        )
        if kind == "time_indexed":
            self.table = self.table.with_column("when", Series(times(n))).set_index("when")


# Arguments that mean something for a method, where a value of the right type
# does not.
WINDOW = ("running_sum", "id", 0, "w", None, 0.0, False, 0, 0, None, 0.0, False)
ARGUMENTS = {
    "_cast": lambda i: (11,),
    "fill_nan": lambda i: (0.0,),
    "clip": lambda i: (3, i.n // 2),
    "is_between": lambda i: (3, i.n // 2),
    "cut": lambda i: (Series([0.0, 10.0, 1000.0, 1e12]),),
    "qcut": lambda i: (4,),
    "search_sorted": lambda i: (i.x,),
    "take": lambda i: (i.rows,),
    "where": lambda i: (i.mask, i.x),
    "filter": lambda i: (i.mask,),
    "_filter_positions": lambda i: (i.mask,),
    "_arg_topk": lambda i: (i.n * 3 // 4, True),
    "top_k": lambda i: (i.n * 3 // 4,),
    "bottom_k": lambda i: (i.n * 3 // 4,),
    "head": lambda i: (i.n * 3 // 4,),
    "tail": lambda i: (i.n * 3 // 4,),
    "sample": lambda i: (i.n * 3 // 4,),
    "slice": lambda i: (i.n // 8, i.n // 2),
    "str_extract": lambda i: ("([0-9]+)",),
    "str_slice": lambda i: (1, 9),
    "str_slice_stop": lambda i: (1, 9),
    "str_pad_start": lambda i: (40,),
    "str_pad_end": lambda i: (40,),
    "str_zfill": lambda i: (40,),
    "str_center": lambda i: (40,),
    "str_repeat": lambda i: (2,),
    "str_wrap": lambda i: (20, 0),
    "str_translate": lambda i: (Series(["a", "1"]), Series(["b", None])),
    "dt_round": lambda i: (1_000_000, 0),
    "dt_format": lambda i: ("%F %T",),
    "with_timezone": lambda i: ("UTC",),
    "dt_tz_localize": lambda i: ("UTC",),
    "list_get": lambda i: (0,),
    "child": lambda i: (0,),
    "select": lambda i: ("k", "x"),
    "_select_at": lambda i: ([5, 1],),
    "_with_data_columns": lambda i: ({5: i.table["x"]},),
    "DataFrame.rename": lambda i: ({"x": "y"},),
    "with_column": lambda i: ("new", i.table["x"]),
    "sort_by": lambda i: ("x",),
    "sort_by_multi": lambda i: (["k", "x"],),
    "topk": lambda i: ("x", i.n * 3 // 4),
    "concat": lambda i: (i.table, i.table),
    "unpivot": lambda i: (["x"], ["k", "few"]),
    "melt": lambda i: (["x"], ["k", "few"]),
    "explode": lambda i: ("x",),
    "unnest": lambda i: ("x",),
    "to_dummies": lambda i: ("few",),
    "pivot": lambda i: ("k", "few", "id"),
    "window": lambda i: (["k"], ["id"], [WINDOW]),
    "gap_fill": lambda i: (["few"], "ts", 10, ["id"], "locf"),
    "asof": lambda i: (i.table, "ts", ["few"], "backward", None),
    "join": lambda i: (i.table, "id"),
    "with_index": lambda i: (["id"],),
    "query": lambda i: ("few > 3",),
    "_nulls_like": lambda i: (i.n,),
    "interval": lambda i: (i.table, "id", "ts", "end", [], False),
    "group_by_dynamic": lambda i: ("ts", 100),
    "_group_transform": lambda i: ("k", "cumsum"),
    "reduce": lambda i: ("max",),
    "_reduce_specs": lambda i: ("max",),
    "compare_agg": lambda i: (i.table, 1),
    "partition_id": lambda i: ("k", 4),
    "hash_partition": lambda i: ("k", 4),
    "__contains__": lambda i: ("x",),
    "__getitem__": lambda i: ("x",),
    "column_index": lambda i: ("x",),
    "with_row_index": lambda i: ("row",),
    "is_null_at": lambda i: (0,),
    "item": lambda i: (0,),
    "_item_unlabelled": lambda i: (0,),
    "shift": lambda i: (3,),
}
SKIPPED = {
    "__buffer__": "gives a view of the column",
    "lazy": "makes a plan and reads no rows",
    "ewm": "makes a plan and reads no rows",
    "group_by": "makes a plan and reads no rows",
    "_str_into": "writes to an array of the caller",
    "_np_parts": "gives arrays that numpy has to be there for",
    "_decimal": "is a property",
    "_reindex": "is private to the label code of the public classes",
    "_align": "is private to the label code of the public classes",
    "_align_rows": "is private to the label code of the public classes",
    "_locate": "is private to the label code of the public classes",
    "_locate_range": "is private to the label code of the public classes",
    "_index_level": "is private to the label code of the public classes",
    "_with_index": "is private to the label code of the public classes",
    "_replace": "takes the columns of another table",
    "_group_agg_expr": "takes expressions",
    "__arrow_c_array__": "gives buffers over the Arrow interface",
    "__arrow_c_stream__": "gives buffers over the Arrow interface",
}


def by_annotation(annotation, name, i):
    """An argument that an annotation of the stub allows."""
    if name in ("alpha", "q"):
        return 0.5
    if annotation == "DataFrame":
        return i.table
    if annotation in ("_Scalar", "Operand", "_SeriesOrScalar"):
        return 3
    if "Series" in annotation:
        return i.x
    if annotation.startswith("int"):
        return 5 if name == "window" else 1 if name in ("n", "unit") else 0
    if annotation.startswith(("float", "bool")):
        return 3
    if annotation.startswith("object"):
        return i.x
    if annotation.startswith("str"):
        return "a"
    raise LookupError(f"no argument for {name}: {annotation}")


def methods():
    """The methods of both classes with a call for each, from the stub."""
    stub = ast.parse((ROOT / "python/dftracer/utils/dftracer_utils_ext.pyi").read_text())
    for cls in stub.body:
        if not isinstance(cls, ast.ClassDef) or cls.name not in ("Series", "DataFrame"):
            continue
        seen = set()
        for f in cls.body:
            if not isinstance(f, ast.FunctionDef) or f.name in seen or f.name in SKIPPED:
                continue
            marks = [ast.unparse(d) for d in f.decorator_list]
            if "property" in marks or any(m.endswith(".setter") for m in marks):
                continue
            seen.add(f.name)
            yield cls.name, f.name, required(f)


def required(f):
    args = f.args.posonlyargs + f.args.args
    args = args[1 : len(args) - len(f.args.defaults)]
    return [(a.arg, ast.unparse(a.annotation)) for a in args]


class Keywords(dict):
    """The last argument of a call that has keyword ones."""


PUBLIC_ARGUMENTS = {
    "public.add_prefix": lambda i: ("a",),
    "public.add_suffix": lambda i: ("a",),
    "public.agg": lambda i: ("max",),
    "public.aggregate": lambda i: ("max",),
    "public.asfreq": lambda i: ("1h",),
    "public.at_time": lambda i: ("00:00",),
    "public.between_time": lambda i: ("00:00", "12:00"),
    "public.gather": lambda i: (i.rows,),
    "public.get_level_values": lambda i: (0,),
    "public.isin": lambda i: ([3, 4],),
    "public.mask": lambda i: (i.mask,),
    "public.reindex": lambda i: (i.rows,),
    "public.replace": lambda i: (3, 4),
    "public.transform": lambda i: ("abs",),
    "public.tz_localize": lambda i: ("UTC",),
    "public.where": lambda i: (i.mask,),
    "public.Series.asof": lambda i: (3,),
    "public.Series.astype": lambda i: ("float64",),
    "public.Series.cast": lambda i: ("float64",),
    "public.Series.case_when": lambda i: ([(i.mask, 3)],),
    "public.Series.clear": lambda i: (),
    "public.Series.fillna": lambda i: (3,),
    "public.Series.get": lambda i: (3,),
    "public.Series.repeat": lambda i: (2,),
    "public.Series.set_axis": lambda i: (i.rows,),
    "public.Series.xs": lambda i: ("3",),
    "public.Series.explode": lambda i: (),
    "public.Series.drop": lambda i: ([0],),
    "public.Series.is_in": lambda i: ([3, 4],),
    "public.Series.compare_series": lambda i: (i.x, 2),
    "public.DataFrame.align": lambda i: (i.table, Keywords(axis=0)),
    "public.DataFrame.asof": lambda i: (i.table, "ts"),
    "public.DataFrame.assign": lambda i: (),
    "public.DataFrame.astype": lambda i: ({"few": "float64"},),
    "public.DataFrame.cast": lambda i: ({"few": "float64"},),
    "public.DataFrame.bottom_k": lambda i: (i.n * 3 // 4, Keywords(by="id")),
    "public.DataFrame.top_k": lambda i: (i.n * 3 // 4, Keywords(by="id")),
    "public.DataFrame.item": lambda i: (0, "x"),
    "public.DataFrame.reindex_like": lambda i: (i.table,),
    "public.DataFrame.rename": lambda i: ({"x": "y"},),
    "public.DataFrame.drop": lambda i: ("k",),
    "public.DataFrame.dot": lambda i: (i.table,),
    "public.DataFrame.eval": lambda i: ("id + k",),
    "public.DataFrame.fill_null": lambda i: (0,),
    "public.DataFrame.fillna": lambda i: (0,),
    "public.DataFrame.filter": lambda i: (i.mask,),
    "public.DataFrame.first": lambda i: (f"{i.n // 11}s",),
    "public.DataFrame.last": lambda i: (f"{i.n // 11}s",),
    "public.DataFrame.take": lambda i: (i.rows,),
    "public.DataFrame.gather_every": lambda i: (2,),
    "public.DataFrame.get": lambda i: ("x",),
    "public.DataFrame.get_column": lambda i: ("x",),
    "public.DataFrame.get_column_index": lambda i: ("x",),
    "public.DataFrame.group_by": lambda i: ("few",),
    "public.DataFrame.hstack": lambda i: ({"new": i.table["x"]},),
    "public.DataFrame.insert": lambda i: (0, "new", i.table["x"]),
    "public.DataFrame.is_sorted": lambda i: ("id",),
    "public.DataFrame.join_asof": lambda i: (i.table, "ts"),
    "public.DataFrame.interval": lambda i: (i.table, "id", "ts", "end"),
    "public.DataFrame.melt": lambda i: (["id"], ["k", "few"]),
    "public.DataFrame.unpivot": lambda i: (["id"], ["k", "few"]),
    "public.DataFrame.merge": lambda i: (i.table, "inner", "id"),
    "public.DataFrame.nlargest": lambda i: (i.n * 3 // 4, "id"),
    "public.DataFrame.nsmallest": lambda i: (i.n * 3 // 4, "id"),
    "public.DataFrame.partition_by": lambda i: ("few",),
    "public.DataFrame.pivot": lambda i: ("k", "few", "id"),
    "public.DataFrame.pivot_table": lambda i: ("id", "k", "few"),
    "public.DataFrame.remove": lambda i: (i.mask,),
    "public.DataFrame.row": lambda i: (3,),
    "public.DataFrame.sample": lambda i: (3,),
    "public.DataFrame.select": lambda i: ("k", "x"),
    "public.DataFrame.select_seq": lambda i: ("k", "x"),
    "public.DataFrame.set_axis": lambda i: ([f"c{c}" for c in range(len(i.table.columns))],),
    "public.DataFrame.set_index": lambda i: ("id",),
    "public.DataFrame.sort": lambda i: ("k",),
    "public.DataFrame.sort_values": lambda i: ("k",),
    "public.DataFrame.union": lambda i: (i.table,),
    "public.DataFrame.vstack": lambda i: (i.table,),
    "public.DataFrame.with_columns": lambda i: (),
    "public.DataFrame.with_columns_seq": lambda i: (),
    "public.DataFrame.xs": lambda i: (3,),
}
PER_ROW = "makes or calls Python objects for each row"
PLAN = "makes a plan and reads no rows"
FILE = "writes a file"
FOREIGN = "gives an object of another library"
LABELS = "changes labels that the inputs do not have"
PUBLIC_SKIPPED = {
    "apply": PER_ROW,
    "applymap": PER_ROW,
    "map": PER_ROW,
    "pipe": "calls its argument",
    "pop": "a Series refuses it, and drop is the same for a table",
    "combine": "calls its argument",
    "items": PER_ROW,
    "iter_rows": PER_ROW,
    "iter_columns": PER_ROW,
    "iter_slices": PER_ROW,
    "iterrows": PER_ROW,
    "itertuples": PER_ROW,
    "rows": PER_ROW,
    "to_dict": PER_ROW,
    "to_dicts": PER_ROW,
    "to_list": PER_ROW,
    "tolist": PER_ROW,
    "to_csv": PER_ROW,
    "to_html": PER_ROW,
    "to_json": PER_ROW,
    "to_markdown": PER_ROW,
    "to_records": PER_ROW,
    "to_string": PER_ROW,
    "to_arrow": FOREIGN,
    "to_numpy": FOREIGN,
    "to_pandas": FOREIGN,
    "to_polars": FOREIGN,
    "to_feather": FILE,
    "to_parquet": FILE,
    "write": FILE,
    "write_csv": FILE,
    "write_ipc": FILE,
    "write_parquet": FILE,
    "write_table": FILE,
    "write_trace": FILE,
    "lazy": PLAN,
    "ewm": PLAN,
    "expanding": PLAN,
    "rolling": PLAN,
    "group_by": PLAN,
    "groupby": PLAN,
    "resample": PLAN,
    "window": PLAN,
    "droplevel": LABELS,
    "reorder_levels": LABELS,
    "set_names": LABELS,
    "swaplevel": LABELS,
    "tz_convert": LABELS,
    "unstack": LABELS,
    "stack": LABELS,
    "T": "turns each row into a column",
    "transpose": "turns each row into a column",
    "swapaxes": "turns each row into a column",
    "squeeze": "gives its input",
}


def public_methods():
    """The Python methods of the public classes, with a call for each."""
    for cls in (Series, DataFrame):
        for name in sorted(dir(cls)):
            f = inspect.getattr_static(cls, name)
            if name.startswith("_") or not isinstance(f, types.FunctionType):
                continue
            if name in PUBLIC_SKIPPED:
                continue
            args = list(inspect.signature(f).parameters.values())[1:]
            needed = [
                (a.name, str(a.annotation))
                for a in args
                if a.default is a.empty and a.kind is a.POSITIONAL_OR_KEYWORD
            ]
            yield f"public.{cls.__name__}", name, needed


# The calls that make a column of a Python list or buffer.
MAKERS = {
    "python.series_from_list": lambda i: ext._series_from_list(i.items),
    "python.series_from_numpy": lambda i: ext._series_from_numpy(
        array.array("q", i.rows), bytes(row % 3 == 0 for row in i.rows)
    ),
    "python.is_in_list": lambda i: i.table.lazy().filter(col("x").is_in(i.items)),
    "python.lazy_take": lambda i: i.table.lazy().take(i.rows),
    "python.frame_from_bytes": lambda i: ext._dataframe_from_bytes(i.table.to_bytes()),
}


REFUSALS = (TypeError, ValueError, RuntimeError, LookupError, OverflowError, BufferError)


def make_call(cls, name, params, i):
    if cls == "python":
        return functools.partial(MAKERS[f"{cls}.{name}"], i)
    target = i.x if cls.endswith("Series") else i.table
    if cls.startswith("public."):
        shared = PUBLIC_ARGUMENTS.get(f"public.{name}", ARGUMENTS.get(name))
        given = PUBLIC_ARGUMENTS.get(f"{cls}.{name}", shared)
    else:
        given = ARGUMENTS.get(f"{cls}.{name}", ARGUMENTS.get(name))
    if given:
        args = list(given(i))
    else:
        args = [by_annotation(annotation, param, i) for param, annotation in params]
    if cls.startswith("public."):
        keywords = args.pop() if args and isinstance(args[-1], Keywords) else {}
        return functools.partial(getattr(target, name), *args, **keywords)
    # The method of the extension, not one that a public class puts over it.
    native = getattr(getattr(ext, cls), name)
    return lambda: native(target, *args)


def measure(call, has_frames=False):
    """The largest and the sum of the plain blocks of a call, and for each place
    its largest, its sum, whether it is an ending and its frames, if asked for."""
    ext._plain_blocks_start()
    try:
        out = call()
    finally:
        largest, total, sites = ext._plain_blocks_stop()
    del out
    frames = ext._plain_blocks_frames if has_frames else lambda _: ""
    return largest, total, [(*site, frames(i)) for i, site in enumerate(sites)]


def places_text(entry, kind, n, sites):
    """The places of a call, one line each, that ask for more than a little."""
    return "".join(
        f"{entry} {kind} {n} {largest} {total}{frames}\n"
        for largest, total, is_ending, frames in sites
        if is_ending or total >= LEAST_BYTES // 16
    )


def engine_part(frames):
    """The frames up to the extension. The interpreter's own can change from
    call to call."""
    return frames[: frames.rfind("dftracer_utils")]


def is_plain(low, high, n):
    return high[0] >= LEAST_BYTES or high[1] >= low[1] + LEAST_GROWTH[n]


def count_places(low, high, n):
    """How many places ask for a mapped block or open an EndingScope in a call
    with n rows, as test_plain_blocks.cpp counts. `low` is one with FEW rows."""
    endings = sum(is_ending for _, _, is_ending, _ in high[2])
    if not is_plain(low, high, n):
        return endings
    before = collections.Counter()
    if n == SOME:
        for _, total, _, frames in low[2]:
            before[engine_part(frames)] += total
    blocks = sum(
        total >= LEAST_PLACE[n]
        if n in LEAST_PLACE
        else total >= min(LEAST_BYTES, before[engine_part(frames)] + LEAST_GROWTH[n])
        for _, total, _, frames in high[2]
    )
    return endings + max(1, blocks)


def read_list(path, kinds):
    known = {}
    for line in Path(path).read_text().splitlines():
        if line.startswith(("Series.", "DataFrame.", "public.", "python.")):
            name, counts = line.split(":")
            for count in counts.split():
                kind, places = count.split("=")
                if kind in kinds:
                    known[name, kind] = int(places)
    return known


def main():
    part, parts = map(int, sys.argv[3].split("/")) if len(sys.argv) > 3 else (0, 1)
    # The parts have as many of the kinds that run more methods.
    kinds = sorted(KINDS, key=lambda kind: kind not in PUBLIC_KINDS)[part::parts]
    known = read_list(sys.argv[2], kinds)
    native, public = list(methods()), list(public_methods())
    native += [(*entry.split("."), None) for entry in MAKERS]
    errors, ran = [], set()
    places = os.environ.get("DFTRACER_UTILS_TEST_PLACES")
    places = open(places, "a") if places else None
    # The first call on many rows starts the thread pool, whose memory is not of the rows.
    Series(mixed(MANY)) // 3
    for kind in kinds:
        tiny, few, some, many = (Input(kind, n) for n in (TINY, FEW, SOME, MANY))
        most = Input(kind, MOST) if kind in PUBLIC_KINDS else None
        for cls, name, params in native + (public if kind in PUBLIC_KINDS else []):
            entry = f"{cls}.{name}"
            try:
                make_call(cls, name, params, tiny)()
            except REFUSALS:
                continue
            ran.add(entry)
            large = some if entry in SLOW else most if entry in STEPPED else many
            calls = [make_call(cls, name, params, i) for i in (few, large)]
            low = measure(calls[0]) if entry in STEPPED else (0, 0, [])
            high = measure(calls[1])
            if high[1] < LEAST_GROWTH[large.n]:
                low = high
            elif entry not in STEPPED:
                low = measure(calls[0])
            # Only the places of a slow method are compared by their frames, whose
            # names take longer than most calls.
            if places or (entry in SLOW and is_plain(low, high, SOME)):
                low, high = (measure(call, True) for call in calls)
            count = count_places(low, high, large.n)
            listed = known.pop((entry, kind), None)
            if places:
                print("=", entry, kind, count, file=places)
                if count:
                    places.write(places_text(entry, kind, FEW, low[2]))
                    places.write(places_text(entry, kind, large.n, high[2]))
            if listed is None and count == 0:
                errors.append(f"{entry} {kind} is new: add it to the list with 0")
            elif bool(count) == bool(listed) and (count < listed or not IS_EACH_PLACE_KNOWN):
                # A step for each partition comes less often on few processors.
                continue
            elif count > (listed or 0):
                high = measure(calls[1], True)
                worst = max(high[2], key=lambda site: (site[2], site[1]))
                errors.append(
                    f"{entry} {kind} has {count} places, not {listed or 0}, that cannot hear a "
                    f"refusal, of {high[0]} bytes at most, {high[1]} in all, most of them "
                    f"from{worst[3]}"
                )
            elif count < listed:
                errors.append(f"{entry} {kind} has {count} places, not {listed}: lower it")
    errors += [f"{entry} {kind} is in the list and was not run" for entry, kind in sorted(known)]
    if part == 0:
        errors += took_no_input(native, KINDS) + took_no_input(public, PUBLIC_KINDS)
    print("\n".join(errors))
    print(f"{len(ran)} methods ran, {len(errors)} errors")
    return 1 if errors else 0


def took_no_input(calls, kinds):
    """The methods that refuse the tiny input of every layout."""
    left = {f"{cls}.{name}": (cls, name, params) for cls, name, params in calls}
    for kind in kinds:
        tiny = Input(kind, TINY)
        for entry, call in list(left.items()):
            try:
                make_call(*call, tiny)()
            except REFUSALS:
                continue
            del left[entry]
    return sorted(f"{entry} took no input" for entry in left)


if __name__ == "__main__":
    sys.exit(main())
