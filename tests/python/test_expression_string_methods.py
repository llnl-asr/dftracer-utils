# SPDX-License-Identifier: MIT
"""The expression forms of the eager ``Series.str`` methods: each gives the
eager result (values, nulls, types) and, where pandas has the method, pandas'."""

import random
import re
import unicodedata

import pytest

from dftracer.utils import DataFrame, Series, col, lit
from dftracer.utils._enums import DType
from dftracer.utils.dftracer_utils_ext import DFTUtilsError

_ALPHABET = "abcxyzABCXYZ0189 \t+-_,.|ab--,,"


def _rows(seed, n_extra=300):
    """Every length 0..130 in order, then random lengths; a null about 1 row in 7."""
    rng = random.Random(seed)
    lengths = list(range(131)) + [rng.randrange(300) for _ in range(n_extra)]
    out = []
    for n in lengths:
        out.append(
            None if rng.randrange(7) == 0 else "".join(rng.choice(_ALPHABET) for _ in range(n))
        )
    out[-1] = "q" * 129  # a long string ends the buffer
    return out


def _frame(seed=1):
    s = _rows(seed)
    t = _rows(seed + 100)[: len(s)]
    t += [None] * (len(s) - len(t))
    return DataFrame.from_dict({"s": s, "t": t[: len(s)]})


def _both(df, expr):
    """(eager frame, lazy frame) results of one expression."""
    eager = df.with_columns(out=expr)["out"].to_list()
    lazy = df.lazy().with_columns(out=expr).collect()["out"].to_list()
    assert eager == lazy
    return eager


# name -> (expression, eager Series.str call)
def _cases():
    c = col("s")
    return {
        "capitalize": (c.capitalize(), lambda s: s.str.capitalize()),
        "title": (c.title(), lambda s: s.str.title()),
        "swapcase": (c.swapcase(), lambda s: s.str.swapcase()),
        "casefold": (c.casefold(), lambda s: s.str.casefold()),
        "isalnum": (c.isalnum(), lambda s: s.str.isalnum()),
        "isalpha": (c.isalpha(), lambda s: s.str.isalpha()),
        "isdecimal": (c.isdecimal(), lambda s: s.str.isdecimal()),
        "isdigit": (c.isdigit(), lambda s: s.str.isdigit()),
        "islower": (c.islower(), lambda s: s.str.islower()),
        "isnumeric": (c.isnumeric(), lambda s: s.str.isnumeric()),
        "isspace": (c.isspace(), lambda s: s.str.isspace()),
        "istitle": (c.istitle(), lambda s: s.str.istitle()),
        "isupper": (c.isupper(), lambda s: s.str.isupper()),
        "zfill": (c.zfill(9), lambda s: s.str.zfill(9)),
        "pad": (c.pad(12, "right", "."), lambda s: s.str.pad(12, "right", ".")),
        "pad_start": (c.pad_start(11, "*"), lambda s: s.str.pad_start(11, "*")),
        "pad_end": (c.pad_end(11, "*"), lambda s: s.str.pad_end(11, "*")),
        "ljust": (c.ljust(10, "-"), lambda s: s.str.ljust(10, "-")),
        "rjust": (c.rjust(10, "-"), lambda s: s.str.rjust(10, "-")),
        "center": (c.center(13, "-"), lambda s: s.str.center(13, "-")),
        "removeprefix": (c.removeprefix("ab"), lambda s: s.str.removeprefix("ab")),
        "removesuffix": (c.removesuffix("b-"), lambda s: s.str.removesuffix("b-")),
        "repeat": (c.repeat(3), lambda s: s.str.repeat(3)),
        "slice_replace": (c.slice_replace(2, 5, "##"), lambda s: s.str.slice_replace(2, 5, "##")),
        "slice_replace_open": (
            c.slice_replace(1, None, "~"),
            lambda s: s.str.slice_replace(1, None, "~"),
        ),
        "split": (c.split(","), lambda s: s.str.split(",")),
        "rsplit": (c.rsplit(","), lambda s: s.str.rsplit(",")),
        "partition": (c.partition(","), lambda s: s.str.partition(",", expand=False)),
        "rpartition": (c.rpartition("ab"), lambda s: s.str.rpartition("ab", expand=False)),
        "extract": (c.extract("([a-z])([0-9])", 2), lambda s: s.str.extract("([a-z])([0-9])", 2)),
        "findall": (c.findall("[0-9]+"), lambda s: s.str.findall("[0-9]+")),
        "match": (c.match("[a-z]+"), lambda s: s.str.match("[a-z]+")),
        "rfind": (c.rfind("a"), lambda s: s.str.rfind("a")),
        "get": (c.get(2), lambda s: s.str.get(2)),
        "cat": (c.cat(col("t"), sep="/"), None),
        "join": (c.split(",").join("+"), lambda s: s.str.split(",").str.join("+")),
    }


@pytest.mark.parametrize("name", sorted(_cases()))
def test_expression_equals_the_eager_method(name):
    expr, eager = _cases()[name]
    df = _frame()
    got = _both(df, expr)
    if name == "cat":
        t = _rows(101)
        s = df["s"].to_list()
        want = [None if a is None or b is None else a + "/" + b for a, b in zip(s, t)]
    else:
        want = eager(df["s"]).to_list()
        want = [list(v) if isinstance(v, tuple) else v for v in want]
    assert got == want


def test_cat_matches_the_eager_cat_on_the_same_columns():
    df = _frame()
    want = df["s"].str.cat(df["t"], sep="/").to_list()
    assert _both(df, col("s").cat(col("t"), sep="/")) == want


@pytest.mark.parametrize(
    "name",
    sorted(
        set(_cases())
        - {"cat", "extract", "findall", "match", "slice_replace", "slice_replace_open"}
    ),
)
def test_expression_equals_pandas(name):
    pd = pytest.importorskip("pandas")
    expr, _ = _cases()[name]
    df = _frame()
    got = _both(df, expr)
    ps = pd.Series(df["s"].to_list(), dtype=object)
    s = ps.str
    pandas = {
        "capitalize": lambda: s.capitalize(),
        "title": lambda: s.title(),
        "swapcase": lambda: s.swapcase(),
        "casefold": lambda: s.casefold(),
        "isalnum": lambda: s.isalnum(),
        "isalpha": lambda: s.isalpha(),
        "isdecimal": lambda: s.isdecimal(),
        "isdigit": lambda: s.isdigit(),
        "islower": lambda: s.islower(),
        "isnumeric": lambda: s.isnumeric(),
        "isspace": lambda: s.isspace(),
        "istitle": lambda: s.istitle(),
        "isupper": lambda: s.isupper(),
        "zfill": lambda: s.zfill(9),
        "pad": lambda: s.pad(12, "right", "."),
        "pad_start": lambda: s.pad(11, "left", "*"),
        "pad_end": lambda: s.pad(11, "right", "*"),
        "ljust": lambda: s.ljust(10, "-"),
        "rjust": lambda: s.rjust(10, "-"),
        "center": lambda: s.center(13, "-"),
        "removeprefix": lambda: s.removeprefix("ab"),
        "removesuffix": lambda: s.removesuffix("b-"),
        "repeat": lambda: s.repeat(3),
        "split": lambda: s.split(","),
        "rsplit": lambda: s.rsplit(","),
        "partition": lambda: s.partition(",", expand=False),
        "rpartition": lambda: s.rpartition("ab", expand=False),
        "rfind": lambda: s.rfind("a"),
        "get": lambda: s.get(2),
        "join": lambda: s.split(",").str.join("+"),
    }[name]()
    want = [None if v is None or (isinstance(v, float) and v != v) else v for v in pandas.tolist()]
    want = [list(v) if isinstance(v, tuple) else v for v in want]
    # pandas gives False / a number for a null row in a few methods; compare non-null rows only.
    keep = [i for i, v in enumerate(df["s"].to_list()) if v is not None]
    assert [got[i] for i in keep] == [want[i] for i in keep]
    # And a null row is null in the expression.
    assert all(got[i] is None for i in range(len(got)) if i not in set(keep))


def test_the_regex_methods_equal_pandas_on_ascii():
    pd = pytest.importorskip("pandas")
    df = _frame()
    s = pd.Series(df["s"].to_list(), dtype=object).str
    keep = [i for i, v in enumerate(df["s"].to_list()) if v is not None]
    for expr, want in [
        (col("s").extract("([a-z])([0-9])", 2), s.extract("([a-z])([0-9])", expand=True)[1]),
        (col("s").findall("[0-9]+"), s.findall("[0-9]+")),
        (col("s").match("[a-z]+"), s.match("[a-z]+")),
    ]:
        got = _both(df, expr)
        w = [None if isinstance(v, float) and v != v else v for v in want.tolist()]
        assert [got[i] for i in keep] == [w[i] for i in keep]


def test_slice_replace_equals_pandas_on_ascii():
    pd = pytest.importorskip("pandas")
    df = _frame()
    s = pd.Series(df["s"].to_list(), dtype=object).str
    keep = [i for i, v in enumerate(df["s"].to_list()) if v is not None]
    for expr, want in [
        (col("s").slice_replace(2, 5, "##"), s.slice_replace(2, 5, "##")),
        (col("s").slice_replace(1, None, "~"), s.slice_replace(1, None, "~")),
    ]:
        got = _both(df, expr)
        assert [got[i] for i in keep] == [want.tolist()[i] for i in keep]


def test_non_ascii_text_equals_the_eager_method():
    df = DataFrame.from_dict({"s": ["café au lait", "日本", "abÉ", None, "x"]})
    for expr, eager in [
        (col("s").title(), lambda s: s.str.title()),
        (col("s").swapcase(), lambda s: s.str.swapcase()),
        (col("s").isalpha(), lambda s: s.str.isalpha()),
        (col("s").pad_start(12, "*"), lambda s: s.str.pad_start(12, "*")),
        (col("s").split(" "), lambda s: s.str.split(" ")),
    ]:
        assert _both(df, expr) == eager(df["s"]).to_list()


def test_the_types_are_the_eager_types():
    df = DataFrame.from_dict({"s": ["a,b", "c", None]})
    for expr, eager in [
        (col("s").isalpha(), lambda s: s.str.isalpha()),
        (col("s").rfind("a"), lambda s: s.str.rfind("a")),
        (col("s").split(","), lambda s: s.str.split(",")),
        (col("s").capitalize(), lambda s: s.str.capitalize()),
    ]:
        got = df.with_columns(out=expr)["out"]
        assert got.dtype == eager(df["s"]).dtype


def test_a_column_over_one_chunk_equals_eager():
    # More rows than one evaluator chunk (65536): the chunks join up.
    rng = random.Random(7)
    rows = ["".join(rng.choice("ab,Cd 9") for _ in range(rng.randrange(20))) for _ in range(70000)]
    rows[5] = None
    df = DataFrame.from_dict({"s": rows})
    assert df.with_columns(o=col("s").title())["o"].to_list() == df["s"].str.title().to_list()
    assert df.with_columns(o=col("s").split(","))["o"].to_list() == df["s"].str.split(",").to_list()
    assert (
        df.with_columns(o=col("s").center(21, "."))["o"].to_list()
        == df["s"].str.center(21, ".").to_list()
    )


def test_an_all_null_column_stays_null():
    s = Series.from_list([None] * 6, dtype=DType.STRING)
    df = DataFrame.from_dict({"s": s})
    for expr in (
        col("s").title(),
        col("s").isalpha(),
        col("s").split(","),
        col("s").zfill(4),
        col("s").rfind("a"),
    ):
        assert df.with_columns(o=expr)["o"].to_list() == [None] * 6


def test_a_bool_cast_to_string_then_capitalize_spells_true_and_false():
    df = DataFrame.from_dict({"b": [True, False, None, True]})
    got = df.lazy().with_columns(t=col("b").cast("string").capitalize()).collect()["t"].to_list()
    assert got == ["True", "False", None, "True"]
    assert df.with_columns(t=col("b").cast("string").capitalize())["t"].to_list() == got
    # The eager astype says the same.
    assert df["b"].astype("string").to_list() == got


def test_index_and_rindex_run_when_every_row_has_the_substring():
    df = DataFrame.from_dict({"s": ["foo", "bo", None]})
    assert df.with_columns(o=col("s").index("o"))["o"].to_list() == [1, 1, None]
    assert df.with_columns(o=col("s").rindex("o"))["o"].to_list() == [2, 1, None]


def test_index_and_rindex_fail_the_plan_run_on_a_miss():
    df = DataFrame.from_dict({"s": ["foo", "bar"]})
    with pytest.raises(Exception, match="not found in every row"):
        df.with_columns(o=col("s").index("o"))
    with pytest.raises(Exception, match="not found in every row"):
        df.lazy().with_columns(o=col("s").rindex("o")).collect()
    # The same for a column over one chunk.
    big = DataFrame.from_dict({"s": ["foo"] * 70000 + ["bar"]})
    with pytest.raises(Exception, match="not found in every row"):
        big.with_columns(o=col("s").index("o"))


def test_get_dummies_has_no_expression_form():
    with pytest.raises(NotImplementedError, match=r"Series\.str\.get_dummies"):
        col("s").get_dummies()
    # The eager form is still there.
    assert sorted(DataFrame.from_dict({"s": ["a|b", "b"]})["s"].str.get_dummies().columns) == [
        "a",
        "b",
    ]


def test_cat_without_another_column_is_the_aggregate():
    with pytest.raises(NotImplementedError, match=r"Series\.str\.cat"):
        col("s").cat()
    with pytest.raises(TypeError):
        col("s").cat("x")


def test_get_counts_from_the_end_for_a_negative_position():
    df = DataFrame.from_dict({"s": ["abc", ""]})
    assert df.with_columns(o=col("s").get(-1))["o"].to_list() == ["c", None]
    # On a list too.
    assert df.with_columns(o=col("s").split("b").get(-1))["o"].to_list() == ["c", ""]


def test_a_fill_is_one_character():
    with pytest.raises(TypeError):
        col("s").pad_start(5, "ab")
    with pytest.raises(TypeError):
        col("s").center(5, "")
    with pytest.raises(ValueError):
        col("s").pad(5, "middle")


def test_a_string_method_needs_a_string_column():
    df = DataFrame.from_dict({"n": [1, 2]})
    with pytest.raises(Exception, match="String"):
        df.with_columns(o=col("n").title())


def test_join_needs_a_list_of_strings():
    df = DataFrame.from_dict({"s": ["a,b"]})
    with pytest.raises(Exception, match="List"):
        df.with_columns(o=col("s").join("-"))


def test_chained_methods_compose():
    df = DataFrame.from_dict({"s": ["  hello-world ", "foo", None]})
    expr = col("s").strip().title().removeprefix("Hello").pad_start(8, "_")
    assert _both(df, expr) == ["__-World", "_____Foo", None]


def test_rsplit_scans_from_the_right_as_the_eager_one_does():
    # A separator that overlaps itself splits where Python's rsplit does.
    df = DataFrame.from_dict({"s": ["a---b"]})
    assert df["s"].str.rsplit("--").to_list() == [["a-", "b"]]
    assert df.with_columns(o=col("s").rsplit("--"))["o"].to_list() == [["a-", "b"]]


_REGEX_REPLACE_CASES = [
    ("(?<op>[a-z]+)64_(\\d+)", "${op}#$2", "open64_17", "open#17"),
    ("/+", "/", "/a//b///c", "/a/b/c"),
    ("x*", "-", "ab", "-a-b-"),
    ("(a)|(b)", "[$1|$2]", "ab", "[a|]" + "[|b]"),
    ("a", "$$", "banana", "b$n$n$"),
    ("z", "-", "banana", "banana"),
]


@pytest.mark.parametrize("pat,to,src,want", _REGEX_REPLACE_CASES)
def test_regex_replace_series_and_expression_agree(pat, to, src, want):
    df = DataFrame.from_dict({"s": [src, None]})
    assert df["s"].str_regex_replace(pat, to).to_list() == [want, None]
    assert df["s"].str.regex_replace(pat, to).to_list() == [want, None]
    assert _both(df, col("s").regex_replace(pat, to)) == [want, None]
    assert _both(df, col("s").str.regex_replace(pat, to)) == [want, None]


@pytest.mark.parametrize("pat,to", [("(", "x"), ("a", "$"), ("a", "$1"), ("(a)", "${nope}")])
def test_regex_replace_bad_pattern_or_replacement_raises(pat, to):
    df = DataFrame.from_dict({"s": ["abc"]})
    with pytest.raises(ValueError):
        df["s"].str_regex_replace(pat, to)


_COL_A = ["abcabc", "abc", None, "", "xyz", "aaa", "abc", "x"]
_COL_B = ["abc", "bc", "a", "", None, "aa", "", "xy"]
_COL_C = ["Z", "Q", "-", "+", "!", None, "?", "w"]


def _col_frame():
    return DataFrame.from_dict({"a": _COL_A, "b": _COL_B, "c": _COL_C})


def _ref(fn):
    return [None if None in args else fn(*args) for args in zip(_COL_A, _COL_B, _COL_C)]


@pytest.mark.parametrize("name", ["starts_with", "ends_with", "contains"])
def test_column_needle_predicates(name):
    py = {
        "starts_with": lambda a, b, c: a.startswith(b),
        "ends_with": lambda a, b, c: a.endswith(b),
        "contains": lambda a, b, c: b in a,
    }[name]
    want = [None if x is None or y is None else py(x, y, None) for x, y in zip(_COL_A, _COL_B)]
    df = _col_frame()
    assert _both(df, getattr(col("a"), name)(col("b"))) == want
    assert _both(df, getattr(col("a").str, name)(col("b"))) == want


def test_column_needle_can_be_an_expression_and_empty_is_true():
    df = _col_frame()
    got = _both(df, col("a").contains(col("b").str.replace_all("a", "")))
    want = [
        None if x is None or y is None else y.replace("a", "") in x for x, y in zip(_COL_A, _COL_B)
    ]
    assert got == want
    assert _both(df, col("a").starts_with(col("b")))[3] is True


def test_replace_all_with_columns_and_mixed():
    df = _col_frame()
    want = [
        None if None in (a, b, c) else (a if b == "" else a.replace(b, c))
        for a, b, c in zip(_COL_A, _COL_B, _COL_C)
    ]
    assert _both(df, col("a").replace_all(col("b"), col("c"))) == want
    assert _both(df, col("a").str.replace_all(col("b"), col("c"))) == want
    mixed_to = [
        None if a is None or b is None else (a if b == "" else a.replace(b, "#"))
        for a, b in zip(_COL_A, _COL_B)
    ]
    assert _both(df, col("a").replace_all(col("b"), "#")) == mixed_to
    mixed_from = [
        None if a is None or c is None else a.replace("a", c) for a, c in zip(_COL_A, _COL_C)
    ]
    assert _both(df, col("a").replace_all("a", col("c"))) == mixed_from


def test_column_forms_serialize_to_duql():
    assert col("a").starts_with(col("b")).to_duql() == "starts_with(a, b)"
    assert col("a").str.ends_with(col("b")).to_duql() == "ends_with(a, b)"
    assert col("a").contains(col("b")).to_duql() == "contains(a, b)"
    assert col("a").replace_all(col("b"), "#").to_duql() == 'replace(a, b, "#")'
    assert col("a").replace_all("x", col("c")).to_duql() == 'replace(a, "x", c)'
    with pytest.raises(TypeError):
        col("a").starts_with(col("b").str.replace_all("a", "")).to_duql()


def test_replace_first_only_rejects_expressions():
    with pytest.raises(TypeError):
        col("a").replace(col("b"), "x")


def test_str_forms_unchanged():
    df = _col_frame()
    assert _both(df, col("a").starts_with("ab")) == [
        None if x is None else x.startswith("ab") for x in _COL_A
    ]
    assert _both(df, col("a").replace_all("a", "-")) == [
        None if x is None else x.replace("a", "-") for x in _COL_A
    ]


# Our tables hold Unicode 15.1. A code point that a later version added, up to
# 17.0, as `first-last` in hexadecimal.
_ADDED_AFTER_15_1 = """
88f 897 c5c cdc 1acf-1aeb 1b4e-1b4f 1b7f 1c89-1c8a 20c1 2427-2429 2b96 31e4-31e5 a7cb-a7cf a7d2 a7d4
a7da-a7f1 fbc3-fbd2 fd90-fd91 fdc8-fdce 105c0-105f3 10940-10959 10d40-10d8f 10ec2-10efc 11380-113e2
116d0-116e3 11b60-11bf9 11db0-11de9 11f5a 13460-143fa 16100-16139 16d40-16d79 16ea0-16ed3
16ff2-16ff6 187f8-187ff 18cff 18d09-18df2 1cc00-1cef0 1e5d0-1e6ff 1f6d8 1f777-1f77a 1f8b2-1f8d8
1fa54-1fa57 1fa89-1fa8f 1fabe 1fac6-1facd 1fadc-1fadf 1fae9-1faef 1fbcb-1fbef 1fbfa
2b73a-2b73f 2cea2-2cead 323b0-33479
"""
# A code point of 15.1 that some version from 13.0 to 17.0 answers for otherwise.
_ANSWER_CHANGED = """
19b 264 295 10fc 1734 4e24 4eac 4fe9 5006 62d0 6d1e 7695 79ed 920e 94a9 a7d3 a7d5 a7f2-a7f4 ab69
1171e 12038-12039 12079 12226 1222b 1230b 1230d 12399
"""


def _code_points(text):
    out = set()
    for part in text.split():
        first, _, last = part.partition("-")
        out.update(range(int(first, 16), int(last or first, 16) + 1))
    return out


def _settled_characters():
    """The characters that this Python and our tables both know and must agree
    on. A Python newer than Unicode 17.0 can have changed more answers."""
    version = tuple(int(part) for part in unicodedata.unidata_version.split("."))
    if version > (17, 0, 0):
        pytest.skip(f"the changes of Unicode {unicodedata.unidata_version} are not listed here")
    left_out = _code_points(_ADDED_AFTER_15_1) | _code_points(_ANSWER_CHANGED)
    chars = map(chr, sorted(set(range(0x110000)) - left_out))
    # Cn is not assigned; Cs, a lone surrogate, has no UTF-8 form.
    return [c for c in chars if unicodedata.category(c) not in ("Cn", "Cs")]


_CASE_MAPS = ("lower", "upper", "title", "capitalize", "swapcase", "casefold")
_CLASSES = (
    "isalnum",
    "isalpha",
    "isdecimal",
    "isdigit",
    "islower",
    "isnumeric",
    "isspace",
    "istitle",
    "isupper",
)
_STRIPS = ("strip", "lstrip", "rstrip")
_LETTER_METHODS = _CASE_MAPS + _CLASSES + _STRIPS


def _first_differences(rows, got, want, limit=5):
    return [(ascii(r), g, w) for r, g, w in zip(rows, got, want) if g != w][:limit]


def test_every_character_equals_python():
    chars = _settled_characters()
    assert len(chars) > 280_000
    alone = Series(chars)
    word = ["a" + c + "B" for c in chars]
    inside = Series(word)
    for name in _LETTER_METHODS:
        python = getattr(str, name)
        for rows, column in ((chars, alone), (word, inside)):
            got = getattr(column.str, name)().to_list()
            want = [python(row) for row in rows]
            assert got == want, (name, _first_differences(rows, got, want))


def test_every_character_beside_a_sigma_equals_python():
    # Sigma has a final form, which the characters around it decide.
    chars = _settled_characters()
    for before, after in (("a\u03a3", ""), ("a\u03a3", "b"), ("", "\u03a3"), ("a", "\u03a3")):
        rows = [before + c + after for c in chars]
        got = Series(rows).str.lower().to_list()
        want = [row.lower() for row in rows]
        assert got == want, (before, after, _first_differences(rows, got, want))


# Greek, Turkish, German, Cyrillic, Georgian, Cherokee, ligatures, combining
# marks, digits and numbers of several kinds, spaces and emoji, with ASCII.
_MIXED = (
    "abzABZ09 \t\n._-'"
    "\u03b1\u03a3\u03c3\u03c2\u0391\u0390\u1fb3\u1fbc\u1f80"
    "\u0130\u0131\u0069\u0049\u00df\u1e9e\u00e4\u00d6"
    "\u0436\u0416\u10d0\u10a0\u1c90\u13a0\uab70\ufb03\u01c4\u01c5\u01c6\u0149"
    "\u0301\u0307\u0345\u0308\u00ad\u02b0\u00aa"
    "\u0660\u00b2\u00bd\u2167\u2460\u3007\u4e09\u65e5"
    "\u00a0\u0085\u2003\u3000\u2028\x1c\x1f\u200b"
    "\U00010400\U00010428\U0001f600\U0001d7ce"
)


def _mixed_rows(n, seed=3):
    rng = random.Random(seed)
    rows = ["".join(rng.choices(_MIXED, k=rng.randrange(21))) for _ in range(n)]
    for i in range(0, n, 1009):
        rows[i] = None
    for i in range(1, n, 5):
        rows[i] = "plain Row " + str(i)
    return rows


def _python(rows, call):
    return [None if row is None else call(row) for row in rows]


@pytest.fixture(scope="module")
def mixed():
    # More rows than one evaluator chunk (65536).
    rows = _mixed_rows(100_000)
    return rows, DataFrame.from_dict({"s": rows})


@pytest.mark.parametrize("name", _LETTER_METHODS)
def test_random_texts_equal_python(mixed, name):
    rows, df = mixed
    want = _python(rows, getattr(str, name))
    got = getattr(df["s"].str, name)().to_list()
    assert got == want, _first_differences(rows, got, want)
    expr = getattr(col("s").str, name)()
    assert df.with_columns(o=expr)["o"].to_list() == want
    assert df.lazy().with_columns(o=expr).collect()["o"].to_list() == want


def test_the_other_names_equal_python(mixed):
    rows, df = mixed
    for call, python in [
        (lambda c: c.str.to_lowercase(), str.lower),
        (lambda c: c.str.to_uppercase(), str.upper),
        (lambda c: c.str.to_titlecase(), str.title),
        (lambda c: c.str.strip_chars(), str.strip),
        (lambda c: c.str.strip_chars_start(), str.lstrip),
        (lambda c: c.str.strip_chars_end(), str.rstrip),
        (lambda c: c.str.zfill(9), lambda s: s.zfill(9)),
        (lambda c: c.str.ljust(9, "*"), lambda s: s.ljust(9, "*")),
        (lambda c: c.str.rjust(9, "*"), lambda s: s.rjust(9, "*")),
        (lambda c: c.str.center(9, "*"), lambda s: s.center(9, "*")),
        (lambda c: c.str.center(8, "*"), lambda s: s.center(8, "*")),
    ]:
        want = _python(rows, python)
        assert call(df["s"]).to_list() == want
        assert _both(df, call(col("s"))) == want
    assert df["s"].str.count("").to_list() == _python(rows, lambda s: s.count(""))


def _layouts(rows):
    """The same rows as each kind of column."""
    pa = pytest.importorskip("pyarrow")
    half = len(rows) // 2
    chunks = pa.chunked_array([rows[:half], [], rows[half:]], pa.string())
    return {
        "flat": Series(rows),
        "sliced": Series(["\u00c9 junk", None, *rows, "junk\u00c9"]).slice(2, len(rows)),
        "dictionary": Series(rows).dictionary_encode(),
        "large": Series.from_arrow(pa.array(rows, pa.large_string())),
        "chunked": Series.from_arrow(chunks),
    }


@pytest.mark.parametrize("layout", ["flat", "sliced", "dictionary", "large", "chunked"])
def test_every_layout_equals_python(layout):
    rows = [*_mixed_rows(2000, seed=4), "\u00c9", None, "", "\u00c9"]
    column = _layouts(rows)[layout]
    df = DataFrame.from_dict({"s": column})
    for name in _LETTER_METHODS:
        want = _python(rows, getattr(str, name))
        assert getattr(column.str, name)().to_list() == want, name
        assert _both(df, getattr(col("s").str, name)()) == want, name


def test_a_constant_text_equals_python():
    text = "\u00a0Stra\u00dfe\u2003"
    lazy = DataFrame.from_dict({"n": [1, 2, 3]}).lazy()
    for name in _LETTER_METHODS:
        out = lazy.with_columns(o=getattr(lit(text).str, name)()).collect()
        assert out["o"].to_list() == [getattr(str, name)(text)] * 3, name


def test_two_entries_of_a_dictionary_that_become_one_text():
    keys = ["\u00c9", "\u00e9", "stra\u00dfe", "STRASSE", None, "z"] * 50
    folded = _python(keys, str.casefold)
    column = Series(keys).dictionary_encode()
    df = DataFrame.from_dict({"k": column, "v": [1] * len(keys)})
    out = column.str.casefold()
    assert out.to_list() == folded
    assert sorted(v for v in out.unique().to_list() if v is not None) == ["strasse", "z", "\u00e9"]
    assert out.n_unique() == len(set(folded) - {None})
    assert out.sort_values().to_list()[:100] == ["strasse"] * 100
    assert (out == "\u00e9").to_list() == _python(folded, lambda s: s == "\u00e9")
    want = {"\u00e9": 100, "strasse": 100, "z": 50}
    for frame in (
        df.with_columns(f=col("k").casefold()).group_by("f", "sum:v"),
        df.lazy().with_columns(f=col("k").casefold()).group_by("f", "sum:v").collect(),
    ):
        got = dict(zip(frame["f"].to_list(), frame["sum_v"].to_list()))
        got.pop(None, None)
        assert got == want


def test_a_filter_by_a_letter_method_equals_python(mixed):
    rows, df = mixed
    for expr, keep in [
        (col("s").isalpha(), str.isalpha),
        (col("s").upper() == "\u0416", lambda s: s.upper() == "\u0416"),
        (~col("s").isnumeric() & (col("s").strip() == ""), lambda s: s.strip() == ""),
    ]:
        want = [s for s in rows if s is not None and keep(s)]
        assert want
        assert df.filter(expr)["s"].to_list() == want
        assert df.lazy().filter(expr).collect()["s"].to_list() == want


def test_contains_without_case_knows_all_letters():
    rows = ["stra\u00dfe", "STRASSE", "\u00c9T\u00c9", "\u00e9t\u00e9", "ete", None]
    df = DataFrame.from_dict({"s": rows})
    for pat in ("\u00e9T", "\u00c9t", "stra", "SS", "\u00df"):
        want = _python(rows, lambda s: re.search(pat, s, re.I) is not None)  # noqa: B023
        assert df["s"].str.contains(pat, case=False, regex=False).to_list() == want
        assert _both(df, col("s").str.contains(pat, case=False, regex=False)) == want
    want = [False, False, True, True, False, None]
    assert df["s"].str.contains("\u00c9t", case=False).to_list() == want
    assert _both(df, col("s").str.contains("\u00c9t", case=False)) == want


def test_wrap_breaks_at_the_letters_and_spaces_of_all_languages():
    import textwrap

    rows = [
        "\u00e9t\u00e9-\u00e0-dire \u0436\u0436\u0436-\u0436\u0436 stra\u00dfe",
        "caf\u00e9--th\u00e9 \u65e5\u672c-\u8a9e",
        "\u0661\u0662-\u0663\u0664 abc-\u0661",
        "a\u00a0b \u00e9\u00e9\u2003c",
    ]
    # Older Pythons keep a space at the end of some lines of 2 or 3.
    for width in range(4, 14):
        want = ["\n".join(textwrap.wrap(row, width)) for row in rows]
        assert Series(rows).str.wrap(width).to_list() == want, width


_NEEDLES = ("b", "\u00e9", "\u03a3", " ", "Row", "\U0001f600", "", "zz")


def test_find_gives_the_character_position_of_python(mixed):
    rows, df = mixed
    for needle in _NEEDLES:
        first = _python(rows, lambda s: s.find(needle))  # noqa: B023
        last = _python(rows, lambda s: s.rfind(needle))  # noqa: B023
        assert df["s"].str.find(needle).to_list() == first
        assert df["s"].str.rfind(needle).to_list() == last
        assert _both(df, col("s").str.find(needle)) == [None if i == -1 else i for i in first]
        assert _both(df, col("s").str.rfind(needle)) == last


def test_index_gives_the_character_position_of_python():
    rows = ["caf\u00e9 bar b", "\u65e5\u672cb", "b", None]
    df = DataFrame.from_dict({"s": rows})
    first, last = [5, 2, 0, None], [9, 2, 0, None]
    assert df["s"].str.index("b").to_list() == first
    assert df["s"].str.rindex("b").to_list() == last
    assert _both(df, col("s").str.index("b")) == first
    assert _both(df, col("s").str.rindex("b")) == last
    assert _both(df, lit("caf\u00e9 b").str.rfind("b") + col("s").str.len()) == [15, 8, 6, None]


@pytest.mark.parametrize("layout", ["flat", "sliced", "dictionary", "large", "chunked"])
def test_find_and_count_in_every_layout_equal_python(layout):
    import re

    rows = [*_mixed_rows(2000, seed=5), "caf\u00e9 b", None, "", "\u00c9b"]
    column = _layouts(rows)[layout]
    df = DataFrame.from_dict({"s": column})
    for needle in _NEEDLES:
        want = _python(rows, lambda s: s.rfind(needle))  # noqa: B023
        assert column.str.find(needle).to_list() == _python(rows, lambda s: s.find(needle))  # noqa: B023
        assert column.str.rfind(needle).to_list() == want
        assert _both(df, col("s").str.rfind(needle)) == want
    for pat in (r"[a-z]+", r"\d", "\u00e9|b", "b"):
        want = _python(rows, lambda s: len(re.findall(pat, s)))  # noqa: B023
        assert column.str.count(pat).to_list() == want
        assert _both(df, col("s").str.count(pat)) == want


def test_a_position_in_a_binary_column_is_a_byte():
    data = ["caf\u00e9 bar".encode(), None]
    raw = Series(["caf\u00e9 bar", None]).astype("binary")
    df = DataFrame.from_dict({"s": raw})
    for name in ("find", "rfind", "index", "rindex"):
        want = [getattr(data[0], name)(b"b"), None]
        assert want == [6, None]
        assert getattr(raw.str, name)("b").to_list() == want
        assert _both(df, getattr(col("s").str, name)("b")) == want


def test_find_and_count_equal_pandas_and_polars():
    pd = pytest.importorskip("pandas")
    pl = pytest.importorskip("polars")
    rows = ["caf\u00e9 bar", "Stra\u00dfe 12", "\u0661\u0662 x", "", "a.b"]
    ours, theirs, polars = Series(rows), pd.Series(rows, dtype=object), pl.Series(rows)
    for needle in ("b", "e", "\u00df", "zz"):
        assert ours.str.find(needle).to_list() == theirs.str.find(needle).to_list()
        assert ours.str.rfind(needle).to_list() == theirs.str.rfind(needle).to_list()
        got = DataFrame.from_dict({"s": rows}).with_columns(o=col("s").str.find(needle))["o"]
        assert got.to_list() == polars.str.find(needle, literal=True).to_list()
    for pat in (r"\w", r"\w+", r"\d", r"\s", r"\bb", "a.b", "[a-c]", "a|b"):
        want = theirs.str.count(pat).to_list()
        assert ours.str.count(pat).to_list() == want == polars.str.count_matches(pat).to_list()
        assert ours.str.count_matches(pat).to_list() == want
    want = polars.str.count_matches("a.b", literal=True).to_list()
    assert ours.str.count_matches("a.b", literal=True).to_list() == want == [0, 0, 0, 0, 1]


def test_a_count_pattern_that_does_not_compile_is_an_error():
    df = DataFrame.from_dict({"s": ["a(b", None]})
    for count in (lambda s: s.str.count("("), lambda s: s.str.count_matches("(")):
        with pytest.raises(ValueError, match="unterminated group"):
            count(df["s"])
        for frame in (df, df.lazy()):
            with pytest.raises(DFTUtilsError):
                out = frame.with_columns(o=count(col("s")))
                out.collect() if frame is not df else out
    assert df["s"].str.count_matches("(", literal=True).to_list() == [1, None]
    assert _both(df, col("s").str.count_matches("(", literal=True)) == [1, None]


# What a class of ours answers otherwise than Python's re, as rules.
def _word_differs(c):
    # Marks and connectors are in a word for PCRE2 and not for Python.
    return c != "_" and unicodedata.category(c) in ("Mn", "Pc")


def _space_differs(c):
    # The four separators of str.isspace, and U+180E, a space before Unicode 6.3.
    return c in "\x1c\x1d\x1e\x1f\u180e"


def test_the_regex_classes_equal_python_for_every_character():
    import re

    chars = _settled_characters()
    alone = Series(chars)
    inside = Series(["a" + c for c in chars])
    for pat, differs in [
        (r"\w", _word_differs),
        (r"\W", _word_differs),
        (r"[^\W]", _word_differs),
        (r"\d", lambda c: False),
        (r"\D", lambda c: False),
        (r"\s", _space_differs),
        (r"\S", _space_differs),
    ]:
        want = [bool(re.search(pat, c)) != differs(c) for c in chars]
        got = alone.str.contains(pat).to_list()
        assert got == want, (pat, _first_differences(chars, got, want))
    for pat in (r"a\b", r"a\B"):
        want = [bool(re.search(pat, "a" + c)) != _word_differs(c) for c in chars]
        got = inside.str.contains(pat).to_list()
        assert got == want, (pat, _first_differences(chars, got, want))


_CLASS_PATTERNS = (r"^\w+$", r"\w+", r"\d+", r"\s", r"caf\b", r"\bb", r"[^\w\s]", r"(?i)STRA\w+")


def test_the_regex_methods_equal_python_with_classes():
    import re

    rows = [
        "Stra\u00dfe",
        "caf\u00e9 bar",
        "\u0661\u0662\u0663 x",
        "a\u00a0b",
        "\u0436\u0436\u0436-b",
        "plain 12",
        "",
        None,
        "caf bar",
    ]
    df = DataFrame.from_dict({"s": rows})
    for text in _CLASS_PATTERNS:
        rx = re.compile(text)
        for call, python in [
            (lambda c: c.str.contains(text), lambda s: bool(rx.search(s))),  # noqa: B023
            (lambda c: c.str.fullmatch(text), lambda s: bool(rx.fullmatch(s))),  # noqa: B023
            (lambda c: c.str.count(text), lambda s: len(rx.findall(s))),  # noqa: B023
            (lambda c: c.str.findall(text), lambda s: rx.findall(s)),  # noqa: B023
            (lambda c: c.str.replace_all(text, "#"), lambda s: rx.sub("#", s)),  # noqa: B023
            (
                lambda c: c.str.extract(text, 0),  # noqa: B023
                lambda s: m.group() if (m := rx.search(s)) else None,  # noqa: B023
            ),
        ]:
            want = _python(rows, python)
            assert call(df["s"]).to_list() == want, text
            assert _both(df, call(col("s"))) == want, text
