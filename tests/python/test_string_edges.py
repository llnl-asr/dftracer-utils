# SPDX-License-Identifier: MIT
"""The edges of the ``.str`` methods: a pad's width and fill, empty regex
matches, escapes, patterns that ignore case, patterns that do not compile and
binary columns."""

import random
import re

import pytest

pytest.importorskip("dftracer.utils.dftracer_utils_ext")
pa = pytest.importorskip("pyarrow")
pd = pytest.importorskip("pandas")

import dftracer.utils as dft  # noqa: E402
from dftracer.utils import DataFrame, Series, col  # noqa: E402

PI = "\u03c0"
E = "\u00e9"
LONG_S = "\u017f"
KELVIN = "\u212a"
BIG_ESZETT = "\u1e9e"
LEAST, MOST = -(1 << 63), (1 << 63) - 1


def _expr(rows, make):
    """What the expression ``make(col)`` gives, from an eager and a lazy frame."""
    df = rows if isinstance(rows, DataFrame) else DataFrame.from_dict({"s": rows})
    eager = df.with_columns(o=make(col("s")))["o"].to_list()
    lazy = df.lazy().with_columns(o=make(col("s"))).collect()["o"].to_list()
    assert eager == lazy
    return eager


def _missing(values):
    return [None if pd.isna(v) else v for v in values]


@pytest.mark.parametrize("method", ["zfill", "pad_start", "pad_end", "ljust", "rjust", "center"])
def test_a_pad_width_far_out_of_range_is_no_width_or_an_error(method):
    rows = ["a", None, PI, ""]
    for width in (LEAST, LEAST + 1, -1, 0):
        assert getattr(Series(rows).str, method)(width).to_list() == rows
        assert _expr(rows, lambda c: getattr(c.str, method)(width)) == rows  # noqa: B023
    for width in (MOST, MOST - 1, MOST // 2 + 2, 1 << 32, 1 << 31):
        with pytest.raises(ValueError):
            getattr(Series(rows).str, method)(width)
        with pytest.raises(ValueError):
            DataFrame.from_dict({"s": rows}).with_columns(o=getattr(col("s").str, method)(width))


@pytest.mark.parametrize("fill", ["*", E, "\u65e5", "\U0001f642"])
def test_a_pad_takes_one_character_of_any_language(fill):
    rows = ["a", None, PI, "", "abcdef", PI * 3]
    for width in (0, 1, 3, 4, 5):
        for method, python in (("ljust", str.ljust), ("rjust", str.rjust), ("center", str.center)):
            want = [None if v is None else python(v, width, fill) for v in rows]
            theirs = getattr(pd.Series(rows).str, method)(width, fill)
            assert _missing(theirs) == want
            assert getattr(Series(rows).str, method)(width, fill).to_list() == want
            assert _expr(rows, lambda c: getattr(c.str, method)(width, fill)) == want  # noqa: B023
        left = [None if v is None else v.rjust(width, fill) for v in rows]
        assert Series(rows).str.pad(width, "left", fill).to_list() == left
        assert Series(rows).str.pad_start(width, fill).to_list() == left
        assert _expr(rows, lambda c: c.str.pad(width, "left", fill)) == left  # noqa: B023
        assert _expr(rows, lambda c: c.str.pad_start(width, fill)) == left  # noqa: B023


@pytest.mark.parametrize("fill", ["ab", "", E + "x"])
def test_a_fill_of_another_length_is_a_type_error_as_in_pandas(fill):
    with pytest.raises(TypeError):
        pd.Series(["a"]).str.center(3, fill)
    for owner in (Series(["a"]).str, col("s").str):
        for method in ("center", "ljust", "rjust", "pad_start", "pad_end"):
            with pytest.raises(TypeError, match="one character"):
                getattr(owner, method)(3, fill)
        with pytest.raises(TypeError, match="one character"):
            owner.pad(3, "right", fill)


_EMPTY_MATCHES = [r"\w*?", "a*", "a|", "|a", "(a)?", r"\b", r"\b|a", "x*", r"(?:a|)b?", ".*", ""]
_EMPTY_MATCHES += [r"(?m)^", r"(?m)^a?", r"(?m)^\w*", r"(?m)^\s*", r"(?m)\b|^", r"(?s)(?m)^.*?"]


@pytest.mark.parametrize("pattern", _EMPTY_MATCHES)
def test_empty_matches_are_those_of_python(pattern):
    rows = [
        "",
        "a",
        PI,
        "baac",
        "abxd",
        f"{PI}a {E}",
        "a\nb",
        "a\n",
        "\n\n",
        "a\n" + E + "\n",
        None,
    ]
    rx = re.compile(pattern)

    def python(fn):
        return [None if v is None else fn(v) for v in rows]

    count = python(lambda v: sum(1 for _ in rx.finditer(v)))
    whole = python(lambda v: [m[0] for m in rx.finditer(v)])
    swapped = python(lambda v: rx.sub("-", v))
    s = Series(rows)
    assert s.str.count(pattern).to_list() == count
    assert s.str.findall(pattern).to_list() == whole
    assert s.str.regex_replace(pattern, "-").to_list() == swapped
    assert s.str.replace(pattern, "-", regex=True).to_list() == swapped
    assert _expr(rows, lambda c: c.str.count(pattern)) == count
    assert _expr(rows, lambda c: c.str.findall(pattern)) == whole
    assert _expr(rows, lambda c: c.str.regex_replace(pattern, "-")) == swapped


@pytest.mark.parametrize(
    "pattern",
    [r"(\w*?)", "(a*)(x)?", "(a|)", r"\b(\w)", r"(\w)\B", "(?P<x>a)|(b)", r"([a-z])(\d+)?"],
)
def test_extractall_gives_the_groups_of_each_match(pattern):
    rows = ["", "a", PI, "baac", "a1b22", "xyz", None, "ab ba"]
    got = Series(rows).str.extractall(pattern).to_pandas()
    want = pd.Series(rows, dtype=object).str.extractall(pattern).reset_index()
    assert got["row"].tolist() == want["level_0"].tolist()
    assert got["match"].tolist() == want["match"].tolist()
    assert got.columns.tolist()[2:] == [str(c) for c in want.columns[2:]]
    for ours, theirs in zip(got.columns[2:], want.columns[2:], strict=True):
        assert _missing(got[ours]) == _missing(want[theirs])


@pytest.mark.parametrize(
    "pattern,row",
    [
        (r"\012\w", "\nz"),
        (r"\cA1\w", "\x011z"),
        (r"\061b\w", "1bz"),
        (r"[\Q]a\E]\w", "a" + PI),
        (r"\x4(a)b\w", "\x04abz"),
        (r"a{00}b\w", "bz"),
        (r"a\E*b\w", "bz"),
        (rf"\{E}\w", E + "z"),
    ],
)
def test_an_escape_hides_no_row(pattern, row):
    assert Series([row, "-"]).str.contains(pattern).to_list() == [True, False]
    assert _expr([row, "-"], lambda c: c.str.contains(pattern)) == [True, False]


def test_random_patterns_find_the_rows_of_python():
    rng = random.Random(3)
    pieces = ["x", "b", "d", "[bc]", ".{2}", ".{3}", "[^a]{2}", r"\W{2}", "d?", ".", "xy", "c+"]
    patterns = ["d?y.{3}", "bd?x.{3}", "d?y.{2}d?|xyd", r"xy\W{2}|y..{2}[bc]"]
    for _ in range(800):
        branches = ("".join(rng.choices(pieces, k=rng.randint(1, 4))) for _ in range(3))
        patterns.append("|".join(list(branches)[: rng.randint(1, 3)]))
    rows = ["cydbx", "dbxa--", "ybcdxbxb", "ybdyxbabb"]
    rows += ["".join(rng.choices("abcdxy-", k=rng.randint(0, 9))) for _ in range(40)]
    for pattern in patterns:
        want = [re.search(pattern, row) is not None for row in rows]
        assert Series(rows).str.contains(pattern).to_list() == want, pattern


_CASE_PAIRS = [
    ("k", "K" + KELVIN),
    ("k", KELVIN),
    (KELVIN, "k"),
    ("s", LONG_S),
    (BIG_ESZETT, "\u00df"),
    ("\u00df", BIG_ESZETT),
    ("ss", "stra\u00dfe"),
    ("STRASSE", "stra\u00dfe"),
    ("stra\u00dfe", "STRASSE"),
    ("\u03c2", "\u03a3"),
    ("i", "\u0130"),
    ("caf\u00c9", "un caf\u00e9"),
    ("A.B", "a.b"),
    ("A.B", "axb"),
    ("(", "a("),
    ("", "a"),
]


@pytest.mark.parametrize("pat,row", _CASE_PAIRS)
def test_contains_that_ignores_case_agrees_with_pandas(pat, row):
    if int(pd.__version__.split(".")[0]) < 3 and not (pat + row).isascii():
        pytest.skip("pandas 3 changed the rules for these letters")
    rows = [row, "zz", None]
    for regex, text in ((False, pat), (True, re.escape(pat))):
        theirs = pd.Series(rows, dtype="str").str.contains(text, case=False, regex=regex)
        want = [bool(v) for v in theirs[:2]]
        got = Series(rows).str.contains(text, case=False, regex=regex).to_list()
        assert got == [*want, None], regex
        ours = _expr(rows, lambda c: c.str.contains(text, case=False, regex=regex))  # noqa: B023
        assert ours == got


@pytest.mark.parametrize(
    "pattern,last", [("(?i)A.*s$", LONG_S), ("(?i)a.*[r-t]$", LONG_S), ("(?i)a.*k$", KELVIN)]
)
def test_a_long_row_ignores_case_as_a_short_one(pattern, last):
    rows = ["a" + "x" * n + last for n in (1, 255, 300, 5000)]
    assert Series(rows).str.contains(pattern).to_list() == [True] * 4
    assert _expr(rows, lambda c: c.str.contains(pattern)) == [True] * 4


@pytest.mark.parametrize(
    "pattern,offset,why",
    [
        ("a(?=b)", 1, "lookaround"),
        ("(?<!b)a", 0, "lookaround"),
        ("ab(?x)c", 4, "inline option 'x'"),
        ("a(?#note)", 3, "inline option '#'"),
        ("(?|a|b)", 2, "inline option '|'"),
        (r"(a)\1", 3, "backreference"),
        ("a)b", 1, "unbalanced"),
        ("a[z-b]", 5, "range out of order"),
    ],
)
def test_a_refused_pattern_says_why_and_where(pattern, offset, why):
    text = rf"Invalid pattern at offset {offset}: .*{re.escape(why)}.* in '{re.escape(pattern)}'"
    s = Series(["ab"])
    for call in (
        s.str_search,
        s.str_matches,
        s.str_count_matches,
        s.str_findall,
        s.str_extract,
        lambda p: s.str_regex_replace(p, ""),
        s.str.contains,
        s.str.count,
        s.str.fullmatch,
    ):
        with pytest.raises(ValueError, match=text):
            call(pattern)
    for column in ([1, 2], ["a"]):
        with pytest.raises(ValueError, match="no such group|not a String"):
            Series(column).str_extract("(a)", 2)
    with pytest.raises(ValueError, match="replacement"):
        s.str_regex_replace("a", "$3")


# Text, an invalid byte and an incomplete character.
_BYTES = [E.encode(), b"\xffa Bc", b"ab\xc3", b"", None]


def _bytes_series():
    return Series.from_arrow(pa.array(_BYTES, pa.binary()))


def _python_bytes(fn):
    return [None if v is None else fn(v) for v in _BYTES]


def test_a_binary_column_keeps_the_case_rules_of_bytes():
    s = _bytes_series()
    for name, fn in [
        ("upper", bytes.upper),
        ("lower", bytes.lower),
        ("title", bytes.title),
        ("capitalize", bytes.capitalize),
        ("swapcase", bytes.swapcase),
        ("casefold", bytes.lower),
    ]:
        out = getattr(s.str, name)()
        assert out.dtype == dft.DType.BINARY, name
        assert out.to_list() == _python_bytes(fn), name


@pytest.mark.parametrize("pattern", [r"\w", r"^\w", r"\W", ".", "..", r"\s", r"\bB", "[^a]", "a$"])
def test_a_regex_reads_the_bytes_of_a_binary_column(pattern):
    s = _bytes_series()
    df = DataFrame.from_dict({"s": s})
    rx = re.compile(pattern.encode())
    hit = _python_bytes(lambda v: rx.search(v) is not None)
    assert s.str.contains(pattern).to_list() == hit
    assert _expr(df, lambda c: c.str.contains(pattern)) == hit
    count = _python_bytes(lambda v: len(rx.findall(v)))
    assert s.str.count(pattern).to_list() == count
    assert _expr(df, lambda c: c.str.count(pattern)) == count
    assert s.str.findall(pattern).to_list() == _python_bytes(rx.findall)
    assert s.str.regex_replace(pattern, "-").to_list() == _python_bytes(lambda v: rx.sub(b"-", v))
    first = _python_bytes(lambda v: m[0] if (m := rx.search(v)) else None)
    assert s.str.extract(pattern, 0).to_list() == first
    assert _expr(df, lambda c: c.str.extract(pattern, 0)) == first
    whole = _python_bytes(lambda v: rx.fullmatch(v) is not None)
    if "$" not in pattern:
        assert s.str.fullmatch(pattern).to_list() == whole


def test_a_binary_column_ignores_the_case_of_ascii_letters_only():
    s = Series.from_arrow(pa.array([b"caf\xc3\xa9", b"CAF\xc3\xa9", b"caf\xc3\x89", b"\xff", None]))
    df = DataFrame.from_dict({"s": s})
    for pat, want in [
        ("caf\u00e9", [True, True, False, False, None]),
        ("CAF\u00c9", [False, False, True, False, None]),
        ("F", [True, True, True, False, None]),
    ]:
        for regex in (False, True):
            assert s.str.contains(pat, case=False, regex=regex).to_list() == want
            ours = _expr(df, lambda c: c.str.contains(pat, case=False, regex=regex))  # noqa: B023
            assert ours == want


def test_a_text_op_on_a_binary_column_gives_bytes():
    s = _bytes_series()
    for name, args, fn in [
        ("strip", (), bytes.strip),
        ("center", (5, "*"), lambda v: v.center(5, b"*")),
        ("ljust", (5, "*"), lambda v: v.ljust(5, b"*")),
        ("zfill", (5,), lambda v: v.zfill(5)),
        ("repeat", (2,), lambda v: v * 2),
        ("replace", ("a", "zz"), lambda v: v.replace(b"a", b"zz")),
        ("removeprefix", ("a",), lambda v: v.removeprefix(b"a")),
        ("split", ("a",), lambda v: v.split(b"a")),
    ]:
        assert getattr(s.str, name)(*args).to_list() == _python_bytes(fn), name
    assert s.str.get(0).to_list() == [b"\xc3", b"\xff", b"a", None, None]
    assert s.str.cat("-").to_list() == _python_bytes(lambda v: v + b"-")
    assert s.str.slice_replace(0, 1, "-").to_list() == [b"-\xa9", b"-a Bc", b"-b\xc3", b"-", None]
    with pytest.raises(ValueError, match="more than one byte"):
        s.str.center(5, E)


def test_a_lazy_plan_types_a_text_op_on_a_binary_column():
    df = DataFrame.from_dict({"s": _bytes_series()})
    for make in (
        lambda c: c.str.zfill(4),
        lambda c: c.str.slice(0, 1),
        lambda c: c.str.to_titlecase(),
        lambda c: c.str.extract("(.)"),
        lambda c: c.str.strip_prefix("a"),
        lambda c: c.str.pad_start(4),
    ):
        eager = df.with_columns(o=make(col("s")))
        lazy = df.lazy().with_columns(o=make(col("s")))
        assert eager["o"].dtype == dft.DType.BINARY
        assert lazy.collect()["o"].to_list() == eager["o"].to_list()
        empty = df.lazy().filter(col("s").is_null() & col("s").is_not_null())
        assert empty.with_columns(o=make(col("s"))).collect()["o"].dtype == dft.DType.BINARY


def test_a_binary_column_counts_bytes_not_characters():
    s = _bytes_series()
    for name, args, fn in [
        ("len", (), len),
        ("len_chars", (), len),
        ("len_bytes", (), len),
        ("slice", (0, 1), lambda v: v[0:1]),
        ("slice", (1, 3), lambda v: v[1:3]),
        ("slice", (-2, None), lambda v: v[-2:]),
        ("slice", (1, -1), lambda v: v[1:-1]),
        ("head", (1,), lambda v: v[:1]),
        ("head", (-1,), lambda v: v[:-1]),
        ("tail", (1,), lambda v: v[-1:]),
        ("get", (1,), lambda v: v[1:2] or None),
        ("get", (-1,), lambda v: v[-1:] or None),
        ("find", ("B",), lambda v: v.find(b"B")),
        ("rfind", ("B",), lambda v: v.rfind(b"B")),
        ("slice_replace", (1, 2, "-"), lambda v: v[:1] + b"-" + v[2:]),
        ("slice_replace", (-1, None, "-"), lambda v: v[:-1] + b"-"),
        ("zfill", (4,), lambda v: v.zfill(4)),
        ("rjust", (4,), lambda v: v.rjust(4)),
    ]:
        want = _python_bytes(fn)
        assert getattr(s.str, name)(*args).to_list() == want, (name, args)
    twice = Series.from_arrow(pa.array([E.encode() * 2, b"\xffB\xc3B"], pa.binary()))
    assert twice.str.slice(1, 3).to_list() == [b"\xa9\xc3", b"B\xc3"]
    long = Series.from_arrow(pa.array([E.encode() * 200, b"a" * 300 + b"\xc3"], pa.binary()))
    assert long.str.len().to_list() == [400, 301]
    assert long.str.get(399).to_list() == [b"\xa9", None]


# One call of each `.str` method that a Series and an expression share.
_SHARED_CALLS = {
    "capitalize": [()],
    "casefold": [()],
    "cat": [(lambda s: s,), (lambda s: s, "-")],
    "center": [(6,), (6, "*")],
    "contains": [("a",), ("[a\\xff]",), ("a", False), ("A", False, False)],
    "count": [("a",), (r"\w*",)],
    "count_matches": [("[ab]",)],
    "decode": [("utf-8", "null")],
    "ends_with": [("c",)],
    "endswith": [("c",)],
    "extract": [("(.)",), ("(a)(b)?", 2)],
    "findall": [("a",), (r"\w*",)],
    "find": [("a",)],
    "fullmatch": [("ab.",)],
    "get": [(0,), (-1,), (3,)],
    "head": [(1,), (-1,)],
    "index": [("",)],
    "isalnum": [()],
    "isalpha": [()],
    "isascii": [()],
    "isdecimal": [()],
    "isdigit": [()],
    "islower": [()],
    "isnumeric": [()],
    "isspace": [()],
    "istitle": [()],
    "isupper": [()],
    "len": [()],
    "len_bytes": [()],
    "len_chars": [()],
    "ljust": [(6,), (6, "*")],
    "lower": [()],
    "lstrip": [()],
    "match": [("a",)],
    "pad": [(6,), (6, "right", "*")],
    "pad_end": [(6,)],
    "pad_start": [(6,)],
    "partition": [("a", False)],
    "regex_replace": [("(a)", "<$1>"), ("", "-")],
    "removeprefix": [("a",)],
    "removesuffix": [("c",)],
    "repeat": [(3,)],
    "replace": [("a", "zz"), ("a", "zz", 1)],
    "replace_all": [("[ab]", "zz")],
    "rfind": [("a",)],
    "rindex": [("",)],
    "rjust": [(6,)],
    "rpartition": [("a", False)],
    "rsplit": [("a",)],
    "rstrip": [()],
    "slice": [(1,), (0, 2), (-2, None)],
    "slice_replace": [(0, 1, "-"), (1, None, "")],
    "split": [("a",)],
    "starts_with": [("a",)],
    "startswith": [("a",)],
    "strip": [()],
    "strip_chars": [()],
    "strip_chars_end": [()],
    "strip_chars_start": [()],
    "strip_prefix": [("a",)],
    "strip_suffix": [("c",)],
    "swapcase": [()],
    "tail": [(1,), (2,)],
    "title": [()],
    "to_lowercase": [()],
    "to_titlecase": [()],
    "to_uppercase": [()],
    "upper": [()],
    "zfill": [(6,)],
}
# Those that a binary column does not have, on both.
_TEXT_ONLY_CALLS = {"normalize": ("NFC",), "translate": ({"a": "b"},), "wrap": (3,)}
# `encode` needs text, `join` a list and `get_dummies` has no expression.
_OTHER_CALLS = {"encode", "get_dummies", "join"}


def _shared_methods():
    names = {n for n in dir(Series(["a"]).str) if not n.startswith("_")}
    return names & {n for n in dir(col("s").str) if not n.startswith("_")}


def test_the_table_of_shared_calls_has_each_method():
    assert _shared_methods() == {*_SHARED_CALLS, *_TEXT_ONLY_CALLS, *_OTHER_CALLS}


def _value_type(s):
    ty = s.to_arrow().type
    ty = ty.value_type if pa.types.is_dictionary(ty) else ty
    return str(ty).replace("large_", "")


def _both_routes(rows, make):
    """The Series of ``make`` on a Series and from an eager and a lazy frame."""
    df = DataFrame.from_dict({"s": rows})
    yield df.with_columns(o=make(col("s")))["o"]
    lazy = df.lazy().with_columns(o=make(col("s")))
    yield lazy.collect()["o"]
    none = df.lazy().filter(col("s").is_null() & col("s").is_not_null())
    yield none.with_columns(o=make(col("s"))).collect()["o"]


@pytest.mark.parametrize("kind", ["binary", "large_binary", "dictionary"])
@pytest.mark.parametrize("name", sorted(_SHARED_CALLS))
def test_an_expression_takes_a_binary_column_as_the_series_does(name, kind):
    ty = pa.large_binary() if kind == "large_binary" else pa.binary()
    values = pa.array([*_BYTES, b" Ab c ", b"12", b"\t"], ty)
    s = Series.from_arrow(values.dictionary_encode() if kind == "dictionary" else values)
    for args in _SHARED_CALLS[name]:

        def make(x, args=args):
            return getattr(x.str, name)(*(a(x) if callable(a) else a for a in args))

        want = make(s)
        if name == "find":
            values_wanted = [None if v == -1 else v for v in want.to_list()]
        else:
            values_wanted = want.to_list()
        eager, lazy, none = _both_routes(s, make)
        assert eager.to_list() == values_wanted, args
        assert lazy.to_list() == values_wanted, args
        types = {_value_type(x) for x in (want, eager, lazy, none)}
        assert len(types) == 1, (args, types)


@pytest.mark.parametrize("name", sorted(_TEXT_ONLY_CALLS))
def test_a_method_of_characters_refuses_a_binary_column(name):
    args = _TEXT_ONLY_CALLS[name]
    with pytest.raises((TypeError, ValueError)):
        getattr(_bytes_series().str, name)(*args)
    with pytest.raises((TypeError, ValueError), match="needs a String column, got binary"):
        _expr(_bytes_series(), lambda c: getattr(c.str, name)(*args))


def test_a_list_of_binary_joins_to_binary():
    s = _bytes_series()
    want = _python_bytes(lambda v: b"-".join(v.split(b"a")))
    parts = s.str.split("a")
    assert parts.str.join("-").to_list() == want
    for got in _both_routes(parts, lambda c: c.str.join("-")):
        assert got.dtype == dft.DType.BINARY
        assert got.to_list() in (want, [])
    assert _expr(s, lambda c: c.str.split("a").str.join("-")) == want


def test_a_text_and_a_binary_column_join_to_binary():
    df = DataFrame.from_dict({"b": _bytes_series(), "t": Series(["x", PI, "", "z", "y"])})
    for make in (
        lambda b, t: b.str.cat(t),
        lambda b, t: t.str.cat(b),
        lambda b, t: b.str.cat(t, "-"),
        lambda b, t: t.str.cat(b, "-"),
    ):
        want = make(df["b"], df["t"])
        assert want.dtype == dft.DType.BINARY
        for got in (
            df.with_columns(o=make(col("b"), col("t")))["o"],
            df.lazy().with_columns(o=make(col("b"), col("t"))).collect()["o"],
        ):
            assert got.dtype == dft.DType.BINARY
            assert got.to_list() == want.to_list()


@pytest.mark.parametrize("pattern", ["(a)", "(q)", "(?P<x>q)|(z)"])
def test_extractall_of_a_binary_column_gives_binary(pattern):
    got = _bytes_series().str.extractall(pattern)
    assert [got[c].dtype for c in got.columns[2:]] == [dft.DType.BINARY] * (len(got.columns) - 2)
    text = Series(["ab", None]).str.extractall(pattern)
    assert [text[c].dtype for c in text.columns[2:]] == [dft.DType.STRING] * (len(text.columns) - 2)


@pytest.mark.parametrize("end", ["\u00a0", "\u0085", "\u2028", "\u3000", " ", "\t", "\n", "x"])
@pytest.mark.parametrize("atom", [r"\h", r"\v", r"[\h]", r"[^\v]", r"\H", r"\V", r"\S", r"\s"])
def test_a_long_value_has_the_blanks_of_a_short_one(atom, end):
    rows = ["A" + "x" * n + end for n in (10, 300, 1000)]
    for pattern in (rf"A.*{atom}$", rf"A.*{atom}\z", rf"A.*{atom}"):
        for case in (True, False):
            short, *long = Series(rows).str.contains(pattern, case=case).to_list()
            assert long == [short, short], pattern


@pytest.mark.parametrize("pattern", [r"^.*a\s*$", r"A.*\Sb$", r"A.*\S$", r"x.*b\s*$", r"A.*\s\n"])
def test_a_long_value_ends_where_a_short_one_does(pattern):
    rx = re.compile(pattern)
    ends = [
        "a ",
        "a",
        "a\n",
        "a b",
        "Ab",
        "Ab\n",
        " b",
        "\tb",
        "\t\n",
        " \n",
        "\r\n",
        "b\t",
        "\r\nA",
    ]
    rows = ["A" + "x" * n + end for n in (3, 254, 300, 1000) for end in ends]
    want = [rx.search(v) is not None for v in rows]
    assert Series(rows).str.contains(pattern).to_list() == want
    raw = Series.from_arrow(pa.array([v.encode() for v in rows], pa.binary()))
    assert raw.str.contains(pattern).to_list() == want


@pytest.mark.parametrize(
    "pattern,same",
    [
        ("a{ 0, 2}b", "a{0,2}b"),
        ("a{ 0,1}", "a{0,1}"),
        ("a{\t2 }", "a{2}"),
        ("a{0,1,2}+", r"a\{0,1,2\}+"),
        ("a{x}", r"a\{x\}"),
        ("{b}", r"\{b\}"),
        ("a{0", r"a\{0"),
    ],
)
def test_a_brace_is_read_as_pcre2_reads_it(pattern, same):
    rows = ["", "b", "aab", "aaab", "a{0,1,2}}", "a{x}", "{b}", "a{0", "aa"]
    rx = re.compile(same)
    assert Series(rows).str.contains(pattern).to_list() == [bool(rx.search(v)) for v in rows]
    assert Series(rows).str.findall(pattern).to_list() == [rx.findall(v) for v in rows]


def test_findall_of_two_matches_a_byte_keeps_them_all():
    rows = ["a" * 5000, "ba" * 3000, None]
    pattern = "|a"
    want = [None if v is None else re.findall(pattern, v) for v in rows]
    assert Series(rows).str.findall(pattern).to_list() == want
    assert _expr(rows, lambda c: c.str.findall(pattern)) == want
