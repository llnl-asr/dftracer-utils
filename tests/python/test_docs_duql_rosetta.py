# SPDX-License-Identifier: MIT
"""The duql, SQL and pandas page gives the same result in all three forms.

ROWS mirrors the table rows of docs/source/reference/duql-for-sql-and-pandas.rst.
The test parses every table row on the page and compares it with ROWS in both
directions, so the page and this list cannot drift.
Each duql form runs on the page's own trace and must equal the pandas form.
Each SQL form runs on SQLite over the same rows, except the quantile row,
which runs on DuckDB.
The window rows also run on traces with out-of-order times and ties, and the
stable sort rows run on the trace with ties."""

import gzip
import re
import sqlite3
import textwrap
from pathlib import Path

import pytest

pd = pytest.importorskip("pandas")

ROOT = Path(__file__).resolve().parents[2]
PAGE = ROOT / "docs" / "source" / "reference" / "duql-for-sql-and-pandas.rst"
BLOCK = re.compile(r"^(\s*)\.\. code-block:: (\w+)\s*$")

# Order of the compared rows.
SORTED = "sorted"  # sort all three results before the compare
ORDERED_DP = "ordered-duql-pandas"  # duql and pandas keep an order; SQL has none
ORDERED = "ordered"  # all three keep the order (SQL has ORDER BY)
APPROX = "approx"  # quantile estimate, compared with a 2% tolerance

PANDAS_EXTRA = {"args"}
SQL_EXTRA = {"rn"}

# (heading, duql, sql, pandas, mode)
ROWS = [
    (
        "Filter",
        'where cat == "POSIX"',
        "SELECT * FROM trace WHERE cat = 'POSIX'",
        'df[df.cat == "POSIX"]',
        ORDERED_DP,
    ),
    (
        "Filter",
        'where cat == "POSIX" and dur > 1ms',
        "SELECT * FROM trace WHERE cat = 'POSIX' AND dur > 1000",
        'df[(df.cat == "POSIX") & (df.dur > 1000)]',
        ORDERED_DP,
    ),
    (
        "Filter",
        'where name in ["open", "fread"]',
        "SELECT * FROM trace WHERE name IN ('open', 'fread')",
        'df[df.name.isin(["open", "fread"])]',
        ORDERED_DP,
    ),
    (
        "Filter",
        'where name like "f%"',
        "SELECT * FROM trace WHERE name LIKE 'f%'",
        'df[df.name.str.startswith("f")]',
        ORDERED_DP,
    ),
    (
        "Pick columns",
        "select name, dur",
        "SELECT name, dur FROM trace",
        'df[["name", "dur"]]',
        ORDERED_DP,
    ),
    (
        "Pick columns",
        "distinct cat, name",
        "SELECT DISTINCT cat, name FROM trace",
        'df[["cat", "name"]].drop_duplicates()',
        ORDERED_DP,
    ),
    (
        "Aggregate",
        "agg { n = count() }",
        "SELECT COUNT(*) AS n FROM trace",
        'pd.DataFrame({"n": [len(df)]})',
        SORTED,
    ),
    (
        "Aggregate",
        "agg { total = sum(dur), avg = mean(dur), longest = max(dur) }",
        "SELECT SUM(dur) AS total, AVG(dur) AS avg, MAX(dur) AS longest FROM trace",
        'pd.DataFrame({"total": [df.dur.sum()], "avg": [df.dur.mean()], "longest": [df.dur.max()]})',
        SORTED,
    ),
    (
        "Aggregate",
        "agg { kinds = count_distinct(name) }",
        "SELECT COUNT(DISTINCT name) AS kinds FROM trace",
        'pd.DataFrame({"kinds": [df.name.nunique()]})',
        SORTED,
    ),
    (
        "Aggregate",
        "agg { slow = count_if(dur > 1ms) }",
        "SELECT COUNT(*) FILTER (WHERE dur > 1000) AS slow FROM trace",
        'pd.DataFrame({"slow": [(df.dur > 1000).sum()]})',
        SORTED,
    ),
    (
        "Aggregate",
        "agg { p50 = quantile(dur, 0.5) }",
        "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY dur) AS p50 FROM trace",
        'pd.DataFrame({"p50": [df.dur.quantile(0.5)]})',
        APPROX,
    ),
    (
        "Group",
        "group cat { n = count(), total = sum(dur) }",
        "SELECT cat, COUNT(*) AS n, SUM(dur) AS total FROM trace GROUP BY cat",
        'df.groupby("cat", as_index=False).agg(n=("dur", "size"), total=("dur", "sum"))',
        ORDERED_DP,
    ),
    (
        "Group",
        "group cat, pid { avg = mean(dur) }",
        "SELECT cat, pid, AVG(dur) AS avg FROM trace GROUP BY cat, pid",
        'df.groupby(["cat", "pid"], as_index=False).agg(avg=("dur", "mean"))',
        ORDERED_DP,
    ),
    (
        "Group",
        "group name { n = count() } | where n > 100",
        "SELECT name, COUNT(*) AS n FROM trace GROUP BY name HAVING COUNT(*) > 100",
        'df.groupby("name", as_index=False).agg(n=("dur", "size")).query("n > 100")',
        ORDERED_DP,
    ),
    (
        "Sort and limit",
        "sort -dur | take 5",
        "SELECT * FROM trace ORDER BY dur DESC LIMIT 5",
        'df.sort_values("dur", ascending=False, kind="stable").head(5)',
        ORDERED,
    ),
    (
        "Sort and limit",
        "sort ts | skip 10 | take 5",
        "SELECT * FROM trace ORDER BY ts LIMIT 5 OFFSET 10",
        'df.sort_values("ts", kind="stable").iloc[10:15]',
        ORDERED,
    ),
    (
        "Sort and limit",
        "group name { n = count() } | sort -n, name | take 3",
        "SELECT name, COUNT(*) AS n FROM trace GROUP BY name ORDER BY n DESC, name LIMIT 3",
        'df.groupby("name", as_index=False).agg(n=("dur", "size")).sort_values(["n", "name"], ascending=[False, True]).head(3)',
        ORDERED,
    ),
    (
        "Sort and limit",
        "take 2 by cat sort -dur",
        "SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY cat ORDER BY dur DESC) AS rn FROM trace) AS t WHERE rn <= 2",
        'df.sort_values("dur", ascending=False, kind="stable").groupby("cat").head(2)',
        ORDERED_DP,
    ),
    (
        "Time buckets",
        "bucket 1ms | agg { n = count() }",
        "SELECT ts / 1000 * 1000 AS bucket, COUNT(*) AS n FROM trace GROUP BY ts / 1000 * 1000",
        'df.assign(bucket=df.ts // 1000 * 1000).groupby("bucket", as_index=False).agg(n=("ts", "size"))',
        ORDERED_DP,
    ),
    (
        "Time buckets",
        "bucket 1ms | group cat { total = sum(dur) }",
        "SELECT ts / 1000 * 1000 AS bucket, cat, SUM(dur) AS total FROM trace GROUP BY ts / 1000 * 1000, cat",
        'df.assign(bucket=df.ts // 1000 * 1000).groupby(["bucket", "cat"], as_index=False).agg(total=("dur", "sum"))',
        ORDERED_DP,
    ),
    (
        "Derived columns",
        "derive ms = dur / 1000 | select name, ms",
        "SELECT name, dur / 1000.0 AS ms FROM trace",
        'df.assign(ms=df.dur / 1000)[["name", "ms"]]',
        ORDERED_DP,
    ),
    (
        "Derived columns",
        'derive kind = if(dur > 1ms, "slow", "fast") | group kind { n = count() }',
        "SELECT CASE WHEN dur > 1000 THEN 'slow' ELSE 'fast' END AS kind, COUNT(*) AS n FROM trace GROUP BY 1",
        'df.assign(kind=df.dur.gt(1000).map({True: "slow", False: "fast"})).groupby("kind", as_index=False).agg(n=("dur", "size"))',
        ORDERED_DP,
    ),
    (
        "Window and rank",
        "window pid sort ts { gap = ts - lag(ts) } | select pid, ts, gap",
        "SELECT pid, ts, ts - LAG(ts) OVER (PARTITION BY pid ORDER BY ts) AS gap FROM trace",
        'df.assign(gap=df.ts - df.sort_values("ts", kind="stable").groupby("pid").ts.shift())[["pid", "ts", "gap"]]',
        ORDERED_DP,
    ),
    (
        "Window and rank",
        "window cat sort -dur { r = rank() } | select cat, dur, r | where r <= 2",
        "SELECT cat, dur, r FROM (SELECT cat, dur, RANK() OVER (PARTITION BY cat ORDER BY dur DESC) AS r FROM trace) AS t WHERE r <= 2",
        'df.assign(r=df.groupby("cat").dur.rank(method="min", ascending=False))[["cat", "dur", "r"]].query("r <= 2")',
        ORDERED_DP,
    ),
    (
        "Window and rank",
        "window pid sort ts { run = running_sum(dur) } | select pid, ts, run",
        "SELECT pid, ts, SUM(dur) OVER (PARTITION BY pid ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run FROM trace",
        'df.assign(run=df.sort_values("ts", kind="stable").groupby("pid").dur.cumsum())[["pid", "ts", "run"]]',
        ORDERED_DP,
    ),
    (
        "Join or lookup",
        "lookup (from data | group pid { total = sum(dur) }) on pid | select pid, ts, total",
        "SELECT t.pid, t.ts, s.total FROM trace AS t LEFT JOIN (SELECT pid, SUM(dur) AS total FROM trace GROUP BY pid) AS s ON t.pid = s.pid",
        'df.merge(df.groupby("pid", as_index=False).agg(total=("dur", "sum")), on="pid", how="left")[["pid", "ts", "total"]]',
        ORDERED_DP,
    ),
    (
        "Join or lookup",
        "where pid in (from data | where dur > 2495 | select pid)",
        "SELECT * FROM trace WHERE pid IN (SELECT pid FROM trace WHERE dur > 2495)",
        "df[df.pid.isin(df[df.dur > 2495].pid)]",
        ORDERED_DP,
    ),
    (
        "Pivot",
        'group name, cat { t = sum(dur) } | pivot cat in ["POSIX", "STDIO"] { t = sum(t) }',
        "SELECT name, SUM(CASE WHEN cat = 'POSIX' THEN dur END) AS \"t.POSIX\", SUM(CASE WHEN cat = 'STDIO' THEN dur END) AS \"t.STDIO\" FROM trace GROUP BY name",
        'df.pivot_table(index="name", columns="cat", values="dur", aggfunc="sum").add_prefix("t.").reset_index()',
        ORDERED_DP,
    ),
]

HEADINGS = []
for _row in ROWS:
    if _row[0] not in HEADINGS:
        HEADINGS.append(_row[0])

WINDOW_ROWS = [row for row in ROWS if row[0] == "Window and rank"]

# (ts, pid, cat, name, dur); ts is out of order and ties on ts in one pid.
# Tied events have the same dur, so a SQL ROWS frame gives one answer.
TRACE2 = [
    (300, 1, "POSIX", "read", 40),
    (100, 1, "POSIX", "write", 7),
    (100, 1, "POSIX", "write", 7),
    (200, 1, "STDIO", "fread", 25),
    (150, 2, "POSIX", "read", 40),
    (50, 2, "STDIO", "fwrite", 3),
    (50, 2, "STDIO", "fwrite", 3),
    (400, 2, "STDIO", "fread", 12),
    (90, 2, "POSIX", "open", 25),
]

# Ties on ts with a different dur, so only a stable sort gives the duql order.
# SQL gives no order among equal keys, so this trace runs duql against pandas only.
# The window rows and the stable sort rows run on it.
TRACE3 = [
    (300, 1, "POSIX", "read", 40),
    (100, 1, "POSIX", "write", 9),
    (100, 1, "POSIX", "write", 7),
    (100, 1, "POSIX", "open", 5),
    (200, 1, "STDIO", "fread", 25),
    (50, 2, "STDIO", "fwrite", 3),
    (50, 2, "STDIO", "fwrite", 8),
    (400, 2, "STDIO", "fread", 12),
]
# More than 16 ties, so an unstable sort really reorders them.
TRACE3 += [(100, 1, "POSIX", "read", 10 + k) for k in range(30)]
TRACE3 += [(500 + k, 1 + k % 2, ("POSIX", "STDIO")[k % 2], "write", 99) for k in range(30)]


def _page_text():
    assert PAGE.exists(), "missing page: %s" % PAGE
    return PAGE.read_text(encoding="utf-8")


def _first_python_block(text):
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        m = BLOCK.match(lines[i])
        i += 1
        if not m or m.group(2) != "python":
            continue
        indent = len(m.group(1))
        while i < len(lines) and lines[i].lstrip().startswith(":"):
            i += 1
        body = []
        while i < len(lines):
            line = lines[i]
            if line.strip() and len(line) - len(line.lstrip()) <= indent:
                break
            body.append(line)
            i += 1
        return textwrap.dedent("\n".join(body)).strip("\n")
    raise AssertionError("no python block on the page")


def _page_rows(text):
    """Every list-table row of the page as (heading, duql, sql, pandas)."""
    lines = text.splitlines()
    heading = None
    rows = []
    i = 0
    while i < len(lines):
        line = lines[i]
        nxt = lines[i + 1] if i + 1 < len(lines) else ""
        if line and nxt and set(nxt) == {"-"} and len(nxt) == len(line):
            heading = line
        first = re.match(r"^ {3}\* - ``(.*)``$", line)
        if first:
            cells = [first.group(1)]
            for k in (1, 2):
                m = re.match(r"^ {5}- ``(.*)``$", lines[i + k])
                assert m, "bad table row at line %d" % (i + 1 + k)
                cells.append(m.group(1))
            rows.append((heading,) + tuple(cells))
            i += 3
            continue
        i += 1
    return rows


def _write_trace(path, events):
    with gzip.open(str(path), "wt") as f:
        for ts, pid, cat, name, dur in events:
            f.write(
                '{"name":"%s","cat":"%s","pid":%d,"tid":1,"ts":%d,"dur":%d,"ph":1,"args":{}}\n'
                % (name, cat, pid, ts, dur)
            )


@pytest.fixture(scope="module")
def setup(tmp_path_factory):
    import os

    work = tmp_path_factory.mktemp("rosetta")
    code = _first_python_block(_page_text())
    assert 'tv = TraceViewer("trace.pfw.gz")' in code
    assert 'df = pd.read_json("trace.pfw.gz", lines=True)' in code
    old = os.getcwd()
    os.chdir(str(work))
    try:
        ns = {"__name__": "__rosetta__"}
        exec(compile(code, "<page setup>", "exec"), ns)
        yield ns["tv"], ns["df"]
    finally:
        os.chdir(old)


@pytest.fixture(scope="module")
def setup2(tmp_path_factory):
    from dftracer.utils.trace import TraceViewer

    path = tmp_path_factory.mktemp("rosetta2") / "trace2.pfw.gz"
    _write_trace(path, TRACE2)
    return TraceViewer(str(path)), pd.read_json(str(path), lines=True)


@pytest.fixture(scope="module")
def setup3(tmp_path_factory):
    from dftracer.utils.trace import TraceViewer

    path = tmp_path_factory.mktemp("rosetta3") / "trace3.pfw.gz"
    _write_trace(path, TRACE3)
    return TraceViewer(str(path)), pd.read_json(str(path), lines=True)


def _sqlite(df):
    con = sqlite3.connect(":memory:")
    df.drop(columns=["args"]).to_sql("trace", con, index=False)
    return con


@pytest.fixture(scope="module")
def sqlite_con(setup):
    con = _sqlite(setup[1])
    yield con
    con.close()


@pytest.fixture(scope="module")
def sqlite_con2(setup2):
    con = _sqlite(setup2[1])
    yield con
    con.close()


def _norm(frame, cols, ordered):
    out = frame[cols].copy()
    out.columns.name = None
    for c in cols:
        s = out[c]
        if pd.api.types.is_numeric_dtype(s.dtype) or pd.api.types.is_bool_dtype(s.dtype):
            out[c] = s.astype("float64")
        else:
            out[c] = s.astype(object)
    if not ordered:
        out = out.sort_values(cols, kind="mergesort")
    return out.reset_index(drop=True)


def _same(got, want, extra, ordered, mode):
    cols = list(got.columns)
    assert set(cols) == set(want.columns) - extra, (
        "columns differ: duql %s, other %s, allowed extra %s"
        % (sorted(cols), sorted(want.columns), sorted(extra))
    )
    rtol = 0.02 if mode == APPROX else 1e-9
    pd.testing.assert_frame_equal(
        _norm(got, cols, ordered),
        _norm(want, cols, ordered),
        check_dtype=False,
        check_exact=False,
        rtol=rtol,
        atol=0,
    )


def _ids(rows):
    return ["%s-%d" % (row[0].replace(" ", "_"), n) for n, row in enumerate(rows)]


def test_page_and_rows_match():
    text = _page_text()
    assert len(ROWS) >= 20
    for heading in HEADINGS:
        assert "\n%s\n%s\n" % (heading, "-" * len(heading)) in text, heading
    for _, duql, sql, pandas_expr, _ in ROWS:
        for form in (duql, sql, pandas_expr):
            assert "``%s``" % form in text, form
    page = _page_rows(text)
    mine = [row[:4] for row in ROWS]
    for row in page:
        assert row in mine, "page row not in ROWS: %r" % (row,)
    assert page == mine


def _run_pandas(tv, df, row):
    _, duql, _, pandas_expr, mode = row
    got = tv.duql(duql).collect().to_pandas()
    want = eval(pandas_expr, {"df": df, "pd": pd})
    assert isinstance(want, pd.DataFrame), pandas_expr
    assert len(got) > 0, duql
    assert len(got) == len(want), (duql, len(got), len(want))
    _same(got, want, PANDAS_EXTRA, mode in (ORDERED, ORDERED_DP), mode)


def _run_sql(tv, con, row):
    _, duql, sql, _, mode = row
    got = tv.duql(duql).collect().to_pandas()
    want = pd.read_sql_query(sql, con)
    _same(got, want, SQL_EXTRA, mode == ORDERED, mode)


@pytest.mark.parametrize("row", ROWS, ids=_ids(ROWS))
def test_duql_equals_pandas(setup, row):
    _run_pandas(setup[0], setup[1], row)


@pytest.mark.parametrize(
    "row", [r for r in ROWS if r[4] != APPROX], ids=_ids([r for r in ROWS if r[4] != APPROX])
)
def test_duql_equals_sqlite(setup, sqlite_con, row):
    _run_sql(setup[0], sqlite_con, row)


@pytest.mark.parametrize("row", [r for r in ROWS if r[4] == APPROX], ids=["quantile"])
def test_duql_equals_duckdb(setup, row):
    duckdb = pytest.importorskip("duckdb")
    tv, df = setup
    con = duckdb.connect()
    con.register("trace", df.drop(columns=["args"]))
    got = tv.duql(row[1]).collect().to_pandas()
    want = con.execute(row[2]).df()
    _same(got, want, SQL_EXTRA, False, row[4])


@pytest.mark.parametrize("row", WINDOW_ROWS, ids=_ids(WINDOW_ROWS))
def test_window_rows_on_out_of_order_trace(setup2, sqlite_con2, row):
    tv, df = setup2
    _run_pandas(tv, df, row)
    _run_sql(tv, sqlite_con2, row)


@pytest.mark.parametrize("row", WINDOW_ROWS, ids=_ids(WINDOW_ROWS))
def test_window_rows_keep_input_order_on_ties(setup3, row):
    tv, df = setup3
    _run_pandas(tv, df, row)


TIE_SORT_ROWS = [row for row in ROWS if 'kind="stable"' in row[3] and row[0] != "Window and rank"]


def test_tie_sort_rows_exist():
    assert len(TIE_SORT_ROWS) == 3


@pytest.mark.parametrize("row", TIE_SORT_ROWS, ids=_ids(TIE_SORT_ROWS))
def test_sort_rows_keep_input_order_on_ties(setup3, row):
    tv, df = setup3
    _run_pandas(tv, df, row)
