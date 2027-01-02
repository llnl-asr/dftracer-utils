// SPDX-License-Identifier: MIT
import { c, caseOf, duration, fn, lit, param, sub, tuple } from "../src/expr.ts";
import { Pipe, rowset } from "../src/pipe.ts";

const pipe = () => new Pipe();

/** Each built query, and the duql that it must mean. */
export const CASES: [built: { toString(): string }, text: string][] = [
  [
    rowset("data")
      .where(c("name").eq("read").and(c("dur").gt(1000)))
      .group("pid", { n: fn.count() })
      .sort(c("n").desc())
      .take(10),
    'from data | where name == "read" and dur > 1000 | group pid { n = count() } | sort -n | take 10',
  ],
  [pipe().where("dur > 5 and name == 'a|b'"), "where dur > 5 and name == 'a|b'"],
  [
    pipe().where(
      c("a")
        .eq(null)
        .or(c("b").eq(true))
        .or(c("c").eq(-5))
        .or(c("d").eq(1.5))
        .or(c("e").eq('x"y'))
        .or(c("f").eq(2n ** 60n)),
    ),
    "where a == null or b == true or c == -5 or d == 1.5 or e == 'x\"y' or f == 1152921504606846976",
  ],
  [
    pipe().where(
      c("ts")
        .between(duration(1, "s"), duration(5, "s"))
        .and(c("dur").gt(duration(250, "ms")))
        .and(c("name").eq(param("n"))),
    ),
    "where ts between 1s and 5s and dur > 250ms and name == $n",
  ],
  [
    pipe().where(
      lit(5)
        .sub(3)
        .eq(2)
        .and(c("x").neg().lt(duration(10, "us")))
        .and(c("a").floorDiv(2).mod(3).eq(lit(1.5).mul(2).div(4)))
        .and(c("a").coalesce(c("b")).add(1).ge(duration(2.5, "ns")))
        .and(lit(1).add(c("y")).le(2))
        .and(c("z").ne(0)),
    ),
    "where 5 - 3 == 2 and -x < 10us and a // 2 % 3 == 1.5 * 2 / 4 and (a ?? b) + 1 >= 2.5ns and 1 + y <= 2 and z != 0",
  ],
  [
    pipe().where(
      c("a")
        .neg()
        .coalesce(2)
        .eq(c("b").coalesce(-2))
        .and(lit(-3).coalesce(c("c")).eq(lit(-7).mod(3)))
        .and(c("d").neg().neg().eq(1)),
    ),
    "where ((-a) ?? 2) == (b ?? (-2)) and ((-3) ?? c) == (-7) % 3 and (-(-d)) == 1",
  ],
  [pipe().where("dur > 1 # keep long").take(1), "where dur > 1 | take 1"],
  [pipe().select(c("`odd key`.x"), "a.*.b"), "select `odd key`.x, a.*.b"],
  [
    pipe().where(
      c("a")
        .iregex("x")
        .and(c("a").notRegex("^x").or(c("b").regex("y")))
        .and(c("c").notIregex(c("p"))),
    ),
    'where a ~* "x" and (a !~ "^x" or b ~ "y") and c !~* p',
  ],
  [
    pipe().where(
      c("name")
        .isIn(param("names"))
        .and(c("path").notIlike(param("q"), { escape: "!" })),
    ),
    'where name in $names and path not ilike $q escape "!"',
  ],
  [
    pipe().where(
      c("x")
        .isIn([1, 2, 3])
        .and(c("y").notIn(["a", "b"])),
    ),
    'where x in [1, 2, 3] and y not in ["a", "b"]',
  ],
  [
    pipe().where(
      c("cat")
        .icontains("io")
        .and(c("tags").notIcontains("x", { any: true })),
    ),
    'where "io" in cat and "x" not in any(tags)',
  ],
  [
    pipe().where(
      c("name")
        .like("%Send%")
        .and(c("name").notIlike("%a_b%", { escape: "\\" }))
        .and(c("n").ilike("x"))
        .and(c("n").notLike("y")),
    ),
    'where name like "%Send%" and name not ilike "%a_b%" escape "\\\\" and n ilike "x" and n not like "y"',
  ],
  [
    pipe().where(
      c("x")
        .isNull()
        .or(c("y").isNotMissing())
        .or(c("z").isNotNull())
        .or(c("w").isMissing())
        .or(c("v").eq(1).not()),
    ),
    "where x is null or y is not missing or z is not null or w is missing or not v == 1",
  ],
  [
    pipe().where(
      c("ts")
        .notBetween(1, 2)
        .and(fn.any(c("tags")).eq("y")),
    ),
    'where ts not between 1 and 2 and any(tags) == "y"',
  ],
  [
    pipe().where(
      c("run")
        .ref("runs", "app")
        .eq("laghos")
        .and(c("k").ref("files", "path", "fhash").eq("a"))
        .and(lit(-1).ref("files", "size", "id").gt(0)),
    ),
    'where run -> runs.app == "laghos" and k -> files(fhash).path == "a" and (-1) -> files(id).size > 0',
  ],
  [
    pipe().derive({
      e: fn("myplug.entropy")(c("x"), { bins: 8 }),
      q: c("dur").quantile(0.5),
      l: [1, 2],
      s: "text",
    }),
    'derive e = myplug.entropy(x, bins = 8), q = quantile(dur, 0.5), l = [1, 2], s = "text"',
  ],
  [
    pipe()
      .where(
        c("ts")
          .datePart("hour")
          .eq(3)
          .and(c("x").asTime("ms").gt(duration(1, "s"))),
      )
      .derive({
        s: c("ts").toSeconds(),
        b: c("ts").bin(duration(1, "s")),
        f: c("ts").formatTime("%F"),
      }),
    'where date_part(ts, "hour") == 3 and as_time(x, "ms") > 1s | derive s = to_seconds(ts), b = bin(ts, 1s), f = format_time(ts, "%F")',
  ],
  [
    pipe().where(tuple(c("a"), c("b")).isIn([tuple(1, 2), tuple(3, 4)])),
    "where (a, b) in [(1, 2), (3, 4)]",
  ],
  [
    pipe()
      .where(c("fd").isIn(rowset("data").where(c("name").eq("open")).select("fd")))
      .derive({
        n: sub(
          rowset("data")
            .where(c("run").eq(c("^.run")))
            .agg({ c: fn.count() }),
        ),
      }),
    'where fd in (from data | where name == "open" | select fd) | derive n = (from data | where run == ^.run | agg { c = count() })',
  ],
  [
    pipe().where(c("fd").notIn(rowset("data").select("fd"))),
    "where fd not in (from data | select fd)",
  ],
  [
    pipe()
      .select("name", { d: c("dur").mul(2) }, c("ts"))
      .drop("args.x", c("cat"))
      .rename({ n: "name", p: "args.path" }),
    "select name, d = dur * 2, ts | drop args.x, cat | rename n = name, p = args.path",
  ],
  [pipe().distinct().distinct(c("pid"), "tid"), "distinct | distinct pid, tid"],
  [
    pipe().derive({
      s: caseOf([[c("dur").gt(500), "slow"]], "fast"),
      t: caseOf([
        [c("ok"), 1],
        [c("bad"), 2],
      ]),
    }),
    'derive s = case { dur > 500 => "slow", else => "fast" }, t = case { ok => 1, bad => 2 }',
  ],
  [
    pipe()
      .group([], { n: fn.count() })
      .agg({ n: fn.count(), s: c("dur").sum() }),
    "group { n = count() } | agg { n = count(), s = sum(dur) }",
  ],
  [
    pipe().group([{ h: c("host").lower() }, "pid"], { d: c("name").countDistinct() }),
    "group h = lower(host), pid { d = count_distinct(name) }",
  ],
  [
    pipe().window(
      {
        a: c("dur").sum().over({ rows: 3 }),
        b: c("dur").mean().over(duration(1, "s")),
        d: c("dur").max().over(param("w")),
      },
      { by: "pid", sort: "ts" },
    ),
    "window pid sort ts { a = sum(dur) over 3 rows, b = mean(dur) over 1s, d = max(dur) over $w }",
  ],
  [
    pipe()
      .window(
        { n: fn.rowNumber(), gap: c("ts").sub(c("ts").lag()) },
        { by: ["pid", "name"], sort: ["ts"] },
      )
      .window({ r: fn.rank() }, { sort: "-ts" }),
    "window pid, name sort ts { n = row_number(), gap = ts - lag(ts) } | window sort -ts { r = rank() }",
  ],
  [
    pipe()
      .pivot(c("name"), { s: c("dur").sum() }, { values: ["a", "b"] })
      .pivot("name", { s: c("dur").sum() }),
    'pivot name in ["a", "b"] { s = sum(dur) } | pivot name { s = sum(dur) }',
  ],
  [
    pipe().pivot(c("name").lower(), { n: fn.count() }, { values: ["a"] }),
    'pivot lower(name) in ["a"] { n = count() }',
  ],
  [
    pipe().where(
      fn
        .all(c("sizes"), c(".").gt(0))
        .and(fn.any(c("grid"), c(".[0]").eq(1)))
        .and(fn.any(c("events"), c(".name").eq(c("^.name")))),
    ),
    "where all(sizes, . > 0) and any(grid, .[0] == 1) and any(events, .name == ^.name)",
  ],
  [pipe().unpivot(["a", "b"], { key: "k", value: "v" }), "unpivot a, b as k, v"],
  [
    pipe()
      .distinct({ c: c("cat"), d: c("dur").floorDiv(10) })
      .pivot("k", { n: fn.count() }, { values: { x: "a", y: "b" } })
      .takeRange(3, param("b")),
    'distinct c = cat, d = dur // 10 | pivot k in ["a" as x, "b" as y] { n = count() } | take 3..$b',
  ],
  [
    pipe().sort(c("dur").desc({ nulls: "last" }), c("name").asc({ nulls: "first" }), "-ts"),
    "sort -dur nulls last, name nulls first, -ts",
  ],
  [
    pipe()
      .take(3, { by: "pid", sort: c("dur").desc() })
      .take(param("k")),
    "take 3 by pid sort -dur | take $k",
  ],
  [
    pipe().skip(5).sample(10, { percent: true, seed: 7 }).sample(100),
    "skip 5 | sample 10% seed 7 | sample 100",
  ],
  [
    pipe().expand("tags", { as: "t", withIndex: "i", keepEmpty: true }).expand("xs"),
    "expand tags as t with_index i keep_empty | expand xs",
  ],
  [
    pipe()
      .parse("name", "(?<op>\\w+)")
      .parse(c("args.fname"), 'a"b\\d')
      .parse("p", param("re"))
      .derive({ r: c("name").regexReplace("/+", "/") }),
    'parse name ~ "(?<op>\\\\w+)" | parse args.fname ~ "a\\"b\\\\d" | parse p ~ $re | derive r = regex_replace(name, "/+", "/")',
  ],
  [
    pipe()
      .lookup("files", "fhash", { into: "f" })
      .lookup("files", [["fhash", "fh"], "pid"]),
    "lookup files on fhash into f | lookup files on fhash == fh, pid",
  ],
  [
    pipe()
      .lookupAsof("samples", "pid", ["ts", "t"], {
        direction: "nearest",
        within: duration(5, "ms"),
      })
      .lookupAsof("samples", ["pid"], "ts", { direction: "forward", within: 7.5 }),
    "lookup samples on pid asof ts == t nearest within 5ms | lookup samples on pid asof ts forward within 7.5",
  ],
  [
    pipe()
      .lookup("files", "fhash", { how: "inner" })
      .lookup("files", "fhash", { how: "anti" })
      .lookup("files", "fhash", { into: "f", how: "inner" }),
    "lookup files on fhash inner | lookup files on fhash anti | lookup files on fhash inner into f",
  ],
  [
    pipe().lookup(rowset("files").take(3), ["pid"], { how: "anti" }),
    "lookup (from files | take 3) on pid anti",
  ],
  [pipe().lookupAsof(rowset("s"), "pid", "ts"), "lookup (from s) on pid asof ts"],
  [pipe().lookupOverlap("spans", "pid", { into: "m" }), "lookup spans on pid overlap into m"],
  [
    pipe()
      .union(rowset("b").where(c("x").eq(1)))
      .union("runs"),
    "union (from b | where x == 1) | union runs",
  ],
  [pipe().call(fn("myplug.table")(c("x"), { n: 3 })), "call myplug.table(x, n = 3)"],
  [
    pipe()
      .timeRange(duration(1, "s"), duration(5, "s"), { overlap: true })
      .callTree()
      .bucket(duration(1, "s"), { fill: true })
      .bucket(duration(2, "s")),
    "time_range 1s .. 5s overlap | call_tree | bucket 1s fill | bucket 2s",
  ],
  [
    pipe()
      .bucket(duration(5, "s"), { every: duration(1, "s"), at: duration(500, "ms") })
      .bucket(duration(1, "ms"), {
        every: param("e"),
        fill: "linear",
        range: [0, duration(6, "ms")],
        as: "b",
      })
      .bucket(param("w"), { fill: "forward" }),
    "bucket 5s every 1s at 500ms | bucket 1ms every $e fill linear from 0 to 6ms as b | bucket $w fill forward",
  ],
  [
    pipe()
      .timeRange(param("t0"), param("t0").add(duration(10, "s")))
      .timeRange(duration(1, "s"))
      .timeRange(undefined, duration(5, "s"), { overlap: true })
      .sample(param("n"), { seed: param("s") }),
    "time_range $t0 .. $t0 + 10s | time_range 1s .. | time_range .. 5s overlap | sample $n seed $s",
  ],
  [
    pipe()
      .session({ by: "pid", gap: duration(5, "ms"), max: duration(1, "s"), as: "s" })
      .session({ gap: duration(1, "ms") }),
    "session pid gap 5ms max 1s as s | session gap 1ms",
  ],
  [
    rowset("big")
      .let("big", rowset("data").where(c("dur").gt(100)))
      .define("slow", c("x").gt(5), ["x"])
      .where(fn.slow!(c("dur"))),
    "let big = from data | where dur > 100;\ndef slow(x) = x > 5;\nfrom big | where slow(dur)",
  ],
  [
    rowset("data")
      .define(
        "io_rate",
        pipe()
          .where(c("cat").eq("POSIX"))
          .bucket(c("d") as never)
          .agg({ b: c("size").sum() }),
        ["d"],
      )
      .define("pos", pipe().where(c("size").gt(0)))
      .define("m", fn.sort!(c("g")), ["g"])
      .use("io_rate", duration(1, "ms"))
      .use("pos")
      .sort("b"),
    'def io_rate(d) = where cat == "POSIX" | bucket d | agg { b = sum(size) };\ndef pos = where size > 0;\ndef m(g) = (sort(g));\nfrom data | io_rate(1ms) | pos() | sort b',
  ],
  [
    pipe().where(
      c("xs")
        .at(c("i"))
        .eq(c("xs").at(2))
        .and(c("xs").at(-1).gt(0))
        .and(c("a.b").at(c("i").sub(1)).gt(0)),
    ),
    "where xs[i] == xs[2] and xs[-1] > 0 and a.b[i - 1] > 0",
  ],
  ...["a\"b'c", "ends\\", "tab\tnew\nline", "\x01\x7f", "\u00e9 \u{1f600}"].map(
    (text): [Pipe, string] => [pipe().where(c("x").eq(text)), `where x == ${JSON.stringify(text)}`],
  ),
];
