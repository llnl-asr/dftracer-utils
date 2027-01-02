// SPDX-License-Identifier: MIT
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { test } from "node:test";
import { c, duration, fn, lit, param } from "../src/expr.ts";
import { Pipe, rowset, source } from "../src/pipe.ts";
import { CASES } from "./builder_cases.ts";

// The Python tests parse both texts of each pair with the engine.
const GOLDEN = new URL("./builder_golden.json", import.meta.url);

test("the builder writes the recorded text", () => {
  const built = CASES.map(([query, text]) => ({ built: String(query), text }));
  if (process.env.RECORD) writeFileSync(GOLDEN, `${JSON.stringify(built, null, 2)}\n`);
  assert.deepEqual(built, JSON.parse(readFileSync(GOLDEN, "utf8")));
});

test("a file of another trace is a parameter", () => {
  const [a, b] = [new File(["a"], "a.pfw.gz"), new File(["b"], "a.pfw.gz")];
  const side = source(a, b).where(c("x").eq(1));
  const query = rowset("data").lookup(side, "pid").union(source(a));
  const files = [...query.inline().bound];
  assert.deepEqual(
    files.map(([, file]) => file),
    [a, b],
  );
  const [first, second] = files.map(([name]) => name);
  assert.equal(
    String(query),
    `from data | lookup (from $${first}, $${second} | where (x == 1)) on pid | union (from $${first})`,
  );
});

test("a query inside another one keeps its values", () => {
  const side = rowset("a")
    .where(c("x").gt(param("cut")))
    .bind({ cut: 10 });
  const query = rowset("b").bind({ cut: 10 }).union(side);
  assert.deepEqual([...query.inline().bound], [["cut", 10]]);
  assert.throws(() => String(query.bind({ cut: 20 })), /\$cut has two values/);
  assert.throws(() => rowset("b").union(side.let("n", rowset("c"))), /outer query/);
});

test("a name cannot change the query", () => {
  const all = new Pipe();
  assert.throws(() => all.select({ ["x = 2, y"]: 1 }), /no duql name/);
  assert.throws(() => all.select("x | take 1"), /no duql field/);
  assert.throws(() => all.sort("-x # y" as never), /no duql field/);
  assert.throws(() => all.union("a | b"), /no duql name/);
  assert.throws(() => c("x) | drop (y"), /no duql field/);
  assert.throws(() => c("True"), /in backticks/);
  assert.throws(() => c("a[ 0 ]"), /no duql field/);
  assert.throws(() => c("a[-0]"), /no duql field/);
  assert.equal(String(c("`true`").eq(true)), "(`true` == true)");
  assert.throws(() => all.bind({ "a b": 1 }), /no duql name/);
  assert.equal(String(all.select({ constructor: c("name") })), "select constructor = name");
});

test("a query does not change", () => {
  const base = rowset("data");
  base.where("x > 1");
  assert.equal(String(base), "from data");
});

test("what duql cannot say is an error", () => {
  assert.throws(() => lit(Number.NaN), RangeError);
  assert.throws(() => duration(1, "weeks" as never), RangeError);
  const how = "inner | take 1" as never;
  assert.throws(() => new Pipe().lookup("a", "b", { how }), /how is left or inner or anti/);
  assert.throws(() => new Pipe().lookupAsof("a", "b", "ts", { direction: how }), RangeError);
  assert.throws(() => new Pipe().bucket(1, { fill: how }), RangeError);
  assert.throws(() => c("dur").asc({ nulls: how }), RangeError);
  assert.throws(() => duration(-1, "ms"), RangeError);
  assert.throws(() => fn.sort!(c("xs")).at(0), TypeError);
  assert.throws(() => c("x").eq((() => 1) as never), TypeError);
  assert.throws(() => c("ts").lag(undefined, 0), /argument 1 of lag/);
  assert.throws(() => new Pipe().timeRange(undefined), TypeError);
  assert.throws(() => new Pipe().lookup("a", "b", { how: "anti", into: "c" }), TypeError);
  assert.throws(() => new Pipe().bucket(1, { range: [0, 1] }), TypeError);
  assert.throws(() => new Pipe().take(3, { sort: c("dur").desc() }), TypeError);
});
