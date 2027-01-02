// SPDX-License-Identifier: MIT
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { DataFrame } from "../src/frame.ts";

const sample = () =>
  new Uint8Array(readFileSync(new URL("./arrow_sample.arrows", import.meta.url)));
/** The last cells of the JSON column. 1e400 is no whole number in the text. */
const BIG = [12345678901234567890n, Infinity, BigInt("9".repeat(310))];

test("each type of a column", () => {
  const df = new DataFrame(sample().slice());
  assert.equal(df.numRows, 4);
  const [first, second, third, fourth] = df.rows({ bigint: true });
  assert.deepEqual(first, {
    none: null,
    flag: true,
    i8: -1n,
    u8: 1n,
    i16: -1n,
    u16: 1n,
    i32: -1n,
    u32: 1n,
    i64: -1n,
    u64: 1n,
    f16: 1.5,
    f32: 1.5,
    f64: 0.1,
    ascii: "a",
    text: "\u00e9",
    bytes: [0, 255],
    two_bytes: [97, 98],
    decimal: "-1.05",
    hundreds: "-10500",
    day: 1n,
    clock: 1n,
    when: 1000n,
    length: 1000000n,
    list: [1n, null],
    big_list: ["a"],
    pair: [1n, 2n],
    struct: { x: 1n, y: { z: "q" } },
    map: { k: 1n },
    json: { a: [1, null] },
    ["__proto__"]: "own",
  });
  assert.deepEqual(
    Object.values(second!).filter((value) => value !== null),
    ["own"],
  );
  assert.deepEqual(
    [third!.i64, third!.u64, third!.f16, third!.f64, third!.ascii, third!.text, third!.json],
    [2n ** 53n - 1n, 2n ** 64n - 1n, -0.25, Infinity, "bc", "\u{1f600}b", BIG],
  );
  assert.deepEqual([third!.day, third!.list, third!.map, third!.bytes], [-1n, [], {}, []]);
  assert.deepEqual(fourth, third);
});

test("a column of numbers is a Float64Array with NaN for a missing value", () => {
  const df = new DataFrame<{ i64: number; u64: number; ascii: string; f16: number }>(sample());
  assert.deepEqual(df.column("i64"), new Float64Array([-1, NaN, 2 ** 53 - 1, 2 ** 53 - 1]));
  assert.deepEqual(df.column("f16"), new Float64Array([1.5, NaN, -0.25, -0.25]));
  assert.deepEqual(df.column("ascii"), ["a", null, "bc", "bc"]);
});

test("a number that does not fit is an error that names the column", () => {
  const df = new DataFrame(sample());
  assert.throws(() => df.column("u64"), /column u64: 18446744073709551615 .*bigint/);
  assert.throws(() => df.column("json"), /column json: 12345678901234567890 /);
  assert.throws(() => df.rows(), RangeError);
  assert.deepEqual(df.column("u64", { bigint: true })[2], 2n ** 64n - 1n);
  const exact = [{ a: [1, null] }, null, BIG, BIG];
  assert.deepEqual(df.column("json", { bigint: true }), exact);
  assert.throws(() => df.column("nope"), /no column nope; the columns are none, flag/);
});
