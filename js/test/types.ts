// SPDX-License-Identifier: MIT
// Only checked by the compiler: what TypeScript knows about a query in the built package.
import { c, caseOf, fn, lit, rowset, TraceViewer, type DataFrame } from "dftracer-utils";

type Same<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
declare function same<A, B>(...differ: Same<A, B> extends true ? [] : ["the types differ"]): void;
type RowOf<T> = T extends { collect(): Promise<DataFrame<infer R>> } ? R : never;

const trace = new TraceViewer(new URL("https://example.org/a.pfw.gz"));

const top = trace
  .where(c("dur").gt(5))
  .group("name", { n: fn.count(), total: c("dur").sum() })
  .sort("-total");
same<RowOf<typeof top>, { name: string | null; n: number; total: number | null }>();
// @ts-expect-error no such column
top.sort("totl");
// @ts-expect-error a number against text
c("dur").gt("5");

export const derived = trace.derive({ ms: c("dur").div(1000), one: lit(1) }).select("name", "ms");
same<RowOf<typeof derived>, { name: string | null; ms: number | null }>();

export const buckets = trace.bucket(1000).group("cat", { busy: fn.busy() });
same<RowOf<typeof buckets>, { bucket: number | null; cat: string | null; busy: number | null }>();

const own = trace.duql<{ ts: number; label: string }>("select ts, label = name");
export async function columns(): Promise<void> {
  const df = await own.collect();
  same<typeof df extends DataFrame<infer R> ? R : never, { ts: number; label: string }>();
  const ts: Float64Array = df.column("ts");
  const label: string[] = df.column("label");
  // @ts-expect-error no such column
  df.column("lable");
  const exact: (number | bigint | null)[] = df.column("ts", { bigint: true });
  for await (const part of trace.stream()) {
    const name: string | null | undefined = part.rows()[0]?.name;
    void name;
  }
  const asIs: string[] = df.column("label", { bigint: true });
  void [ts, label, exact, asIs];
}

trace.union(rowset("data")).derive({ kind: caseOf([[c("dur").gt(1), "slow"]], "fast") });
trace.lookup(trace.select("pid", "name"), "pid", { into: "other" });
export async function exact(): Promise<void> {
  const one = await trace.select({ one: lit(1) }).collect();
  const cells: (number | bigint | null)[] = one.column("one", { bigint: true });
  const cell: number | bigint | null = one.rows({ bigint: true })[0]!.one;
  const lists = await trace.select({ list: lit([1, 2]) }).collect();
  // @ts-expect-error a number of a list can be a bigint
  void (lists.column("list", { bigint: true })[0]![0]! + 1);
  const quoted = await trace.select("args.`job-id`").collect();
  void [cells, cell, quoted.column("args.job-id")];
}
// @ts-expect-error the key of a pivot has no name of its own
trace.pivot({ k: c("name") }, {});
// @ts-expect-error a number is no query
trace.union(123);
// @ts-expect-error a truth value is no set
c("dur").isIn(false);
export const whole = trace.select({ one: 1n, two: lit(2n) });
same<RowOf<typeof whole>, { one: number; two: number }>();
// @ts-expect-error an unknown direction
trace.lookupAsof("x", "pid", "ts", { direction: "back" });
