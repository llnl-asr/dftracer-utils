// SPDX-License-Identifier: MIT
import { createSignal } from "solid-js";
import { entityClause, laneClause, textClause } from "../data/fields";
import type { Query } from "./query";
import type { TraceSpan } from "./shell";

// Range the Analyze panel aggregates over; null means the whole trace. A
// rectangle selection also carries the lanes (pid/tid) and the operation
// names under the rows it covered.
export type AnScope = {
  t0: number;
  t1: number;
  lanes?: { pid: string; tid: string }[];
  names?: string[];
};

// duql predicate narrowing to one Analyze row (null when not expressible,
// e.g. the file tab keys on a resolved path, not the fhash we could filter on).
export function distPredicate(tab: string, raw: string): string | null {
  if (tab === "name" || tab === "cat") return textClause(tab, raw);
  if (tab === "pid") return entityClause(raw);
  return null;
}

export function createScope(query: Query, span: TraceSpan) {
  const [anScope, setAnScope] = createSignal<AnScope | null>(null);
  const scopeRange = (): [number, number] => {
    const s = anScope();
    return s ? [s.t0, s.t1] : [0, span.total];
  };
  // duql clause restricting to the selected lanes, or "" for the whole height.
  const laneFilter = (): string => {
    const lanes = anScope()?.lanes;
    if (!lanes || lanes.length === 0) return "";
    const clauses = lanes.map((l) => laneClause(l.pid, l.tid));
    if (clauses.some((c) => c == null)) return "";
    return `(${clauses.join(" or ")})`;
  };
  // Clause restricting to the operations under the covered rows.
  const nameFilter = (): string => {
    const names = anScope()?.names;
    if (!names || names.length === 0) return "";
    const clauses = names.map((n) => textClause("name", n));
    if (clauses.some((c) => c == null)) return "";
    return `(${clauses.join(" or ")})`;
  };
  // Combine the applied query with the selection's lane and name filters.
  const scopedDuql = (): string =>
    [query.appliedDuql(), laneFilter(), nameFilter()]
      .filter((c) => c)
      .map((c) => `(${c})`)
      .join(" and ");
  const scopeKey = () => {
    const s = anScope();
    if (!s) return "all";
    return `${Math.floor(s.t0)}-${Math.ceil(s.t1)}|${laneFilter()}|${nameFilter()}`;
  };

  return { anScope, setAnScope, scopeRange, scopedDuql, scopeKey };
}

export type Scope = ReturnType<typeof createScope>;
