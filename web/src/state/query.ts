// SPDX-License-Identifier: MIT
import { createSignal, flush } from "solid-js";
import { textClause } from "../data/fields";

export function createQuery(deps: { onApplied: () => void }) {
  const [duqlText, setDuqlText] = createSignal("");
  const [appliedDuql, setAppliedDuql] = createSignal("");

  function apply(duql: string) {
    setAppliedDuql(duql);
    flush(); // the requests of onApplied read the new query
    deps.onApplied();
  }

  function applyDuql(e?: Event) {
    e?.preventDefault();
    apply(duqlText());
  }

  function filterByName(name: string) {
    const q = textClause("name", name);
    if (!q) return;
    setDuqlText(q);
    apply(q);
  }

  function clearDuql() {
    setDuqlText("");
    apply("");
  }

  return { duqlText, setDuqlText, appliedDuql, applyDuql, filterByName, clearDuql };
}

export type Query = ReturnType<typeof createQuery>;
