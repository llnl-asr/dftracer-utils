// SPDX-License-Identifier: MIT
import { createSignal } from "solid-js";
import { textClause } from "../data/fields";

export function createQuery(deps: { onApplied: () => void }) {
  const [duqlText, setDuqlText] = createSignal("");
  const [appliedDuql, setAppliedDuql] = createSignal("");

  function applyDuql(e?: Event) {
    e?.preventDefault();
    setAppliedDuql(duqlText());
    deps.onApplied();
  }

  function filterByName(name: string) {
    const q = textClause("name", name);
    if (!q) return;
    setDuqlText(q);
    setAppliedDuql(q);
    deps.onApplied();
  }

  function clearDuql() {
    setDuqlText("");
    setAppliedDuql("");
    deps.onApplied();
  }

  return { duqlText, setDuqlText, appliedDuql, applyDuql, filterByName, clearDuql };
}

export type Query = ReturnType<typeof createQuery>;
