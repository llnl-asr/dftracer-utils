// SPDX-License-Identifier: MIT
import { createMemo, createSignal } from "solid-js";
import type { CounterHoverInfo, CounterSelectInfo, CounterSeriesInfo } from "../timeline/timeline";

// Virtual scroll over the (possibly ~1800) counter series: only rows in view
// are rendered, so the whole list is browsable without wedging the thread.
export const CROW_H = 26; // px per counter row (matches .counters-item)
const VLIST_H = 300; // px list viewport (matches .counters-list max-height)
export const ADD_ALL_CAP = 120; // guard against selecting a runaway number of lanes

// Filter supports plain substring, /regex/, and glob (* ?). Empty = all.
function matcher(filter: string): (name: string) => boolean {
  const f = filter.trim();
  if (!f) return () => true;
  if (f.length >= 2 && f.startsWith("/") && f.endsWith("/")) {
    try {
      const re = new RegExp(f.slice(1, -1), "i");
      return (n) => re.test(n);
    } catch {
      /* invalid regex: fall through to substring */
    }
  }
  if (f.includes("*") || f.includes("?")) {
    const rx = f
      .replace(/[.+^${}()|[\]\\]/g, "\\$&")
      .replace(/\*/g, ".*")
      .replace(/\?/g, ".");
    try {
      const re = new RegExp(rx, "i");
      return (n) => re.test(n);
    } catch {
      /* fall through */
    }
  }
  const lf = f.toLowerCase();
  return (n) => n.toLowerCase().includes(lf);
}

// ph="C" counter track (PAPI / sys): available series, current picks, mode.
export function createCounters() {
  const [counterSeries, setCounterSeries] = createSignal<CounterSeriesInfo[]>([]);
  const [selectedCounters, setSelectedCounters] = createSignal<string[]>([]);
  const [counterMode, setCounterMode] = createSignal<"multiples" | "overlay">("overlay");
  const [counterPickerOpen, setCounterPickerOpen] = createSignal(false);
  const [counterFilter, setCounterFilter] = createSignal("");
  const [counterHover, setCounterHover] = createSignal<{
    info: CounterHoverInfo;
    x: number;
    y: number;
  } | null>(null);
  const [selectedCounter, setSelectedCounter] = createSignal<CounterSelectInfo | null>(null);
  const [counterScrollTop, setCounterScrollTop] = createSignal(0);
  const selectedCounterSet = createMemo(() => new Set(selectedCounters()));
  const counterMatcher = createMemo(() => matcher(counterFilter()));
  const filteredCounterSeries = createMemo(() => {
    const match = counterMatcher();
    return counterSeries().filter((s) => match(s.name));
  });
  const counterWindow = createMemo(() => {
    const items = filteredCounterSeries();
    const start = Math.max(0, Math.floor(counterScrollTop() / CROW_H) - 4);
    const end = Math.min(items.length, start + Math.ceil(VLIST_H / CROW_H) + 8);
    return { start, rows: items.slice(start, end), total: items.length };
  });
  function toggleCounter(name: string) {
    setSelectedCounters((prev) =>
      prev.includes(name) ? prev.filter((n) => n !== name) : [...prev, name],
    );
  }
  function addAllFiltered() {
    const names = filteredCounterSeries()
      .map((s) => s.name)
      .slice(0, ADD_ALL_CAP);
    setSelectedCounters((prev) => [...new Set([...prev, ...names])]);
  }
  function removeAllFiltered() {
    const drop = new Set(filteredCounterSeries().map((s) => s.name));
    setSelectedCounters((prev) => prev.filter((n) => !drop.has(n)));
  }

  return {
    counterSeries,
    setCounterSeries,
    selectedCounters,
    setSelectedCounters,
    selectedCounterSet,
    counterMode,
    setCounterMode,
    counterPickerOpen,
    setCounterPickerOpen,
    counterFilter,
    setCounterFilter,
    counterHover,
    setCounterHover,
    selectedCounter,
    setSelectedCounter,
    setCounterScrollTop,
    filteredCounterSeries,
    counterWindow,
    toggleCounter,
    addAllFiltered,
    removeAllFiltered,
  };
}

export type Counters = ReturnType<typeof createCounters>;
