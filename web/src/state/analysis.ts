// SPDX-License-Identifier: MIT
import { createMemo, createSignal, flush } from "solid-js";
import { fetchHistogram, fetchUntimed, fetchViz, fetchVizStats } from "../data/api";
import { createLatest } from "../data/latest";
import type { HistogramResponse, NameStat, TraceEvent, UntimedResponse } from "../data/types";
import type { CounterRangeStat } from "../timeline/timeline";
import type { ThemeMode } from "../timeline/theme";
import { createPanelFlame } from "./analysis-flame";
import { createScope, distPredicate } from "./analysis-scope";
import type { Counters } from "./counters";
import type { Query } from "./query";
import type { Shell } from "./shell";

type AnGroup = "name" | "file" | "pid" | "cat" | null;
type AnalyzeTab = NonNullable<AnGroup>;
// The tab changes before its rows arrive, so the rows carry the tab they belong to.
interface AnalyzeRows {
  tab: AnalyzeTab;
  names: NameStat[];
}
export const BOTTOM_TABS = [
  ["summary", "summary", "name"],
  ["bottlenecks", "bottlenecks", "name"],
  ["bottomup", "bottom-up", "name"],
  ["calltree", "call tree", null],
  ["ranks", "ranks", "pid"],
  ["files", "files", "file"],
  ["counters", "counters", null],
  ["eventlog", "event log", null],
  ["untimed", "no time", null],
] as const;

interface AnalysisDeps {
  shell: Shell;
  query: Query;
  theme: () => ThemeMode;
  counters: Counters;
}

// The bottom panel.
export function createAnalysis(deps: AnalysisDeps) {
  const { shell, query, counters } = deps;
  const [sidebarOpen, setSidebarOpen] = createSignal(false);
  const [bottomTab, setBottomTab] = createSignal("summary");
  const scope = createScope(query, shell.span);
  const flame = createPanelFlame(shell, scope, deps.theme, bottomTab);
  const isFlameTab = () => bottomTab() === "bottlenecks" || bottomTab() === "bottomup";

  const statsRequest = createLatest();
  const [analyzeStats, setAnalyzeStats] = createSignal<AnalyzeRows | null>(null);
  // Cache Analyze results per (query, tab); the whole-trace scan is expensive.
  const analyzeCache = new Map<string, AnalyzeRows>();
  const untimedRequest = createLatest();
  const [untimed, setUntimed] = createSignal<UntimedResponse | null>(null);
  const logRequest = createLatest();
  const [eventLog, setEventLog] = createSignal<TraceEvent[] | null>(null);
  const [eventLogTruncated, setEventLogTruncated] = createSignal(false);
  const distRequest = createLatest();
  const [distKey, setDistKey] = createSignal<string | null>(null);
  const [distHist, setDistHist] = createSignal<HistogramResponse | null>(null);

  function closeDist() {
    distRequest.stop();
    setDistKey(null);
    setDistHist(null);
  }

  function loadAnalyze(tab: AnalyzeTab) {
    closeDist();
    const cacheKey = `${query.appliedDuql()}|${tab}|${scope.scopeKey()}`;
    const cached = analyzeCache.get(cacheKey);
    if (cached) {
      setAnalyzeStats(cached);
      statsRequest.stop();
      return;
    }
    const group = tab === "file" ? "fhash" : tab;
    void statsRequest.run(
      (signal) => {
        const [b, e] = scope.scopeRange();
        return fetchVizStats(b, e, scope.scopedDuql(), group, signal);
      },
      ({ names }) => {
        const rows = { tab, names };
        analyzeCache.set(cacheKey, rows);
        setAnalyzeStats(rows);
      },
      (err) => shell.setError(err.message),
    );
  }

  function loadEventLog() {
    void logRequest.run(
      (signal) => {
        const [b, e] = scope.scopeRange();
        return fetchViz(
          { begin: b, end: e, summary: 1, duql: scope.scopedDuql(), limit: 1000 },
          signal,
        );
      },
      (res) => {
        const evs = res.events.filter((e) => e.ph !== "M");
        evs.sort((a, b) => Number(a.ts) - Number(b.ts));
        setEventLog(evs);
        setEventLogTruncated(res.metadata.truncated);
      },
      (err) => shell.setError(err.message),
    );
  }

  function loadDist(tab: AnalyzeTab, raw: string) {
    const pred = distPredicate(tab, raw);
    if (!pred) return;
    setDistKey(raw);
    void distRequest.run(
      (signal) => {
        setDistHist(null);
        const q = scope.scopedDuql();
        const [b, e] = scope.scopeRange();
        return fetchHistogram(b, e, q ? `(${q}) and ${pred}` : pred, signal);
      },
      setDistHist,
      (err) => shell.setError(err.message),
    );
  }

  // Events without a clock (ts 0) for the current query; they have no place on
  // the timeline, so the status bar counts them and the "no time" tab lists them.
  function loadUntimed(offset = 0) {
    void untimedRequest.run(
      (signal) => fetchUntimed(query.appliedDuql(), offset, signal),
      setUntimed,
      (err) => shell.setError(err.message),
    );
  }

  function selectBottomTab(id: string, group: AnGroup) {
    closeDist();
    setBottomTab(id);
    if (id === "untimed") return;
    if (id === "eventlog") {
      loadEventLog();
      return;
    }
    if (id === "bottlenecks" || id === "bottomup" || id === "calltree") {
      flame.load();
      return;
    }
    if (group) loadAnalyze(group);
  }

  function reloadBottom() {
    closeDist();
    const tab = bottomTab();
    if (tab === "untimed") return;
    if (tab === "eventlog") return loadEventLog();
    if (tab === "bottlenecks" || tab === "bottomup" || tab === "calltree") return flame.load();
    const entry = BOTTOM_TABS.find(([bid]) => bid === tab);
    const group = entry ? entry[2] : "name";
    if (group) loadAnalyze(group);
  }

  function onQueryApplied() {
    loadUntimed();
    if (sidebarOpen()) reloadBottom();
  }

  function toggleSidebar() {
    const open = !sidebarOpen();
    setSidebarOpen(open);
    if (open) reloadBottom();
    else closeDist();
  }

  function showUntimed() {
    closeDist();
    setSidebarOpen(true);
    setBottomTab("untimed");
  }

  // Server-side per-name aggregation for the selected range.
  function requestSelection(
    t0: number,
    t1: number,
    lanes?: { pid: string; tid: string }[],
    names?: string[],
  ) {
    // Absolute timestamps lose sub-microsecond precision, so a razor-thin drag
    // would collapse to an empty window; floor it to 1us around its centre.
    if (t1 - t0 < 1) {
      const m = (t0 + t1) / 2;
      t0 = m - 0.5;
      t1 = m + 0.5;
    }
    scope.setAnScope({ t0, t1, lanes, names });
    setSidebarOpen(true);
    flush(); // reloadBottom reads the scope
    reloadBottom();
  }

  function clearSelection() {
    if (scope.anScope() === null) return;
    scope.setAnScope(null);
    flush(); // reloadBottom reads the scope
    shell.timeline()?.clearSelection();
    if (sidebarOpen()) reloadBottom();
  }

  // Counter stats over the analysis range (or whole trace when unscoped), for
  // the bottom "counters" tab. Recomputes on selection/scope change.
  const counterStats = createMemo<CounterRangeStat[]>(() => {
    if (bottomTab() !== "counters") return [];
    const names = counters.selectedCounters();
    counters.counterSeries();
    const s = scope.anScope();
    const [t0, t1] = s ? [s.t0, s.t1] : [-Infinity, Infinity];
    return shell.timeline()?.counterRangeStats(names, t0, t1) ?? [];
  });

  return {
    flame,
    anScope: scope.anScope,
    sidebarOpen,
    toggleSidebar,
    bottomTab,
    selectBottomTab,
    showUntimed,
    isFlameTab,
    statsRequest,
    analyzeStats,
    untimedRequest,
    untimed,
    loadUntimed,
    onQueryApplied,
    logRequest,
    eventLog,
    eventLogTruncated,
    distRequest,
    distKey,
    distHist,
    loadDist,
    closeDist,
    counterStats,
    requestSelection,
    clearSelection,
  };
}

export type Analysis = ReturnType<typeof createAnalysis>;
