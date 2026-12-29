// SPDX-License-Identifier: MIT
import { createSignal } from "solid-js";
import { fetchColumns } from "../data/api";
import type { LaneGroupLevel } from "../timeline/timeline";
import type { Shell } from "./shell";

export const LANE_LEVEL_LABEL: Record<LaneGroupLevel, string> = {
  host: "host",
  pid: "process",
  tid: "thread",
  col: "column",
};
const BUILTIN_LEVELS: readonly BuiltinName[] = ["host", "pid", "tid"];

// A lane grouping item is either a builtin level (host/process/thread) or a
// group of one-or-more columns. Multiple columns in one group share a lane
// ("a / b", merged/collapsed); separate column groups nest as their own
// collapsible levels. The order of items is the gutter nesting order.
type BuiltinName = "host" | "pid" | "tid";
type LaneItem = { kind: "builtin"; name: BuiltinName } | { kind: "cols"; cols: string[] };
const DEFAULT_ITEMS: readonly LaneItem[] = [
  { kind: "builtin", name: "host" },
  { kind: "builtin", name: "pid" },
  { kind: "builtin", name: "tid" },
];
const cloneItems = (items: readonly LaneItem[]): LaneItem[] =>
  items.map((it) =>
    it.kind === "cols" ? { kind: "cols" as const, cols: [...it.cols] } : { ...it },
  );

export function createLanes(shell: Shell) {
  const [laneItems, setLaneItems] = createSignal<LaneItem[]>(cloneItems(DEFAULT_ITEMS));
  // A candidate column picked but not yet placed: the user then chooses whether
  // it becomes its own nested level or merges into the last column group.
  const [pendingCol, setPendingCol] = createSignal("");
  const [laneColumnOptions, setLaneColumnOptions] = createSignal<string[]>([]);
  const [showLanePanel, setShowLanePanel] = createSignal(false);
  const isDefaultLaneGroups = () =>
    laneItems().length === DEFAULT_ITEMS.length &&
    laneItems().every(
      (it, i) =>
        it.kind === "builtin" && it.name === (DEFAULT_ITEMS[i] as { name: BuiltinName }).name,
    );

  // Columns in composite order (flattened across groups), each group's size, and
  // the internal per-level spec the Timeline consumes.
  const flatColumns = () => laneItems().flatMap((it) => (it.kind === "cols" ? it.cols : []));
  const colGroupSizes = () =>
    laneItems()
      .filter((it) => it.kind === "cols")
      .map((it) => it.cols.length);
  const laneSpec = (): LaneGroupLevel[] =>
    laneItems().map((it) => (it.kind === "builtin" ? it.name : "col"));
  const activeColumnSet = () => new Set(flatColumns());
  // The builtin levels that are not in the grouping.
  const freeLevels = () =>
    BUILTIN_LEVELS.filter((l) => !laneItems().some((it) => it.kind === "builtin" && it.name === l));

  const moveLaneItem = (i: number, d: number) => {
    const a = [...laneItems()];
    const j = i + d;
    if (j < 0 || j >= a.length) return;
    [a[i], a[j]] = [a[j], a[i]];
    setLaneItems(a);
  };
  const removeLaneItem = (i: number) => {
    const a = laneItems().filter((_, k) => k !== i);
    setLaneItems(a.length ? a : cloneItems(DEFAULT_ITEMS));
  };
  const removeColumn = (col: string) => {
    const items = cloneItems(laneItems())
      .map((it) =>
        it.kind === "cols" ? { kind: "cols" as const, cols: it.cols.filter((c) => c !== col) } : it,
      )
      .filter((it) => it.kind !== "cols" || it.cols.length > 0);
    setLaneItems(items.length ? items : cloneItems(DEFAULT_ITEMS));
  };
  const addBuiltin = (name: BuiltinName) =>
    setLaneItems([...laneItems(), { kind: "builtin", name }]);
  const hasColGroup = () => laneItems().some((it) => it.kind === "cols");
  // Place the pending column: "nest" as its own new level, or "merge" into the
  // last existing column group. The choice resets after each add.
  const commitPending = (mode: "nest" | "merge") => {
    const col = pendingCol().trim();
    if (!col) return;
    const items = cloneItems(laneItems());
    let lastCols = -1;
    for (let k = items.length - 1; k >= 0; k--)
      if (items[k].kind === "cols") {
        lastCols = k;
        break;
      }
    if (mode === "merge" && lastCols >= 0) {
      (items[lastCols] as { kind: "cols"; cols: string[] }).cols.push(col);
    } else {
      items.push({ kind: "cols", cols: [col] });
    }
    setLaneItems(items);
    setPendingCol("");
  };
  const resetLanes = () => {
    setLaneItems(cloneItems(DEFAULT_ITEMS));
    setPendingCol("");
  };

  function refreshColumnOptions() {
    setLaneColumnOptions(shell.timeline()?.knownGroupColumns() ?? []);
  }

  let columnsLoaded = false;
  async function loadColumns() {
    if (columnsLoaded) return;
    for (let attempt = 0; attempt < 30; attempt++) {
      try {
        const res = await fetchColumns();
        if (res.columns.length) {
          shell.timeline()?.addKnownColumns(res.columns);
          refreshColumnOptions();
        }
        if (res.ready) {
          columnsLoaded = true;
          return;
        }
      } catch {
        return;
      }
      await new Promise((r) => setTimeout(r, 1000)); // summary still building
    }
  }

  function toggleLanePanel() {
    const open = !showLanePanel();
    setShowLanePanel(open);
    if (open) {
      void loadColumns();
      refreshColumnOptions();
    }
  }

  return {
    laneItems,
    pendingCol,
    setPendingCol,
    laneColumnOptions,
    showLanePanel,
    setShowLanePanel,
    toggleLanePanel,
    isDefaultLaneGroups,
    flatColumns,
    colGroupSizes,
    laneSpec,
    activeColumnSet,
    freeLevels,
    moveLaneItem,
    removeLaneItem,
    removeColumn,
    addBuiltin,
    hasColGroup,
    commitPending,
    resetLanes,
    refreshColumnOptions,
    loadColumns,
  };
}

export type Lanes = ReturnType<typeof createLanes>;
