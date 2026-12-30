// SPDX-License-Identifier: MIT
import { createEffect, createMemo, createSignal } from "solid-js";
import { fetchCallTree, fetchHistogram } from "../data/api";
import { isAggregated } from "../data/aggregated";
import { textClause } from "../data/fields";
import { createLatest } from "../data/latest";
import type { FlameNode, HistogramResponse, TraceEvent } from "../data/types";
import { Flamegraph } from "../flame/flamegraph";
import type { FlameHover } from "../flame/FlameTooltip";
import { calleesTree, callersTree } from "../flame/sandwich";
import { formatBytes, formatBytesPerSec, formatTime } from "../timeline/format";
import type { ThemeMode } from "../timeline/theme";
import type { Query } from "./query";
import type { Shell } from "./shell";

function inspRows(ev: TraceEvent): [string, string][] {
  if (isAggregated(ev)) {
    // Capture aggregates keep their real stats in args (dft_cnt/dur_sum/...).
    // synthetic density blocks carry them on count/total instead.
    const aa = (ev.args ?? {}) as Record<string, unknown>;
    const cnt = Number(aa.dft_cnt ?? ev.count ?? 0);
    const busy = Number(aa.dur_sum ?? ev.total ?? 0);
    const rows: [string, string][] = [
      ["merged events", cnt.toLocaleString()],
      ["busy (sum)", formatTime(busy)],
    ];
    if (aa.dur_min != null) rows.push(["min", formatTime(Number(aa.dur_min))]);
    if (aa.dur_max != null) rows.push(["max", formatTime(Number(aa.dur_max))]);
    if (cnt > 0) rows.push(["mean", formatTime(busy / cnt)]);
    rows.push(["pid/tid", `${String(ev.pid)}/${String(ev.tid)}`]);
    rows.push(["window", formatTime(Number(ev.dur) || 0)]);
    rows.push(["start", formatTime(Number(ev.ts) || 0)]);
    return rows;
  }
  const args = (ev.args ?? {}) as Record<string, unknown>;
  const dur = Number(ev.dur) || 0;
  const rows: [string, string][] = [
    ["layer", String(ev.cat ?? "-")],
    ["start", formatTime(Number(ev.ts) || 0)],
    ["duration", formatTime(dur)],
  ];
  const size = Number(args.size ?? args.ret ?? args.image_size);
  if (Number.isFinite(size) && size > 0) {
    rows.push(["size", formatBytes(size)]);
    if (dur > 0) rows.push(["bandwidth", formatBytesPerSec(size / (dur / 1e6))]);
  }
  if (args.offset != null) {
    const off = Number(args.offset);
    rows.push([
      "offset",
      Number.isFinite(off) ? "0x" + off.toString(16).toUpperCase() : String(args.offset),
    ]);
  }
  if (args.fd != null) rows.push(["fd", String(args.fd)]);
  return rows;
}

// The hovered and the selected event of the timeline.
export function createInspector(shell: Shell, query: Query, theme: () => ThemeMode) {
  const [selected, setSelected] = createSignal<TraceEvent | null>(null);
  const [hover, setHover] = createSignal<{ ev: TraceEvent; x: number; y: number } | null>(null);
  const histRequest = createLatest();
  const [inspHist, setInspHist] = createSignal<HistogramResponse | null>(null);
  const [inspSwName, setInspSwName] = createSignal<string | null>(null);
  const [inspSwTree, setInspSwTree] = createSignal<FlameNode | null>(null);
  const [inspSwHover, setInspSwHover] = createSignal<FlameHover | null>(null);
  let callersFg: Flamegraph | undefined;
  let calleesFg: Flamegraph | undefined;
  const callersRoot = createMemo(() => {
    const t = inspSwTree();
    const n = inspSwName();
    return t && n ? callersTree([t], n) : null;
  });
  const calleesRoot = createMemo(() => {
    const t = inspSwTree();
    const n = inspSwName();
    return t && n ? calleesTree([t], n) : null;
  });
  createEffect(callersRoot, (tree) => callersFg?.setTree(tree));
  createEffect(calleesRoot, (tree) => calleesFg?.setTree(tree));

  // Cached per query, shared by every selection's sandwich to avoid refetching.
  let treeDuql: string | null = null;
  let treePromise: Promise<FlameNode | null> | null = null;

  function loadInspHist(name: string) {
    setInspHist(null);
    const q = query.appliedDuql();
    const pred = textClause("name", name);
    if (!pred) {
      histRequest.abort();
      return;
    }
    void histRequest.run(
      (signal) => fetchHistogram(0, shell.span.total, q ? `(${q}) and ${pred}` : pred, signal),
      setInspHist,
    );
  }

  function ensureInspTree(): Promise<FlameNode | null> {
    const q = query.appliedDuql();
    if (treeDuql === q && treePromise) return treePromise;
    treeDuql = q;
    treePromise = fetchCallTree(0, shell.span.total, q, false)
      .then((r) => r.tree)
      .catch(() => null);
    return treePromise;
  }

  async function loadInspSandwich(name: string) {
    setInspSwName(name);
    setInspSwTree(null);
    const tree = await ensureInspTree();
    if (inspSwName() !== name) return; // superseded by a newer selection
    setInspSwTree(tree);
  }

  function clearInspSandwich() {
    setInspSwName(null);
    setInspSwTree(null);
  }

  const onHover = (node: FlameNode | null, pct: number, x: number, y: number) =>
    setInspSwHover(node ? { node, pct, x, y } : null);

  function attachCallers(el: HTMLCanvasElement) {
    callersFg?.destroy();
    callersFg = new Flamegraph(el, { onHover });
    callersFg.setTheme(theme());
    callersFg.setTree(callersRoot());
  }

  function attachCallees(el: HTMLCanvasElement) {
    calleesFg?.destroy();
    calleesFg = new Flamegraph(el, { onHover });
    calleesFg.setTheme(theme());
    calleesFg.setTree(calleesRoot());
  }

  return {
    selected,
    setSelected,
    hover,
    setHover,
    histRequest,
    inspHist,
    inspSwHover,
    callersRoot,
    calleesRoot,
    inspRows,
    loadInspHist,
    loadInspSandwich,
    clearInspSandwich,
    attachCallers,
    attachCallees,
    setTheme: (m: ThemeMode) => {
      callersFg?.setTheme(m);
      calleesFg?.setTheme(m);
    },
    destroy: () => {
      callersFg?.destroy();
      calleesFg?.destroy();
    },
  };
}

export type Inspector = ReturnType<typeof createInspector>;
