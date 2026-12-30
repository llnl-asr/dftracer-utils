// SPDX-License-Identifier: MIT
import { createSignal } from "solid-js";
import { CONFIG } from "../data/config";
import type { InfoResponse } from "../data/types";
import type { Timeline } from "../timeline/timeline";

// In the VS Code webview with no server yet: show the load screen instead of
// booting the (empty) timeline.
export const NEEDS_LOAD = CONFIG.vscode && !CONFIG.apiBase;

export type View = "timeline" | "flamegraph" | "sandwich" | "provenance" | "api";

/** The trace's length in microseconds. Not reactive: requests read it when they start. */
export interface TraceSpan {
  total: number;
  // The traced run's length when records lie outside it; 0 otherwise.
  run: number;
}

// What every other part may need: it takes no part as an argument.
export function createShell() {
  const [info, setInfo] = createSignal<InfoResponse | null>(null);
  const [error, setError] = createSignal<string | null>(null);
  const [view, setView] = createSignal<View>("timeline");
  const [navCollapsed, setNavCollapsed] = createSignal(false);
  const [showHelp, setShowHelp] = createSignal(false);
  const [showSettings, setShowSettings] = createSignal(false);
  const [serverPath, setServerPath] = createSignal("");
  const span: TraceSpan = { total: 1, run: 0 };
  let timeline: Timeline | undefined;

  return {
    info,
    setInfo,
    error,
    setError,
    view,
    setView,
    navCollapsed,
    toggleNav: () => setNavCollapsed((v) => !v),
    showHelp,
    setShowHelp,
    showSettings,
    setShowSettings,
    serverPath,
    setServerPath,
    span,
    // undefined until the canvases are mounted.
    timeline: () => timeline,
    attachTimeline: (t: Timeline) => {
      timeline = t;
    },
  };
}

export type Shell = ReturnType<typeof createShell>;
