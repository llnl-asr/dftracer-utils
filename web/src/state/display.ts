// SPDX-License-Identifier: MIT
import { createSignal } from "solid-js";
import type { Shell } from "./shell";

// What the Display and Export menus switch on the timeline.
export function createDisplay(shell: Shell) {
  const [showDisplayMenu, setShowDisplayMenu] = createSignal(false);
  const [showExport, setShowExport] = createSignal(false);
  const [showGaps, setShowGaps] = createSignal(false);
  const [showIoCols, setShowIoCols] = createSignal(false); // I/O UTIL/OPS/BYTES gutter columns
  const [multiRun, setMultiRun] = createSignal(false);
  // Data events that start outside the traced run (see /api/viz/breaks).
  const [outsideRun, setOutsideRun] = createSignal(0);
  const [timelapse, setTimelapse] = createSignal(false);
  const [hideMalformed, setHideMalformed] = createSignal(false);

  const toggleGaps = (on: boolean) => {
    setShowGaps(on);
    shell.timeline()?.setShowGaps(on);
  };
  const toggleIoCols = (on: boolean) => {
    setShowIoCols(on);
    shell.timeline()?.setShowMetrics(on);
  };
  const toggleTimelapse = (on: boolean) => {
    setTimelapse(on);
    shell.timeline()?.setTimelapse(on);
  };
  const toggleHideMalformed = (on: boolean) => {
    setHideMalformed(on);
    shell.timeline()?.setHideMalformed(on);
  };

  const doExport = async (whole: boolean) => {
    setShowExport(false);
    const blob = await shell.timeline()?.exportPng(whole);
    if (!blob) return;
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = whole ? "timeline_full.png" : "timeline_view.png";
    a.click();
    URL.revokeObjectURL(url);
  };

  return {
    showDisplayMenu,
    setShowDisplayMenu,
    showExport,
    setShowExport,
    showGaps,
    toggleGaps,
    showIoCols,
    toggleIoCols,
    multiRun,
    setMultiRun,
    outsideRun,
    setOutsideRun,
    timelapse,
    toggleTimelapse,
    hideMalformed,
    toggleHideMalformed,
    doExport,
  };
}

export type Display = ReturnType<typeof createDisplay>;
