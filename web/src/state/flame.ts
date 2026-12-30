// SPDX-License-Identifier: MIT
import { createSignal, flush } from "solid-js";
import { fetchCallTree } from "../data/api";
import { createLatest } from "../data/latest";
import type { FlameNode } from "../data/types";
import { Flamegraph } from "../flame/flamegraph";
import type { FlameHover } from "../flame/FlameTooltip";
import type { ThemeMode } from "../timeline/theme";
import type { Query } from "./query";
import type { Shell } from "./shell";

// The Flamegraph view's tree, which the Sandwich view reads too.
export function createFlame(shell: Shell, query: Query) {
  let flame: Flamegraph | undefined;
  let loadedDuql: string | null = null;
  const request = createLatest();
  const [flameHover, setFlameHover] = createSignal<FlameHover | null>(null);
  const [flameTree, setFlameTree] = createSignal<FlameNode | null>(null);
  const [flameTreeGrouped, setFlameTreeGrouped] = createSignal(false);
  const [byProcess, setByProcess] = createSignal(false);

  // The sandwich always fetches the grouped tree so it can scope to a process
  // client-side. The flamegraph groups only when its toggle is on.
  const flameGrouped = () => (shell.view() === "sandwich" ? true : byProcess());

  function loadFlame() {
    if (shell.span.total <= 0) return;
    const q = query.appliedDuql();
    const grouped = flameGrouped();
    const key = `${q}|${grouped ? "p" : ""}`;
    if (loadedDuql === key && !request.loading()) return;
    void request.run(
      (signal) => fetchCallTree(0, shell.span.total, q, grouped, signal),
      (res) => {
        loadedDuql = key;
        setFlameTreeGrouped(grouped);
        setFlameTree(res.tree);
        flame?.setTree(res.tree);
      },
      (err) => shell.setError(err.message),
    );
  }

  function toggleByProcess() {
    setByProcess(!byProcess());
    flush(); // loadFlame reads the choice
    loadFlame();
  }

  function attach(el: HTMLCanvasElement) {
    flame = new Flamegraph(el, {
      onHover: (node, pct, x, y) => setFlameHover(node ? { node, pct, x, y } : null),
    });
  }

  return {
    request,
    flameHover,
    flameTree,
    flameTreeGrouped,
    byProcess,
    toggleByProcess,
    loadFlame,
    attach,
    setTheme: (m: ThemeMode) => flame?.setTheme(m),
    resetFocus: () => flame?.resetFocus(),
    destroy: () => flame?.destroy(),
  };
}

export type Flame = ReturnType<typeof createFlame>;
