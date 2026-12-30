// SPDX-License-Identifier: MIT
import { createEffect, createMemo, createSignal } from "solid-js";
import { fetchCallTree } from "../data/api";
import { createLatest } from "../data/latest";
import type { FlameNode } from "../data/types";
import { Flamegraph } from "../flame/flamegraph";
import type { FlameHover } from "../flame/FlameTooltip";
import { functionListAsync, type FnRow } from "../flame/sandwich";
import type { ThemeMode } from "../timeline/theme";
import type { Scope } from "./analysis-scope";
import type { Shell } from "./shell";

// The bottom panel's call tree, apart from the Flamegraph view's tree so the two
// never clobber.
export function createPanelFlame(
  shell: Shell,
  scope: Scope,
  theme: () => ThemeMode,
  bottomTab: () => string,
) {
  let flame: Flamegraph | undefined;
  let loadedKey: string | null = null;
  const request = createLatest();
  const [tree, setTree] = createSignal<FlameNode | null>(null);
  const [hover, setHover] = createSignal<FlameHover | null>(null);

  createEffect(
    () => ({ tree: tree(), shown: bottomTab() === "calltree" }),
    ({ tree, shown }) => {
      if (shown) flame?.setTree(tree);
    },
  );

  function load() {
    if (shell.span.total <= 0) return;
    const [b, e] = scope.scopeRange();
    const q = scope.scopedDuql();
    const key = `${q}|${Math.floor(b)}-${Math.ceil(e)}`;
    if (loadedKey === key && !request.loading()) return;
    void request.run(
      (signal) => fetchCallTree(b, e, q, false, signal),
      (res) => {
        loadedKey = key;
        setTree(res.tree);
      },
      (err) => shell.setError(err.message),
    );
  }

  // The full-tree walk runs once per tree, chunked so it never freezes the UI;
  // the previous list stays visible while a new one computes.
  const [fnsRaw, setFnsRaw] = createSignal<FnRow[]>([]);
  let fnsGen = 0;
  createEffect(tree, (t) => {
    const gen = ++fnsGen;
    if (!t) {
      setFnsRaw([]);
      return;
    }
    void functionListAsync([t], () => gen !== fnsGen).then((list) => {
      if (gen === fnsGen) setFnsRaw(list);
    });
  });
  // bottlenecks ranks by inclusive time, bottom-up by self (exclusive) time.
  const fns = createMemo(() => {
    const list = [...fnsRaw()];
    return bottomTab() === "bottomup"
      ? list.sort((a, b) => b.self - a.self)
      : list.sort((a, b) => b.total - a.total);
  });

  function attach(el: HTMLCanvasElement) {
    flame?.destroy();
    flame = new Flamegraph(el, {
      onHover: (node, pct, x, y) => setHover(node ? { node, pct, x, y } : null),
    });
    flame.setTheme(theme());
    flame.setTree(tree());
  }

  return {
    request,
    tree,
    hover,
    fns,
    load,
    attach,
    setTheme: (m: ThemeMode) => flame?.setTheme(m),
    destroy: () => flame?.destroy(),
  };
}
