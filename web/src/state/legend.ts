// SPDX-License-Identifier: MIT
import { createEffect, createMemo, createSignal } from "solid-js";
import { isAggregated } from "../data/aggregated";
import type { DensityBlock, TraceEvent } from "../data/types";
import { colorFor, colorSlot, DENSITY_GREY, sliceKey } from "../timeline/color";
import { eventGroupValue } from "../timeline/timeline";
import type { Lanes } from "./lanes";
import type { Names } from "./names";
import type { Shell } from "./shell";

interface CatStat {
  name: string; // display label (resolved for hash color fields)
  count: number;
  key: string; // palette key; keeps the swatch identical to the drawn bars
}

// The color dimension and the legend that goes with it.
export function createLegend(shell: Shell, names: Names, lanes: Lanes) {
  const [legendSource, setLegendSource] = createSignal<{
    events: TraceEvent[];
    density: DensityBlock[];
  }>({ events: [], density: [] });
  const [showLegend, setShowLegend] = createSignal(false);
  const [colorBy, setColorBy] = createSignal("name");

  // Color-by candidates: event name plus any raw column. resolved.* aliases are
  // dropped since the client resolves hash values for display, not per-event.
  const colorByOptions = () => [
    "name",
    ...lanes.laneColumnOptions().filter((c) => c !== "name" && !c.startsWith("resolved.")),
  ];
  // Swatch color for one event under the active color dimension; mirrors the
  // timeline's fill so tooltips/inspector match the drawn bars.
  const eventColor = (ev: TraceEvent) => {
    const f = colorBy();
    if (f === "name") return colorFor(sliceKey(ev));
    if (isAggregated(ev)) return DENSITY_GREY;
    return colorFor(colorSlot(f, eventGroupValue(ev, f)));
  };

  createEffect(() => {
    // Read the signal unconditionally: `timeline?.setColorBy(colorBy())` would
    // short-circuit the argument on the first run (timeline still undefined) and
    // never subscribe to colorBy.
    const cb = colorBy();
    shell.timeline()?.setColorBy(cb);
  });

  // Legend for the active color dimension. Palette keys match the timeline's
  // (via colorSlot) so swatches equal the drawn bars. Folded density blocks are
  // grey (mixed) under a field, so they contribute a per-value entry only when
  // coloring by name.
  const cats = createMemo<CatStat[]>(() => {
    const field = colorBy();
    const { events, density } = legendSource();
    const counts = new Map<string, CatStat>();
    const bump = (key: string, name: string, n: number) => {
      const cur = counts.get(key);
      if (cur) cur.count += n;
      else counts.set(key, { key, name, count: n });
    };
    if (field === "name") {
      for (const b of density) {
        const nm = b.name != null ? String(b.name) : "";
        if (nm) bump(nm, nm, Number(b.count) || 0);
      }
      for (const ev of events) {
        if (ev.ph === "M") continue;
        const c = sliceKey(ev);
        if (c) bump(c, c, 1);
      }
    } else {
      const fhm = names.fileByHash();
      const hhm = names.hostByHash();
      for (const ev of events) {
        if (ev.ph === "M") continue;
        const raw = eventGroupValue(ev, field);
        bump(colorSlot(field, raw), fhm.get(raw) ?? hhm.get(raw) ?? raw, 1);
      }
    }
    return [...counts.values()].sort((a, b) => b.count - a.count);
  });

  return {
    setLegendSource,
    showLegend,
    setShowLegend,
    colorBy,
    setColorBy,
    colorByOptions,
    eventColor,
    cats,
  };
}

export type Legend = ReturnType<typeof createLegend>;
