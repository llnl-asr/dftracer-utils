// SPDX-License-Identifier: MIT
import type { TraceEvent } from "../data/types";

export interface TimingBounds {
  validStart: number;
  validEnd: number;
  maxLife: number;
}

function num(v: unknown): number {
  const n = typeof v === "number" ? v : Number(v);
  return Number.isFinite(n) ? n : NaN;
}

// Bounds from the app spans the server appends (cat "dftracer", with
// args.num_events or args.open): the earliest process start and the longest
// life. An event before the former or longer than the latter is malformed.
export function timingBounds(events: TraceEvent[]): TimingBounds | null {
  let validStart = Infinity;
  let validEnd = -Infinity;
  let maxLife = 0;
  for (const ev of events) {
    const a = ev.args as Record<string, unknown> | undefined;
    if (ev.cat !== "dftracer" || !a || (a.num_events === undefined && a.open !== true)) continue;
    const ts = num(ev.ts);
    const dur = num(ev.dur);
    if (!Number.isFinite(ts) || !Number.isFinite(dur)) continue;
    if (ts < validStart) validStart = ts;
    if (ts + dur > validEnd) validEnd = ts + dur;
    if (dur > maxLife) maxLife = dur;
  }
  return maxLife > 0 && Number.isFinite(validStart) ? { validStart, validEnd, maxLife } : null;
}
