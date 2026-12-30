// SPDX-License-Identifier: MIT
import { createSignal } from "solid-js";
import { fetchVizCounters, fetchVizStats } from "../data/api";
import type { TraceSpan } from "./shell";

export function createKpis(span: TraceSpan) {
  const [kpis, setKpis] = createSignal<{
    wall: number;
    totalIO: number;
    ioShare: number;
    procs: number;
  } | null>(null);
  const [fileCounts, setFileCounts] = createSignal<{ total: number; io: number } | null>(null);

  async function loadKpis(procs: number) {
    let totalIO = 0;
    let ioShare = 0;
    try {
      const [c, s] = await Promise.all([
        fetchVizCounters(0, span.total, "", 400),
        fetchVizStats(0, span.total, "", "cat"),
      ]);
      const sum = (a: number[]) => a.reduce((x, y) => x + y, 0);
      totalIO = sum(c.read_bytes) + sum(c.write_bytes);
      const io = new Set(["POSIX", "STDIO", "IO"]);
      let ioT = 0;
      let allT = 0;
      for (const n of s.names) {
        allT += n.total;
        if (io.has(n.name)) ioT += n.total;
      }
      ioShare = allT > 0 ? (ioT / allT) * 100 : 0;
    } catch {
      /* best-effort */
    }
    setKpis({ wall: span.run > 0 ? span.run : span.total, totalIO, ioShare, procs });
  }

  // Replace the wall time of KPIs that are already shown.
  const setWall = (wall: number) => setKpis((k) => (k ? { ...k, wall } : k));

  return { kpis, fileCounts, setFileCounts, loadKpis, setWall };
}

export type Kpis = ReturnType<typeof createKpis>;
