// SPDX-License-Identifier: MIT
import { createEffect, createSignal } from "solid-js";
import { fetchVizCounters, fetchVizDensity, SINGLE_FILE } from "../data/api";
import { createLatest } from "../data/latest";
import type { DensityBlock, VizDensityResponse } from "../data/types";
import { groupKeyColumn, type Gap } from "../timeline/timeline";
import type { Lanes } from "./lanes";
import type { Legend } from "./legend";
import type { Names } from "./names";
import type { Query } from "./query";
import type { Shell } from "./shell";

interface TimelineDataDeps {
  shell: Shell;
  query: Query;
  names: Names;
  lanes: Lanes;
  legend: Legend;
}

// What the server sends for the timeline and its minimap.
export function createTimelineData(deps: TimelineDataDeps) {
  const { shell, query, names, lanes, legend } = deps;
  const request = createLatest();
  const counterRequest = createLatest();
  const overviewRequest = createLatest();
  // Cache the minimap overview per query so toggling a filter doesn't re-scan.
  const overviewCache = new Map<string, DensityBlock[]>();
  const [meta, setMeta] = createSignal<VizDensityResponse["metadata"] | null>(null);
  const [gaps, setGaps] = createSignal<Gap[]>([]);
  const [fullDetail, setFullDetail] = createSignal(false);
  const summary = () => (fullDetail() ? 1 : 2);

  // Overscan buffer: the timeline holds slices for a window wider than the
  // viewport, so zooming/panning inside it needs no refetch (no data pop). We
  // only refetch when the viewport leaves the buffer, zooms in far enough that
  // the buffer is coarse, changes LOD, or the query changes.
  let loaded = { begin: 0, end: 0, summary: -1 };
  // Longest event duration seen so far; sent as `lookback` so the server also
  // returns events that started before the window but extend into it, without
  // scanning back to the start of the trace.
  let maxDurSeen = 0;
  let didAutoFit = false;
  let lastRange: [number, number] | null = null;

  function ensureData(begin: number, end: number, force = false) {
    const s = summary();
    const span = Math.max(1, end - begin);
    const bufferSpan = loaded.end - loaded.begin;
    const insideBuffer =
      !force &&
      s === loaded.summary &&
      begin >= loaded.begin &&
      end <= loaded.end &&
      bufferSpan <= span * 4; // buffer not so wide the detail is stale
    if (insideBuffer) return;
    const margin = span; // 1x overscan each side (3x window)
    const fb = Math.max(0, begin - margin);
    const fe = Math.min(shell.span.total, end + margin);
    loaded = { begin: fb, end: fe, summary: s };
    requestData(fb, fe);
  }

  function refetchViewport() {
    const vp = shell.timeline()?.getViewport();
    if (vp) ensureData(vp.begin, vp.end, true);
  }

  function toggleFullDetail(on: boolean) {
    setFullDetail(on);
    refetchViewport();
  }

  function refreshGaps() {
    setGaps(shell.timeline()?.topGaps(15) ?? []);
  }

  function requestData(begin: number, end: number) {
    lastRange = [begin, end];
    void request.run(
      (signal) => {
        shell.setError(null);
        return fetchVizDensity(
          {
            begin,
            end,
            summary: summary(),
            duql: query.appliedDuql(),
            lookback: maxDurSeen,
            width: shell.timeline()?.viewportWidth(),
            groupBy: lanes.flatColumns().map(groupKeyColumn).join(",") || undefined,
          },
          signal,
        );
      },
      (res) => showData(begin, end, res),
      (err) => {
        loaded.summary = -1; // invalidate buffer so we retry on next change
        shell.setError(err.message);
      },
    );
  }

  function showData(begin: number, end: number, res: VizDensityResponse) {
    const timeline = shell.timeline();
    setMeta(res.metadata);
    timeline?.setData(res.events, res.density, res.metadata.group_names, res.metadata.event_groups);
    lanes.refreshColumnOptions();

    // Single-file view: the file's data may be a tiny sliver of the global
    // (multi-node) span, so fit the viewport to it on first load.
    if (SINGLE_FILE && !didAutoFit) {
      let lo = Infinity;
      let hi = -Infinity;
      for (const e of res.events) {
        const t = Number(e.ts);
        if (Number.isFinite(t)) {
          lo = Math.min(lo, t);
          hi = Math.max(hi, t + (Number(e.dur) || 0));
        }
      }
      for (const b of res.density) {
        lo = Math.min(lo, b.ts);
        hi = Math.max(hi, b.ts + (Number(b.dur) || 0));
      }
      if (Number.isFinite(lo) && hi > lo && hi - lo < shell.span.total * 0.9) {
        didAutoFit = true;
        timeline?.focusRange(lo, hi);
      }
    }
    // The server reports the longest event it scanned (including ones folded
    // into density blocks), so lookback converges even when big enclosing
    // events never come back as individual slices.
    const md = Number(res.metadata.max_dur);
    if (Number.isFinite(md) && md > maxDurSeen) maxDurSeen = md;

    // Counter track (bandwidth) for the same window; fire-and-forget so it
    // never blocks the slice data.
    void counterRequest.run(
      (signal) => fetchVizCounters(begin, end, query.appliedDuql(), 1200, signal),
      (c) => timeline?.setCounters(c.begin, c.bucket_us, c.read_bytes, c.write_bytes),
    );

    names.noteHosts(res.events);
    legend.setLegendSource({ events: res.events, density: res.density });
    names.refreshHosts();
    refreshGaps();
  }

  // Whole-trace per-lane overview for the minimap heatmap. Coarse (served from
  // the mipmap when unfiltered) and re-fetched whenever the query changes so the
  // minimap matches the filtered tracks. Best-effort; supersedes in flight.
  function loadOverview() {
    if (shell.span.total <= 0) return;
    const key = query.appliedDuql();
    const cached = overviewCache.get(key);
    if (cached) {
      overviewRequest.abort();
      shell.timeline()?.setOverview(cached);
      return;
    }
    void overviewRequest.run(
      (signal) =>
        fetchVizDensity(
          {
            begin: 0,
            end: shell.span.total,
            summary: 2,
            duql: key,
            width: shell.timeline()?.viewportWidth(),
          },
          signal,
        ),
      (res) => {
        overviewCache.set(key, res.density);
        shell.timeline()?.setOverview(res.density);
      },
    );
  }

  let prevCols = "";
  createEffect(() => {
    const cols = lanes.flatColumns();
    shell.timeline()?.setLaneGrouping(lanes.laneSpec(), cols.join(","), lanes.colGroupSizes());
    // group_by (the flattened column list, order-sensitive) drives the server
    // response, so refetch only when it changes; re-nesting/merging the same
    // columns is a pure client relayout.
    const key = cols.join(",");
    if (key !== prevCols) {
      prevCols = key;
      if (lastRange) requestData(lastRange[0], lastRange[1]);
    }
  });

  return {
    request,
    counterRequest,
    overviewRequest,
    meta,
    gaps,
    fullDetail,
    toggleFullDetail,
    summary,
    ensureData,
    refetchViewport,
    refreshGaps,
    loadOverview,
  };
}

export type TimelineData = ReturnType<typeof createTimelineData>;
