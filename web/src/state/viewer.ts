// SPDX-License-Identifier: MIT
import { createEffect } from "solid-js";
import { fetchInfo, fetchLayers, fetchProcTree, fetchVizBreaks, SINGLE_FILE } from "../data/api";
import { CONFIG } from "../data/config";
import { setSchema } from "../data/fields";
import { onHostMessage, post } from "../data/vscode";
import { Timeline } from "../timeline/timeline";
import { createAnalysis } from "./analysis";
import { createCounters } from "./counters";
import { createDisplay } from "./display";
import { createFlame } from "./flame";
import { createInspector } from "./inspector";
import { createKpis } from "./kpis";
import { createLanes } from "./lanes";
import { createLegend } from "./legend";
import { createNames } from "./names";
import { createQuery } from "./query";
import { createSearch } from "./search";
import { createShell, NEEDS_LOAD, type View } from "./shell";
import { createTheme } from "./theme";
import { createTimelineData } from "./timeline-data";
import { createTips } from "./tips";

export interface ViewerCanvases {
  timeline: HTMLCanvasElement;
  minimap: HTMLCanvasElement;
  counters: HTMLCanvasElement;
  flame: HTMLCanvasElement;
}

export function createViewer() {
  const shell = createShell();
  // The callbacks of theme and query name parts that are built below them.
  const theme = createTheme({
    onApply: (m) => {
      shell.timeline()?.setTheme(m);
      flame.setTheme(m);
      analysis.flame.setTheme(m);
      inspector.setTheme(m);
    },
  });
  const query = createQuery({
    onApplied: () => {
      data.loadOverview();
      analysis.loadUntimed();
      if (shell.view() === "flamegraph" || shell.view() === "sandwich") flame.loadFlame();
      data.refetchViewport();
    },
  });
  const tips = createTips();
  const names = createNames(shell);
  const lanes = createLanes(shell);
  const legend = createLegend(shell, names, lanes);
  const counters = createCounters();
  const search = createSearch(shell);
  const display = createDisplay(shell);
  const flame = createFlame(shell, query);
  const inspector = createInspector(shell, query, theme.theme);
  const analysis = createAnalysis({ shell, query, theme: theme.theme, counters });
  const data = createTimelineData({ shell, query, names, lanes, legend });
  const kpis = createKpis(shell.span);

  // The requests behind the status bar's spinner; Cancel also stops the
  // background ones.
  const busyRequests = [
    data.request,
    flame.request,
    analysis.statsRequest,
    analysis.logRequest,
    analysis.flame.request,
    analysis.distRequest,
  ];
  const cancellable = [
    data.request,
    data.overviewRequest,
    data.counterRequest,
    flame.request,
    analysis.statsRequest,
    analysis.logRequest,
    analysis.flame.request,
    analysis.distRequest,
    inspector.histRequest,
  ];
  const busy = () => busyRequests.some((r) => r.loading());
  // Each run clears its own state; the abort also cancels server-side.
  const cancelAll = () => {
    for (const r of cancellable) r.abort();
  };

  function showView(v: View) {
    shell.setView(v);
    if (v === "flamegraph" || v === "sandwich") flame.loadFlame();
  }

  function onGlobalKey(e: KeyboardEvent) {
    const el = document.activeElement;
    const typing = el && (el.tagName === "INPUT" || el.tagName === "TEXTAREA");
    if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "f") {
      e.preventDefault();
      search.focusInput();
    } else if (e.key === "?" && !typing) {
      e.preventDefault();
      shell.setShowHelp((v) => !v);
    } else if (e.key === "Escape" && shell.showHelp()) {
      shell.setShowHelp(false);
    } else if (e.key === "Escape" && analysis.anScope()) {
      analysis.clearSelection();
    }
  }

  // Call from onMount: the effects made here need its owner.
  function mount(canvases: ViewerCanvases) {
    const timeline = new Timeline(canvases.timeline, {
      onRangeChange: (b, e) => data.ensureData(b, e),
      onHover: (ev, x, y) => inspector.setHover(ev ? { ev, x, y } : null),
      onHeaderHover: tips.hoverHeader,
      onLaneHover: tips.hoverLane,
      onSelect: (ev) => {
        inspector.setSelected(ev);
        if (ev) {
          analysis.clearSelection();
          if (ev.name != null) {
            inspector.loadInspHist(String(ev.name));
            inspector.loadInspSandwich(String(ev.name));
          }
        } else {
          inspector.clearInspSandwich();
        }
      },
      onSelectRange: (t0, t1) => {
        inspector.setSelected(null);
        analysis.requestSelection(t0, t1);
      },
      onSelectRect: (t0, t1, lanes, names) => {
        inspector.setSelected(null);
        analysis.requestSelection(t0, t1, lanes, names);
      },
      onSelectRangeClear: () => analysis.clearSelection(),
      onCounterSeries: (s) => counters.setCounterSeries(s),
      onCounterHover: (info, x, y) => counters.setCounterHover(info ? { info, x, y } : null),
      onCounterSelect: (info) => {
        counters.setSelectedCounter(info);
        if (info) {
          inspector.setSelected(null);
          analysis.clearSelection();
        }
      },
    });
    shell.attachTimeline(timeline);
    timeline.attachMinimap(canvases.minimap);
    timeline.attachCounters(canvases.counters);
    // Push counter picks / display mode into the lane layout as they change.
    createEffect(() => timeline.setCounterSelection(counters.selectedCounters()));
    createEffect(() => timeline.setCounterMode(counters.counterMode()));
    flame.attach(canvases.flame);
    window.addEventListener("keydown", onGlobalKey);
    if (CONFIG.vscode) {
      onHostMessage((m) => {
        if (m.type === "serverPath" && typeof m.path === "string") shell.setServerPath(m.path);
      });
      post({ type: "getServerPath" });
    }
    // Sync the initial theme (OS preference or saved choice) into the canvases.
    theme.applyTheme(theme.theme());
    theme.followSystem();
  }

  function loadBreaks() {
    fetchVizBreaks()
      .then((br) => {
        display.setMultiRun(br.multi_run);
        shell.timeline()?.setBreaks(br.gaps, false);
        // Records with a bad clock can sit days away from the run. Open
        // on the run; zoom out or Reset still shows them.
        const outside = br.outside ?? 0;
        display.setOutsideRun(outside);
        // A single-file view fits itself to the file instead.
        if (br.run && outside > 0) {
          const run = br.run;
          if (!SINGLE_FILE) {
            shell.span.run = run.end - run.begin;
            kpis.setWall(shell.span.run);
            shell.timeline()?.showRealRange(run.begin, run.end);
          }
        }
      })
      .catch(() => {});
  }

  // Retry once if empty: the first request may race the summary build.
  async function loadLayers(retry: boolean) {
    try {
      const r = await fetchLayers();
      kpis.setFileCounts({ total: r.total_files, io: r.io_files });
      if (Object.keys(r.layers).length) names.setLayerMap(r.layers);
      else if (retry) setTimeout(() => loadLayers(false), 1500);
    } catch {
      /* heuristic fallback */
    }
  }

  async function boot() {
    if (NEEDS_LOAD) return; // no server yet; the load screen is shown instead
    try {
      const i = await fetchInfo();
      setSchema(i.schema);
      shell.setInfo(i);
      const tr = i.time_range;
      const span = tr ? tr.max_timestamp_us - tr.min_timestamp_us : 0;
      if (span > 0) {
        shell.span.total = span;
        shell.timeline()?.setTotalSpan(span);
        loadBreaks();
        data.loadOverview();
        analysis.loadUntimed();
        void lanes.loadColumns();
      } else {
        shell.setError("No indexed events with a valid time range were found.");
      }
      loadLayers(true);
      // Fork hierarchy for lane ordering + spawn arrows; best-effort.
      fetchProcTree()
        .then((pt) => {
          names.applyProcTree(pt.nodes);
          data.refreshGaps(); // relabel with resolved ranks
          kpis.loadKpis(new Set(pt.nodes.map((n) => n.pid)).size);
        })
        .catch(() => kpis.loadKpis(0));
    } catch (err) {
      shell.setError(`Failed to load /api/info: ${(err as Error).message}`);
    }
  }

  function dispose() {
    for (const r of [...cancellable, analysis.untimedRequest]) r.abort();
    window.removeEventListener("keydown", onGlobalKey);
    shell.timeline()?.destroy();
    flame.destroy();
    analysis.flame.destroy();
    inspector.destroy();
  }

  return {
    shell,
    theme,
    query,
    tips,
    names,
    lanes,
    legend,
    counters,
    search,
    display,
    flame,
    inspector,
    analysis,
    data,
    kpis,
    busy,
    cancelAll,
    showView,
    mount,
    boot,
    dispose,
  };
}
