// SPDX-License-Identifier: MIT
import { createSignal } from "solid-js";

// One-line explanations shown as hover tooltips on metric labels.
const METRIC_HELP: Record<string, string> = {
  "wall time":
    "Elapsed time of the traced run, or from the first to the last event when the trace has no start records.",
  "total i/o": "Total bytes read + written across all POSIX/STDIO/IO operations.",
  "i/o share": "Share of total event time spent in I/O (POSIX/STDIO/IO) categories.",
  processes: "Number of distinct processes (pids) in the trace.",
  files: "Distinct files the trace declared (FH metadata records).",
  "i/o files": "Distinct files actually read from or written to (a subset of files).",
  "i/o util":
    "Fraction of wall time a process spent in I/O operations. Host rows show mean +/- stdev across their processes.",
  ops: "Operations per second (traced events) for the process.",
  bytes: "Total bytes read + written by the process.",
  track: "Node -> process (fork tree) -> thread. Click a row to collapse/expand.",
  operation: "The traced operation (function or syscall) name.",
  layer: "I/O layer / category the operation belongs to (POSIX, MPI-IO, ...).",
  total: "Total inclusive time spent in this operation across the scope.",
  active:
    "Wall-clock time this operation was running (union of its intervals), so concurrent copies are not double-counted the way total is.",
  "total share": "This row's total time as a share of the total time of all rows.",
  "self share": "This row's self time as a share of the self time of all rows.",
  self: "Time spent in this operation excluding nested child operations.",
  start: "Offset from the trace start when this event began.",
  duration: "Wall-clock time this event took.",
  size: "Bytes transferred by this I/O operation (args.ret / size).",
  bandwidth: "Bytes transferred divided by the event duration.",
  offset: "File offset of this I/O operation (hex).",
  fd: "File descriptor the operation acted on.",
  busy: "Total time of the events merged into this block.",
  events: "Number of individual events merged into this block.",
  host: "Node the process ran on (resolved from HH metadata).",
  file: "File path (resolved from FH metadata).",
  "pid/tid": "Process id / thread id.",
};

export interface Tip {
  text: string;
  x: number;
  y: number;
}

export function createTips() {
  const [headerHelp, setHeaderHelp] = createSignal<Tip | null>(null);
  // Lane label shown on hover when rows are too short to draw it inline.
  const [laneTip, setLaneTip] = createSignal<Tip | null>(null);

  // Instant explanation tooltip for a metric label, consistent with the canvas
  // gutter headers.
  const help = (key: string) => {
    const text = METRIC_HELP[key];
    if (!text) return {};
    const show = (e: MouseEvent) => setHeaderHelp({ text, x: e.clientX, y: e.clientY });
    return { onMouseEnter: show, onMouseMove: show, onMouseLeave: () => setHeaderHelp(null) };
  };

  function hoverHeader(key: string | null, x: number, y: number) {
    const text = key ? METRIC_HELP[key] : undefined;
    setHeaderHelp(text ? { text, x, y } : null);
  }

  function hoverLane(label: string | null, x: number, y: number) {
    setLaneTip(label ? { text: label, x, y } : null);
  }

  return { headerHelp, laneTip, help, hoverHeader, hoverLane };
}

export type Tips = ReturnType<typeof createTips>;
