// SPDX-License-Identifier: MIT
import type { TraceEvent } from "./types";

function renderValue(v: unknown): string {
  if (v === null) return "null";
  if (typeof v === "object") return JSON.stringify(v);
  return String(v);
}

// Flatten nested args objects into dotted-key rows (e.g. hw.gpu.mem -> value).
// Arrays and leaves are rendered as values; nested objects recurse.
function flattenObject(obj: Record<string, unknown>, prefix = ""): [string, string][] {
  const out: [string, string][] = [];
  for (const [k, v] of Object.entries(obj)) {
    const key = prefix ? `${prefix}.${k}` : k;
    if (v !== null && typeof v === "object" && !Array.isArray(v)) {
      const rows = flattenObject(v as Record<string, unknown>, key);
      if (rows.length > 0) out.push(...rows);
      else out.push([key, "{}"]);
    } else {
      out.push([key, renderValue(v)]);
    }
  }
  return out;
}

export function flattenArgs(ev: TraceEvent): [string, string][] {
  const args = ev.args;
  if (!args || typeof args !== "object") return [];
  return flattenObject(args as Record<string, unknown>);
}
