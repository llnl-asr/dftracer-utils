// SPDX-License-Identifier: MIT
import type { TraceEvent } from "./types";

export function isAggregated(ev: TraceEvent): boolean {
  return (ev as Record<string, unknown>).aggregated === true;
}
