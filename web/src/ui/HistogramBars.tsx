// SPDX-License-Identifier: MIT
import { createMemo, For } from "solid-js";
import type { HistogramResponse } from "../data/types";
import { formatTime } from "../timeline/format";

export function HistogramBars(props: { histogram: HistogramResponse; compact?: boolean }) {
  const max = createMemo(() => Math.max(1, ...props.histogram.buckets.map((b) => b.count)));
  return (
    <div class={props.compact ? "dist-bars sm" : "dist-bars"}>
      <For each={props.histogram.buckets}>
        {(b) => (
          <div
            class="dist-bar"
            style={{ height: `${(b.count / max()) * 100}%` }}
            title={`${formatTime(b.lo)} - ${formatTime(b.hi)}: ${props.compact ? b.count : b.count.toLocaleString()}`}
          />
        )}
      </For>
    </div>
  );
}
