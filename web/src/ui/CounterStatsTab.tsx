// SPDX-License-Identifier: MIT
import { For, Show } from "solid-js";
import { colorFor } from "../timeline/color";
import { formatCompact } from "../timeline/format";
import type { Analysis } from "../state/analysis";
import type { Counters } from "../state/counters";

export function CounterStatsTab(props: { analysis: Analysis; counters: Counters }) {
  return (
    <Show when={props.analysis.bottomTab() === "counters"}>
      <Show
        when={props.counters.selectedCounters().length > 0}
        fallback={<div class="muted">pick counters to see range stats</div>}
      >
        <Show
          when={props.analysis.counterStats().length > 0}
          fallback={<div class="muted">no counter samples in this range</div>}
        >
          <table class="kv stats analyze-table op-table">
            <thead>
              <tr>
                <th>counter</th>
                <th>scope</th>
                <th class="num">min</th>
                <th class="num">mean</th>
                <th class="num">max</th>
                <th class="num">last</th>
                <th class="num">n</th>
              </tr>
            </thead>
            <tbody>
              <For each={props.analysis.counterStats()}>
                {(r) => (
                  <tr>
                    <td class="op-name" style={{ color: colorFor(r.name) }} title={r.name}>
                      {r.name}
                    </td>
                    <td class="op-layer">{r.scope === "node" ? "node" : `pid ${r.pid}`}</td>
                    <td class="num">{formatCompact(r.min)}</td>
                    <td class="num">{formatCompact(r.mean)}</td>
                    <td class="num">{formatCompact(r.max)}</td>
                    <td class="num">{formatCompact(r.last)}</td>
                    <td class="num">{r.n}</td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
        </Show>
      </Show>
    </Show>
  );
}
