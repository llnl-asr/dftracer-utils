// SPDX-License-Identifier: MIT
import { For, Show } from "solid-js";
import { CounterSwatch } from "./CounterSwatch";
import { formatCompact, formatTime } from "../timeline/format";
import type { Counters } from "../state/counters";

export function CounterHoverCard(props: { counters: Counters }) {
  return (
    <Show when={props.counters.counterHover()}>
      {(h) => (
        <div class="tooltip" style={{ left: `${h().x + 14}px`, top: `${h().y + 14}px` }}>
          <div class="tt-name">counter @ {formatTime(h().info.ts)}</div>
          <For each={h().info.series.slice(0, 10)}>
            {(r) => (
              <div class="tt-row">
                <span>
                  <CounterSwatch name={r.name} />
                  {r.name}
                  <Show when={r.pid !== 0}> · {r.pid}</Show>
                </span>
                <b>{formatCompact(r.value)}</b>
              </div>
            )}
          </For>
          <Show when={h().info.series.length > 10}>
            <div class="tt-row">
              <span class="hint2">+{h().info.series.length - 10} more</span>
            </div>
          </Show>
        </div>
      )}
    </Show>
  );
}
