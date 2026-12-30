// SPDX-License-Identifier: MIT
import { For, Show } from "solid-js";
import { isAggregated } from "../data/aggregated";
import { flattenArgs } from "../data/flatten";
import type { Names } from "../state/names";
import type { Legend } from "../state/legend";
import type { Inspector } from "../state/inspector";

export function HoverCard(props: { names: Names; legend: Legend; inspector: Inspector }) {
  return (
    <Show when={props.inspector.hover()}>
      {(h) => (
        <div class="tooltip" style={{ left: `${h().x + 14}px`, top: `${h().y + 14}px` }}>
          <div class="tt-name">
            <i style={{ background: props.legend.eventColor(h().ev) }} />
            {String(h().ev.name ?? "")}
            <Show when={isAggregated(h().ev) || h().ev.est === true}>
              <span class="agg-tag">
                {h().ev.est === true || h().ev.agg === true ? "aggregated" : "merged"}
              </span>
            </Show>
            <Show when={h().ev.malformed_event === true}>
              <span class="warn-tag">malformed</span>
            </Show>
          </div>
          <For each={props.inspector.inspRows(h().ev)}>
            {([k, v]) => (
              <div class="tt-row">
                <span>{k}</span>
                <b>{v}</b>
              </div>
            )}
          </For>
          <For each={props.names.resolvedRows(h().ev)}>
            {([k, v]) => (
              <div class="tt-row">
                <span>{k}</span>
                <b>{v}</b>
              </div>
            )}
          </For>
          <Show when={isAggregated(h().ev)}>
            <div class="tt-row">
              <span class="hint2">
                {h().ev.agg === true ? "estimated positions" : "zoom in to resolve"}
              </span>
            </div>
          </Show>
          <For each={flattenArgs(h().ev).slice(0, 6)}>
            {([k, v]) => (
              <div class="tt-row">
                <span>{k}</span>
                <b>{v}</b>
              </div>
            )}
          </For>
        </div>
      )}
    </Show>
  );
}
