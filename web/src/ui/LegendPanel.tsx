// SPDX-License-Identifier: MIT
import { For, Show } from "solid-js";
import { colorFor } from "../timeline/color";
import { PanelHead } from "./PanelHead";
import type { Query } from "../state/query";
import type { Legend } from "../state/legend";

export function LegendPanel(props: { query: Query; legend: Legend }) {
  return (
    <Show when={props.legend.showLegend() && props.legend.cats().length > 0}>
      <div class="legend-panel">
        <PanelHead
          title={`Colors (${props.legend.cats().length})`}
          close={() => props.legend.setShowLegend(false)}
        />
        <div class="legend-colorby">
          <span>color by</span>
          <select
            value={props.legend.colorBy()}
            onChange={(e) => props.legend.setColorBy(e.currentTarget.value)}
          >
            <For each={props.legend.colorByOptions()}>{(o) => <option value={o}>{o}</option>}</For>
          </select>
        </div>
        <div class="legend-list">
          <For each={props.legend.cats()}>
            {(c) => (
              <button
                class="legend-item"
                title={props.legend.colorBy() === "name" ? `filter to ${c.name}` : c.name}
                disabled={props.legend.colorBy() !== "name"}
                onClick={() =>
                  props.legend.colorBy() === "name" && props.query.filterByName(c.name)
                }
              >
                <i style={{ background: colorFor(c.key) }} />
                <span class="legend-name">{c.name}</span>
                <span class="legend-count">{c.count.toLocaleString()}</span>
              </button>
            )}
          </For>
        </div>
      </div>
    </Show>
  );
}
