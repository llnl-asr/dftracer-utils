// SPDX-License-Identifier: MIT
import { For, Show } from "solid-js";
import { formatTime } from "../timeline/format";
import { PanelHead } from "./PanelHead";
import type { Shell } from "../state/shell";
import type { Display } from "../state/display";
import type { TimelineData } from "../state/timeline-data";

export function GapsPanel(props: { shell: Shell; display: Display; data: TimelineData }) {
  return (
    <Show when={props.display.showGaps() && props.data.gaps().length > 0}>
      <div class="legend-panel gaps-panel">
        <PanelHead title="Largest idle periods" close={() => props.display.toggleGaps(false)} />
        <div class="legend-list">
          <For each={props.data.gaps()}>
            {(g) => (
              <button
                class="legend-item"
                title="zoom to gap"
                onClick={() => props.shell.timeline()?.focusRange(g.t0, g.t1)}
              >
                <span class="legend-name">{g.label}</span>
                <span class="legend-count">{formatTime(g.dur)}</span>
              </button>
            )}
          </For>
        </div>
      </div>
    </Show>
  );
}
