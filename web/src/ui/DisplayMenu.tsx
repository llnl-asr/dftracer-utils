// SPDX-License-Identifier: MIT
import { Show } from "solid-js";
import type { Shell } from "../state/shell";
import type { Display } from "../state/display";
import type { TimelineData } from "../state/timeline-data";

export function DisplayMenu(props: { shell: Shell; display: Display; data: TimelineData }) {
  return (
    <span class="menu-wrap">
      <button
        type="button"
        class="ghost"
        classList={{ active: props.display.showDisplayMenu() }}
        onClick={() => props.display.setShowDisplayMenu((v) => !v)}
      >
        Display &#9662;
      </button>
      <Show when={props.display.showDisplayMenu()}>
        <div class="tb-menu">
          <label class="tb-menu-item">
            <input
              type="checkbox"
              checked={props.data.fullDetail()}
              onChange={(e) => props.data.toggleFullDetail(e.currentTarget.checked)}
            />
            Full detail
          </label>
          <label class="tb-menu-item">
            <input
              type="checkbox"
              checked={props.display.showGaps()}
              onChange={(e) => props.display.toggleGaps(e.currentTarget.checked)}
            />
            Gaps
          </label>
          <Show when={props.display.multiRun()}>
            <label class="tb-menu-item" title="Compress the dead time between runs">
              <input
                type="checkbox"
                checked={props.display.timelapse()}
                onChange={(e) => props.display.toggleTimelapse(e.currentTarget.checked)}
              />
              Timelapse
            </label>
          </Show>
          <label class="tb-menu-item" title="Hide events whose timing is malformed">
            <input
              type="checkbox"
              checked={props.display.hideMalformed()}
              onChange={(e) => props.display.toggleHideMalformed(e.currentTarget.checked)}
            />
            Hide malformed
            <Show when={props.display.outsideRun() > 0}>
              <span
                class="muted"
                title="Events that start before the first process start or after the last process end"
              >
                ({props.display.outsideRun().toLocaleString()} outside the run)
              </span>
            </Show>
          </label>
          <label class="tb-menu-item">
            <input
              type="checkbox"
              checked={props.display.showIoCols()}
              onChange={(e) => props.display.toggleIoCols(e.currentTarget.checked)}
            />
            I/O columns
          </label>
          <div class="tb-menu-row">
            <span>Lane rows</span>
            <button
              type="button"
              class="ghost sm"
              title="shorter rows (see more lanes)"
              onClick={() => props.shell.timeline()?.zoomRows(-3)}
            >
              &minus;
            </button>
            <button
              type="button"
              class="ghost sm"
              title="fit all lanes on screen"
              onClick={() => props.shell.timeline()?.fitRows()}
            >
              fit
            </button>
            <button
              type="button"
              class="ghost sm"
              title="taller rows"
              onClick={() => props.shell.timeline()?.zoomRows(3)}
            >
              +
            </button>
          </div>
        </div>
      </Show>
    </span>
  );
}
