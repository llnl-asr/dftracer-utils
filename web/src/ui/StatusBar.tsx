// SPDX-License-Identifier: MIT
import { Show } from "solid-js";
import { failedFiles } from "../data/files";
import type { Shell } from "../state/shell";
import type { Analysis } from "../state/analysis";
import type { TimelineData } from "../state/timeline-data";

export function StatusBar(props: {
  shell: Shell;
  analysis: Analysis;
  data: TimelineData;
  busy: () => boolean;
  cancelAll: () => void;
}) {
  return (
    <footer class="status">
      <Show when={props.busy()}>
        <span class="spin">loading...</span>
        <button
          class="cancel-btn"
          onClick={() => props.cancelAll()}
          title="Cancel in-flight requests"
        >
          Cancel
        </button>
      </Show>
      <Show when={props.shell.error()}>
        <span class="err">{props.shell.error()}</span>
      </Show>
      <Show when={failedFiles(props.shell.info())}>
        {(f) => (
          <span class="err" title={f().details}>
            {f().summary}
          </span>
        )}
      </Show>
      <Show when={props.data.meta()}>
        {(m) => (
          <>
            <span>{m().count.toLocaleString()} events</span>
            <Show when={props.analysis.untimed()?.count}>
              {(n) => (
                <button
                  class="ghost sm"
                  title="Events recorded with ts 0 cannot be placed on the timeline"
                  onClick={() => props.analysis.showUntimed()}
                >
                  {n().toLocaleString()} records without time
                </button>
              )}
            </Show>
            <span>summary {props.data.summary()}</span>
            <Show when={m().truncated}>
              <span class="warn">truncated at {m().limit.toLocaleString()}</span>
            </Show>
          </>
        )}
      </Show>
      <Show when={props.shell.info()}>{(i) => <span>{i().file_count} files</span>}</Show>
      <span class="hint">
        <Show
          when={props.shell.view() === "flamegraph"}
          fallback="drag / swipe to pan · ctrl+wheel to zoom · W/A/S/D · shift+wheel or - = 0 for lane rows · drag ruler to measure"
        >
          click a frame to zoom in · click a parent frame to zoom out · width = total time
        </Show>
      </span>
    </footer>
  );
}
