// SPDX-License-Identifier: MIT
import { Show } from "solid-js";
import { SandwichView } from "../flame/SandwichView";
import { FlameTooltip } from "../flame/FlameTooltip";
import type { Shell } from "../state/shell";
import type { Theme } from "../state/theme";
import type { Flame } from "../state/flame";

export function FlameView(props: {
  shell: Shell;
  theme: Theme;
  flame: Flame;
  flameRef: (el: HTMLCanvasElement) => void;
}) {
  return (
    <>
      <div
        class="body flame-body"
        style={{ display: props.shell.view() === "flamegraph" ? "flex" : "none" }}
      >
        <div class="flame-wrap">
          <canvas ref={props.flameRef} />
          <Show when={props.flame.request.loading()}>
            <div class="flame-overlay muted">building call tree...</div>
          </Show>
          <Show when={props.flame.flameHover()}>{(h) => <FlameTooltip hover={h()} />}</Show>
        </div>
      </div>

      <Show when={props.shell.view() === "sandwich"}>
        <div class="body">
          <Show
            when={props.flame.flameTree()}
            fallback={<div class="muted flame-overlay">building call tree...</div>}
          >
            {(t) => (
              <SandwichView
                tree={t()}
                grouped={props.flame.flameTreeGrouped()}
                mode={props.theme.theme()}
              />
            )}
          </Show>
        </div>
      </Show>
    </>
  );
}
