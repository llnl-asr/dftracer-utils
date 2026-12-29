// SPDX-License-Identifier: MIT
import { Show } from "solid-js";
import { FlameTooltip } from "../flame/FlameTooltip";
import type { Analysis } from "../state/analysis";

export function CallTreeTab(props: { analysis: Analysis }) {
  return (
    <Show when={props.analysis.bottomTab() === "calltree"}>
      <Show when={props.analysis.flame.request.loading() && !props.analysis.flame.tree()}>
        <div class="muted">building call tree...</div>
      </Show>
      <div class="bottom-flame">
        <canvas ref={props.analysis.flame.attach} />
        <Show when={props.analysis.flame.hover()}>{(h) => <FlameTooltip hover={h()} />}</Show>
      </div>
    </Show>
  );
}
