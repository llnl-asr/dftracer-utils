// SPDX-License-Identifier: MIT
import { For, Show, createMemo } from "solid-js";
import { colorFor } from "../timeline/color";
import { formatTime } from "../timeline/format";
import type { Tips } from "../state/tips";
import type { Analysis } from "../state/analysis";
import type { Names } from "../state/names";

export function OperationTab(props: { tips: Tips; analysis: Analysis; names: Names }) {
  return (
    <Show when={props.analysis.isFlameTab()}>
      <Show when={props.analysis.flame.request.loading() && !props.analysis.flame.tree()}>
        <div class="muted">building call tree...</div>
      </Show>
      <Show when={props.analysis.flame.tree()}>
        {(_flame) => {
          const metricOf = (n: { self: number; total: number }) =>
            props.analysis.bottomTab() === "bottomup" ? n.self : n.total;
          const grand = createMemo(() =>
            Math.max(
              1,
              props.analysis.flame.fns().reduce((s2, n) => s2 + metricOf(n), 0),
            ),
          );
          return (
            <table class="kv stats analyze-table op-table">
              <thead>
                <tr>
                  <th {...props.tips.help("operation")}>operation</th>
                  <th {...props.tips.help("layer")}>layer</th>
                  <th class="num" {...props.tips.help("self")}>
                    self
                  </th>
                  <th class="num" {...props.tips.help("total")}>
                    total
                  </th>
                  <th class="bar-col" {...props.tips.help("wall share")}>
                    {props.analysis.bottomTab() === "bottomup" ? "self share" : "wall share"}
                  </th>
                </tr>
              </thead>
              <tbody>
                <For each={props.analysis.flame.fns()}>
                  {(n) => {
                    const pct = (metricOf(n) / grand()) * 100;
                    const col = colorFor(n.name);
                    return (
                      <tr
                        classList={{
                          "row-click": true,
                          active: props.analysis.distKey() === n.name,
                        }}
                        onClick={() => props.analysis.loadDist(n.name)}
                      >
                        <td class="analyze-name op-name" title={n.name} style={{ color: col }}>
                          {n.name}
                        </td>
                        <td class="op-layer">{props.names.layerOf(n.name)}</td>
                        <td class="num">{formatTime(n.self)}</td>
                        <td class="num">{formatTime(n.total)}</td>
                        <td class="bar-col op-share">
                          <span class="bar" style={{ width: `${pct}%`, background: col }} />
                          <span class="op-pct">{pct.toFixed(0)}%</span>
                        </td>
                      </tr>
                    );
                  }}
                </For>
              </tbody>
            </table>
          );
        }}
      </Show>
    </Show>
  );
}
