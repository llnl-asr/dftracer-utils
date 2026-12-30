// SPDX-License-Identifier: MIT
import { For, Show, createMemo } from "solid-js";
import { distPredicate } from "../state/analysis-scope";
import { colorFor } from "../timeline/color";
import { formatTime } from "../timeline/format";
import type { Tips } from "../state/tips";
import type { Analysis } from "../state/analysis";
import type { Names } from "../state/names";

export function SummaryTab(props: { tips: Tips; analysis: Analysis; names: Names }) {
  const shown = () => ["summary", "ranks", "files"].includes(props.analysis.bottomTab());
  return (
    <>
      <Show
        when={shown() && props.analysis.statsRequest.loading() && !props.analysis.analyzeStats()}
      >
        <div class="muted">aggregating...</div>
      </Show>
      <Show when={shown() && props.analysis.analyzeStats()}>
        {(stats) => {
          const tab = () => stats().tab;
          const grand = createMemo(() => stats().names.reduce((s2, n) => s2 + n.total, 0) || 1);
          const isName = () => tab() === "name" || tab() === "pid";
          return (
            <table class="kv stats analyze-table op-table">
              <thead>
                <tr>
                  <th {...props.tips.help("operation")}>
                    {tab() === "file" ? "file" : tab() === "pid" ? "process" : "operation"}
                  </th>
                  <th {...props.tips.help("layer")}>layer</th>
                  <th class="num" {...props.tips.help("active")}>
                    active
                  </th>
                  <th class="num" {...props.tips.help("total")}>
                    total
                  </th>
                  <th class="bar-col" {...props.tips.help("total share")}>
                    total share
                  </th>
                </tr>
              </thead>
              <tbody>
                <For each={stats().names}>
                  {(n) => {
                    const label = () => props.names.analyzeLabel(tab(), n.name);
                    const pct = () => (n.total / grand()) * 100;
                    const col = colorFor(n.name);
                    return (
                      <tr
                        class={{
                          "row-click": distPredicate(tab(), n.name) !== null,
                          active: props.analysis.distKey() === n.name,
                        }}
                        onClick={() => props.analysis.loadDist(tab(), n.name)}
                      >
                        <td
                          class={["analyze-name op-name", { path: tab() === "file" }]}
                          title={label()}
                          style={{ color: isName() ? col : undefined }}
                        >
                          <Show when={tab() === "file"} fallback={label()}>
                            <div class="path-scroll">{label()}</div>
                          </Show>
                        </td>
                        <td class="op-layer">
                          {tab() === "name" ? props.names.layerOf(n.name) : "-"}
                        </td>
                        <td class="num">{n.coverage ? formatTime(n.coverage) : "-"}</td>
                        <td class="num">{formatTime(n.total)}</td>
                        <td class="bar-col op-share">
                          <span class="bar" style={{ width: `${pct()}%`, background: col }} />
                          <span class="op-pct">{pct().toFixed(0)}%</span>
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
    </>
  );
}
