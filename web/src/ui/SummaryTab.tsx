// SPDX-License-Identifier: MIT
import { For, Show, untrack } from "solid-js";
import { distPredicate } from "../state/analysis-scope";
import { colorFor } from "../timeline/color";
import { formatTime } from "../timeline/format";
import type { Tips } from "../state/tips";
import type { Analysis } from "../state/analysis";
import type { Names } from "../state/names";

export function SummaryTab(props: { tips: Tips; analysis: Analysis; names: Names }) {
  return (
    <>
      <Show when={props.analysis.statsRequest.loading() && !props.analysis.analyzeStats()}>
        <div class="muted">aggregating...</div>
      </Show>
      <Show
        when={
          props.analysis.analyzeStats() &&
          props.analysis.bottomTab() !== "eventlog" &&
          props.analysis.bottomTab() !== "untimed" &&
          props.analysis.bottomTab() !== "calltree" &&
          props.analysis.bottomTab() !== "counters" &&
          !props.analysis.isFlameTab()
        }
      >
        {(_stats) => {
          const rows = () => props.analysis.analyzeStats()!.names;
          const grand = () =>
            Math.max(
              1,
              rows().reduce((s2, n) => s2 + n.total, 0),
            );
          const isName = () =>
            props.analysis.analyzeTab() === "name" || props.analysis.analyzeTab() === "pid";
          return (
            <table class="kv stats analyze-table op-table">
              <thead>
                <tr>
                  <th {...props.tips.help("operation")}>
                    {props.analysis.analyzeTab() === "file"
                      ? "file"
                      : props.analysis.analyzeTab() === "pid"
                        ? "process"
                        : "operation"}
                  </th>
                  <th {...props.tips.help("layer")}>layer</th>
                  <th class="num" {...props.tips.help("active")}>
                    active
                  </th>
                  <th class="num" {...props.tips.help("total")}>
                    total
                  </th>
                  <th class="bar-col" {...props.tips.help("wall share")}>
                    wall share
                  </th>
                </tr>
              </thead>
              <tbody>
                <For each={rows()}>
                  {(n) => {
                    // The tab changes before its rows arrive, so a row keeps the tab it was made for.
                    const tab = untrack(props.analysis.analyzeTab);
                    const label = untrack(() => props.names.analyzeLabel(tab, n.name));
                    const clickable = distPredicate(tab, n.name) !== null;
                    const pct = () => (n.total / grand()) * 100;
                    const col = colorFor(n.name);
                    return (
                      <tr
                        class={{
                          "row-click": clickable,
                          active: props.analysis.distKey() === n.name,
                        }}
                        onClick={() => props.analysis.loadDist(n.name)}
                      >
                        <td
                          class={[
                            "analyze-name op-name",
                            { path: props.analysis.analyzeTab() === "file" },
                          ]}
                          title={label}
                          style={{ color: isName() ? col : undefined }}
                        >
                          <Show when={props.analysis.analyzeTab() === "file"} fallback={label}>
                            <div class="path-scroll">{label}</div>
                          </Show>
                        </td>
                        <td class="op-layer">
                          {props.analysis.analyzeTab() === "name"
                            ? props.names.layerOf(n.name)
                            : "-"}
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
