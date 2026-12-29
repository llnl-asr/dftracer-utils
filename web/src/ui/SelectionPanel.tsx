// SPDX-License-Identifier: MIT
import { For, Show } from "solid-js";
import { isAggregated } from "../data/aggregated";
import { flattenArgs } from "../data/flatten";
import { formatTime } from "../timeline/format";
import { FlameTooltip } from "../flame/FlameTooltip";
import { HistogramBars } from "./HistogramBars";
import type { Shell } from "../state/shell";
import type { Tips } from "../state/tips";
import type { Lanes } from "../state/lanes";
import type { Names } from "../state/names";
import type { Legend } from "../state/legend";
import type { Inspector } from "../state/inspector";

export function SelectionPanel(props: {
  shell: Shell;
  tips: Tips;
  lanes: Lanes;
  names: Names;
  legend: Legend;
  inspector: Inspector;
}) {
  return (
    <Show when={props.inspector.selected() && !props.lanes.showLanePanel()}>
      <aside class="inspector">
        <div class="sidebar-head">
          <b>SELECTION</b>
          <Show when={props.inspector.selected()}>
            {(ev) => (
              <span class="muted sm">
                {isAggregated(ev()) ? `${Number(ev().count).toLocaleString()} EVENTS` : "1 EVENT"}
              </span>
            )}
          </Show>
        </div>
        <Show when={props.inspector.selected()}>
          {(ev) => (
            <div class="insp-scroll">
              <div class="insp-title">
                <i style={{ background: props.legend.eventColor(ev()) }} />
                {String(ev().name ?? "")}
                {isAggregated(ev()) ? "" : "()"}
              </div>
              <div class="insp-sub">
                {String(ev().cat ?? "-").toUpperCase()}
                <Show when={props.names.procRank().get(String(ev().pid))}>
                  {(r) => <> · RANK {r()}</>}
                </Show>{" "}
                · PROC {String(ev().pid)}
              </div>
              <Show when={ev().malformed_event === true}>
                <div class="insp-warn">
                  malformed timing: outlasts the longest process (
                  {formatTime(props.shell.timeline()?.maxProcLifetime() ?? 0)}), so its timestamps
                  are unreliable - likely a mixed-clock GPU event.
                </div>
              </Show>
              <table class="kv insp-kv">
                <tbody>
                  <For each={props.inspector.inspRows(ev())}>
                    {([k, v]) => (
                      <tr>
                        <td class="k" {...props.tips.help(k)}>
                          {k}
                        </td>
                        <td class="v">{v}</td>
                      </tr>
                    )}
                  </For>
                </tbody>
              </table>
              <Show when={props.names.resolvedRows(ev()).length > 0}>
                <div class="insp-resolved">
                  <div class="detail-sub">resolved</div>
                  <table class="kv">
                    <tbody>
                      <For each={props.names.resolvedRows(ev())}>
                        {([k, v]) => (
                          <tr>
                            <td class="k">{k}</td>
                            <td class="v path" title={v}>
                              {v}
                            </td>
                          </tr>
                        )}
                      </For>
                    </tbody>
                  </table>
                </div>
              </Show>
              <Show when={isAggregated(ev())}>
                <div class="muted sm">
                  {ev().agg === true
                    ? "Aggregated at capture; individual events were dropped. Marks show estimated uniform positions, not real timings."
                    : "Merged block. Zoom in to resolve individual events."}
                </div>
              </Show>
              <Show when={ev().est === true}>
                <div class="muted sm">
                  Extrapolated from an aggregate: position is a uniform estimate, not a real timing.
                </div>
              </Show>
              <Show when={props.inspector.inspHist()}>
                {(h) => (
                  <div class="insp-hist">
                    <div class="detail-sub">duration · {String(ev().name)}</div>
                    <HistogramBars histogram={h()} compact />
                    <div class="dist-axis">
                      <span>{formatTime(h().min ?? 0)}</span>
                      <span>p50 {formatTime(h().p50 ?? 0)}</span>
                      <span>{formatTime(h().max ?? 0)}</span>
                    </div>
                  </div>
                )}
              </Show>
              <Show
                when={
                  props.inspector.callersRoot() &&
                  props.inspector.callersRoot()!.children.length > 0
                }
              >
                <div class="insp-sw">
                  <div class="detail-sub">callers</div>
                  <div class="insp-sw-flame">
                    <canvas ref={props.inspector.attachCallers} />
                  </div>
                </div>
              </Show>
              <Show
                when={
                  props.inspector.calleesRoot() &&
                  props.inspector.calleesRoot()!.children.length > 0
                }
              >
                <div class="insp-sw">
                  <div class="detail-sub">callees</div>
                  <div class="insp-sw-flame">
                    <canvas ref={props.inspector.attachCallees} />
                  </div>
                </div>
              </Show>
              <Show when={props.inspector.inspSwHover()}>
                {(h) => <FlameTooltip hover={h()} />}
              </Show>
              <Show when={flattenArgs(ev()).length > 0}>
                <div class="insp-args">
                  <div class="detail-sub">args</div>
                  <table class="kv">
                    <tbody>
                      <For each={flattenArgs(ev())}>
                        {([k, v]) => (
                          <tr>
                            <td class="k">{k}</td>
                            <td class="v">{v}</td>
                          </tr>
                        )}
                      </For>
                    </tbody>
                  </table>
                </div>
              </Show>
            </div>
          )}
        </Show>
      </aside>
    </Show>
  );
}
