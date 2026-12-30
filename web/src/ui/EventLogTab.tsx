// SPDX-License-Identifier: MIT
import { For, Show } from "solid-js";
import { colorFor } from "../timeline/color";
import { formatTime } from "../timeline/format";
import type { Analysis } from "../state/analysis";
import type { Names } from "../state/names";

export function EventLogTab(props: { analysis: Analysis; names: Names }) {
  return (
    <Show when={props.analysis.bottomTab() === "eventlog"}>
      <Show when={props.analysis.logRequest.loading() && !props.analysis.eventLog()}>
        <div class="muted">loading events...</div>
      </Show>
      <Show when={props.analysis.eventLog()}>
        <table class="kv stats analyze-table op-table evlog-table">
          <thead>
            <tr>
              <th class="num">time</th>
              <th class="num">dur</th>
              <th>operation</th>
              <th>layer</th>
              <th class="num">pid/tid</th>
            </tr>
          </thead>
          <tbody>
            <For each={props.analysis.eventLog()}>
              {(e) => {
                const name = String(e.name ?? "");
                return (
                  <tr>
                    <td class="num">{formatTime(Number(e.ts))}</td>
                    <td class="num">{formatTime(Number(e.dur))}</td>
                    <td class="op-name" style={{ color: colorFor(name) }} title={name}>
                      {name}
                    </td>
                    <td class="op-layer">{String(e.cat || props.names.layerOf(name))}</td>
                    <td class="num">
                      {String(e.pid)}/{String(e.tid)}
                    </td>
                  </tr>
                );
              }}
            </For>
          </tbody>
        </table>
        <Show when={props.analysis.eventLogTruncated()}>
          <div class="muted">showing first 1000 events (truncated)</div>
        </Show>
      </Show>
    </Show>
  );
}
