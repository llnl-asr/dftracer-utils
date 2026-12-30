// SPDX-License-Identifier: MIT
import { For, Show } from "solid-js";
import { UNTIMED_PAGE } from "../data/api";
import { colorFor } from "../timeline/color";
import { formatTime } from "../timeline/format";
import type { Analysis } from "../state/analysis";
import type { Names } from "../state/names";

export function UntimedTab(props: { analysis: Analysis; names: Names }) {
  return (
    <Show when={props.analysis.bottomTab() === "untimed"}>
      <Show
        when={props.analysis.untimed()?.count}
        fallback={<div class="muted">every event has a time</div>}
      >
        <div class="muted">
          Records written with ts 0 (no clock, such as CUDA activity), so the timeline cannot place
          them.
        </div>
        <div class="muted">
          {(props.analysis.untimed()!.offset + 1).toLocaleString()}-
          {(
            props.analysis.untimed()!.offset + props.analysis.untimed()!.events.length
          ).toLocaleString()}{" "}
          of {props.analysis.untimed()!.count.toLocaleString()}, longest first{" "}
          <button
            class="ghost sm"
            disabled={props.analysis.untimed()!.offset === 0}
            onClick={() =>
              props.analysis.loadUntimed(
                Math.max(0, props.analysis.untimed()!.offset - UNTIMED_PAGE),
              )
            }
          >
            prev
          </button>
          <button
            class="ghost sm"
            disabled={
              props.analysis.untimed()!.offset + props.analysis.untimed()!.events.length >=
              props.analysis.untimed()!.count
            }
            onClick={() =>
              props.analysis.loadUntimed(props.analysis.untimed()!.offset + UNTIMED_PAGE)
            }
          >
            next
          </button>
        </div>
        <table class="kv stats analyze-table op-table evlog-table">
          <thead>
            <tr>
              <th class="num">dur</th>
              <th>operation</th>
              <th>layer</th>
              <th>kind</th>
              <th class="num">pid/tid</th>
            </tr>
          </thead>
          <tbody>
            <For each={props.analysis.untimed()!.events}>
              {(e) => {
                const name = String(e.name ?? "");
                return (
                  <tr>
                    <td class="num">{e.dur == null ? "-" : formatTime(e.dur)}</td>
                    <td class="op-name" style={{ color: colorFor(name) }} title={name}>
                      {name}
                    </td>
                    <td class="op-layer">{String(e.cat || props.names.layerOf(name))}</td>
                    <td>{e.ph === 3 ? "aggregated" : "event"}</td>
                    <td class="num">
                      {String(e.pid)}/{String(e.tid)}
                    </td>
                  </tr>
                );
              }}
            </For>
          </tbody>
        </table>
      </Show>
    </Show>
  );
}
