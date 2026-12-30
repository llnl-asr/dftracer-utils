// SPDX-License-Identifier: MIT
import { For, Show } from "solid-js";
import { CounterSwatch } from "./CounterSwatch";
import { formatCompact, formatTime } from "../timeline/format";
import type { Lanes } from "../state/lanes";
import type { Counters } from "../state/counters";

export function CounterPanel(props: { lanes: Lanes; counters: Counters }) {
  return (
    <Show when={!props.lanes.showLanePanel() && props.counters.selectedCounter()}>
      {(sc) => (
        <aside class="inspector">
          <div class="sidebar-head">
            <b>COUNTER</b>
            <span class="muted sm">{sc().scope === "node" ? "NODE" : `PROC ${sc().scope}`}</span>
            <button class="ghost sm" onClick={() => props.counters.setSelectedCounter(null)}>
              close
            </button>
          </div>
          <div class="insp-scroll">
            <div class="insp-title">{sc().label}</div>
            <div class="insp-sub">@ {formatTime(sc().ts)}</div>
            <table class="kv insp-kv">
              <tbody>
                <For each={sc().series}>
                  {(r) => (
                    <tr>
                      <td class="k">
                        <CounterSwatch name={r.name} />
                        {r.name}
                        {r.pid !== 0 ? ` · pid ${r.pid}` : ""}
                        {r.tid !== r.pid && r.tid !== 0 ? ` · tid ${r.tid}` : ""}
                      </td>
                      <td class="v">{formatCompact(r.value)}</td>
                    </tr>
                  )}
                </For>
              </tbody>
            </table>
          </div>
        </aside>
      )}
    </Show>
  );
}
