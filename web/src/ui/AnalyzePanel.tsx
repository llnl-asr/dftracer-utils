// SPDX-License-Identifier: MIT
import { For, Show } from "solid-js";
import { BOTTOM_TABS } from "../state/analysis";
import { formatTime } from "../timeline/format";
import { CounterStatsTab } from "./CounterStatsTab";
import { EventLogTab } from "./EventLogTab";
import { UntimedTab } from "./UntimedTab";
import { CallTreeTab } from "./CallTreeTab";
import { OperationTab } from "./OperationTab";
import { SummaryTab } from "./SummaryTab";
import { DistPanel } from "./DistPanel";
import type { Tips } from "../state/tips";
import type { Analysis } from "../state/analysis";
import type { Counters } from "../state/counters";
import type { Names } from "../state/names";

export function AnalyzePanel(props: {
  counters: Counters;
  tips: Tips;
  analysis: Analysis;
  names: Names;
}) {
  return (
    <Show when={props.analysis.sidebarOpen()}>
      <aside class="sidebar">
        <div class="sidebar-head">
          <b>
            Analysis ·{" "}
            <Show when={props.analysis.anScope()} fallback={<span>whole trace</span>}>
              {(s) => <span class="scope-tag">selection {formatTime(s().t1 - s().t0)}</span>}
            </Show>
          </b>
          <div class="head-actions">
            <Show when={props.analysis.anScope()}>
              <button class="ghost sm" onClick={props.analysis.clearSelection}>
                analyze whole trace
              </button>
            </Show>
            <button class="ghost sm" onClick={() => props.analysis.setSidebarOpen(false)}>
              x
            </button>
          </div>
        </div>
        <div class="tabs">
          <For each={BOTTOM_TABS}>
            {([id, label, group]) => (
              <button
                class="ghost sm"
                classList={{ active: props.analysis.bottomTab() === id }}
                onClick={() => props.analysis.selectBottomTab(id, group)}
              >
                {label}
              </button>
            )}
          </For>
        </div>
        <div class="analyze-body">
          <CounterStatsTab analysis={props.analysis} counters={props.counters} />
          <EventLogTab analysis={props.analysis} names={props.names} />

          <UntimedTab analysis={props.analysis} names={props.names} />

          <CallTreeTab analysis={props.analysis} />

          <OperationTab analysis={props.analysis} names={props.names} tips={props.tips} />

          <SummaryTab analysis={props.analysis} names={props.names} tips={props.tips} />
        </div>
        <DistPanel analysis={props.analysis} />
      </aside>
    </Show>
  );
}
