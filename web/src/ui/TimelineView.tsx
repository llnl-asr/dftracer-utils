// SPDX-License-Identifier: MIT
import { Show } from "solid-js";
import { SINGLE_FILE } from "../data/api";
import { type VizMetadata } from "../data/types";
import { CountersBar } from "./CountersBar";
import { LegendPanel } from "./LegendPanel";
import { GapsPanel } from "./GapsPanel";
import { HoverCard } from "./HoverCard";
import { CounterHoverCard } from "./CounterHoverCard";
import type { Shell } from "../state/shell";
import type { Query } from "../state/query";
import type { Display } from "../state/display";
import type { TimelineData } from "../state/timeline-data";
import type { Counters } from "../state/counters";
import type { Names } from "../state/names";
import type { Legend } from "../state/legend";
import type { Inspector } from "../state/inspector";

export function TimelineView(props: {
  shell: Shell;
  query: Query;
  display: Display;
  data: TimelineData;
  counters: Counters;
  names: Names;
  legend: Legend;
  inspector: Inspector;
  minimapRef: (el: HTMLCanvasElement) => void;
  countersRef: (el: HTMLCanvasElement) => void;
  timelineRef: (el: HTMLCanvasElement) => void;
}) {
  return (
    <div class="body" style={{ display: props.shell.view() === "timeline" ? "flex" : "none" }}>
      <div class="minimap-wrap">
        <canvas ref={props.minimapRef} />
      </div>
      <div class="counter-wrap">
        <canvas ref={props.countersRef} />
      </div>
      <CountersBar counters={props.counters} />
      <div class="canvas-wrap">
        <canvas ref={props.timelineRef} />

        <Show
          when={(() => {
            const m = props.data.meta() as (VizMetadata & { density_count?: number }) | null;
            return (
              !props.data.request.loading() && m && m.count === 0 && (m.density_count ?? 0) === 0
            );
          })()}
        >
          <div class="empty-state">No events {SINGLE_FILE ? "in this file" : "in this view"}</div>
        </Show>

        <LegendPanel legend={props.legend} query={props.query} />

        <GapsPanel data={props.data} display={props.display} shell={props.shell} />

        <HoverCard inspector={props.inspector} names={props.names} legend={props.legend} />
        <CounterHoverCard counters={props.counters} />
      </div>
    </div>
  );
}
