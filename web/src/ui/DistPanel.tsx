// SPDX-License-Identifier: MIT
import { Show } from "solid-js";
import { formatTime } from "../timeline/format";
import { HistogramBars } from "./HistogramBars";
import type { Analysis } from "../state/analysis";

export function DistPanel(props: { analysis: Analysis }) {
  return (
    <Show when={props.analysis.distKey()}>
      <div class="dist-panel">
        <div class="dist-head">
          <span>Duration distribution: {props.analysis.distKey()}</span>
          <button class="ghost sm" onClick={() => props.analysis.closeDist()}>
            x
          </button>
        </div>
        <Show when={props.analysis.distRequest.loading()}>
          <div class="muted">computing...</div>
        </Show>
        <Show when={props.analysis.distHist()}>
          {(h) => (
            <>
              <div class="dist-stats">
                <div class="tile">
                  <span>count</span>
                  <b>{h().count.toLocaleString()}</b>
                </div>
                <div class="tile">
                  <span>p50</span>
                  <b>{formatTime(h().p50 ?? 0)}</b>
                </div>
                <div class="tile">
                  <span>p95</span>
                  <b>{formatTime(h().p95 ?? 0)}</b>
                </div>
                <div class="tile">
                  <span>p99</span>
                  <b>{formatTime(h().p99 ?? 0)}</b>
                </div>
                <div class="tile">
                  <span>max</span>
                  <b>{formatTime(h().max ?? 0)}</b>
                </div>
              </div>
              <HistogramBars histogram={h()} />
              <div class="dist-axis">
                <span>{formatTime(h().min ?? 0)}</span>
                <span class="muted">duration (log scale)</span>
                <span>{formatTime(h().max ?? 0)}</span>
              </div>
            </>
          )}
        </Show>
      </div>
    </Show>
  );
}
