// SPDX-License-Identifier: MIT
import { Show } from "solid-js";
import { formatBytes, formatTime } from "../timeline/format";
import type { Tips } from "../state/tips";
import type { Kpis } from "../state/kpis";

export function KpiStrip(props: { tips: Tips; kpis: Kpis }) {
  return (
    <Show when={props.kpis.kpis()}>
      {(k) => (
        <div class="kpi-strip">
          <div class="kpi">
            <span {...props.tips.help("wall time")}>wall time</span>
            <b>{formatTime(k().wall)}</b>
          </div>
          <div class="kpi">
            <span {...props.tips.help("total i/o")}>total i/o</span>
            <b>{formatBytes(k().totalIO)}</b>
          </div>
          <div class="kpi">
            <span {...props.tips.help("i/o share")}>i/o share</span>
            <b class="hot">{k().ioShare.toFixed(1)}%</b>
          </div>
          <div class="kpi">
            <span {...props.tips.help("processes")}>processes</span>
            <b>{k().procs}</b>
          </div>
          <Show when={props.kpis.fileCounts()}>
            {(f) => (
              <>
                <div class="kpi">
                  <span {...props.tips.help("files")}>files</span>
                  <b>{f().total.toLocaleString()}</b>
                </div>
                <div class="kpi">
                  <span {...props.tips.help("i/o files")}>i/o files</span>
                  <b>{f().io.toLocaleString()}</b>
                </div>
              </>
            )}
          </Show>
        </div>
      )}
    </Show>
  );
}
