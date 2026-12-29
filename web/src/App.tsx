// SPDX-License-Identifier: MIT
import { onCleanup, onMount, Show } from "solid-js";
import { ApiExplorer } from "./api/ApiExplorer";
import { ProvenanceView } from "./prov/ProvenanceView";
import { createViewer } from "./state/viewer";
import { AnalyzePanel } from "./ui/AnalyzePanel";
import { CounterPanel } from "./ui/CounterPanel";
import { FlameView } from "./ui/FlameView";
import { HelpDialog } from "./ui/HelpDialog";
import { HelpTips } from "./ui/HelpTips";
import { KpiStrip } from "./ui/KpiStrip";
import { LanePanel } from "./ui/LanePanel";
import { LoadScreen } from "./ui/LoadScreen";
import { Nav } from "./ui/Nav";
import { SelectionPanel } from "./ui/SelectionPanel";
import { SettingsDialog } from "./ui/SettingsDialog";
import { StatusBar } from "./ui/StatusBar";
import { TimelineView } from "./ui/TimelineView";
import { Toolbar } from "./ui/Toolbar";

export default function App() {
  const v = createViewer();
  let timeline!: HTMLCanvasElement;
  let minimap!: HTMLCanvasElement;
  let counters!: HTMLCanvasElement;
  let flame!: HTMLCanvasElement;

  onMount(() => {
    v.mount({ timeline, minimap, counters, flame });
    void v.boot();
  });
  onCleanup(v.dispose);

  return (
    <div class="app">
      <HelpTips tips={v.tips} />
      <Nav shell={v.shell} showView={v.showView} />
      <div class="main">
        <Show when={v.data.request.loading()}>
          <div class="loadbar" />
        </Show>
        <Toolbar
          shell={v.shell}
          query={v.query}
          search={v.search}
          legend={v.legend}
          lanes={v.lanes}
          display={v.display}
          data={v.data}
          flame={v.flame}
          analysis={v.analysis}
        />
        <KpiStrip kpis={v.kpis} tips={v.tips} />
        <HelpDialog shell={v.shell} />
        <SettingsDialog shell={v.shell} theme={v.theme} />
        <LoadScreen shell={v.shell} />
        <div class="workspace">
          <AnalyzePanel counters={v.counters} analysis={v.analysis} names={v.names} tips={v.tips} />
          <LanePanel lanes={v.lanes} />
          <CounterPanel counters={v.counters} lanes={v.lanes} />
          <SelectionPanel
            inspector={v.inspector}
            lanes={v.lanes}
            names={v.names}
            tips={v.tips}
            legend={v.legend}
            shell={v.shell}
          />
          <div class="views">
            <TimelineView
              shell={v.shell}
              data={v.data}
              display={v.display}
              counters={v.counters}
              legend={v.legend}
              query={v.query}
              inspector={v.inspector}
              names={v.names}
              timelineRef={(el) => (timeline = el)}
              minimapRef={(el) => (minimap = el)}
              countersRef={(el) => (counters = el)}
            />
            <FlameView
              shell={v.shell}
              theme={v.theme}
              flame={v.flame}
              flameRef={(el) => (flame = el)}
            />
            <Show when={v.shell.view() === "provenance"}>
              <div class="body">
                <ProvenanceView mode={v.theme.theme()} />
              </div>
            </Show>
            <Show when={v.shell.view() === "api"}>
              <div class="body api-body">
                <ApiExplorer />
              </div>
            </Show>
          </div>
        </div>
        <StatusBar
          shell={v.shell}
          data={v.data}
          analysis={v.analysis}
          busy={v.busy}
          cancelAll={v.cancelAll}
        />
      </div>
    </div>
  );
}
