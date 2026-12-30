// SPDX-License-Identifier: MIT
import { Show } from "solid-js";
import { DisplayMenu } from "./DisplayMenu";
import type { Shell } from "../state/shell";
import type { Query } from "../state/query";
import type { Search } from "../state/search";
import type { Legend } from "../state/legend";
import type { Lanes } from "../state/lanes";
import type { Display } from "../state/display";
import type { Flame } from "../state/flame";
import type { Analysis } from "../state/analysis";
import type { TimelineData } from "../state/timeline-data";

export function Toolbar(props: {
  shell: Shell;
  query: Query;
  search: Search;
  legend: Legend;
  lanes: Lanes;
  display: Display;
  flame: Flame;
  analysis: Analysis;
  data: TimelineData;
}) {
  return (
    <header class="toolbar">
      <form class="query" onSubmit={props.query.applyDuql}>
        <input
          type="text"
          placeholder='duql, e.g.  dur >= 1000 and cat == "POSIX"'
          value={props.query.duqlText()}
          onInput={(e) => props.query.setDuqlText(e.currentTarget.value)}
          spellcheck={false}
        />
        <button type="submit">Apply</button>
        <Show when={props.query.appliedDuql()}>
          <button type="button" class="ghost" onClick={props.query.clearDuql}>
            Clear
          </button>
        </Show>
      </form>
      <Show when={props.shell.view() === "timeline"}>
        <div class="search">
          <input
            ref={props.search.setInput}
            type="text"
            placeholder="find (Ctrl+F)"
            value={props.search.searchTerm()}
            onInput={(e) => props.search.doSearch(e.currentTarget.value)}
            onKeyDown={props.search.onSearchKey}
            spellcheck={false}
          />
          <Show when={props.search.searchTerm()}>
            <span class="match-count">
              {props.search.matchCount()
                ? props.search.matchPos()
                  ? `${props.search.matchPos()}/${props.search.matchCount()}`
                  : String(props.search.matchCount())
                : "0"}
            </span>
            <button
              type="button"
              class="ghost sm"
              title="previous (Shift+Enter)"
              onClick={() => props.search.navMatch(-1)}
            >
              {"<"}
            </button>
            <button
              type="button"
              class="ghost sm"
              title="next (Enter)"
              onClick={() => props.search.navMatch(1)}
            >
              {">"}
            </button>
          </Show>
        </div>
        <button
          type="button"
          class="ghost"
          classList={{ active: props.legend.showLegend() }}
          onClick={() => props.legend.setShowLegend(!props.legend.showLegend())}
        >
          Legend
        </button>
        <button
          type="button"
          class="ghost"
          classList={{ active: !props.lanes.isDefaultLaneGroups() }}
          title="Group timeline lanes (order and levels)"
          onClick={props.lanes.toggleLanePanel}
        >
          Lanes
        </button>
        <DisplayMenu display={props.display} data={props.data} shell={props.shell} />
        <span class="export-wrap">
          <button
            type="button"
            class="ghost"
            classList={{ active: props.display.showExport() }}
            title="Export the timeline as a PNG image"
            onClick={() => props.display.setShowExport(!props.display.showExport())}
          >
            Export &#9662;
          </button>
          <Show when={props.display.showExport()}>
            <div class="export-menu">
              <button type="button" class="ghost sm" onClick={() => props.display.doExport(true)}>
                whole range (PNG)
              </button>
              <button type="button" class="ghost sm" onClick={() => props.display.doExport(false)}>
                current view (PNG)
              </button>
            </div>
          </Show>
        </span>
      </Show>
      <Show when={props.shell.view() === "flamegraph"}>
        <button
          type="button"
          class="ghost"
          classList={{ active: props.flame.byProcess() }}
          title="Split the tree by process instead of merging all processes"
          onClick={props.flame.toggleByProcess}
        >
          Group by process
        </button>
      </Show>
      <button
        type="button"
        class="ghost"
        classList={{ active: props.analysis.sidebarOpen() }}
        onClick={props.analysis.toggleSidebar}
      >
        Analyze
      </button>
      <Show when={props.shell.view() !== "sandwich"}>
        <button
          type="button"
          class="ghost"
          onClick={() =>
            props.shell.view() === "flamegraph"
              ? props.flame.resetFocus()
              : props.shell.timeline()?.resetView()
          }
        >
          Reset
        </button>
      </Show>
      <button
        type="button"
        class="ghost"
        title="shortcuts (?)"
        onClick={() => props.shell.setShowHelp(true)}
      >
        ?
      </button>
    </header>
  );
}
