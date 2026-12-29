// SPDX-License-Identifier: MIT
import { For, Show } from "solid-js";
import { LANE_LEVEL_LABEL } from "../state/lanes";
import type { Lanes } from "../state/lanes";

export function LanePanel(props: { lanes: Lanes }) {
  return (
    <Show when={props.lanes.showLanePanel()}>
      <aside class="inspector">
        <div class="sidebar-head">
          <b>LANE GROUPING</b>
          <button class="ghost sm" onClick={() => props.lanes.setShowLanePanel(false)}>
            x
          </button>
        </div>
        <div class="insp-scroll">
          <div class="lane-config">
            <div class="lane-sec-title">grouping order</div>
            <div class="lane-group-list">
              <For each={props.lanes.laneItems()}>
                {(item, i) => (
                  <div class="lane-group-row">
                    <span class="lane-group-name">
                      {i() + 1}.{" "}
                      {item.kind === "builtin"
                        ? LANE_LEVEL_LABEL[item.name]
                        : item.cols.join(" / ")}
                    </span>
                    <button
                      class="ghost sm"
                      disabled={i() === 0}
                      title="move up"
                      onClick={() => props.lanes.moveLaneItem(i(), -1)}
                    >
                      ^
                    </button>
                    <button
                      class="ghost sm"
                      disabled={i() === props.lanes.laneItems().length - 1}
                      title="move down"
                      onClick={() => props.lanes.moveLaneItem(i(), 1)}
                    >
                      v
                    </button>
                    <button
                      class="ghost sm"
                      disabled={props.lanes.laneItems().length === 1}
                      title="remove level"
                      onClick={() => props.lanes.removeLaneItem(i())}
                    >
                      x
                    </button>
                  </div>
                )}
              </For>
              <Show when={!props.lanes.isDefaultLaneGroups()}>
                <button class="ghost sm lane-group-reset" onClick={props.lanes.resetLanes}>
                  reset to host / process / thread
                </button>
              </Show>
            </div>
            <Show when={props.lanes.pendingCol()}>
              <div class="lane-pending">
                <span>
                  add <b>{props.lanes.pendingCol()}</b> as:
                </span>
                <button class="ghost sm" onClick={() => props.lanes.commitPending("nest")}>
                  new nested level
                </button>
                <button
                  class="ghost sm"
                  disabled={!props.lanes.hasColGroup()}
                  title={
                    props.lanes.hasColGroup()
                      ? "merge into the last column group (shares one lane)"
                      : "no column group to merge into yet"
                  }
                  onClick={() => props.lanes.commitPending("merge")}
                >
                  merge into last
                </button>
                <button class="ghost sm" onClick={() => props.lanes.setPendingCol("")}>
                  cancel
                </button>
              </div>
            </Show>
            <div class="lane-sec-title">candidates</div>
            <div class="lane-cands">
              <For each={props.lanes.freeLevels()}>
                {(lvl) => (
                  <button class="ghost sm lane-cand" onClick={() => props.lanes.addBuiltin(lvl)}>
                    + {LANE_LEVEL_LABEL[lvl]}
                  </button>
                )}
              </For>
              <For each={props.lanes.laneColumnOptions()}>
                {(c) => (
                  <button
                    class="ghost sm lane-cand"
                    classList={{ active: props.lanes.activeColumnSet().has(c) }}
                    title={
                      props.lanes.activeColumnSet().has(c)
                        ? "remove this column from grouping"
                        : "pick this column, then choose nest or merge"
                    }
                    onClick={() =>
                      props.lanes.activeColumnSet().has(c)
                        ? props.lanes.removeColumn(c)
                        : props.lanes.setPendingCol(c)
                    }
                  >
                    + {c}
                  </button>
                )}
              </For>
              <div class="lane-custom">
                <input
                  class="lane-group-col"
                  type="text"
                  placeholder="custom column name"
                  onChange={(e) => {
                    const v = e.currentTarget.value.trim();
                    if (v) props.lanes.setPendingCol(v);
                    e.currentTarget.value = "";
                  }}
                />
              </div>
            </div>
          </div>
        </div>
      </aside>
    </Show>
  );
}
