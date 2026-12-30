// SPDX-License-Identifier: MIT
import { createRoot } from "solid-js";
import { describe, expect, it } from "vitest";
import { createLanes } from "./lanes";
import { createShell } from "./shell";

const make = () => createRoot(() => createLanes(createShell()));

function add(lanes: ReturnType<typeof make>, col: string, mode: "nest" | "merge") {
  lanes.setPendingCol(col);
  lanes.commitPending(mode);
}

describe("lane grouping", () => {
  it("starts as host, process, thread", () => {
    const lanes = make();
    expect(lanes.laneSpec()).toEqual(["host", "pid", "tid"]);
    expect(lanes.isDefaultLaneGroups()).toBe(true);
    expect(lanes.freeLevels()).toEqual([]);
  });

  it("moves a level and ignores a move past either end", () => {
    const lanes = make();
    lanes.moveLaneItem(0, -1);
    lanes.moveLaneItem(2, 1);
    expect(lanes.isDefaultLaneGroups()).toBe(true);
    lanes.moveLaneItem(2, -1);
    expect(lanes.laneSpec()).toEqual(["host", "tid", "pid"]);
    expect(lanes.isDefaultLaneGroups()).toBe(false);
  });

  it("offers a removed level again and restores the default when none is left", () => {
    const lanes = make();
    lanes.removeLaneItem(0);
    expect(lanes.freeLevels()).toEqual(["host"]);
    lanes.addBuiltin("host");
    expect(lanes.laneSpec()).toEqual(["pid", "tid", "host"]);
    lanes.removeLaneItem(0);
    lanes.removeLaneItem(0);
    lanes.removeLaneItem(0);
    expect(lanes.laneSpec()).toEqual(["host", "pid", "tid"]);
  });

  it("merges a column into the last column group, or nests it when there is none", () => {
    const lanes = make();
    add(lanes, "a", "merge");
    add(lanes, "b", "merge");
    add(lanes, "c", "nest");
    expect(lanes.laneSpec()).toEqual(["host", "pid", "tid", "col", "col"]);
    expect(lanes.flatColumns()).toEqual(["a", "b", "c"]);
    expect(lanes.colGroupSizes()).toEqual([2, 1]);
    expect(lanes.pendingCol()).toBe("");
  });

  it("drops a column group with its last column", () => {
    const lanes = make();
    add(lanes, "a", "nest");
    add(lanes, "b", "merge");
    lanes.removeColumn("a");
    expect(lanes.flatColumns()).toEqual(["b"]);
    expect(lanes.hasColGroup()).toBe(true);
    lanes.removeColumn("b");
    expect(lanes.hasColGroup()).toBe(false);
    expect(lanes.isDefaultLaneGroups()).toBe(true);
  });

  it("ignores a blank pending column, and reset clears the grouping and the pick", () => {
    const lanes = make();
    add(lanes, "  ", "nest");
    expect(lanes.hasColGroup()).toBe(false);
    add(lanes, "a", "nest");
    lanes.setPendingCol("b");
    lanes.resetLanes();
    expect(lanes.isDefaultLaneGroups()).toBe(true);
    expect(lanes.pendingCol()).toBe("");
  });
});
