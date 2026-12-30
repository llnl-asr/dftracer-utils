// SPDX-License-Identifier: MIT
import { createRoot, flush } from "solid-js";
import { describe, expect, it } from "vitest";
import { createLanes } from "./lanes";
import { createShell } from "./shell";

const make = () => createRoot(() => createLanes(createShell()));

function add(lanes: ReturnType<typeof make>, col: string, mode: "nest" | "merge") {
  flush(() => lanes.setPendingCol(col));
  flush(() => lanes.commitPending(mode));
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
    flush(() => lanes.moveLaneItem(0, -1));
    flush(() => lanes.moveLaneItem(2, 1));
    expect(lanes.isDefaultLaneGroups()).toBe(true);
    flush(() => lanes.moveLaneItem(2, -1));
    expect(lanes.laneSpec()).toEqual(["host", "tid", "pid"]);
    expect(lanes.isDefaultLaneGroups()).toBe(false);
  });

  it("offers a removed level again and restores the default when none is left", () => {
    const lanes = make();
    flush(() => lanes.removeLaneItem(0));
    expect(lanes.freeLevels()).toEqual(["host"]);
    flush(() => lanes.addBuiltin("host"));
    expect(lanes.laneSpec()).toEqual(["pid", "tid", "host"]);
    flush(() => lanes.removeLaneItem(0));
    flush(() => lanes.removeLaneItem(0));
    flush(() => lanes.removeLaneItem(0));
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
    flush(() => lanes.removeColumn("a"));
    expect(lanes.flatColumns()).toEqual(["b"]);
    expect(lanes.hasColGroup()).toBe(true);
    flush(() => lanes.removeColumn("b"));
    expect(lanes.hasColGroup()).toBe(false);
    expect(lanes.isDefaultLaneGroups()).toBe(true);
  });

  it("ignores a blank pending column, and reset clears the grouping and the pick", () => {
    const lanes = make();
    add(lanes, "  ", "nest");
    expect(lanes.hasColGroup()).toBe(false);
    add(lanes, "a", "nest");
    flush(() => lanes.setPendingCol("b"));
    flush(() => lanes.resetLanes());
    expect(lanes.isDefaultLaneGroups()).toBe(true);
    expect(lanes.pendingCol()).toBe("");
  });
});
