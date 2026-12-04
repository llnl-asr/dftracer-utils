// SPDX-License-Identifier: MIT
import { describe, expect, it } from "vitest";

import type { TraceEvent } from "../data/types";
import { timingBounds } from "./bounds";

const span = (ts: number, dur: number, args: Record<string, unknown>): TraceEvent =>
  ({ name: "app", cat: "dftracer", ph: "X", pid: 1, tid: 1, ts, dur, args }) as TraceEvent;

describe("timingBounds", () => {
  it("takes the spans of processes with an end record", () => {
    expect(
      timingBounds([span(100, 50, { num_events: 3 }), span(120, 80, { num_events: 1 })]),
    ).toEqual({
      validStart: 100,
      validEnd: 200,
      maxLife: 80,
    });
  });

  it("takes the open span of a process cut off before its end record", () => {
    expect(timingBounds([span(100, 50, { open: true })])).toEqual({
      validStart: 100,
      validEnd: 150,
      maxLife: 50,
    });
  });

  it("is null without app spans", () => {
    expect(timingBounds([{ ...span(100, 50, {}), cat: "POSIX" }])).toBeNull();
  });
});
