// SPDX-License-Identifier: MIT
import { createRoot, flush } from "solid-js";
import { describe, expect, it } from "vitest";
import { ADD_ALL_CAP, createCounters, CROW_H } from "./counters";

const series = (names: string[]) => names.map((name) => ({ name, nodeLevel: false, sources: 1 }));

function make(names: string[]) {
  const counters = createRoot(() => createCounters());
  flush(() => counters.setCounterSeries(series(names)));
  return counters;
}

const shown = (c: ReturnType<typeof make>) => c.filteredCounterSeries().map((s) => s.name);

describe("counter filter", () => {
  const names = ["PAPI_L1_DCM", "PAPI_L2_TCM", "PAPI_TOT_INS", "mem.used", "memXused"];

  it("matches a substring without case, and all names when empty", () => {
    const c = make(names);
    expect(shown(c)).toEqual(names);
    flush(() => c.setCounterFilter(" tot "));
    expect(shown(c)).toEqual(["PAPI_TOT_INS"]);
  });

  it("takes a glob, where a dot is only a dot", () => {
    const c = make(names);
    flush(() => c.setCounterFilter("papi_l*_?cm"));
    expect(shown(c)).toEqual(["PAPI_L1_DCM", "PAPI_L2_TCM"]);
    flush(() => c.setCounterFilter("mem.u*"));
    expect(shown(c)).toEqual(["mem.used"]);
  });

  it("takes a /regex/, and reads a broken one as text", () => {
    const c = make([...names, "/(/"]);
    flush(() => c.setCounterFilter("/l[12]_/"));
    expect(shown(c)).toEqual(["PAPI_L1_DCM", "PAPI_L2_TCM"]);
    flush(() => c.setCounterFilter("/(/"));
    expect(shown(c)).toEqual(["/(/"]);
  });
});

describe("counter selection", () => {
  it("toggles one name", () => {
    const c = make(["a", "b"]);
    flush(() => c.toggleCounter("a"));
    flush(() => c.toggleCounter("b"));
    flush(() => c.toggleCounter("a"));
    expect(c.selectedCounters()).toEqual(["b"]);
    expect(c.selectedCounterSet().has("b")).toBe(true);
  });

  it("adds the matches up to the cap and removes only the matches", () => {
    const many = Array.from({ length: ADD_ALL_CAP + 5 }, (_, i) => `m${i}`);
    const c = make(["other", ...many]);
    flush(() => c.toggleCounter("other"));
    flush(() => c.setCounterFilter("m*"));
    flush(() => c.addAllFiltered());
    flush(() => c.addAllFiltered());
    expect(c.selectedCounters()).toHaveLength(ADD_ALL_CAP + 1);
    flush(() => c.removeAllFiltered());
    expect(c.selectedCounters()).toEqual(["other"]);
  });
});

describe("counter list window", () => {
  const names = Array.from({ length: 100 }, (_, i) => `c${i}`);

  it("renders the rows in view with a margin, from the scroll position", () => {
    const c = make(names);
    expect(c.counterWindow().start).toBe(0);
    expect(c.counterWindow().total).toBe(100);
    expect(c.counterWindow().rows).toHaveLength(20);
    flush(() => c.setCounterScrollTop(50 * CROW_H));
    expect(c.counterWindow().start).toBe(46);
    expect(c.counterWindow().rows[0].name).toBe("c46");
  });

  it("stops at the last match", () => {
    const c = make(names);
    flush(() => c.setCounterScrollTop(95 * CROW_H));
    expect(c.counterWindow().rows.map((s) => s.name)).toEqual(names.slice(91));
    flush(() => c.setCounterFilter("c99"));
    expect(c.counterWindow().rows).toEqual([]);
    expect(c.counterWindow().total).toBe(1);
  });
});
