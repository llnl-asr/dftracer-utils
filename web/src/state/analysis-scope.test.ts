// SPDX-License-Identifier: MIT
import { createRoot, flush } from "solid-js";
import { afterEach, describe, expect, it } from "vitest";
import { FIELDS } from "../data/fields";
import { createScope, distPredicate } from "./analysis-scope";
import { createQuery } from "./query";

const dftracer = { ...FIELDS };
afterEach(() => Object.assign(FIELDS, dftracer));

function make() {
  return createRoot(() => {
    const query = createQuery({ onApplied: () => {} });
    const span = { total: 1000, run: 0 };
    return { query, scope: createScope(query, span) };
  });
}

describe("analysis scope", () => {
  it("covers the whole trace with the applied query alone", () => {
    const { query, scope } = make();
    expect(scope.scopeRange()).toEqual([0, 1000]);
    expect(scope.scopedDuql()).toBe("");
    expect(scope.scopeKey()).toBe("all");
    query.setDuqlText("dur > 1");
    flush();
    query.applyDuql();
    expect(scope.scopedDuql()).toBe("(dur > 1)");
  });

  it("joins the query with the selected lanes and names", () => {
    const { query, scope } = make();
    query.setDuqlText("dur > 1");
    flush();
    query.applyDuql();
    scope.setAnScope({
      t0: 10.5,
      t1: 20.5,
      lanes: [
        { pid: "1", tid: "2" },
        { pid: "3", tid: "" },
      ],
      names: ["read", "write"],
    });
    flush();
    expect(scope.scopeRange()).toEqual([10.5, 20.5]);
    expect(scope.scopedDuql()).toBe(
      '(dur > 1) and (((pid == 1 and tid == 2) or pid == 3)) and ((name == "read" or name == "write"))',
    );
    expect(scope.scopeKey()).toBe(
      '10-21|((pid == 1 and tid == 2) or pid == 3)|(name == "read" or name == "write")',
    );
  });

  it("leaves out a filter that the schema cannot express", () => {
    const { scope } = make();
    Object.assign(FIELDS, { pid: "", name: "" });
    scope.setAnScope({ t0: 0, t1: 1, lanes: [{ pid: "1", tid: "" }], names: ["read"] });
    flush();
    expect(scope.scopedDuql()).toBe("");
  });

  it("narrows to one row only on a tab whose key duql can name", () => {
    expect(distPredicate("name", "read")).toBe('name == "read"');
    expect(distPredicate("cat", "POSIX")).toBe('cat == "POSIX"');
    expect(distPredicate("pid", "7")).toBe("pid == 7");
    expect(distPredicate("file", "abc")).toBeNull();
  });
});
