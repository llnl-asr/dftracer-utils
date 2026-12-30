// SPDX-License-Identifier: MIT
import { createRoot, createMemo, flush } from "solid-js";
import { describe, expect, it, vi } from "vitest";
import type { TraceEvent } from "../data/types";
import { createNames } from "./names";
import type { Shell } from "./shell";

vi.mock("../data/api", () => ({
  fetchRowset: () => Promise.resolve({ names: { h1: "node01" } }),
}));

const seen = (pid: number) => [{ pid, args: { hhash: "h1" } }] as unknown as TraceEvent[];

describe("process labels", () => {
  it("name the host of a process that shows up after its host was resolved", async () => {
    const names = createRoot(() => createNames({ timeline: () => undefined } as unknown as Shell));
    const label = createRoot(() => createMemo(() => names.analyzeLabel("pid", "2")));

    names.noteHosts(seen(1));
    names.refreshHosts();
    await vi.waitFor(() => {
      flush();
      expect(names.analyzeLabel("pid", "1")).toBe("node01 / P1");
    });
    expect(label()).toBe("Process 2");

    names.noteHosts(seen(2));
    expect(label()).toBe("node01 / P2");
  });
});
