// SPDX-License-Identifier: MIT
import { createRoot, flush } from "solid-js";
import { describe, expect, it } from "vitest";
import { createLatest } from "./latest";

// A request that settles when the test says so, and rejects on abort as fetch does.
function pending() {
  let resolve!: (value: string) => void;
  let reject!: (err: Error) => void;
  const request = (signal: AbortSignal) =>
    new Promise<string>((ok, no) => {
      resolve = ok;
      reject = no;
      signal.addEventListener("abort", () =>
        no(Object.assign(new Error("aborted"), { name: "AbortError" })),
      );
    });
  return { request, resolve: (v: string) => resolve(v), reject: (e: Error) => reject(e) };
}

const make = () => createRoot(() => createLatest());

describe("createLatest", () => {
  it("delivers only the newest run and lets only it clear the loading state", async () => {
    const latest = make();
    const got: string[] = [];
    const failed: Error[] = [];
    const first = pending();
    const second = pending();
    const a = latest.run(
      first.request,
      (v) => got.push(v),
      (e) => failed.push(e),
    );
    const b = latest.run(second.request, (v) => got.push(v));
    await a;
    expect(latest.loading()).toBe(true);
    second.resolve("new");
    await b;
    expect(got).toEqual(["new"]);
    expect(failed).toEqual([]);
    expect(latest.loading()).toBe(false);
  });

  it("drops an answer that arrives after an abort", async () => {
    const latest = make();
    const got: string[] = [];
    let answer!: (v: string) => void;
    const run = latest.run(
      () => new Promise<string>((ok) => (answer = ok)),
      (v) => got.push(v),
    );
    latest.abort();
    answer("late");
    await run;
    expect(got).toEqual([]);
    expect(latest.loading()).toBe(false);
  });

  it("is silent on abort", async () => {
    const latest = make();
    const failed: Error[] = [];
    const run = latest.run(
      pending().request,
      () => {},
      (e) => failed.push(e),
    );
    latest.abort();
    await run;
    expect(failed).toEqual([]);
    expect(latest.loading()).toBe(false);
  });

  it("gives the caller a request error and an error from handling the answer", async () => {
    const latest = make();
    const failed: string[] = [];
    const fail = (e: Error) => failed.push(e.message);
    const request = pending();
    const run = latest.run(request.request, () => {}, fail);
    request.reject(new Error("500"));
    await run;
    await latest.run(
      () => Promise.resolve("ok"),
      () => {
        throw new Error("bad data");
      },
      fail,
    );
    expect(failed).toEqual(["500", "bad data"]);
    expect(latest.loading()).toBe(false);
  });

  it("keeps completed requests out of later aborts", async () => {
    const latest = make();
    const aborted: string[] = [];
    await latest.run(
      (signal) => {
        signal.addEventListener("abort", () => aborted.push("done"));
        return Promise.resolve("done");
      },
      () => {},
    );
    latest.abort();
    await latest.run(
      async () => "next",
      () => {},
    );
    expect(aborted).toEqual([]);
  });

  it("stop() clears the loading state at once", () => {
    const latest = make();
    void latest.run(pending().request, () => {});
    latest.stop();
    flush();
    expect(latest.loading()).toBe(false);
  });
});
