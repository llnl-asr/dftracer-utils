// SPDX-License-Identifier: MIT
import assert from "node:assert/strict";
import { test } from "node:test";
import type { FromWorker, ToWorker } from "../src/protocol.ts";
import { c, param } from "../src/expr.ts";
import { Runtime } from "../src/runtime.ts";
import { TraceViewer } from "../src/viewer.ts";

/** Keeps what the page sends. */
class FakeWorker {
  static last: FakeWorker;
  readonly messages: ToWorker[] = [];
  onmessage: ((event: { data: FromWorker }) => void) | undefined;
  constructor() {
    FakeWorker.last = this;
  }
  get sent(): string[] {
    return this.messages.map(({ type }) => type);
  }
  postMessage(message: ToWorker): void {
    this.messages.push(message);
  }
  terminate(): void {}
}
Object.assign(globalThis, { Worker: FakeWorker, crossOriginIsolated: true });

test("an abort stops the engine also when nothing reads the stream", async () => {
  const abort = new AbortController();
  const runtime = new Runtime();
  const parts = runtime.run(() => ({ kind: "stream", files: [], programs: [] }), abort.signal);
  const first = parts.next();
  const { last } = FakeWorker;
  last.onmessage!({ data: { type: "part", id: 1, bytes: new Uint8Array(1) } });
  await first;
  last.onmessage!({ data: { type: "part", id: 1, bytes: new Uint8Array(1) } });
  abort.abort();
  assert.equal(runtime["inboxes"].size, 0);
  assert.deepEqual(last.sent, ["start", "run", "more", "cancel"]);
  await assert.rejects(parts.next(), { name: "AbortError" });
  assert.deepEqual(last.sent, ["start", "run", "more", "cancel"]);
});

test("a value reaches the engine under any name", async () => {
  const runtime = new Runtime();
  const viewer = new TraceViewer(new URL("http://localhost/a.pfw"), { runtime });
  const answer = viewer
    .where(c("dur").gt(param("__proto__")))
    .bind({ ["__proto__"]: 3 })
    .collect();
  const run = FakeWorker.last.messages.find((message) => message.type === "run")!;
  assert.deepEqual(Object.entries(run.job.programs[0]!.params), [["__proto__", "3"]]);
  await runtime.shutdown();
  await assert.rejects(answer, { code: "STOPPED" });
});
