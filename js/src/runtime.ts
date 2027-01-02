// SPDX-License-Identifier: MIT
/// <reference lib="esnext.disposable" preserve="true" />
import { DftracerError, type ErrorCode } from "./error.ts";
import type { FileId, FromWorker, Job, ToWorker } from "./protocol.ts";

export interface RuntimeOptions {
  /** How many threads run queries. All that the browser offers when it is left out. */
  threads?: number;
  /** Bytes, or a text such as `"4GB"`. 2GB when it is left out, and 8GB at most. */
  memoryLimit?: number | string;
  /**
   * Keeps the indexes in the storage of the browser for the next visit, and
   * lets a big query use it as well. One tab at a time: a second one gets BUSY.
   */
  storage?: boolean;
  /** The most that big queries may keep in the storage. 2GB when it is left out. */
  storageLimit?: number | string;
  /** Any other `DFTRACER_UTILS_` setting. */
  env?: Readonly<Record<string, string>>;
  /** Gets each line that the engine logs. */
  onLog?: (line: string) => void;
}

const GB = 2 ** 30;
const UNITS: Record<string, number> = { "": 1, KB: 2 ** 10, MB: 2 ** 20, GB, TB: 2 ** 40 };

function bytesOf(name: string, size: number | string, most = Number.MAX_SAFE_INTEGER): number {
  const [, amount, unit] = /^(\d+(?:\.\d+)?)\s*([KMGT]?B)?$/i.exec(String(size).trim()) ?? [];
  const bytes = Math.floor(Number(amount) * UNITS[(unit ?? "").toUpperCase().replace(/^B$/, "")]!);
  if (!(bytes > 0 && bytes <= most))
    throw new RangeError(`${name} is a number of bytes or a text such as "4GB", not ${size}`);
  return bytes;
}

function envOf(options: RuntimeOptions): Record<string, string> {
  const { threads, storage = false } = options;
  if (threads !== undefined && !(Number.isInteger(threads) && threads > 0))
    throw new RangeError(`threads is a whole number over 0, not ${threads}`);
  const limit = bytesOf("memoryLimit", options.memoryLimit ?? 2 * GB, 8 * GB);
  const env: Record<string, string> = {
    DFTRACER_UTILS_MEM_HARD_LIMIT: String(limit),
    // The rest is for the index, which is in the memory too, and for the answers.
    DFTRACER_UTILS_MEM_BUDGET: String(Math.floor(limit / 2)),
  };
  if (threads) env.DFTRACER_UTILS_THREADS = String(threads);
  if (storage) {
    env.DFTRACER_UTILS_SPILL_DIR = "/data/spill";
    env.DFTRACER_UTILS_SPILL_LIMIT = String(
      bytesOf("storageLimit", options.storageLimit ?? 2 * GB),
    );
  }
  for (const [name, value] of Object.entries(options.env ?? {})) {
    if (!name.startsWith("DFTRACER_UTILS_"))
      throw new RangeError(`env takes DFTRACER_UTILS_ settings, not ${name}`);
    env[name] = value;
  }
  return env;
}

/** A module with one 64-bit memory, which only some browsers take. */
const MEMORY64 = Uint8Array.of(0, 97, 115, 109, 1, 0, 0, 0, 5, 3, 1, 4, 1);

function checkPage(): void {
  const why =
    typeof Worker === "undefined"
      ? "dftracer-utils runs in a web page; this is not one"
      : !globalThis.crossOriginIsolated
        ? "the server must send this page over HTTPS or from localhost, with the headers " +
          "Cross-Origin-Opener-Policy: same-origin and Cross-Origin-Embedder-Policy: require-corp"
        : !WebAssembly.validate(MEMORY64)
          ? "this browser has no 64-bit WebAssembly; use Chrome 133, Firefox 135 or Safari 27 or later"
          : "";
  if (why) throw new DftracerError("UNSUPPORTED", why);
}

type Answer = Extract<FromWorker, { id: number }>;
type Answers = AsyncGenerator<Uint8Array<ArrayBuffer>, string, undefined>;
type MakeJob = (id: (file: File | URL) => FileId) => Job;

/** What the worker said about one job and the page did not read yet. */
class Inbox {
  /** What the job reads. The worker drops a file that the page drops. */
  readonly files = new Set<File | URL>();
  /** Ends the job when it still runs. */
  close = () => {};
  private readonly answers: Answer[] = [];
  private wake: (() => void) | undefined;
  private stopped: { why: unknown } | undefined;

  push(answer: Answer): void {
    this.answers.push(answer);
    if (answer.type !== "part") this.files.clear();
    this.wake?.();
  }
  /** The reader fails with `why` at once. */
  stop(why: unknown): void {
    this.stopped ??= { why };
    this.answers.length = 0;
    this.files.clear();
    this.wake?.();
  }
  async next(): Promise<Answer> {
    for (;;) {
      if (this.stopped) throw this.stopped.why;
      const answer = this.answers.shift();
      if (answer) return answer;
      await new Promise<void>((resolve) => (this.wake = resolve));
    }
  }
}

/**
 * The engine in its own threads and memory. It starts at the first query, and
 * the settings are checked here. Viewers that name no runtime share one.
 */
export class Runtime {
  private readonly env: Record<string, string>;
  private readonly storage: boolean;
  private readonly onLog: RuntimeOptions["onLog"];
  private readonly inboxes = new Map<number, Inbox>();
  private readonly fileIds = new WeakMap<File, number>();
  private readonly dropped = new FinalizationRegistry<number>((id) => {
    if (this.worker && !this.end) this.send(this.worker, { type: "gone", id });
  });
  /** For a caller that leaves an answer in the middle and does not say so. */
  private readonly left = new FinalizationRegistry<Inbox>((inbox) => inbox.close());
  private worker: Worker | undefined;
  private end: DftracerError | undefined;
  private nextId = 1;

  constructor(options: RuntimeOptions = {}) {
    this.env = envOf(options);
    this.storage = options.storage ?? false;
    this.onLog = options.onLog;
  }

  /** Stops all queries, which then fail with STOPPED, and frees the memory. */
  async shutdown(): Promise<void> {
    this.close("STOPPED", "the runtime was shut down");
  }
  async [Symbol.asyncDispose](): Promise<void> {
    await this.shutdown();
  }

  /** @internal */
  get isOver(): boolean {
    return this.end !== undefined;
  }

  /**
   * @internal Runs a job. It gives the parts of the answer, then returns its
   * text. The job stops when the caller goes or `signal` says so.
   */
  run(make: MakeJob, signal?: AbortSignal): Answers {
    const inbox = new Inbox();
    const answers = this.answers(inbox, make, signal);
    this.left.register(answers, inbox);
    return answers;
  }

  private async *answers(inbox: Inbox, make: MakeJob, signal?: AbortSignal): Answers {
    signal?.throwIfAborted();
    const worker = this.started();
    const id = this.nextId++;
    let isOver = false;
    // At once, as the reader may not ask for a part again.
    const cancel = () => {
      if (!isOver && !this.end) this.send(worker, { type: "cancel", id });
      isOver = true;
    };
    const abort = () => {
      inbox.stop(signal?.reason);
      this.inboxes.delete(id);
      cancel();
    };
    inbox.close = () => {
      cancel();
      this.inboxes.delete(id);
      signal?.removeEventListener("abort", abort);
    };
    this.inboxes.set(id, inbox);
    signal?.addEventListener("abort", abort, { once: true });
    try {
      const job = make((file) => {
        inbox.files.add(file);
        return this.fileId(worker, file);
      });
      this.send(worker, { type: "run", id, job });
      for (;;) {
        const answer = await inbox.next();
        if (answer.type === "part") {
          this.send(worker, { type: "more", id });
          yield answer.bytes;
          continue;
        }
        isOver = true;
        if (answer.type === "failed") throw new DftracerError(answer.code, answer.message);
        return answer.text;
      }
    } finally {
      inbox.close();
    }
  }

  private send(worker: Worker, message: ToWorker): void {
    worker.postMessage(message);
  }

  private fileId(worker: Worker, file: File | URL): FileId {
    if (file instanceof URL) return file.href;
    let id = this.fileIds.get(file);
    if (id === undefined) {
      id = this.nextId++;
      this.fileIds.set(file, id);
      this.dropped.register(file, id);
      this.send(worker, { type: "file", id, file });
    }
    return id;
  }

  private started(): Worker {
    if (this.end) throw new DftracerError(this.end.code, this.end.message, { cause: this.end });
    if (this.worker) return this.worker;
    checkPage();
    // Bundlers look for exactly this form.
    const worker = new Worker(new URL("./worker.js", import.meta.url), { type: "module" });
    worker.onmessage = ({ data }: MessageEvent<FromWorker>) => {
      if (data.type === "log") this.onLog?.(data.line);
      else if (data.type === "dead") this.close(data.code, data.message);
      else {
        this.inboxes.get(data.id)?.push(data);
        if (data.type !== "part") this.inboxes.delete(data.id);
      }
    };
    worker.onerror = (event) =>
      this.close("STOPPED", `the engine crashed: ${event.message || "its worker did not load"}`);
    this.send(worker, {
      type: "start",
      env: this.env,
      storage: this.storage,
      logs: this.onLog !== undefined,
    });
    return (this.worker = worker);
  }

  private close(code: ErrorCode, message: string): void {
    if (this.end) return;
    this.end = new DftracerError(code, message);
    this.worker?.terminate();
    for (const inbox of this.inboxes.values()) inbox.stop(this.end);
    this.inboxes.clear();
  }
}

let shared: Runtime | undefined;

/** @internal The runtime of the viewers that name none. A new one after a crash. */
export function sharedRuntime(): Runtime {
  if (!shared || shared.isOver) shared = new Runtime();
  return shared;
}
