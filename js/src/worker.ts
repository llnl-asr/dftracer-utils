// SPDX-License-Identifier: MIT
// Owns the engine and the files. The page talks to it with messages.
import createEngine, { type Engine, type EngineCode } from "./engine.js";
import { DftracerError, type ErrorCode } from "./error.ts";
import { quoted } from "./expr.ts";
import type { FileId, FromWorker, Job, ToWorker } from "./protocol.ts";
import { isSameFile, keyOf, openSource, type Source } from "./source.ts";

const send = (message: FromWorker, transfer: Transferable[] = []) =>
  globalThis.postMessage(message, { transfer });

const messageOf = (error: unknown): string =>
  error instanceof Error ? error.message : String(error);
const codeOf = (error: unknown): ErrorCode =>
  error instanceof DftracerError ? error.code : "INTERNAL";

const die = (code: ErrorCode, error: unknown) =>
  send({ type: "dead", code, message: messageOf(error) });
addEventListener("error", (event) => die("STOPPED", `the engine crashed: ${event.message}`));
addEventListener("unhandledrejection", (event) =>
  die("STOPPED", `the engine crashed: ${messageOf(event.reason)}`),
);

const START = 0;
type Paths = Map<FileId, Promise<string>>;
const given = new Map<FileId, File>();
const filePaths: Paths = new Map();
interface Opened {
  path: string;
  /** The files of the page that are this one. None when it dropped them all. */
  files: Map<FileId, Source>;
  /** Another file has the same samples. */
  hasTwin?: boolean;
  /** The last file that waits to be compared with this one. */
  turn: Promise<unknown>;
  /** The jobs that read it, each with the last failed read that it can have met. */
  jobs: Map<number, { error: unknown } | undefined>;
}
const sources: Opened[] = [];
/** The sources by the path that the engine knows them by. */
const open = new Map<string, number>();
/** The jobs that the page still wants. */
const jobs = new Map<number, AbortController>();
let engine: Promise<Engine>;

const sourceOf = ({ files }: Opened): Source | undefined => files.values().next().value;

/** The engine calls each fault of a file IO. It is one only when a read failed. */
function reasonOf(
  id: number,
  code: EngineCode,
  text: string,
): { code: ErrorCode; message: string } {
  const message = text.replace(/\/files\/[0-9a-f]{32}\//g, "");
  if (code === "NO_SPACE") return { code: "IO", message };
  if (code !== "IO" || message === text) return { code, message };
  const failed = sources.find(({ path, jobs }) => jobs.get(id) && text.includes(path));
  return failed
    ? { code, message: `${message} (${messageOf(failed.jobs.get(id)!.error)})` }
    : { code: "BAD_FILE", message };
}

function forget(id: number): void {
  jobs.get(id)?.abort();
  jobs.delete(id);
  for (const opened of sources)
    if (opened.jobs.delete(id) && !opened.jobs.size) sourceOf(opened)?.stop?.();
}

/** The engine keeps the path and the index for the time that the file comes again. */
async function drop(id: FileId): Promise<void> {
  const path = filePaths.get(id);
  given.delete(id);
  filePaths.delete(id);
  sources[open.get((await path?.catch(() => "")) ?? "")!]?.files.delete(id);
}

async function start({ env, logs }: Extract<ToWorker, { type: "start" }>, storage: boolean) {
  const log = (line: string) => logs && send({ type: "log", line });
  let ready: () => void;
  let fail: (error: unknown) => void;
  const isReady = new Promise<void>((resolve, reject) => ((ready = resolve), (fail = reject)));
  const made = await createEngine({
    preRun: [(engine) => void Object.assign(engine.ENV, env)],
    print: log,
    printErr: log,
    onAbort: (why) => die("STOPPED", `the engine crashed: ${messageOf(why)}`),
    readFile: async (file, at, length) => {
      const { files, jobs } = sources[file]!;
      // A job can ask for more after the page gave it up.
      let error: unknown = new DftracerError("STOPPED", "no query reads this file");
      if (!jobs.size) throw error;
      const readers = [...jobs.keys()];
      for (const source of [...files.values()])
        try {
          return await source.read(at, length);
        } catch (why) {
          error = why;
        }
      for (const id of readers) if (jobs.has(id)) jobs.set(id, { error });
      throw error;
    },
    onPart: (id, bytes) => send({ type: "part", id, bytes }, [bytes.buffer]),
    onEnd: (id, code, text) => {
      if (id === START)
        return code ? fail(new DftracerError(reasonOf(id, code, text).code, text)) : ready();
      if (!code) send({ type: "done", id, text });
      else send({ type: "failed", id, ...reasonOf(id, code, text) });
      forget(id);
    },
  });
  made.ccall("dftu_wasm_start", null, ["number"], [storage ? 1 : 0]);
  await isReady;
  return made;
}

/** A URL can end in a name that no file can have. */
function fileNameOf(name: string): string {
  // eslint-disable-next-line no-control-regex
  const clean = name.replace(/[/\u0000]/g, "_");
  const isGood = !/^\.{0,2}$/.test(clean) && new TextEncoder().encode(clean).length <= 255;
  return isGood ? clean : "trace";
}

/** Whether the file is the one that was opened, and then adds it. */
async function join(opened: Opened, id: FileId, source: Source): Promise<boolean> {
  let isSame = !opened.files.size && !opened.hasTwin;
  for (const old of [...opened.files.values()]) {
    // One that cannot be read any more is not the same.
    isSame = await isSameFile(old, source).catch(() => false);
    if (isSame) break;
  }
  if (!isSame) opened.hasTwin = true;
  // A job can read a URL that the next one opens.
  else if (!opened.files.has(id)) opened.files.set(id, source);
  return isSame;
}

/**
 * The path of a file in the engine. One file that was picked twice has one. What
 * is behind a URL can change, so each job looks again and has `urlPaths`.
 */
function pathOf(id: FileId, urlPaths: Paths, signal: AbortSignal): Promise<string> {
  const paths = typeof id === "string" ? urlPaths : filePaths;
  const known = paths.get(id);
  if (known) return known;
  const path = (async () => {
    const source = await openSource(typeof id === "string" ? id : given.get(id)!, signal);
    const name = fileNameOf(source.name);
    const pathOfKey = (key: string) => `/files/${key}/${name}`;
    let path = pathOfKey(await keyOf(source));
    const twin = sources[open.get(path)!];
    if (twin) {
      const isSame = twin.turn.then(() => join(twin, id, source));
      twin.turn = isSame;
      if (await isSame) return path;
      path = pathOfKey(await keyOf(source, true));
      const same = sources[open.get(path)!];
      if (same) {
        same.files.set(id, source);
        return path;
      }
    }
    const files = new Map([[id, source]]);
    const at = sources.push({ path, files, turn: Promise.resolve(), jobs: new Map() }) - 1;
    open.set(path, at);
    (await engine).ccall(
      "dftu_wasm_add_file",
      null,
      ["string", "number", "number", "number"],
      [path, at, source.size, source.modified],
    );
    return path;
  })();
  paths.set(id, path);
  // A file that failed can work the next time.
  path.catch(() => paths.delete(id));
  return path;
}

async function run(id: number, job: Job): Promise<void> {
  const urlPaths: Paths = new Map();
  const { signal } = jobs.get(id)!;
  const files = await Promise.all(job.files.map((file) => pathOf(file, urlPaths, signal)));
  // The page can drop a file of a job that it gave up.
  if (!jobs.has(id)) return;
  const read = new Set(files);
  const programs = await Promise.all(
    job.programs.map(async ({ text, params, files }) => {
      const bound = Object.entries(files).map(async ([name, file]) => {
        const path = await pathOf(file, urlPaths, signal);
        read.add(path);
        return [name, quoted(path)] as const;
      });
      return { text, params: { ...params, ...Object.fromEntries(await Promise.all(bound)) } };
    }),
  );
  const ready = await engine;
  if (!jobs.has(id)) return;
  for (const path of read) sources[open.get(path)!]!.jobs.set(id, undefined);
  // The engine frees the text.
  const request = ready.stringToNewUTF8(JSON.stringify({ ...job, files, programs }));
  ready.ccall("dftu_wasm_run", null, ["number", "pointer"], [id, request]);
}

addEventListener("message", ({ data }: MessageEvent<ToWorker>) => {
  switch (data.type) {
    case "start":
      engine = start(data, data.storage);
      engine.catch((error) => die(codeOf(error), error));
      break;
    case "file":
      given.set(data.id, data.file);
      break;
    case "gone":
      void drop(data.id);
      break;
    case "run":
      jobs.set(data.id, new AbortController());
      run(data.id, data.job).catch((error) => {
        forget(data.id);
        send({ type: "failed", id: data.id, code: codeOf(error), message: messageOf(error) });
      });
      break;
    case "more":
    case "cancel":
      if (!jobs.has(data.id)) break;
      if (data.type === "cancel") forget(data.id);
      // A failed start was told already.
      engine.then(
        (ready) => ready.ccall(`dftu_wasm_${data.type}`, null, ["number"], [data.id]),
        () => {},
      );
  }
});
