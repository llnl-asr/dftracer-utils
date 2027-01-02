// SPDX-License-Identifier: MIT
// A web page with the package in Chromium. DFTRACER_UTILS_JS_ENGINE is the
// folder of engine.js and engine.wasm when they are not in dist/.
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import { gzipSync } from "node:zlib";
import { chromium, type BrowserContext, type Page } from "playwright";
import type * as Dftu from "../../src/index.ts";

const DIST = new URL("../../dist/", import.meta.url).pathname;
const ENGINE = process.env.DFTRACER_UTILS_JS_ENGINE ?? DIST;
const TYPES: Record<string, string> = { ".js": "text/javascript", ".wasm": "application/wasm" };

declare global {
  /** The package, in the page. */
  var dftu: typeof Dftu;
  /** A file of `traces` as the user would pick it. */
  function pick(name: string, as?: string): Promise<File>;
  /** The code and the text of the error that `work` ends with. */
  function failure(work: () => Promise<unknown>): Promise<{ code: string; message: string }>;
}

type Serve = (response: ServerResponse, range: [number, number] | undefined) => void;

/** Node sends no length with the answer of a HEAD on its own. */
export function sendAll(response: ServerResponse, bytes: Buffer): void {
  response.setHeader("Content-Length", bytes.length);
  response.end(bytes);
}

export class Website {
  /** What the website serves under its name. */
  readonly traces = new Map<string, Buffer>();
  /** Takes the place of the normal answer for a name. */
  readonly odd = new Map<string, Serve>();
  /** The ranges that the page asked for. */
  readonly ranges: string[] = [];
  url = "";
  private readonly profile = mkdtempSync(path.join(tmpdir(), "dftu-js-"));
  private context!: BrowserContext;
  private readonly server = createServer((request, response) => {
    const { pathname } = new URL(request.url!, "http://localhost");
    const name = pathname.slice(1);
    const isPlain = name.startsWith("plain");
    if (!isPlain) {
      response.setHeader("Cross-Origin-Opener-Policy", "same-origin");
      response.setHeader("Cross-Origin-Embedder-Policy", "require-corp");
    }
    const asked = /bytes=(\d+)-(\d+)/.exec(request.headers.range ?? "");
    const range = asked ? ([Number(asked[1]), Number(asked[2])] as [number, number]) : undefined;
    const odd = this.odd.get(name);
    if (odd) return odd(response, range);
    const trace = this.traces.get(name);
    if (trace) {
      response.setHeader("ETag", '"1"');
      if (!range) return sendAll(response, trace);
      this.ranges.push(asked![0]);
      response.statusCode = 206;
      return response.end(trace.subarray(range[0], range[1] + 1));
    }
    if (isPlain || name === "") {
      response.setHeader("Content-Type", "text/html");
      return response.end("<!doctype html>");
    }
    try {
      const folder = name.startsWith("engine") ? ENGINE : DIST;
      response.setHeader("Content-Type", TYPES[path.extname(name)] ?? "text/plain");
      response.end(readFileSync(path.join(folder, name)));
    } catch {
      response.statusCode = 404;
      response.end();
    }
  });

  static async open(): Promise<Website> {
    const site = new Website();
    await new Promise<void>((resolve) => site.server.listen(0, "127.0.0.1", resolve));
    const address = site.server.address();
    if (address === null || typeof address === "string") throw new Error("no port");
    site.url = `http://127.0.0.1:${address.port}`;
    site.context = await chromium.launchPersistentContext(site.profile, {
      args: ["--js-flags=--expose-gc"],
    });
    return site;
  }

  async page(name = ""): Promise<Page> {
    const page = await this.context.newPage();
    page.on("console", (line) => console.log(`page: ${line.text()}`));
    await page.goto(`${this.url}/${name}`);
    await page.evaluate(async () => {
      globalThis.dftu = (await import("/index.js" as string)) as typeof Dftu;
      globalThis.pick = async (name, as = name) => {
        const answer = await fetch(`/${name}`);
        return new File([await answer.blob()], as, { lastModified: 1_700_000_000_000 });
      };
      globalThis.failure = async (work) => {
        try {
          return { code: "", message: JSON.stringify(await work()) };
        } catch (error) {
          const { name, message } = error as Error;
          return { code: error instanceof dftu.DftracerError ? error.code : name, message };
        }
      };
    });
    return page;
  }

  async close(): Promise<void> {
    await this.context.close();
    this.server.close();
    rmSync(this.profile, { recursive: true, force: true, maxRetries: 5 });
  }
}

export type Fields = Record<string, unknown>;

/** A gzip file of these lines. */
export const packed = (lines: Iterable<string>): Buffer => gzipSync([...lines, ""].join("\n"));

/** A trace of these events. */
export const trace = (events: Iterable<Fields>): Buffer =>
  packed(
    Array.from(events, (event, id) =>
      JSON.stringify({ id, cat: "POSIX", pid: 1, tid: 1, ph: 1, ...event }),
    ),
  );
