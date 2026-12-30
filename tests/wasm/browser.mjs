// SPDX-License-Identifier: MIT
// Runs C++ test programs in Chromium, on the private storage of a new profile:
// node browser.mjs <program.js> [doctest arguments].
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";
import { withSkips } from "./skips.mjs";

const TYPES = { ".js": "text/javascript", ".wasm": "application/wasm" };

const programPage = (program) => `<!doctype html><script>
const say = (line) => dftuLine(String(line));
var Module = {
  arguments: JSON.parse(decodeURIComponent(location.hash.slice(1))),
  print: say, printErr: say,
  onExit: (code) => dftuExit(code),
  onAbort: (why) => { say("abort: " + why); dftuExit(134); },
};
const fail = (why) => { say("error: " + why); dftuExit(1); };
onerror = fail;
onunhandledrejection = (event) => fail(event.reason);
</script><script src="/${program}" onerror="fail('no program')"></script>`;

/** How many test cases passed. doctest also exits with 0 when none ran. */
export const passedCount = (lines) =>
  Number(lines.join("\n").match(/test cases:\s*\d+ \|\s*(\d+) passed/)?.[1] ?? 0);

export class Browser {
  /** Serves the programs in `folder` and opens Chromium on a new profile. */
  static async open(folder) {
    const self = new Browser();
    /** JavaScript that runs first in each thread of the next programs. */
    self.prelude = "";
    self.server = createServer((request, response) => {
      const { pathname } = new URL(request.url, "http://localhost");
      const send = (status, type, body) => {
        response.writeHead(status, {
          "Content-Type": type,
          "Cross-Origin-Opener-Policy": "same-origin",
          "Cross-Origin-Embedder-Policy": "require-corp",
        });
        response.end(body);
      };
      if (pathname === "/") return send(200, "text/html", "");
      if (pathname.startsWith("/run/"))
        return send(200, "text/html", programPage(pathname.slice(5)));
      try {
        const type = TYPES[path.extname(pathname)] ?? "text/plain";
        const body = readFileSync(path.join(folder, pathname));
        send(200, type, type === TYPES[".js"] ? self.prelude + body : body);
      } catch {
        send(404, "text/plain", "");
      }
    });
    await new Promise((resolve) => self.server.listen(0, "127.0.0.1", resolve));
    self.url = `http://127.0.0.1:${self.server.address().port}`;
    const profile = mkdtempSync(path.join(tmpdir(), "dftu-chromium-"));
    const remove = () => rmSync(profile, { recursive: true, force: true, maxRetries: 5 });
    // After the exit handler of Playwright, which stops the browser.
    self.context = await chromium
      .launchPersistentContext(profile)
      .finally(() => process.once("exit", remove));
    return self;
  }

  /**
   * Starts `program` in a tab of its own. `ended` gives {code, lines} and
   * closes the tab. `said(line)` waits for a line of the output. `stop()` closes
   * the tab at once.
   */
  async run(program, args = [], onLine = () => {}) {
    const page = await this.context.newPage();
    const lines = [];
    const waits = new Map();
    let end;
    const exited = new Promise((resolve) => (end = resolve));
    await page.exposeFunction("dftuLine", (line) => {
      lines.push(line);
      onLine(line);
      waits.get(line)?.();
    });
    await page.exposeFunction("dftuExit", end);
    page.on("crash", () => end(139));
    page.on("close", () => end(1));
    const hash = encodeURIComponent(JSON.stringify(args));
    await page.goto(`${this.url}/run/${program}#${hash}`);
    const ended = exited.then(async (code) => {
      await page.close().catch(() => {});
      return { code, lines };
    });
    return {
      ended,
      stop: () => page.close(),
      said: (line) =>
        new Promise((resolve, reject) => {
          if (lines.includes(line)) return resolve();
          waits.set(line, resolve);
          ended.then(() => reject(new Error(`no "${line}" in:\n${lines.join("\n")}`)));
        }),
    };
  }

  /** The path of each file and folder in the storage of the website. */
  async list() {
    const page = await this.context.newPage();
    await page.goto(this.url);
    const names = await page.evaluate(async () => {
      const list = async (dir, at) => {
        const all = [];
        for await (const [name, child] of dir.entries()) {
          all.push(at + name);
          if (child.kind === "directory") all.push(...(await list(child, `${at}${name}/`)));
        }
        return all;
      };
      return list(await navigator.storage.getDirectory(), "");
    });
    await page.close();
    return names;
  }

  async close() {
    await this.context.close();
    this.server.close();
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const program = path.resolve(process.argv[2]);
  const browser = await Browser.open(path.dirname(program));
  const args = withSkips(process.argv.slice(3), program, "skipped.txt", "browser_skipped.txt");
  const run = await browser.run(path.basename(program), args, (line) => console.log(line));
  const { code, lines } = await run.ended;
  await browser.close();
  const passed = passedCount(lines);
  if (code === 0 && passed === 0) console.log("no test case ran");
  process.exit(passed === 0 ? code || 1 : code);
}
