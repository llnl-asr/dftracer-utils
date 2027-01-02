// SPDX-License-Identifier: MIT
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, rmSync, utimesSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, test } from "node:test";
import { gzipSync } from "node:zlib";
import type { Page, Worker } from "playwright";
import type { TraceViewer } from "../../src/index.ts";
import { packed, sendAll, trace, Website, type Fields } from "./page.ts";

const COUNT = 200_000;
const NAMES = ["open", "read", "write", "close"];
const event = (i: number): Fields => ({
  name: NAMES[i % 4],
  ts: 1000 + i * 10,
  dur: i % 100,
  args: { size: i % 4096, path: `/data/${i % 7}` },
});
const sumOf = (k: number, field: (i: number) => number) => {
  let sum = 0;
  for (let i = k; i < COUNT; i += 4) sum += field(i);
  return sum;
};

const HALF = Array.from({ length: COUNT / 2 }, (_, i) => event(i));
/** Two of these differ only in the middle, where nobody looks at first. */
const middle = (dur: number) => {
  const line = `{"id":1,"name":"read","cat":"b","pid":1,"tid":1,"ts":1,"dur":${dur},"ph":1}\n`;
  return Buffer.concat([trace(HALF), gzipSync(line, { level: 0 }), trace(HALF)]);
};

let site: Website;
let page: Page;

before(async () => {
  site = await Website.open();
  const { traces } = site;
  traces.set("big.pfw.gz", trace(Array.from({ length: COUNT }, (_, i) => event(i))));
  traces.set("small.pfw.gz", trace([event(0), event(1), event(2)]));
  traces.set("other.pfw.gz", trace([{ ...event(3), pid: 2, rank: 5 }]));
  traces.set(
    "exact.pfw.gz",
    packed(['{"id":1,"name":"a","cat":"b","pid":1,"tid":1,"ts":9007199254740993,"dur":1,"ph":1}']),
  );
  traces.set("middle-a", middle(3));
  traces.set("middle-b", middle(5));
  assert.equal(traces.get("middle-a")!.length, traces.get("middle-b")!.length);
  traces.set("not-gzip.pfw.gz", Buffer.from("this is no gzip file"));
  page = await site.page();
});
after(() => site.close());

test("a picked file gives the answer of a query", async () => {
  const answer = await page.evaluate(async () => {
    const { c, fn, TraceViewer } = dftu;
    const df = await new TraceViewer(await pick("big.pfw.gz"))
      .where(c("name").ne("close"))
      .group("name", { n: fn.count(), total: c("dur").sum() })
      .sort("name")
      .collect();
    return { rows: df.rows(), total: [...df.column("total")], names: df.column("name") };
  });
  const totals = [0, 1, 2].map((k) => sumOf(k, (i) => i % 100));
  assert.deepEqual(answer, {
    rows: NAMES.slice(0, 3).map((name, k) => ({ name, n: COUNT / 4, total: totals[k] })),
    total: totals,
    names: NAMES.slice(0, 3),
  });
});

test("a stream gives every row, and a stop frees the engine for the next query", async () => {
  const answer = await page.evaluate(async () => {
    const { Runtime, TraceViewer } = dftu;
    // One thread: a query that did not stop would hold up the next one.
    const runtime = new Runtime({ threads: 1 });
    const viewer = new TraceViewer(await pick("big.pfw.gz"), { runtime });
    let rows = 0;
    let sum = 0;
    let parts = 0;
    for await (const part of viewer.select("dur").stream()) {
      rows += part.numRows;
      for (const dur of part.column("dur")) sum += dur;
      parts++;
    }
    for (let i = 0; i < 5; i++) for await (const part of viewer.stream()) if (part.numRows) break;
    const controller = new AbortController();
    const aborted = await failure(async () => {
      for await (const part of viewer.stream({ signal: controller.signal }))
        if (part.numRows) controller.abort();
    });
    const early = await failure(() => viewer.collect({ signal: AbortSignal.abort() }));
    const after = await viewer.duql("agg {n = count()}").collect();
    await runtime.shutdown();
    return { rows, sum, parts, aborted: aborted.code, early: early.code, after: after.rows() };
  });
  const { parts, ...rest } = answer;
  assert.ok(parts > 1, `${parts} parts`);
  assert.deepEqual(rest, {
    rows: COUNT,
    sum: [0, 1, 2, 3].reduce((sum, k) => sum + sumOf(k, (i) => i % 100), 0),
    aborted: "AbortError",
    early: "AbortError",
    after: [{ n: COUNT }],
  });
});

test("a shutdown ends what runs, and the runtime then refuses work", async () => {
  const codes = await page.evaluate(async () => {
    const { Runtime, TraceViewer } = dftu;
    const runtime = new Runtime();
    const viewer = new TraceViewer(await pick("big.pfw.gz"), { runtime });
    await viewer.take(1).collect();
    const running = failure(() => viewer.sort("-dur").collect());
    await runtime.shutdown();
    return [(await running).code, (await failure(() => viewer.collect())).code];
  });
  assert.deepEqual(codes, ["STOPPED", "STOPPED"]);
});

test("plans and columns", async () => {
  const answer = await page.evaluate(async () => {
    const { c, fn, TraceViewer } = dftu;
    const viewer = new TraceViewer(await pick("small.pfw.gz"));
    const query = viewer.where(c("dur").gt(0)).group("name", { n: fn.count() });
    return {
      plan: await query.explain(),
      ran: await query.explain({ analyze: true }),
      bare: await viewer.explain(),
      bareRan: await viewer.explain({ analyze: true }),
      columns: await viewer.columnInfo(),
    };
  });
  assert.match(answer.plan, /group/);
  assert.doesNotMatch(answer.plan, /^run:/m);
  assert.match(answer.ran, /^run:\n.*rows/ms);
  assert.match(answer.bareRan, /rows/);
  assert.equal(typeof answer.bare, "string");
  assert.equal(answer.columns.dur, "int64");
  assert.equal(answer.columns.size, "int64");
});

test("a flame graph, the keys of the events and the time unit", async () => {
  const call = (name: string, ts: number, dur: number, tid: number) =>
    `{"name":"${name}","cat":"c","pid":1,"tid":${tid},"ts":${ts},"dur":${dur},"ph":"X","args":{"size":4,"job [id]":"job${tid}"}}\n`;
  const unit =
    '{"name":"CM","ph":"M","pid":1,"tid":1,"args":{"name":"time_metric","value":"SEC"}}\n';
  const calls = call("main", 0, 100, 1) + call("read", 10, 30, 1) + call("read", 50, 20, 2);
  site.traces.set("calls", gzipSync(unit + calls));
  const answer = await page.evaluate(async () => {
    const viewer = new dftu.TraceViewer(await pick("calls", "calls.pfw.gz"));
    const nodes = async (options = {}) =>
      (await viewer.flamegraph(options))
        .rows()
        .map(({ name, level, total, self, count }) => [name, level, total, self, count].join(" "))
        .sort();
    return {
      all: await nodes(),
      reads: (await viewer.where('name == "read"').flamegraph()).numRows,
      byThread: await nodes({ group: "tid" }),
      byJob: await nodes({ group: "args.`job [id]`" }),
      roots: (await viewer.flamegraph()).rows().filter(({ parent }) => parent === -1).length,
      wrong: (await failure(() => viewer.take(1).flamegraph())).code,
      args: (await viewer.schemaTree()).args!,
      unit: await viewer.timeUnit(),
      usual: await new dftu.TraceViewer(await pick("small.pfw.gz")).timeUnit(),
    };
  });
  assert.deepEqual(answer, {
    all: ["all 0 120 0 2", "main 1 100 70 1", "read 1 20 20 1", "read 2 30 30 1"],
    reads: 2,
    byThread: [
      "1 1 100 0 1",
      "2 1 20 0 1",
      "all 0 120 0 2",
      "main 2 100 70 1",
      "read 2 20 20 1",
      "read 3 30 30 1",
    ],
    byJob: [
      "all 0 120 0 2",
      "job1 1 100 0 1",
      "job2 1 20 0 1",
      "main 2 100 70 1",
      "read 2 20 20 1",
      "read 3 30 30 1",
    ],
    roots: 1,
    wrong: "BAD_QUERY",
    args: {
      children: { size: { type: "int", count: 3 }, "job [id]": { type: "string", count: 3 } },
    },
    unit: "s",
    usual: "us",
  });
});

test("text and steps make one query, and a file can be a side of a lookup", async () => {
  const answer = await page.evaluate(async () => {
    const { c, source, TraceViewer } = dftu;
    const [small, other] = [await pick("small.pfw.gz"), await pick("other.pfw.gz")];
    const viewer = new TraceViewer(small);
    return {
      mixed: (
        await viewer
          .duql("where dur >= $low", { low: 1 })
          .select("name", "dur")
          .sort("-dur")
          .collect()
      ).rows(),
      both: (await new TraceViewer([small, other]).select("name").sort("name").collect()).column(
        "name",
      ),
      union: (await viewer.select("name").union(source(other).select("name")).collect()).numRows,
      lookup: (
        await viewer
          .where(c("name").eq("open"))
          .lookup(source(small).select("tid", "name"), "tid", { into: "peer" })
          .select("name", "peer.name")
          .collect()
      ).numRows,
    };
  });
  assert.deepEqual(answer.mixed, [
    { name: "write", dur: 2 },
    { name: "read", dur: 1 },
  ]);
  assert.deepEqual(answer.both, ["close", "open", "read", "write"]);
  assert.equal(answer.union, 4);
  assert.equal(answer.lookup, 1);
});

test("two files with one name stay two files", async () => {
  const rows = await page.evaluate(async () => {
    const files = [
      await pick("small.pfw.gz", "a.pfw.gz"),
      await pick("other.pfw.gz", "a.pfw.gz"),
      await pick("small.pfw.gz", "a.pfw.gz"),
    ];
    const count = async (...of: File[]) =>
      (await new dftu.TraceViewer(of).duql<{ n: number }>("agg {n = count()}").collect()).rows();
    return [await count(files[0]!, files[1]!), await count(files[1]!)];
  });
  assert.deepEqual(rows, [[{ n: 4 }], [{ n: 1 }]]);
});

test("a file can have any name and any time", async () => {
  const rows = await page.evaluate(async () => {
    const small = await pick("small.pfw.gz");
    const names = ["", ".", "..", "a/b", "a\0b", "\u00e9".repeat(200)];
    const files = names.map((name, i) => new File([small], name, { lastModified: i - 3 }));
    return (await new dftu.TraceViewer(files).agg({ n: dftu.fn.count() }).collect()).rows();
  });
  assert.deepEqual(rows, [{ n: 18 }]);
});

test("two files that differ only in the middle stay two files", async () => {
  const sums = await page.evaluate(async () => {
    const files = [await pick("middle-a", "m.pfw.gz"), await pick("middle-b", "m.pfw.gz")];
    const sum = async (...of: File[]) =>
      (await new dftu.TraceViewer(of).agg({ s: dftu.c("dur").sum() }).collect()).rows()[0]!.s!;
    return [await sum(...files), await sum(files[0]!), await sum(files[1]!)];
  });
  const rest = 2 * HALF.reduce((all, { dur }) => all + (dur as number), 0);
  assert.deepEqual(sums, [2 * rest + 8, rest + 3, rest + 5]);
});

test("a whole number that a number cannot hold is not rounded", async () => {
  const answer = await page.evaluate(async () => {
    const df = await new dftu.TraceViewer(await pick("exact.pfw.gz")).select("ts").collect();
    return {
      exact: String(df.column("ts", { bigint: true })[0]),
      plain: await failure(async () => df.column("ts")),
    };
  });
  assert.equal(answer.exact, "9007199254740993");
  assert.equal(answer.plain.code, "RangeError");
});

test("errors say what is wrong", async () => {
  const codes = await page.evaluate(async () => {
    const { TraceViewer } = dftu;
    const small = new TraceViewer(await pick("small.pfw.gz"));
    const name = "broken: No space left on device.pfw.gz";
    const broken = new TraceViewer(await pick("not-gzip.pfw.gz", name));
    return [
      await failure(() => small.duql("where (").collect()),
      await failure(() => small.duql("nothing_has_this(dur)").collect()),
      await failure(() => small.duql("where dur > $low").collect()),
      await failure(() => broken.collect()),
    ];
  });
  assert.deepEqual(
    codes.map(({ code }) => code),
    ["BAD_QUERY", "BAD_QUERY", "BAD_QUERY", "BAD_FILE"],
    JSON.stringify(codes),
  );
});

test("a query over the memory limit fails, and the engine lives on", async () => {
  const answer = await page.evaluate(async () => {
    const { Runtime, TraceViewer } = dftu;
    const runtime = new Runtime({ memoryLimit: "64MB", threads: 2 });
    const viewer = new TraceViewer(await pick("big.pfw.gz"), { runtime });
    const big = await failure(() =>
      viewer.duql("derive a = name + cat, b = ts * 2, c = args.path + name | sort -dur").collect(),
    );
    const after = await viewer.duql("agg {n = count()}").collect();
    await runtime.shutdown();
    return { big, after: after.rows() };
  });
  assert.equal(answer.big.code, "OUT_OF_MEMORY", answer.big.message.slice(0, 200));
  assert.deepEqual(answer.after, [{ n: COUNT }]);
});

test("an index is built one time and the next visit finds it", async () => {
  const visit = async (force: boolean) => {
    const tab = await site.page();
    const answer = await tab.evaluate(async (force) => {
      const { Indexer, Runtime, TraceViewer } = dftu;
      const runtime = new Runtime({ storage: true });
      const file = await pick("big.pfw.gz");
      const indexer = new Indexer(file, { runtime });
      const before = await indexer.status();
      const built = await indexer.build({ force });
      const df = await new TraceViewer(file, { runtime }).duql("agg {n = count()}").collect();
      // Only one may have the storage.
      const second = new Runtime({ storage: true });
      const busy = await failure(() => new Indexer(file, { runtime: second }).status());
      await runtime.shutdown();
      return { before, built, rows: df.rows(), busy: busy.code };
    }, force);
    await tab.close();
    return answer;
  };
  const ready = { total: 1, ready: 1 };
  const same = { built: ready, rows: [{ n: COUNT }], busy: "BUSY" };
  assert.deepEqual(await visit(false), { before: { total: 1, ready: 0 }, ...same });
  assert.deepEqual(await visit(false), { before: ready, ...same });
  assert.deepEqual(await visit(true), { before: ready, ...same });
});

test("a storage with no room is no fault of the trace", async () => {
  const tab = await site.page();
  const tools = await tab.context().newCDPSession(tab);
  const origin = new URL(tab.url()).origin;
  await tools.send("Storage.overrideQuotaForOrigin", { origin, quotaSize: 20_000 });
  const why = await tab.evaluate(async () => {
    const runtime = new dftu.Runtime({ storage: true });
    const big = await pick("big.pfw.gz");
    const why = await failure(() => new dftu.Indexer(big, { runtime }).build({ force: true }));
    await runtime.shutdown();
    return why;
  });
  // An index asks for more room only past its first megabyte.
  const text = (size: number) => randomBytes(size).toString("hex");
  const wide = Array.from({ length: 60_000 }, (_, i) => ({
    ...event(i),
    name: text(12),
    args: { path: text(40) },
  }));
  site.traces.set("wide.pfw.gz", trace(wide));
  await tools.send("Storage.overrideQuotaForOrigin", { origin });
  const runtime = await tab.evaluateHandle(async () => {
    const runtime = new dftu.Runtime({ storage: true });
    await new dftu.Indexer(await pick("small.pfw.gz"), { runtime }).build();
    return runtime;
  });
  await tools.send("Storage.overrideQuotaForOrigin", { origin, quotaSize: 20_000 });
  const late = await runtime.evaluate(async (runtime) => {
    const wide = await pick("wide.pfw.gz");
    return failure(() => new dftu.Indexer(wide, { runtime }).build());
  });
  await tools.send("Storage.overrideQuotaForOrigin", { origin });
  await tab.close();
  assert.equal(why.code, "IO", why.message);
  assert.equal(late.code, "IO", late.message);
  assert.match(late.message, /failed to index wide.*No space left on device/);
});

test("a URL is read in parts", async () => {
  const count = (name: string) =>
    page.evaluate(
      async (name) =>
        failure(async () =>
          (
            await new dftu.TraceViewer(new URL(`/${name}`, location.href))
              .duql("agg {n = count()}")
              .collect()
          ).rows(),
        ),
      name,
    );
  assert.deepEqual(JSON.parse((await count("big.pfw.gz")).message), [{ n: COUNT }]);
  assert.ok(site.ranges.length > 0);
  const bytes = site.traces.get("small.pfw.gz")!;
  let version = 0;
  site.odd.set("whole", (response) => {
    response.setHeader("ETag", '"1"');
    sendAll(response, bytes);
  });
  site.odd.set("changing", (response, range) => {
    response.setHeader("ETag", `"${version++}"`);
    if (range) response.statusCode = 206;
    sendAll(response, range ? bytes.subarray(range[0], range[1] + 1) : bytes);
  });
  site.odd.set("bare", (response) => sendAll(response, bytes));
  site.odd.set("broken", (response, range) => {
    response.setHeader("ETag", '"1"');
    if (!range) return sendAll(response, bytes);
    response.writeHead(206, { "Content-Length": range[1] + 1 - range[0] });
    response.write(bytes.subarray(0, 10), () => response.destroy());
  });
  site.odd.set("shifted", (response, range) => {
    response.setHeader("ETag", '"1"');
    if (range) {
      response.statusCode = 206;
      response.setHeader("Content-Range", `bytes 5-${range[1] + 5}/${bytes.length + 5}`);
    }
    sendAll(response, bytes);
  });
  for (const [name, why] of [
    ["whole", /range requests/],
    ["shifted", /and not bytes 0-/],
    ["bare", /no Last-Modified or ETag/],
    ["broken", /broke off/],
    ["changing", /the file changed/],
    ["missing", /404/],
  ] as const) {
    const { code, message } = await count(name);
    assert.equal(code, "IO", `${name}: ${message}`);
    assert.match(message, why);
  }
});

test("one URL gives the new answer after the file changed", async () => {
  const count = (file: string) =>
    page.evaluate(async (file) => {
      // The same object both times.
      const url = ((globalThis as { url?: URL }).url ??= new URL("/live.pfw.gz", location.href));
      url.search = file;
      // Puts the file into the cache of the browser.
      await (await fetch(url)).arrayBuffer();
      const viewer = new dftu.TraceViewer(url);
      return (await viewer.duql("agg {n = count()}").collect()).rows()[0]!.n;
    }, file);
  const serve = (trace: string, version: string) =>
    site.odd.set("live.pfw.gz", (response, range) => {
      const bytes = site.traces.get(trace)!;
      response.setHeader("ETag", version);
      response.setHeader("Cache-Control", "max-age=3600");
      if (range) response.statusCode = 206;
      sendAll(response, range ? bytes.subarray(range[0], range[1] + 1) : bytes);
    });
  serve("big.pfw.gz", '"1"');
  assert.equal(await count(""), COUNT);
  serve("small.pfw.gz", '"2"');
  assert.ok(Number(await count("")) < COUNT);
  serve("big.pfw.gz", '"3"');
  assert.equal(await count("other"), COUNT);
});

test("a stopped query leaves no request open", { timeout: 60_000 }, async () => {
  const bytes = site.traces.get("small.pfw.gz")!;
  /** Each name holds back its first part until the returned function sends it. */
  const holdFirst = (name: string) =>
    new Promise<() => void>((resolve) => {
      let parts = 0;
      site.odd.set(name, (response, range) => {
        response.setHeader("ETag", '"1"');
        if (range) response.statusCode = 206;
        const answer = () =>
          sendAll(response, range ? bytes.subarray(range[0], range[1] + 1) : bytes);
        if (range && !parts++) resolve(answer);
        else answer();
      });
    });
  const query = (name: string) =>
    page.evaluate(async (name) => {
      const controller = new AbortController();
      addEventListener(`stop ${name}`, () => controller.abort(), { once: true });
      const viewer = new dftu.TraceViewer(new URL(`/${name}`, location.href));
      return failure(async () => void (await viewer.collect({ signal: controller.signal })));
    }, name);
  const isSilent = holdFirst("silent.pfw.gz");
  const isSlow = holdFirst("slow.pfw.gz");
  const first = query("silent.pfw.gz");
  const other = query("slow.pfw.gz");
  const [, answerOther] = await Promise.all([isSilent, isSlow]);
  await page.evaluate(() => void dispatchEvent(new Event("stop silent.pfw.gz")));
  assert.equal((await first).code, "AbortError");
  const second = await query("silent.pfw.gz");
  assert.equal(second.code, "", second.message);
  answerOther();
  assert.deepEqual(await other, { code: "", message: undefined });
  // The same for the question of a query whether the file changed.
  let isClosed: Promise<unknown>;
  const isAsked = new Promise<void>((resolve) =>
    site.odd.set("mute.pfw.gz", (response) => {
      isClosed = once(response, "close");
      resolve();
    }),
  );
  const last = query("mute.pfw.gz");
  await isAsked;
  await page.evaluate(() => void dispatchEvent(new Event("stop mute.pfw.gz")));
  assert.equal((await last).code, "AbortError");
  await isClosed!;
});

test("a picked file that changed is an IO error", async (t) => {
  const folder = mkdtempSync(path.join(tmpdir(), "dftu-js-"));
  t.after(() => rmSync(folder, { recursive: true }));
  const file = path.join(folder, "picked.pfw.gz");
  writeFileSync(file, site.traces.get("small.pfw.gz")!);
  const input = await page.evaluateHandle(() =>
    Object.assign(document.createElement("input"), { type: "file" }),
  );
  await input.setInputFiles(file);
  writeFileSync(file, "other");
  const why = await input.evaluate((input) =>
    failure(() => new dftu.TraceViewer(input.files![0]!).collect()),
  );
  assert.equal(why.code, "IO", why.message);
  assert.match(why.message, /cannot read picked/);
});

/** A tab that waits until its worker holds none of the files that it gets from now on. */
async function watchedTab(): Promise<{
  tab: Page;
  worker: Worker;
  dropped: (but?: number) => Promise<void>;
}> {
  const tab = await site.page();
  await tab.evaluate(async () => {
    await new dftu.TraceViewer(await pick("other.pfw.gz")).collect();
  });
  const [worker] = tab.workers() as [Worker];
  const given = await worker.evaluateHandle(() => {
    const files: WeakRef<File>[] = [];
    addEventListener("message", ({ data }) => {
      if (data.type === "file") files.push(new WeakRef(data.file));
    });
    return files;
  });
  const heldCount = () =>
    given.evaluate((files) => (gc!(), files.filter((file) => file.deref()).length));
  const dropped = async (but = 0) => {
    assert.ok((await given.evaluate((files) => files.length)) > but, "no file to drop");
    // The page runs the callbacks for dropped files when it likes.
    for (let tries = 0; (await heldCount()) > but; tries++) {
      assert.ok(tries < 400, `${await heldCount()} files are still held`);
      await tab.evaluate(() => (gc!(), new Promise((resolve) => setTimeout(resolve, 50))));
    }
  };
  return { tab, worker, dropped };
}

test("the worker drops a file with the page, and knows it when it comes again", async () => {
  const { tab, dropped } = await watchedTab();
  for (let round = 0; round < 2; round++) {
    const answer = await tab.evaluate(async () => {
      const files = [await pick("small.pfw.gz"), await pick("small.pfw.gz")];
      const indexer = new dftu.Indexer(files[0]!);
      const before = (await indexer.status()).ready;
      const viewer = new dftu.TraceViewer(files);
      const rows = (await viewer.agg({ n: dftu.fn.count() }).collect()).rows();
      await indexer.build();
      const bad = new File(["no"], "no.pfw.gz");
      const { code } = await failure(() => new dftu.TraceViewer(bad).collect());
      return { before, rows, code };
    });
    assert.deepEqual(answer, { before: round, rows: [{ n: 3 }], code: "BAD_FILE" });
    await dropped();
  }
  await tab.close();
});

test("a dropped file that comes again is not taken for one with the same samples", async () => {
  const { tab, dropped } = await watchedTab();
  const sums = (...names: string[]) =>
    tab.evaluate(async (names) => {
      const files = await Promise.all(names.map((name) => pick(name, "m.pfw.gz")));
      const sums = [];
      for (const file of files) {
        await new dftu.Indexer(file).build();
        const sum = new dftu.TraceViewer(file).agg({ s: dftu.c("dur").sum() });
        sums.push(Number((await sum.collect()).rows()[0]!.s));
      }
      return sums;
    }, names);
  const [a, b] = await sums("middle-a", "middle-b");
  assert.equal(b! - a!, 2);
  await dropped();
  assert.deepEqual(await sums("middle-b", "middle-a"), [b, a]);
  await tab.close();
});

test("a copy of a file does not keep the first one", async () => {
  const { tab, dropped } = await watchedTab();
  await tab.evaluate(async () => {
    const [file, copy] = [await pick("small.pfw.gz"), await pick("small.pfw.gz")];
    await new dftu.TraceViewer(file).collect();
    const viewer = new dftu.TraceViewer(copy);
    await viewer.collect();
    Object.assign(globalThis, { viewer });
  });
  await dropped(1);
  const rows = await tab.evaluate(async () => {
    const { viewer } = globalThis as unknown as { viewer: TraceViewer };
    return (await viewer.where("dur >= 0").agg({ n: dftu.fn.count() }).collect()).rows();
  });
  assert.deepEqual(rows, [{ n: 3 }]);
  await tab.close();
});

interface Sums {
  sums: Promise<number>[];
  held: File[];
}

test(
  "a file that goes while it is compared leaves its place to the same one",
  {
    timeout: 60_000,
  },
  async () => {
    const { tab, worker } = await watchedTab();
    await tab.evaluate(() => Object.assign(globalThis, { sums: [], held: [] }));
    const add = (name: string) =>
      tab.evaluate(async (name) => {
        const { sums, held } = globalThis as unknown as Sums;
        const file = await pick(name, "m.pfw.gz");
        held.push(file);
        const sum = new dftu.TraceViewer(file).agg({ s: dftu.c("dur").sum() }).collect();
        sums.push(sum.then((df) => Number(df.rows()[0]!.s)));
      }, name);
    const sums = () => tab.evaluate(() => Promise.all((globalThis as unknown as Sums).sums));
    const heard = await worker.evaluateHandle(() => {
      const heard = { first: 0, isGone: false, compares: 0, samples: 0, go: () => {} };
      addEventListener("message", ({ data }) => {
        if (data.type === "file") heard.first ||= data.id;
        if (data.type === "gone" && data.id === heard.first) heard.isGone = true;
      });
      return heard;
    });
    const until = async (
      isSo: (heard: { isGone: boolean; compares: number; samples: number }) => boolean,
    ) => {
      while (!(await heard.evaluate(isSo)))
        await tab.evaluate(() => (gc!(), new Promise((resolve) => setTimeout(resolve, 20))));
    };
    await add("middle-a");
    const [a] = await sums();

    // From now on a read of more than all samples waits for `go`.
    await heard.evaluate((heard) => {
      const read = Blob.prototype.arrayBuffer;
      const isOpen = new Promise<void>((resolve) => (heard.go = resolve));
      Blob.prototype.arrayBuffer = async function () {
        if (this.size > 2 ** 19) {
          heard.compares++;
          await isOpen;
        } else if (this.size > 2 ** 18) heard.samples++;
        return read.call(this);
      };
    });
    await add("middle-a");
    await until(({ compares }) => compares > 0);
    await tab.evaluate(() => void (globalThis as unknown as Sums).held.shift());
    await until(({ isGone }) => isGone);
    await add("middle-b");
    await until(({ samples }) => samples === 2);
    // Time for the last one to take the place, which it must not.
    await worker.evaluate(() => new Promise((resolve) => setTimeout(resolve, 200)));
    await heard.evaluate(({ go }) => go());
    assert.deepEqual(await sums(), [a, a, a! + 2]);
    await tab.close();
  },
);

for (const name of ["small.pfw.gz", "big.pfw.gz"])
  test(`a stream of ${name} that the page dropped after one part holds no file`, async () => {
    const { tab, dropped } = await watchedTab();
    await tab.evaluate(async (name) => {
      // More than the engine reads ahead, so that the big ones do not end.
      const files = [await pick(name), await pick(name, "2.pfw.gz"), await pick(name, "3.pfw.gz")];
      await new dftu.TraceViewer(files).stream().next();
    }, name);
    await dropped();
    await tab.close();
  });

test("a file that the page dropped stays for the query that reads it", async () => {
  const tab = await site.page();
  const rows = await tab.evaluate(async () => {
    const parts = new dftu.TraceViewer(await pick("big.pfw.gz")).stream();
    let rows = (await parts.next()).value!.numRows;
    for (let i = 0; i < 5; i++) {
      gc!();
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    for await (const part of parts) rows += part.numRows;
    return rows;
  });
  assert.equal(rows, COUNT);
  await tab.close();
});

test("a picked file that changed is read from its copy", async (t) => {
  const folder = mkdtempSync(path.join(tmpdir(), "dftu-js-"));
  t.after(() => rmSync(folder, { recursive: true }));
  const files = ["1", "2"].map((name) => path.join(folder, name, "picked.pfw.gz"));
  for (const file of files) {
    mkdirSync(path.dirname(file));
    writeFileSync(file, site.traces.get("small.pfw.gz")!);
    utimesSync(file, 1_700_000_000, 1_700_000_000);
  }
  const inputs = await page.evaluateHandle(() =>
    [0, 1].map(() => Object.assign(document.createElement("input"), { type: "file" })),
  );
  for (const [i, file] of files.entries()) {
    const input = await inputs.evaluateHandle((inputs, i) => inputs[i]!, i);
    await input.setInputFiles(file);
  }
  const counts = () =>
    inputs.evaluate((inputs) =>
      Promise.all(
        inputs.map(async ({ files }, i) => {
          const step = `derive x = ${i + Math.random()} | agg {n = count(), s = sum(size)}`;
          const df = await new dftu.TraceViewer(files![0]!).duql<{ n: number }>(step).collect();
          return df.rows()[0]!.n;
        }),
      ),
    );
  assert.deepEqual(await counts(), [3, 3]);
  writeFileSync(files[0]!, "other");
  assert.deepEqual(await counts(), [3, 3]);
  const copy = await inputs.evaluateHandle((inputs) => inputs[1]!.files![0]!);
  await (await inputs.evaluateHandle((inputs) => inputs[1]!)).setInputFiles(files[1]!);
  const rows = await inputs.evaluate(async (inputs, copy) => {
    const viewer = new dftu.TraceViewer([copy, inputs[1]!.files![0]!]);
    return (await viewer.agg({ n: dftu.fn.count() }).collect()).rows();
  }, copy);
  assert.deepEqual(rows, [{ n: 3 }]);
});

test("a page without the headers hears what to change", async () => {
  const tab = await site.page("plain");
  const { code, message } = await tab.evaluate(async () => {
    const file = await pick("small.pfw.gz");
    return failure(() => new dftu.TraceViewer(file).collect());
  });
  await tab.close();
  assert.equal(code, "UNSUPPORTED");
  assert.match(message, /Cross-Origin-Opener-Policy/);
});

test("the engine gives its log and takes its settings", async () => {
  const answer = await page.evaluate(async () => {
    const { Runtime, TraceViewer } = dftu;
    const lines: string[] = [];
    const runtime = new Runtime({
      env: { DFTRACER_UTILS_LOG_LEVEL: "debug" },
      onLog: (line) => lines.push(line),
    });
    await new TraceViewer(await pick("small.pfw.gz"), { runtime }).collect();
    await runtime.shutdown();
    return lines.length;
  });
  assert.ok(answer > 0);
});
