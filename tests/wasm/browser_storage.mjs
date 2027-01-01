// SPDX-License-Identifier: MIT
// Runs the cases of test_browser_storage.cpp, each in a page of its own, and
// closes pages in the middle of a change: node browser_storage.mjs <program.js>.
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { Browser, passedCount } from "./browser.mjs";

const program = path.basename(process.argv[2]);
const browser = await Browser.open(path.dirname(path.resolve(process.argv[2])));

const start = (name) => browser.run(program, ["--no-skip", `--test-case=${name}`]);

const passes = async (name) => {
  const { code, lines } = await (await start(name)).ended;
  if (code !== 0 || passedCount(lines) !== 1) throw new Error(`"${name}" failed:\n${lines.join("\n")}`);
  console.log(`ok: ${name}`);
};

const stopsAt = async (name, line, delay = 0) => {
  const run = await start(name);
  await run.said(line);
  await sleep(delay);
  await run.stop();
  return browser.list();
};

const expect = (is, what) => {
  if (!is) throw new Error(what);
};

const inFolder = (names, folder) => names.filter((n) => n.startsWith(`dftracer-utils/${folder}/`));

await passes("a mount refuses a wrong place and the main thread");
await passes("names and open files follow a rename and a removal");
await passes("a rename blocks no lookup and no removal");
await passes("a folder that a rename replaces takes no new file");

// The first move of a replace fails, and then the removal of its record too.
const noMove = `{
  const move = FileSystemFileHandle.prototype.move;
  FileSystemFileHandle.prototype.move = function (dir, name) {
    return dir.name === "removed" ? Promise.reject(new Error("no move")) : move.call(this, dir, name);
  };
}
`;
const noRemoval = `{
  const remove = FileSystemDirectoryHandle.prototype.removeEntry;
  FileSystemDirectoryHandle.prototype.removeEntry = function (name, options) {
    return name === "move" ? Promise.reject(new Error("no removal")) : remove.call(this, name, options);
  };
}
`;
for (const [prelude, records] of [[noMove, 0], [noMove + noRemoval, 1]]) {
  browser.prelude = prelude;
  await passes("a replace that fails leaves both files");
  browser.prelude = "";
  const left = (await browser.list()).filter((n) => n === "dftracer-utils/move").length;
  expect(left === records, `${left} records of a failed replace, not ${records}`);
  await passes("both files are still there");
}

await passes("write");
await passes("read");

let names = await stopsAt("remove a file that stays open", "@removed");
expect(inFolder(names, "removed").length === 1, `no removed file in ${names}`);
await passes("read");
names = await browser.list();
expect(inFolder(names, "removed").length === 0, `a removed file stays: ${names}`);

// Stops until a page closed in the middle of a move, and the page that finished
// the move closed in the middle of that too.
let halves = 0;
let halfMounts = 0;
let moves = 0;
const leftIn = (all) => inFolder(all, "files/from").length;
for (; moves < 60 && (moves < 8 || halfMounts === 0); ++moves) {
  names = await stopsAt("move a folder", "@moving", (moves % 10) * 5);
  if (names.includes("dftracer-utils/move")) {
    const left = leftIn(names);
    names = await stopsAt("hold the storage", "@mounting", (halves % 20) * 10);
    ++halves;
    halfMounts += names.includes("dftracer-utils/move") && leftIn(names) < left;
  }
  await passes("the folder is whole at one place");
}
expect(halves > 0, "no page closed in the middle of a move");
expect(halfMounts > 0, "no page closed while it finished a move");
console.log(`${halves} of ${moves} moves were cut, ${halfMounts} of them twice`);

// Stops until pages closed while the name had no file at all.
let cuts = 0;
let tries = 0;
for (; tries < 200 && cuts < 3; ++tries) {
  names = await stopsAt("replace a file that is open", "@replacing", 10 + (tries % 80));
  cuts += names.includes("dftracer-utils/move") && !names.includes("dftracer-utils/files/head");
  await passes("the replaced file is whole");
}
expect(cuts === 3, `${cuts} pages closed in the middle of a replace`);
console.log(`3 replaces were cut in ${tries} tries`);

const holder = await start("hold the storage");
await holder.said("@held");
await passes("a storage that another tab holds is refused");
await holder.stop();
await passes("read");
await browser.close();
