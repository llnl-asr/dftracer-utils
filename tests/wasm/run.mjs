// SPDX-License-Identifier: MIT
// Runs one C++ test program in this Node process without the test cases that
// skipped.txt lists for it: node run.mjs <program.js> [doctest arguments].
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import path from "node:path";

const program = path.resolve(process.argv[2]);
const name = program
  .split(`${path.sep}tests${path.sep}`)
  .pop()
  .replace(/\.js$/, "");

const cases = readFileSync(new URL("skipped.txt", import.meta.url), "utf8")
  .split("\n")
  .filter((line) => line.startsWith(`${name}: `))
  .map((line) => line.slice(name.length + 2));
const args = process.argv.slice(3);
if (cases.length) {
  console.log(`not run as wasm:\n  ${cases.join("\n  ")}`);
  const filter = cases.map((c) => c.replaceAll(",", "\\,")).join(",");
  // doctest reads only the last of two such options, and CTest can give one.
  const given = args.findLastIndex((arg) => arg.startsWith("--test-case-exclude="));
  if (given < 0) args.push(`--test-case-exclude=${filter}`);
  else args[given] += `,${filter}`;
}

// Emscripten ends the listing of a folder early when a file in it goes away,
// so no two programs share a folder for temporary files.
const temp = mkdtempSync(path.join(tmpdir(), "dftu-wasm-"));
process.env.TMPDIR = temp;
process.on("exit", () => rmSync(temp, { recursive: true, force: true }));

process.argv = [process.argv[0], program, ...args];
createRequire(import.meta.url)(program);
