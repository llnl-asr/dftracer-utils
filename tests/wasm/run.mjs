// SPDX-License-Identifier: MIT
// Runs one C++ test program in this Node process without the test cases that
// skipped.txt lists for it: node run.mjs <program.js> [doctest arguments].
import { mkdtempSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import path from "node:path";
import { withSkips } from "./skips.mjs";

const program = path.resolve(process.argv[2]);
const args = withSkips(process.argv.slice(3), program, "skipped.txt");

// Emscripten ends the listing of a folder early when a file in it goes away,
// so no two programs share a folder for temporary files.
const temp = mkdtempSync(path.join(tmpdir(), "dftu-wasm-"));
process.env.TMPDIR = temp;
process.on("exit", () => rmSync(temp, { recursive: true, force: true }));

process.argv = [process.argv[0], program, ...args];
createRequire(import.meta.url)(program);
