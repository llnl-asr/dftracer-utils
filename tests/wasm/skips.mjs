// SPDX-License-Identifier: MIT
import { readFileSync } from "node:fs";

/**
 * The doctest arguments `args`, and those that leave out the test cases which
 * `lists` name for `program`, a path that ends in tests/<name>.js.
 */
export function withSkips(args, program, ...lists) {
  const name = program
    .split(/[\\/]tests[\\/]/)
    .pop()
    .replace(/\.js$/, "");
  const cases = lists
    .flatMap((list) => readFileSync(new URL(list, import.meta.url), "utf8").split("\n"))
    .filter((line) => line.startsWith(`${name}: `))
    .map((line) => line.slice(name.length + 2));
  if (!cases.length) return args;
  console.log(`not run as wasm:\n  ${cases.join("\n  ")}`);
  const filter = cases.map((c) => c.replaceAll(",", "\\,")).join(",");
  // doctest reads only the last of two such options, and CTest can give one.
  const option = "--test-case-exclude=";
  const given = args.findLast((arg) => arg.startsWith(option));
  const others = args.filter((arg) => arg !== given);
  return [...others, given ? `${given},${filter}` : option + filter];
}
