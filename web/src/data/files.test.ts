// SPDX-License-Identifier: MIT
import { describe, expect, it } from "vitest";
import { failedFiles } from "./files";

const good = { path: "/t/a.pfw.gz", has_bloom_data: true };
const bad = { path: "/t/b.pfw.gz", has_bloom_data: false, error: "b is damaged" };
const unread = { path: "/t/c.pfw.gz", has_bloom_data: true, error: "c has no bounds" };

describe("failedFiles", () => {
  it("says nothing when every file was read", () => {
    expect(failedFiles(null)).toBeNull();
    expect(failedFiles({ file_count: 1, files: [good] })).toBeNull();
  });

  it("counts the files left out and gives each cause", () => {
    expect(failedFiles({ file_count: 3, files: [good, bad, unread] })).toEqual({
      summary: "1 of 3 files left out. b is damaged (and 1 more)",
      details: "/t/b.pfw.gz: b is damaged\n/t/c.pfw.gz: c has no bounds",
    });
  });

  it("shows the error of a file left out before that of another file", () => {
    expect(failedFiles({ file_count: 3, files: [good, unread, bad] })?.summary).toBe(
      "1 of 3 files left out. b is damaged (and 1 more)",
    );
  });

  it("says that a file was not read in full when none is left out", () => {
    expect(failedFiles({ file_count: 2, files: [good, unread] })?.summary).toBe(
      "1 of 2 files not read in full. c has no bounds",
    );
  });
});
