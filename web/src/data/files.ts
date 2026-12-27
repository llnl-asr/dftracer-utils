// SPDX-License-Identifier: MIT
import type { InfoResponse } from "./types";

// What the status bar says of the files that the server could not read; null
// when it read them all.
export function failedFiles(info: InfoResponse | null): {
  summary: string;
  details: string;
} | null {
  const failed = (info?.files ?? []).filter((f) => f.error);
  if (!failed.length) return null;
  const left = failed.filter((f) => !f.has_bloom_data);
  const [shown, what] = left.length ? [left, "left out"] : [failed, "not read in full"];
  const more = failed.length > 1 ? ` (and ${failed.length - 1} more)` : "";
  return {
    summary: `${shown.length} of ${info!.file_count} files ${what}. ${shown[0].error}${more}`,
    details: failed.map((f) => `${f.path}: ${f.error}`).join("\n"),
  };
}
