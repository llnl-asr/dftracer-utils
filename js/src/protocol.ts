// SPDX-License-Identifier: MIT
// What the page and its worker say to each other.
import type { ErrorCode } from "./error.ts";

/** The number of a file that the page gave one time, or a URL as text. */
export type FileId = number | string;

/** One duql text, with the duql literal of each parameter. */
export interface Program {
  text: string;
  params: Record<string, string>;
  /** Parameters that hold a file. */
  files: Record<string, FileId>;
}

export interface Job {
  kind:
    | "collect"
    | "stream"
    | "explain"
    | "explain analyze"
    | "flamegraph"
    | "columns"
    | "schema"
    | "time unit"
    | "index status"
    | "index build"
    | "index rebuild";
  files: FileId[];
  programs: Program[];
  /** For a flame graph: the fields that start a tree of their own, as duql. */
  group?: string;
}

export type ToWorker =
  | { type: "start"; env: Record<string, string>; storage: boolean; logs: boolean }
  | { type: "file"; id: number; file: File }
  /** The page holds the file no more, and no job reads it. */
  | { type: "gone"; id: number }
  | { type: "run"; id: number; job: Job }
  /** The page took one part, so the worker may send one more. */
  | { type: "more"; id: number }
  | { type: "cancel"; id: number };

export type FromWorker =
  | { type: "part"; id: number; bytes: Uint8Array<ArrayBuffer> }
  | { type: "done"; id: number; text: string }
  | { type: "failed"; id: number; code: ErrorCode; message: string }
  | { type: "log"; line: string }
  /** The engine cannot start, or it crashed. */
  | { type: "dead"; code: ErrorCode; message: string };
