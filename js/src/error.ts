// SPDX-License-Identifier: MIT

/**
 * - `UNSUPPORTED`: the browser or the page cannot run the engine. The message
 *   says what to change.
 * - `BAD_QUERY`: wrong duql.
 * - `BAD_FILE`: not a trace, or a broken one.
 * - `IO`: a file, a URL or the storage of the browser failed.
 * - `OUT_OF_MEMORY`: the query needs more than `memoryLimit`.
 * - `BUSY`: another tab uses the storage of the browser.
 * - `STOPPED`: the runtime was shut down, or it crashed.
 * - `INTERNAL`: a bug of the engine.
 */
export type ErrorCode =
  | "UNSUPPORTED"
  | "BAD_QUERY"
  | "BAD_FILE"
  | "IO"
  | "OUT_OF_MEMORY"
  | "BUSY"
  | "STOPPED"
  | "INTERNAL";

/** Every failure of the engine. Wrong arguments are a TypeError or a RangeError. */
export class DftracerError extends Error {
  readonly code: ErrorCode;

  constructor(code: ErrorCode, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "DftracerError";
    this.code = code;
  }
}
