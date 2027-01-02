// SPDX-License-Identifier: MIT
// The file that Emscripten writes from src/dftracer/utils/wasm/c_api.cpp.
import type { ErrorCode } from "./error.ts";

/** `NO_SPACE`: the storage of the browser is full. */
export type EngineCode = ErrorCode | "NO_SPACE";

/** What the engine calls, on the thread that started it. */
export interface EngineHooks {
  preRun: ((engine: Engine) => void)[];
  print: (line: string) => void;
  printErr: (line: string) => void;
  onAbort: (why: unknown) => void;
  /** Gives `length` bytes of a file from `at`. */
  readFile: (file: number, at: number, length: number) => Promise<Uint8Array>;
  onPart: (id: number, bytes: Uint8Array<ArrayBuffer>) => void;
  /** The end of a job. The text is its answer, or why it failed. */
  onEnd: (id: number, code: EngineCode | "", text: string) => void;
}

export interface Engine {
  ENV: Record<string, string>;
  ccall(
    name: string,
    returns: null,
    types: readonly ("number" | "string" | "pointer")[],
    values: readonly (number | string)[],
  ): void;
  stringToNewUTF8(text: string): number;
}

export default function createEngine(hooks: EngineHooks): Promise<Engine>;
