// SPDX-License-Identifier: MIT
import { sharedRuntime } from "./runtime.ts";
import { fileList, textOf, type Files, type RunOptions, type ViewerOptions } from "./viewer.ts";

/** How many of the files have an index that is up to date. */
export interface IndexStatus {
  total: number;
  ready: number;
}

/**
 * The index of trace files, which makes later queries on them fast. Each
 * {@link TraceViewer} of the files uses it. It lasts as long as the runtime, or
 * with `storage` also for the next visit.
 */
export class Indexer {
  private readonly files: readonly (File | URL)[];
  private readonly options: ViewerOptions;

  constructor(files: Files, options: ViewerOptions = {}) {
    this.files = fileList(files);
    this.options = options;
  }

  status(options: RunOptions = {}): Promise<IndexStatus> {
    return this.run("index status", options);
  }

  /** Indexes the files that need it. With `force`, every file again. */
  build({ force, ...options }: RunOptions & { force?: boolean } = {}): Promise<IndexStatus> {
    return this.run(force ? "index rebuild" : "index build", options);
  }

  private async run(
    kind: "index status" | "index build" | "index rebuild",
    { signal }: RunOptions,
  ): Promise<IndexStatus> {
    const runtime = this.options.runtime ?? sharedRuntime();
    const job = runtime.run((id) => ({ kind, files: this.files.map(id), programs: [] }), signal);
    return JSON.parse(await textOf(job)) as IndexStatus;
  }
}
