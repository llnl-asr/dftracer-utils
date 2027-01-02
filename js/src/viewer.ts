// SPDX-License-Identifier: MIT
import { duql, Part, pathed, valuePart, type EventFields, type Param, type Row } from "./expr.ts";
import { DataFrame } from "./frame.ts";
import {
  boundTo,
  EMPTY,
  nestedPart,
  source,
  Stages,
  wholePart,
  type Kind,
  type Params,
  type State,
} from "./pipe.ts";
import type { FileId, Job, Program } from "./protocol.ts";
import { sharedRuntime, type Runtime } from "./runtime.ts";

/** One file, or several that are read as one trace. */
export type Files = File | URL | Iterable<File | URL>;
/** An event of a trace. It can have any other field as well. */
export type Event = EventFields & Row;

export interface ViewerOptions {
  /** The engine to use. Viewers that name none share one. */
  runtime?: Runtime;
}
export interface RunOptions {
  /** Stops the query. It then fails with the reason of the signal. */
  signal?: AbortSignal;
}

/** All calls with one path of names. The first row, `all`, holds the others. */
export interface FlameRow {
  node_id: number;
  /** The `node_id` of the caller, or -1. */
  parent: number;
  name: string;
  level: number;
  /** The time of the calls, with and without the calls inside them. */
  total: number;
  self: number;
  count: number;
}

/** A key that the events have, and what is below it. */
export interface SchemaNode {
  /** `null`, `bool`, `int`, `uint`, `float`, `string` or `mixed`. */
  type?: string;
  /** The events that hold it with a value. */
  count?: number;
  /** The name and the type that the record schema gives it. */
  field?: string;
  declaredType?: string;
  children?: SchemaTree;
}
export type SchemaTree = Record<string, SchemaNode>;

/** @internal */
export function fileList(files: Files): (File | URL)[] {
  const list = files instanceof File || files instanceof URL ? [files] : [...files];
  for (const file of list)
    if (!(file instanceof File || file instanceof URL))
      throw new TypeError("a trace is a File or a URL");
  if (!list.length) throw new TypeError("no trace file");
  return list;
}

/** @internal The only part of an answer that has one. */
export async function textOf(parts: AsyncGenerator<unknown, string>): Promise<string> {
  for (;;) {
    const { done, value } = await parts.next();
    if (done) return value;
  }
}

async function bytesOf<T>(parts: AsyncIterable<T>): Promise<T> {
  for await (const bytes of parts) return bytes;
  throw new Error("the engine gave no answer");
}

interface ViewerKind extends Kind {
  readonly type: TraceViewer<this["row"]>;
}

/** What a viewer reads, and the duql before the text that is still growing. */
interface Base {
  readonly files: readonly (File | URL)[];
  readonly runtime: Runtime | undefined;
  readonly programs: readonly State[];
}

/** Text that duql reads only at the start of a query. */
const STARTS_A_QUERY = /^(?:\s|#[^\n]*\n)*(?:duql|let|def|source|from|explain)\b/i;

/**
 * The events of trace files. Each method adds a step and gives a new viewer.
 * `collect()` or `stream()` runs the query.
 *
 * @example
 * await new TraceViewer(file).group("name", { n: fn.count() }).collect();
 */
export class TraceViewer<R = Event> extends Stages<R, ViewerKind> {
  private readonly base: Base;

  /** Reads nothing yet. */
  constructor(files: Files, options?: ViewerOptions);
  /** @internal */
  constructor(files: Base, state: State);
  constructor(files: Files | Base, more: ViewerOptions | State = {}) {
    super("stages" in more ? more : EMPTY);
    this.base =
      "programs" in files
        ? files
        : {
            files: fileList(files),
            runtime: (more as ViewerOptions).runtime,
            programs: [],
          };
  }

  /** @internal */
  protected from(state: State): TraceViewer<never> {
    return new TraceViewer(this.base, state);
  }

  /** Adds duql stages as text. `$name` in it takes its value from `params`. */
  duql<N = Row>(text: string, params: Params = {}): TraceViewer<N> {
    const { state, base } = this;
    const isTaken = Object.entries(params).some(
      ([name, value]) => Object.hasOwn(state.params, name) && state.params[name] !== value,
    );
    // The newline ends a comment at the end of the text.
    const stage = new Part(text.includes("#") ? `${text}\n` : text);
    const startsNew = isEmpty(state) || isTaken || STARTS_A_QUERY.test(text);
    return startsNew
      ? new TraceViewer<N>(
          { ...base, programs: this.programs() },
          boundTo({ ...EMPTY, stages: [stage], params: state.params }, params),
        )
      : new TraceViewer<N>(base, boundTo({ ...state, stages: [...state.stages, stage] }, params));
  }

  override bind(params: Params): TraceViewer<R> {
    const programs = this.base.programs.map((state) => boundTo(state, params));
    return new TraceViewer<R>({ ...this.base, programs }, boundTo(this.state, params));
  }

  /** @internal A viewer as a side of a lookup or a union. */
  override inline(): Part {
    if (this.base.programs.length)
      throw new TypeError("this viewer holds more than one query, so it cannot be part of another");
    const stages = nestedPart(this.state);
    return duql`${source(...this.base.files).inline()}${stages.text ? " | " : ""}${stages}`;
  }

  override toString(): string {
    return this.programs()
      .map((state) => wholePart(state).text)
      .join("\n\n");
  }

  /** Runs the query and gives the whole answer. */
  async collect(options: RunOptions = {}): Promise<DataFrame<R>> {
    return new DataFrame<R>(await bytesOf(this.run("collect", options)));
  }

  /**
   * Runs the query and gives the answer part by part while the trace is read.
   * It starts at the first read, and a `break` stops it. A part can have fewer
   * columns than another one when the fields of the events differ.
   */
  async *stream(options: RunOptions = {}): AsyncGenerator<DataFrame<R>, void, undefined> {
    for await (const bytes of this.run("stream", options)) yield new DataFrame<R>(bytes);
  }

  /** The plan of the query, one step for each line. `analyze` also runs it and adds times. */
  async explain({ analyze, ...options }: RunOptions & { analyze?: boolean } = {}): Promise<string> {
    return textOf(this.run(analyze ? "explain analyze" : "explain", options));
  }

  /** The columns that a query can name, with their types, such as `{ dur: "int64" }`. */
  async columnInfo(options: RunOptions = {}): Promise<Record<string, string>> {
    return JSON.parse(await textOf(this.run("columns", options))) as Record<string, string>;
  }

  /**
   * The calls of each thread folded by their path of names. `group` starts a
   * tree for each value of these fields. The query before it can only filter.
   */
  async flamegraph({
    group = [],
    ...options
  }: RunOptions & { group?: string | readonly string[] } = {}): Promise<DataFrame<FlameRow>> {
    const fields = [group].flat().map(pathed).join(", ") || undefined;
    return new DataFrame(await bytesOf(this.run("flamegraph", options, fields)));
  }

  /** All keys of the events, with types and counts. */
  async schemaTree(options: RunOptions = {}): Promise<SchemaTree> {
    return treeOf(JSON.parse(await textOf(this.run("schema", options))) as Leaf[]);
  }

  /** The unit of `ts` and `dur` in the first file. */
  async timeUnit(options: RunOptions = {}): Promise<"ns" | "us" | "ms" | "s"> {
    return UNITS[(await textOf(this.run("time unit", options))) as keyof typeof UNITS];
  }

  private programs(): readonly State[] {
    const { programs } = this.base;
    return isEmpty(this.state) ? programs : [...programs, this.state];
  }

  private run(
    kind: Job["kind"],
    { signal }: RunOptions,
    group?: string,
  ): AsyncGenerator<Uint8Array<ArrayBuffer>, string, undefined> {
    const runtime = this.base.runtime ?? sharedRuntime();
    return runtime.run(
      (id) => ({
        kind,
        files: this.base.files.map(id),
        programs: this.programs().map((state) => programOf(state, id)),
        group,
      }),
      signal,
    );
  }
}

const UNITS = { NS: "ns", US: "us", MS: "ms", SEC: "s" } as const;

/** One path of the schema, as the engine lists them. */
interface Leaf {
  path: string;
  type: string | null;
  count: number | null;
  field: string | null;
  declared_type: string | null;
}

function treeOf(leaves: readonly Leaf[]): SchemaTree {
  // No prototype, as an event can have a key such as `__proto__`.
  const empty = () => Object.create(null) as SchemaTree;
  const tree = empty();
  for (const { path, type, count, field, declared_type } of leaves) {
    let node: SchemaNode = { children: tree };
    for (const key of path.split(".")) node = (node.children ??= empty())[key] ??= {};
    if (type !== null) node.type = type;
    if (count !== null) node.count = count;
    if (field !== null) node.field = field;
    if (declared_type !== null) node.declaredType = declared_type;
  }
  return tree;
}

const isEmpty = ({ stages, declarations }: State): boolean =>
  stages.length + declarations.length === 0;

function programOf(state: State, id: (file: File | URL) => FileId): Program {
  const { text, bound } = wholePart(state);
  const files = new Map<string, FileId>();
  const params = new Map<string, string>();
  for (const [name, value] of bound)
    if (value instanceof File || value instanceof URL) files.set(name, id(value));
    else params.set(name, valuePart(value as Param).text);
  return { text, params: Object.fromEntries(params), files: Object.fromEntries(files) };
}
