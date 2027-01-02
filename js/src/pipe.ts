// SPDX-License-Identifier: MIT
import {
  duql,
  boundTogether,
  isPlainObject,
  joined,
  named,
  Part,
  pathed,
  valuePart,
  wordOf,
  Column,
  Expr,
  SortKey,
  type Bound,
  type Operand,
  type Param,
  type Query,
  type Row,
  type Value,
} from "./expr.ts";

export type Params = Readonly<Record<string, Param>>;

/** Columns with a name of their own: `{ ms: c("dur").div(1000) }`. */
export type Named = Readonly<Record<string, Operand>>;
/** A field by its path, or columns with a name of their own. */
export type Item = string | Column<string, unknown> | Named;
export type Path = string | Column<string, unknown>;

/** The name that a bucket gives its column, until a group uses it. */
declare const bucketName: unique symbol;
interface Bucketed<N extends string> {
  readonly [bucketName]: N;
}

/** Omit, but a row that can have any field keeps the fields that are known. */
type Without<R, K> = { [P in keyof R as P extends K ? never : P]: R[P] };
type Flat<T> = { [K in keyof T]: T[K] } & {};
type Cell<R, K extends string> = K extends keyof R ? R[K] : Value;
/** A whole number of any size comes as a number, and a list holds any values. */
type NumberOf<T> = T extends bigint ? number : T extends readonly unknown[] ? Value[] : T;
type TypeOf<V> =
  V extends Expr<infer T>
    ? NumberOf<T>
    : V extends string
      ? string
      : V extends number
        ? number
        : V extends bigint
          ? number
          : V extends boolean
            ? boolean
            : Value;
type NamedRow<F> = { -readonly [K in keyof F]: TypeOf<F[K]> };

type KeyOf<I> = I extends string ? I : I extends Column<infer K, unknown> ? K : never;
/** A path that gives many columns, or one whose name is without the backticks. */
type OtherNames = `${string}${"*" | "`"}${string}`;
type PathRow<R, K extends string> = string extends K
  ? Row
  : { [P in K as P extends OtherNames ? never : P]: Cell<R, P> } & (Extract<
      K,
      OtherNames
    > extends never
      ? unknown
      : Row);
type Merged<U> = (U extends unknown ? (u: U) => void : never) extends (all: infer A) => void
  ? A
  : never;
type ItemRow<R, I> = I extends string | Column<string, unknown>
  ? PathRow<R, KeyOf<I>>
  : NamedRow<I>;
/** The columns that a list of items gives. */
export type ItemsRow<R, I> = [I] extends [never] ? unknown : Merged<ItemRow<R, I>>;

/** What `sort` takes: a column, `-` and a column, or an expression. */
export type SortBy<R> = (keyof R & string) | `-${keyof R & string}` | Expr<unknown> | SortKey;

/** A key that has the same name on both sides, or the name on each. */
export type JoinKey = Path | readonly [here: Path, there: Path];

/** How a class of queries names itself with other columns. */
export interface Kind {
  readonly row: unknown;
  readonly type: unknown;
}
type With<F extends Kind, R> = (F & { readonly row: R })["type"];

/** @internal */
export interface State {
  readonly head: Part;
  readonly declarations: readonly Part[];
  readonly stages: readonly Part[];
  readonly params: Params;
}
/** @internal */
export const EMPTY: State = { head: new Part(""), declarations: [], stages: [], params: {} };

function inlinePart({ head, stages }: State): Part {
  return joined(head.text ? [head, ...stages] : stages, " | ");
}
/** @internal The stages after the names that `let` and `define` gave. */
export function wholePart(state: State): Part {
  const declarations = state.declarations.map((part) => duql`${part};\n`);
  return bound(joined([...declarations, inlinePart(state)], ""), state);
}
function bound(part: Part, { params }: State): Part {
  return new Part(part.text, boundTogether(part.bound, new Map(Object.entries(params))));
}
/** @internal The stages and their values, for a place inside another query. */
export function nestedPart(state: State): Part {
  if (state.declarations.length)
    throw new TypeError("let and define go on the outer query, not on one inside it");
  return bound(inlinePart(state), state);
}
/** @internal */
export function boundTo(state: State, params: Params): State {
  Object.entries(params).forEach(([name, value]) => [named(name), valuePart(value)]);
  return { ...state, params: { ...state.params, ...params } };
}

const pathPart = (path: string | Part): Part =>
  typeof path === "string" ? new Part(pathed(path)) : path;

function namedPart(columns: Named): Part {
  const parts = Object.entries(columns).map(
    ([name, value]) => duql`${named(name)} = ${valuePart(value)}`,
  );
  return joined(parts, ", ");
}

const itemPart = (item: Item): Part =>
  isPlainObject(item) ? namedPart(item as Named) : pathPart(item as Path);
const itemParts = (items: Item | readonly Item[]): Part =>
  joined(([] as Item[]).concat(items as Item).map(itemPart), ", ");
const block = (columns: Named): Part =>
  Object.keys(columns).length ? duql`{ ${namedPart(columns)} }` : new Part("{ }");
const sortParts = (keys: readonly (string | Part)[]): Part =>
  joined(
    keys.map((key) => (typeof key === "string" ? key.replace(/^-?(.*)$/s, signedPath) : key)),
    ", ",
  );
const signedPath = (key: string, path: string) =>
  key.slice(0, key.length - path.length) + pathed(path);
const joinParts = (on: Path | readonly JoinKey[]): Part =>
  joined(
    joinKeys(on).map((key) =>
      Array.isArray(key) ? duql`${pathPart(key[0])} == ${pathPart(key[1])}` : pathPart(key as Path),
    ),
    ", ",
  );

/** `on: [["a", "b"]]` is one key with two names, `on: ["a", "b"]` is two keys. */
const joinKeys = (on: Path | readonly JoinKey[]): readonly JoinKey[] =>
  Array.isArray(on) ? (on as readonly JoinKey[]) : [on as JoinKey];

const listOf = <T>(items: T | readonly T[] | undefined): readonly T[] =>
  items === undefined ? [] : Array.isArray(items) ? items : [items as T];

/**
 * The stages of duql as methods. Each one returns a new query, and nothing runs
 * before `collect()` or `stream()`. Text is a column where a method takes a
 * path, and a string literal where it takes a value.
 */
export abstract class Stages<R, F extends Kind> implements Query {
  /** The type of the rows, for TypeScript only. */
  declare readonly row_: R;

  /** @internal */
  protected readonly state: State;

  /** @internal */
  constructor(state: State) {
    this.state = state;
  }

  /** @internal */
  protected abstract from(state: State): With<F, never>;

  private stage<N = R>(part: Part): With<F, N> {
    return this.from({ ...this.state, stages: [...this.state.stages, part] });
  }
  private declared(part: Part): With<F, R> {
    return this.from({ ...this.state, declarations: [...this.state.declarations, part] });
  }

  /** @internal */
  inline(): Part {
    return nestedPart(this.state);
  }

  /** The duql text of this query. */
  toString(): string {
    return wholePart(this.state).text;
  }

  /** Gives values to `param("name")` and `$name`. They never enter the text. */
  bind(params: Params): With<F, R> {
    return this.from(boundTo(this.state, params));
  }

  /** The rows where the condition is true: an expression, or duql such as `"dur > 5"`. */
  where(condition: Expr<unknown> | string): With<F, R> {
    // The newline ends a comment at the end of the text.
    const end = typeof condition === "string" && condition.includes("#") ? "\n" : "";
    return this.stage(duql`where ${condition}${end}`);
  }

  /** Only these columns, in this order. */
  select<const I extends readonly Item[]>(...items: I): With<F, Flat<ItemsRow<R, I[number]>>> {
    return this.stage(duql`select ${itemParts(items)}`);
  }

  /** Adds or replaces columns. A column can read one before it. */
  derive<const C extends Named>(columns: C): With<F, Flat<Without<R, keyof C> & NamedRow<C>>> {
    return this.stage(duql`derive ${namedPart(columns)}`);
  }

  drop<const K extends string>(...paths: (K | Column<K, unknown>)[]): With<F, Flat<Without<R, K>>> {
    return this.stage(duql`drop ${joined(paths.map(pathPart), ", ")}`);
  }

  /** `rename({ newName: "old" })`. */
  rename<const C extends Readonly<Record<string, string>>>(
    names: C,
  ): With<F, Flat<Without<R, C[keyof C]> & { -readonly [N in keyof C]: Cell<R, C[N]> }>> {
    const parts = Object.entries(names).map(([to, from]) => `${named(to)} = ${pathed(from)}`);
    return this.stage(duql`rename ${joined(parts, ", ")}`);
  }

  /** The first of the rows that show the same values. */
  distinct(): With<F, R>;
  /** One row for each key, with the key columns only. */
  distinct<const I extends readonly Item[]>(...keys: I): With<F, Flat<ItemsRow<R, I[number]>>>;
  distinct(...keys: Item[]): With<F, never> {
    return this.stage(keys.length ? duql`distinct ${itemParts(keys)}` : new Part("distinct"));
  }

  /**
   * One row for each key, with the key and these aggregates:
   * `group("name", { n: fn.count(), total: c("dur").sum() })`. Several keys go
   * in a list.
   */
  group<const I extends Item, const C extends Named>(
    keys: I | readonly I[],
    columns: C,
  ): With<F, Flat<BucketRow<R> & ItemsRow<R, I> & NamedRow<C>>> {
    const head = itemParts(keys as Item | readonly Item[]);
    return this.stage(duql`group ${head}${head.text ? " " : ""}${block(columns)}`);
  }

  /** One row over all rows. */
  agg<const C extends Named>(columns: C): With<F, Flat<BucketRow<R> & NamedRow<C>>> {
    return this.stage(duql`agg ${block(columns)}`);
  }

  /** Every row, with columns that read the rows around it: `{ gap: c("ts").sub(c("ts").lag()) }`. */
  window<const C extends Named>(
    columns: C,
    options: { by?: Item | readonly Item[]; sort?: SortBy<R> | readonly SortBy<R>[] } = {},
  ): With<F, Flat<Without<R, keyof C> & NamedRow<C>>> {
    const by = itemParts(listOf(options.by));
    const sort = sortParts(listOf(options.sort));
    const order = sort.text ? duql`sort ${sort} ` : "";
    return this.stage(duql`window ${by}${by.text ? " " : ""}${order}${block(columns)}`);
  }

  /**
   * The values of `key` as columns. `values` lists them: `["read", "write"]`, or
   * `{ r: "read" }` to name the columns. A later query over the columns needs it.
   */
  pivot(
    key: string | Expr<unknown>,
    columns: Named,
    options: { values?: readonly Operand[] | Named } = {},
  ): With<F, Row> {
    const { values } = options;
    const list = isPlainObject(values)
      ? Object.entries(values as Named).map(([name, v]) => duql`${valuePart(v)} as ${named(name)}`)
      : ((values ?? []) as readonly Operand[]).map(valuePart);
    const only = list.length ? duql` in [${joined(list, ", ")}]` : "";
    return this.stage(duql`pivot ${pathPart(key)}${only} ${block(columns)}`);
  }

  /** One row for each of these columns, its name in `key` and its value in `value`. */
  unpivot<const K extends string, const V extends string>(
    paths: readonly Path[],
    { key, value }: { key: K; value: V },
  ): With<F, Flat<R & { [P in K]: string } & { [P in V]: Value }>> {
    return this.stage(
      duql`unpivot ${joined(paths.map(pathPart), ", ")} as ${named(key)}, ${named(value)}`,
    );
  }

  /** `sort("-dur", "name")`: `-` is from high to low. */
  sort(...keys: SortBy<R>[]): With<F, R> {
    return this.stage(duql`sort ${sortParts(keys)}`);
  }

  /** The first `rows` rows. With `by`, those of each key, in the order of `sort`. */
  take(
    rows: number | Expr<unknown>,
    options: { by?: Item | readonly Item[]; sort?: SortBy<R> | readonly SortBy<R>[] } = {},
  ): With<F, R> {
    const by = itemParts(listOf(options.by));
    const sort = sortParts(listOf(options.sort));
    if (sort.text && !by.text) throw new TypeError("take needs by for its sort; use sort() first");
    return this.stage(
      duql`take ${valuePart(rows)}${by.text ? duql` by ${by}` : ""}${sort.text ? duql` sort ${sort}` : ""}`,
    );
  }

  /** The rows `first` to `last`. The first row is 1, and both are in. */
  takeRange(first: number | Expr<unknown>, last: number | Expr<unknown>): With<F, R> {
    return this.stage(duql`take ${valuePart(first)}..${valuePart(last)}`);
  }

  skip(rows: number | Expr<unknown>): With<F, R> {
    return this.stage(duql`skip ${valuePart(rows)}`);
  }

  /** `amount` rows picked by chance, or that percentage of them. */
  sample(
    amount: number | Expr<unknown>,
    options: { percent?: boolean; seed?: number | Expr<unknown> } = {},
  ): With<F, R> {
    const seed = options.seed === undefined ? "" : duql` seed ${valuePart(options.seed)}`;
    return this.stage(duql`sample ${valuePart(amount)}${options.percent ? "%" : ""}${seed}`);
  }

  /** One row for each element of a list. */
  expand(
    path: Path,
    options: { as?: string; withIndex?: string; keepEmpty?: boolean } = {},
  ): With<F, R & Row> {
    const { as, withIndex, keepEmpty } = options;
    return this.stage(
      duql`expand ${pathPart(path)}${as ? ` as ${named(as)}` : ""}${withIndex ? ` with_index ${named(withIndex)}` : ""}${keepEmpty ? " keep_empty" : ""}`,
    );
  }

  /** A text column for each named group of a regular expression. */
  parse(path: Path, pattern: string | Expr<unknown>): With<F, R & Row> {
    return this.stage(duql`parse ${pathPart(path)} ~ ${valuePart(pattern)}`);
  }

  /** Adds the columns of the row in `side` with the same key. */
  lookup(
    side: string | Query,
    on: Path | readonly JoinKey[],
    options: { how?: "left" | "inner" | "anti"; into?: string } = {},
  ): With<F, R & Row> {
    const { how = "left", into } = options;
    wordOf("how", how, ["left", "inner", "anti"]);
    if (how === "anti" && into) throw new TypeError("lookup with how: anti takes no into");
    return this.stage(
      duql`lookup ${sidePart(side)} on ${joinParts(on)}${how === "left" ? "" : ` ${how}`}${into ? ` into ${named(into)}` : ""}`,
    );
  }

  /** Adds the columns of the row in `side` that is nearest in time. */
  lookupAsof(
    side: string | Query,
    on: Path | readonly JoinKey[],
    time: JoinKey,
    options: {
      direction?: "backward" | "forward" | "nearest";
      within?: number | Expr<unknown>;
    } = {},
  ): With<F, R & Row> {
    const { direction = "backward", within } = options;
    wordOf("direction", direction, ["backward", "forward", "nearest"]);
    const limit = within === undefined ? "" : duql` within ${valuePart(within)}`;
    return this.stage(
      duql`lookup ${sidePart(side)} on ${joinParts(on)} asof ${joinParts([time])}${direction === "backward" ? "" : ` ${direction}`}${limit}`,
    );
  }

  /** Adds the columns of each row in `side` that runs at the same time. */
  lookupOverlap(
    side: string | Query,
    on: Path | readonly JoinKey[],
    options: { into?: string } = {},
  ): With<F, R & Row> {
    return this.stage(
      duql`lookup ${sidePart(side)} on ${joinParts(on)} overlap${options.into ? ` into ${named(options.into)}` : ""}`,
    );
  }

  /** The rows so far, then the rows of another query or row set. */
  union(other: string | Query): With<F, R> {
    return this.stage(duql`union ${sidePart(other)}`);
  }

  /** Ends the query with a function that takes the rows. */
  call(call: Expr<unknown>): With<F, Row> {
    return this.stage(duql`call ${call}`);
  }

  /**
   * The events that start from `begin` up to `end`, in the time unit of the
   * trace. Leave one out for an open side. With `overlap`, also the events that
   * run at some time in the range.
   */
  timeRange(
    begin: number | bigint | Expr<unknown> | undefined,
    end?: number | bigint | Expr<unknown>,
    options: { overlap?: boolean } = {},
  ): With<F, R> {
    if (begin === undefined && end === undefined)
      throw new TypeError("timeRange needs a begin or an end");
    const low = begin === undefined ? "" : duql`${valuePart(begin)} `;
    const high = end === undefined ? "" : duql` ${valuePart(end)}`;
    return this.stage(duql`time_range ${low}..${high}${options.overlap ? " overlap" : ""}`);
  }

  /** The nesting of events in each thread, as `depth` and `parent`. */
  callTree(): With<F, CallTreeRow> {
    return this.stage(new Part("call_tree"));
  }

  /**
   * A time bucket as a key of the next `group` or `agg`. `every` starts a window
   * at each such step, and `fill` adds the buckets with no events.
   */
  bucket<const N extends string = "bucket">(
    width: number | Expr<unknown>,
    options: {
      every?: number | Expr<unknown>;
      at?: number | Expr<unknown>;
      fill?: boolean | "forward" | "linear";
      range?: readonly [low: number | Expr<unknown>, high: number | Expr<unknown>];
      as?: N;
    } = {},
  ): With<F, R & Bucketed<N>> {
    const { every, at, fill, range, as } = options;
    if (range && !fill) throw new TypeError("the range of a bucket needs fill");
    wordOf("fill", fill, [undefined, false, true, "forward", "linear"]);
    return this.stage(
      joined(
        [
          duql`bucket ${valuePart(width)}`,
          ...(every === undefined ? [] : [duql`every ${valuePart(every)}`]),
          ...(at === undefined ? [] : [duql`at ${valuePart(at)}`]),
          ...(fill ? [fill === true ? "fill" : `fill ${fill}`] : []),
          ...(range ? [duql`from ${valuePart(range[0])} to ${valuePart(range[1])}`] : []),
          ...(as ? [`as ${named(as)}`] : []),
        ],
        " ",
      ),
    );
  }

  /** Numbers the bursts of events: a new one starts after `gap` with no event. */
  session<const N extends string = "session">(options: {
    gap: number | Expr<unknown>;
    by?: Item | readonly Item[];
    max?: number | Expr<unknown>;
    as?: N;
  }): With<F, Flat<R & { [P in N]: number | null }>> {
    const { gap, max, as } = options;
    const by = itemParts(listOf(options.by));
    return this.stage(
      duql`session ${by}${by.text ? " " : ""}gap ${valuePart(gap)}${max === undefined ? "" : duql` max ${valuePart(max)}`}${as ? ` as ${named(as)}` : ""}`,
    );
  }

  /** Names a query that later stages can read, as `lookup("name", ...)`. */
  let(name: string, query: Query): With<F, R> {
    return this.declared(duql`let ${named(name)} = ${query.inline()}`);
  }

  /** Names an expression (`fn.name(...)`) or stages (`use("name", ...)`). */
  define(name: string, body: Operand | Query, params: readonly string[] = []): With<F, R> {
    const head = params.length ? `${named(name)}(${params.map(named).join(", ")})` : named(name);
    const isQuery = typeof body === "object" && body !== null && "inline" in body;
    // A field such as `sort` at the start would read as a stage.
    const text = isQuery ? body.inline() : duql`(${valuePart(body)})`;
    return this.declared(duql`def ${head} = ${text}`);
  }

  /** The stages that `define` gave a name. */
  use(name: string, ...args: Operand[]): With<F, Row> {
    return this.stage(duql`${named(name)}(${joined(args.map(valuePart), ", ")})`);
  }
}

type BucketRow<R> = R extends Bucketed<infer N> ? { [P in N]: number | null } : unknown;

export interface CallTreeRow {
  pid: number | null;
  tid: number | null;
  ts: number | null;
  dur: number | null;
  name: string | null;
  depth: number;
  parent: number;
}

const sidePart = (side: string | Query): Part =>
  typeof side === "string" ? new Part(named(side)) : duql`(${side.inline()})`;

interface PipeKind extends Kind {
  readonly type: Pipe<this["row"]>;
}

/** A query inside another one: a side of a lookup, a union or a sub-query. */
export class Pipe<R = Row> extends Stages<R, PipeKind> {
  /** Stages with no source, for `define`. */
  constructor();
  /** @internal */
  constructor(state: State);
  constructor(state: State = EMPTY) {
    super(state);
  }
  /** @internal */
  protected from(state: State): Pipe<never> {
    return new Pipe(state);
  }
}

/** The rows of a row set or of a `let`, such as `rowset("data")`. */
export function rowset(name: string): Pipe {
  return new Pipe({ ...EMPTY, head: new Part(`from ${named(name)}`) });
}

const fileNames = new WeakMap<File | URL, string>();
let fileCount = 0;

/** The events of other files: `union(source(file))`. */
export function source(...files: (File | URL)[]): Pipe {
  if (!files.length) throw new TypeError("source needs a file");
  const parts = files.map((file) => {
    let name = fileNames.get(file);
    if (!name) fileNames.set(file, (name = `__file_${++fileCount}`));
    const only: Bound = new Map([[name, file]]);
    return new Part(`$${name}`, only);
  });
  return new Pipe({ ...EMPTY, head: duql`from ${joined(parts, ", ")}` });
}
