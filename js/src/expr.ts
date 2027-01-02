// SPDX-License-Identifier: MIT

/** A value of a cell. A missing value is null. */
export type Value = null | boolean | number | bigint | string | Value[] | { [name: string]: Value };
export type Row = Record<string, Value>;

type Scalar = boolean | number | bigint | string;
/** A value for `$name` in duql. A list is for `x in $name`. */
export type Param = Scalar | readonly Scalar[];

/** @internal What each `$name` of a text stands for, as far as it is known. */
export type Bound = ReadonlyMap<string, Param | File | URL>;
const NOTHING: Bound = new Map();

/** A piece of duql text. Made with {@link duql}, never by hand. */
export class Part {
  readonly text: string;
  /** @internal */
  readonly bound: Bound;

  /** @internal */
  constructor(text: string, bound: Bound = NOTHING) {
    this.text = text;
    this.bound = bound;
  }

  toString(): string {
    return this.text;
  }
}

/** @internal Joins text and parts to one part that knows the values of all. */
export function duql(strings: TemplateStringsArray, ...items: (string | Part)[]): Part {
  let text = strings[0]!;
  items.forEach((item, i) => (text += String(item) + strings[i + 1]!));
  return new Part(text, boundOf(items));
}

/** @internal */
export function joined(items: readonly (string | Part)[], separator: string): Part {
  return new Part(items.join(separator), boundOf(items));
}

function boundOf(items: readonly (string | Part)[]): Bound {
  const maps = items.flatMap((item) => (item instanceof Part && item.bound.size ? item.bound : []));
  return maps.length > 1 ? maps.reduce(boundTogether) : (maps[0] ?? NOTHING);
}

/** @internal All values of both. One name cannot stand for two of them. */
export function boundTogether(a: Bound, b: Bound): Bound {
  const all = new Map(a);
  for (const [name, value] of b) {
    if (all.has(name) && !isSame(all.get(name)!, value))
      throw new TypeError(`$${name} has two values in this query; give one of them another name`);
    all.set(name, value);
  }
  return all;
}
const isSame = (a: Param | File | URL, b: Param | File | URL): boolean =>
  a === b || (Array.isArray(a) && Array.isArray(b) && quotedList(a) === quotedList(b));
const quotedList = (list: readonly Scalar[]): string => valuePart(list).text;

/** What a literal of duql can be. */
export type Literal = null | boolean | number | bigint | string | readonly Literal[];
/** A literal, or an expression. Text is a string literal here, not a column. */
export type Operand = Literal | Expr<unknown> | readonly Operand[];

/** What `==` and the other comparisons of an expression of type T take. */
export type Comparable<T> =
  | Expr<unknown>
  | null
  | (NonNullable<T> extends number | bigint
      ? number | bigint
      : NonNullable<T> extends string
        ? string
        : Literal);

const ESCAPES: Record<string, string> = {
  "\\": "\\\\",
  '"': '\\"',
  "\n": "\\n",
  "\t": "\\t",
  "\r": "\\r",
};

/** @internal `text` as a duql string that reads back as exactly `text`. */
export function quoted(text: string): string {
  const escaped = text.replace(
    // eslint-disable-next-line no-control-regex
    /[\\"\u0000-\u001f\u007f]/g,
    (ch) => ESCAPES[ch] ?? `\\u${ch.charCodeAt(0).toString(16).padStart(4, "0")}`,
  );
  return `"${escaped}"`;
}

/** @internal */
export function valuePart(value: Operand): Part {
  if (value instanceof Part) return value;
  if (Array.isArray(value)) return duql`[${joined(value.map(valuePart), ", ")}]`;
  if (typeof value === "string") return new Part(quoted(value));
  if (typeof value === "number" && !Number.isFinite(value))
    throw new RangeError("a duql number must be finite");
  if (value === null || ["boolean", "number", "bigint"].includes(typeof value))
    return new Part(String(value));
  throw new TypeError(`no duql literal for ${typeof value}`);
}

const NAME = /^[A-Za-z_]\w*$/;
/** A first key that duql reads as something else. The other keywords are syntax errors. */
const LITERAL = /^(?:true|false|null)\b/i;
const PATH =
  /^(?:\.(?:\[(?:0|-?[1-9]\d*)\])*|(?:\^\.|\.)?(?:[A-Za-z_]\w*|`[^`]+`)(?:\.(?:\w+|`[^`]+`|\*)|\[(?:0|-?[1-9]\d*)\])*)$/;

/** @internal `name`, which goes into the text as it is. */
export function named(name: string): string {
  if (!NAME.test(name))
    throw new TypeError(`${JSON.stringify(name)} is no duql name: use letters, digits and _`);
  return name;
}
/** @internal A word of `option`, which goes into the text as it is. */
export function wordOf<T>(option: string, word: T, all: readonly T[]): T {
  if (!all.includes(word))
    throw new RangeError(`${option} is ${all.join(" or ")}, not ${String(word)}`);
  return word;
}
/** @internal `path`, which goes into the text as it is. */
export function pathed(path: string): string {
  if (!PATH.test(path))
    throw new TypeError(
      `${JSON.stringify(path)} is no duql field; put a key with other characters in backticks`,
    );
  if (LITERAL.test(path))
    throw new TypeError(`${path} is a value in duql; put the key in backticks`);
  return path;
}

/** Where the nulls of a sort key go. Last when it is left out. */
export interface SortOptions {
  nulls?: "first" | "last";
}

/** A sort key with its direction. */
export class SortKey extends Part {
  declare private readonly kind: "sort key";
}

/** The functions that take a column first, so `c("dur").sum()` is `sum(dur)`. */
export interface ColumnFunctions<T> {
  // Aggregates
  count(): Expr<number>;
  countDistinct(): Expr<number>;
  sum(): Expr<number | null>;
  mean(): Expr<number | null>;
  var(): Expr<number | null>;
  std(): Expr<number | null>;
  quantile(q: number | Expr<unknown>): Expr<number | null>;
  min(...others: Operand[]): Expr<T | null>;
  max(...others: Operand[]): Expr<T | null>;
  first(): Expr<T | null>;
  last(): Expr<T | null>;
  argMax(by: Expr<unknown>): Expr<T | null>;
  argMin(by: Expr<unknown>): Expr<T | null>;
  collect(): Expr<Value[]>;
  histogram(): Expr<Value[] | null>;
  sketch(): Expr<string | null>;
  merge(): Expr<string | null>;
  // Window functions
  lag(rows?: number | Expr<unknown>, otherwise?: Operand): Expr<T | null>;
  lead(rows?: number | Expr<unknown>, otherwise?: Operand): Expr<T | null>;
  nth(row: number | Expr<unknown>): Expr<T | null>;
  fillForward(): Expr<T | null>;
  runningSum(): Expr<number | null>;
  runningMin(): Expr<number | null>;
  runningMax(): Expr<number | null>;
  runningMean(): Expr<number | null>;
  // Numbers
  abs(): Expr<number | null>;
  floor(): Expr<number | null>;
  ceil(): Expr<number | null>;
  round(digits?: number): Expr<number | null>;
  log(): Expr<number | null>;
  exp(): Expr<number | null>;
  pow(exponent: Operand): Expr<number | null>;
  // Text
  lower(): Expr<string | null>;
  upper(): Expr<string | null>;
  trim(): Expr<string | null>;
  startsWith(text: string | Expr<unknown>): Expr<boolean>;
  endsWith(text: string | Expr<unknown>): Expr<boolean>;
  contains(item: Operand): Expr<boolean>;
  substr(start: Operand, length?: Operand): Expr<string | null>;
  replace(from: Operand, to: Operand): Expr<string | null>;
  regexReplace(pattern: string | Expr<unknown>, to: string | Expr<unknown>): Expr<string | null>;
  extract(pattern: string | Expr<unknown>, group?: number | string): Expr<string | null>;
  split(separator: string | Expr<unknown>): Expr<Value[] | null>;
  // Arrays and objects
  len(): Expr<number | null>;
  slice(from: Operand, to?: Operand): Expr<Value[] | null>;
  indexOf(item: Operand): Expr<number | null>;
  sort(): Expr<Value[] | null>;
  unique(): Expr<Value[] | null>;
  flatten(): Expr<Value[] | null>;
  join(separator: string | Expr<unknown>): Expr<string | null>;
  keys(): Expr<Value[] | null>;
  values(): Expr<Value[] | null>;
  // Types
  exists(): Expr<boolean>;
  int(): Expr<number | null>;
  float(): Expr<number | null>;
  string(): Expr<string | null>;
  json(): Expr<string>;
  parseJson(): Expr<Value>;
  type(): Expr<string>;
  // Time
  /** This number, counted in `unit`, as a time of the trace. */
  asTime(unit: "ns" | "us" | "ms" | "s"): Expr<number | null>;
  toSeconds(): Expr<number | null>;
  bin(width: number | Expr<unknown>): Expr<number | null>;
  datePart(part: string | Expr<unknown>): Expr<number | null>;
  formatTime(format: string | Expr<unknown>): Expr<string | null>;
}

/** @internal Each name once, so the list cannot miss one of the interface. */
export const COLUMN_FUNCTIONS: Record<keyof ColumnFunctions<unknown>, true> = {
  count: true,
  countDistinct: true,
  sum: true,
  mean: true,
  var: true,
  std: true,
  quantile: true,
  min: true,
  max: true,
  first: true,
  last: true,
  argMax: true,
  argMin: true,
  collect: true,
  histogram: true,
  sketch: true,
  merge: true,
  lag: true,
  lead: true,
  nth: true,
  fillForward: true,
  runningSum: true,
  runningMin: true,
  runningMax: true,
  runningMean: true,
  abs: true,
  floor: true,
  ceil: true,
  round: true,
  log: true,
  exp: true,
  pow: true,
  lower: true,
  upper: true,
  trim: true,
  startsWith: true,
  endsWith: true,
  contains: true,
  substr: true,
  replace: true,
  regexReplace: true,
  extract: true,
  split: true,
  len: true,
  slice: true,
  indexOf: true,
  sort: true,
  unique: true,
  flatten: true,
  join: true,
  keys: true,
  values: true,
  exists: true,
  int: true,
  float: true,
  string: true,
  json: true,
  parseJson: true,
  type: true,
  asTime: true,
  toSeconds: true,
  bin: true,
  datePart: true,
  formatTime: true,
};

/** An expression of duql. Every method returns a new one. */
// eslint-disable-next-line @typescript-eslint/no-unsafe-declaration-merging
export class Expr<T = Value> extends Part {
  /** The type of the values, for TypeScript only. */
  declare readonly type_: T;

  private with<U = T>(operator: string, other: Operand): Expr<U> {
    return wrap(duql`${this} ${operator} ${valuePart(other)}`);
  }
  private is(what: string): Expr<boolean> {
    return wrap(duql`${this} is ${what}`);
  }

  eq(other: Comparable<T>): Expr<boolean> {
    return this.with("==", other);
  }
  ne(other: Comparable<T>): Expr<boolean> {
    return this.with("!=", other);
  }
  lt(other: Comparable<T>): Expr<boolean> {
    return this.with("<", other);
  }
  le(other: Comparable<T>): Expr<boolean> {
    return this.with("<=", other);
  }
  gt(other: Comparable<T>): Expr<boolean> {
    return this.with(">", other);
  }
  ge(other: Comparable<T>): Expr<boolean> {
    return this.with(">=", other);
  }
  between(low: Comparable<T>, high: Comparable<T>): Expr<boolean> {
    return wrap(duql`${this} between ${valuePart(low)} and ${valuePart(high)}`);
  }
  notBetween(low: Comparable<T>, high: Comparable<T>): Expr<boolean> {
    return wrap(duql`${this} not between ${valuePart(low)} and ${valuePart(high)}`);
  }

  and(other: Expr<unknown>): Expr<boolean> {
    return this.with("and", other);
  }
  or(other: Expr<unknown>): Expr<boolean> {
    return this.with("or", other);
  }
  not(): Expr<boolean> {
    return wrap(duql`not ${this}`);
  }

  add(other: Operand): Expr<number | null> {
    return this.with("+", other);
  }
  sub(other: Operand): Expr<number | null> {
    return this.with("-", other);
  }
  mul(other: Operand): Expr<number | null> {
    return this.with("*", other);
  }
  div(other: Operand): Expr<number | null> {
    return this.with("/", other);
  }
  /** Division rounded down. */
  floorDiv(other: Operand): Expr<number | null> {
    return this.with("//", other);
  }
  mod(other: Operand): Expr<number | null> {
    return this.with("%", other);
  }
  neg(): Expr<number | null> {
    return wrap(duql`-${factor(this)}`);
  }

  /** This value, or `other` where this one is missing or null. */
  coalesce(other: Operand): Expr<NonNullable<T> | Value> {
    return wrap(duql`${factor(this)} ?? ${factor(valuePart(other))}`);
  }

  /** In a list, in the only column of a {@link Pipe}, or in `param("p")`. */
  isIn(values: readonly Operand[] | Expr<unknown> | Query): Expr<boolean> {
    return this.with("in", setOf(values));
  }
  notIn(values: readonly Operand[] | Expr<unknown> | Query): Expr<boolean> {
    return this.with("not in", setOf(values));
  }

  /** SQL `like`: `%` is any text, `_` is one character. */
  like(pattern: string | Expr<unknown>, options: { escape?: string } = {}): Expr<boolean> {
    return this.likeWith("like", pattern, options);
  }
  ilike(pattern: string | Expr<unknown>, options: { escape?: string } = {}): Expr<boolean> {
    return this.likeWith("ilike", pattern, options);
  }
  notLike(pattern: string | Expr<unknown>, options: { escape?: string } = {}): Expr<boolean> {
    return this.likeWith("not like", pattern, options);
  }
  notIlike(pattern: string | Expr<unknown>, options: { escape?: string } = {}): Expr<boolean> {
    return this.likeWith("not ilike", pattern, options);
  }
  private likeWith(
    operator: string,
    pattern: string | Expr<unknown>,
    { escape }: { escape?: string },
  ): Expr<boolean> {
    const end = escape === undefined ? "" : ` escape ${quoted(escape)}`;
    return wrap(duql`${this} ${operator} ${valuePart(pattern)}${end}`);
  }

  regex(pattern: string | Expr<unknown>): Expr<boolean> {
    return this.with("~", pattern);
  }
  iregex(pattern: string | Expr<unknown>): Expr<boolean> {
    return this.with("~*", pattern);
  }
  notRegex(pattern: string | Expr<unknown>): Expr<boolean> {
    return this.with("!~", pattern);
  }
  notIregex(pattern: string | Expr<unknown>): Expr<boolean> {
    return this.with("!~*", pattern);
  }

  /** Whether the text holds `text`, in any case. With `any`, for a list of texts. */
  icontains(text: string, options: { any?: boolean } = {}): Expr<boolean> {
    return wrap(duql`${quoted(text)} in ${options.any ? duql`any(${this})` : this}`);
  }
  notIcontains(text: string, options: { any?: boolean } = {}): Expr<boolean> {
    return wrap(duql`${quoted(text)} not in ${options.any ? duql`any(${this})` : this}`);
  }

  isNull(): Expr<boolean> {
    return this.is("null");
  }
  isNotNull(): Expr<boolean> {
    return this.is("not null");
  }
  /** Whether the record has no such field. A field that holds null is not missing. */
  isMissing(): Expr<boolean> {
    return this.is("missing");
  }
  isNotMissing(): Expr<boolean> {
    return this.is("not missing");
  }

  /** The element `index` of a list field. */
  at(index: number | Expr<unknown>): Expr<Value> {
    if (!PATH.test(this.text)) throw new TypeError("an index follows a field");
    return made(duql`${this}[${valuePart(index)}]`);
  }
  /** `path` of the row in the row set `rowset` whose `key` is this value. */
  ref(rowset: string, path: string, key?: string): Expr<Value> {
    const at = key ? `(${pathed(key)})` : "";
    return wrap(duql`${factor(this)} -> ${named(rowset)}${at}.${pathed(path)}`);
  }
  /** The frame of a window function: the last `rows` rows, or a width of the sort key. */
  over(frame: { rows: number } | number | Expr<unknown>): Expr<T> {
    if (typeof frame === "object" && !(frame instanceof Part))
      return wrap(duql`${this} over ${valuePart(frame.rows)} rows`);
    return wrap(duql`${this} over ${valuePart(frame)}`);
  }

  asc(options: SortOptions = {}): SortKey {
    return sortKey(this, options);
  }
  desc(options: SortOptions = {}): SortKey {
    return sortKey(duql`-${factor(this)}`, options);
  }
}

export interface Expr<T> extends ColumnFunctions<T> {}

function sortKey(key: Part, { nulls }: SortOptions): SortKey {
  const end = nulls ? ` nulls ${wordOf("nulls", nulls, ["first", "last"])}` : "";
  const all = duql`${key}${end}`;
  return new SortKey(all.text, all.bound);
}

/** @internal */
export function made<T>(part: Part): Expr<T> {
  return new Expr<T>(part.text, part.bound);
}
function wrap<T>(part: Part): Expr<T> {
  return made(duql`(${part})`);
}
/** A negative literal needs brackets where duql takes no `-`. */
const factor = (part: Part): Part => (part.text.startsWith("-") ? wrap(part) : part);

/** A query that can stand inside another one. */
export interface Query {
  /** The type of the rows, for TypeScript only. */
  readonly row_: unknown;
  /** @internal */
  inline(): Part;
}

function setOf(values: readonly Operand[] | Expr<unknown> | Query): Operand {
  return "inline" in values ? made(duql`(${values.inline()})`) : values;
}

const snakeCase = (name: string) => name.replace(/[A-Z]/g, (ch) => `_${ch.toLowerCase()}`);

function called(name: string, args: readonly unknown[]): Expr<never> {
  const parts: Part[] = [];
  const count = args.findLastIndex((arg) => arg !== undefined) + 1;
  args.slice(0, count).forEach((arg, i) => {
    if (arg === undefined) throw new TypeError(`argument ${i} of ${name} is left out`);
    if (i === count - 1 && isPlainObject(arg))
      for (const [key, value] of Object.entries(arg))
        parts.push(duql`${named(key)} = ${valuePart(value as Operand)}`);
    else parts.push(valuePart(arg as Operand));
  });
  if (!/^[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*$/.test(name))
    throw new TypeError(`${JSON.stringify(name)} is no duql function`);
  return made(duql`${name}(${joined(parts, ", ")})`);
}

/** @internal */
export function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null) return false;
  const type: unknown = Object.getPrototypeOf(value);
  return type === Object.prototype || type === null;
}

for (const name of Object.keys(COLUMN_FUNCTIONS))
  Object.defineProperty(Expr.prototype, name, {
    value(this: Expr, ...args: unknown[]) {
      return called(snakeCase(name), [this, ...args]);
    },
  });

/** A call of a duql function. An object at the end holds the named arguments. */
export type Call<T = Value> = (...args: (Operand | Record<string, Operand>)[]) => Expr<T>;

/** The functions with no column in front. Every other name works too. */
export interface Functions {
  /** The rows, or the values of a column that are not null. */
  count: Call<number>;
  countIf: Call<number>;
  busy: Call<number | null>;
  concurrency: Call<number | null>;
  utilization: Call<number | null>;
  active: Call<number | null>;
  rowNumber: Call<number>;
  rank: Call<number>;
  denseRank: Call<number>;
  percentRank: Call<number>;
  cumeDist: Call<number>;
  ntile: Call<number>;
  runningCount: Call<number>;
  concat: Call<string>;
  any: Call;
  all: Call;
  // `any` lets a caller name the type of a function that is not listed.
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [name: string]: Call<any>;
}

/**
 * Calls a duql function: `fn.count()`, `fn.countIf(c("dur").gt(5))`. A name in
 * camel case is the snake case name of duql. `fn("my_function")` takes it as it is.
 */
export const fn = new Proxy(
  (name: string): Call =>
    (...args) =>
      called(name, args),
  {
    get: (target, name) =>
      typeof name === "string"
        ? (...args: unknown[]) => called(snakeCase(name), args)
        : Reflect.get(target, name),
  },
) as Functions & ((name: string) => Call);

/** The fields that every DFTracer event can have. Any other field works too. */
export interface EventFields {
  name: string | null;
  cat: string | null;
  pid: number | null;
  tid: number | null;
  ts: number | null;
  dur: number | null;
}

/** A field with its name, so that TypeScript knows the column it gives. */
export class Column<K extends string = string, T = Value> extends Expr<T> {
  declare readonly name_: K;
}

/**
 * A field of a record, as duql writes it: `c("dur")`, `c("args.size")`,
 * `c("hosts[0]")`. In `fn.any` and `fn.all`, `c(".")` is the element and
 * `c("^.x")` is a field of the row around it.
 */
export function c<const K extends string>(
  path: K,
): Column<K, K extends keyof EventFields ? EventFields[K] : Value> {
  return new Column(pathed(path));
}

/** A literal where duql needs an expression, such as `lit(1).sub(c("x"))`. */
export function lit<T extends Literal>(value: T): Expr<T> {
  return made(valuePart(value));
}

/** The value that `bind({name: ...})` gives to `$name`. */
export function param(name: string): Expr<Value> {
  return new Expr(`$${named(name)}`);
}

const DURATION_UNITS = ["ns", "us", "ms", "s", "m", "h", "d"] as const;
export type DurationUnit = (typeof DURATION_UNITS)[number];

/** A length of time in the unit of any trace: `duration(250, "ms")`. */
export function duration(amount: number, unit: DurationUnit): Expr<number> {
  if (!(amount >= 0)) throw new RangeError("a duration is not negative");
  return made(duql`${valuePart(amount)}${wordOf("the unit of a duration", unit, DURATION_UNITS)}`);
}

/** Several values as one, for `tuple(c("a"), c("b")).isIn([tuple(1, 2)])`. */
export function tuple(...items: Operand[]): Expr<Value[]> {
  return made(duql`(${joined(items.map(valuePart), ", ")})`);
}

/** The value of the first condition that is true, else `otherwise`. */
export function caseOf(
  pairs: readonly (readonly [condition: Operand, value: Operand])[],
  otherwise: Operand = null,
): Expr<Value> {
  return called("case", [...pairs.flat(), otherwise]);
}

/** The only value of a query of one row and one column. */
export function sub(query: Query): Expr<Value> {
  return made(duql`(${query.inline()})`);
}
