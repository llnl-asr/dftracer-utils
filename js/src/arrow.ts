// SPDX-License-Identifier: MIT
// Reads the Arrow IPC stream format: https://arrow.apache.org/docs/format/Columnar.html
// The field numbers are those of Schema.fbs and Message.fbs.
import type { Value } from "./expr.ts";

const TEXT = new TextDecoder("utf-8", { ignoreBOM: true });

/** One table of a FlatBuffers message. */
class Table {
  private readonly view: DataView;
  private readonly at: number;

  constructor(view: DataView, at: number) {
    this.view = view;
    this.at = at;
  }
  static root(view: DataView): Table {
    return new Table(view, view.getUint32(0, true));
  }

  private field(index: number): number {
    const table = this.at - this.view.getInt32(this.at, true);
    const slot = 4 + 2 * index;
    const offset =
      slot < this.view.getUint16(table, true) ? this.view.getUint16(table + slot, true) : 0;
    return offset && this.at + offset;
  }
  private target(at: number): number {
    return at + this.view.getUint32(at, true);
  }

  byte(index: number, otherwise = 0): number {
    const at = this.field(index);
    return at ? this.view.getUint8(at) : otherwise;
  }
  short(index: number, otherwise = 0): number {
    const at = this.field(index);
    return at ? this.view.getInt16(at, true) : otherwise;
  }
  int(index: number, otherwise = 0): number {
    const at = this.field(index);
    return at ? this.view.getInt32(at, true) : otherwise;
  }
  long(index: number): number {
    const at = this.field(index);
    return at ? Number(this.view.getBigInt64(at, true)) : 0;
  }
  table(index: number): Table | undefined {
    const at = this.field(index);
    return at ? new Table(this.view, this.target(at)) : undefined;
  }
  text(index: number): string {
    const at = this.field(index);
    if (!at) return "";
    const from = this.target(at);
    const { buffer, byteOffset } = this.view;
    return TEXT.decode(
      new Uint8Array(buffer, byteOffset + from + 4, this.view.getUint32(from, true)),
    );
  }
  tables(index: number): Table[] {
    const at = this.field(index);
    if (!at) return [];
    const from = this.target(at);
    return Array.from(
      { length: this.view.getUint32(from, true) },
      (_, i) => new Table(this.view, this.target(from + 4 + 4 * i)),
    );
  }
  /** A list of structs that hold two 64-bit numbers. */
  pairs(index: number): [number, number][] {
    const at = this.field(index);
    if (!at) return [];
    const from = this.target(at);
    return Array.from({ length: this.view.getUint32(from, true) }, (_, i) => [
      Number(this.view.getBigInt64(from + 4 + 16 * i, true)),
      Number(this.view.getBigInt64(from + 12 + 16 * i, true)),
    ]);
  }
}

type Numbers =
  | Int8Array
  | Int16Array
  | Int32Array
  | Uint8Array
  | Uint16Array
  | Uint32Array
  | BigInt64Array
  | BigUint64Array
  | Float32Array
  | Float64Array;
type NumbersClass = new (buffer: ArrayBuffer, at: number, length: number) => Numbers;

/** How the values of a column lie in memory. */
type Layout =
  | { kind: "null" | "bool" | "half" | "struct" | "map" }
  | { kind: "number"; array: NumbersClass & { BYTES_PER_ELEMENT: number }; isWhole: boolean }
  | { kind: "text" | "json" | "bytes" | "list"; isLarge: boolean }
  | { kind: "fixed bytes" | "fixed list"; size: number }
  | { kind: "decimal"; words: number; scale: number };

export interface Field {
  readonly name: string;
  readonly layout: Layout;
  readonly children: readonly Field[];
}

const INTEGERS = {
  8: [Uint8Array, Int8Array],
  16: [Uint16Array, Int16Array],
  32: [Uint32Array, Int32Array],
  64: [BigUint64Array, BigInt64Array],
} as const;

const wholeNumber = (bits: number, isSigned = true): Layout => ({
  kind: "number",
  array: INTEGERS[bits as keyof typeof INTEGERS][isSigned ? 1 : 0],
  isWhole: true,
});

const isJson = (field: Table): boolean =>
  field
    .tables(6)
    .some((pair) => pair.text(0) === "ARROW:extension:name" && pair.text(1) === "arrow.json");

function layoutOf(field: Table): Layout {
  const id = field.byte(2);
  const type = field.table(3);
  if (type)
    switch (id) {
      case 1:
        return { kind: "null" };
      case 2:
        return wholeNumber(type.int(0), type.byte(1) !== 0);
      case 3: {
        const precision = type.short(0);
        if (precision === 0) return { kind: "half" };
        return {
          kind: "number",
          array: precision === 1 ? Float32Array : Float64Array,
          isWhole: false,
        };
      }
      case 4:
      case 19:
        return { kind: "bytes", isLarge: id === 19 };
      case 5:
      case 20:
        return { kind: isJson(field) ? "json" : "text", isLarge: id === 20 };
      case 6:
        return { kind: "bool" };
      case 7:
        return { kind: "decimal", words: type.int(2, 128) / 64, scale: type.int(1) };
      case 8: // Date: days, or milliseconds when the unit is left out
        return wholeNumber(type.short(0, 1) === 0 ? 32 : 64);
      case 9: // Time
        return wholeNumber(type.int(1, 32));
      case 10: // Timestamp
      case 18: // Duration
        return wholeNumber(64);
      case 12:
      case 21:
        return { kind: "list", isLarge: id === 21 };
      case 13:
        return { kind: "struct" };
      case 15:
        return { kind: "fixed bytes", size: type.int(0) };
      case 16:
        return { kind: "fixed list", size: type.int(0) };
      case 17:
        return { kind: "map" };
    }
  throw new TypeError(`column ${field.text(0)} has the Arrow type ${id}, which is not supported`);
}

function fieldOf(field: Table): Field {
  const name = field.text(0);
  if (field.table(4)) throw new TypeError(`column ${name} is a dictionary, which is not supported`);
  return { name, layout: layoutOf(field), children: field.tables(5).map(fieldOf) };
}

/** Whether whole numbers of any size come as bigint. */
export type Exact = boolean;

/** The values of one column in one batch. */
export interface Cells {
  readonly length: number;
  isNull(row: number): boolean;
  /** Not for a row that is null. */
  value(row: number, exact: Exact): Value;
  /** The numbers as they lie in memory, for a column of numbers. */
  readonly numbers?: Numbers;
}

export interface Batch {
  readonly length: number;
  readonly columns: readonly Cells[];
}

/** `value` as a number, which must hold it exactly. */
export function safeNumber(value: bigint | number): number {
  const number = Number(value);
  if (typeof value === "bigint" && !Number.isSafeInteger(number)) throw new UnsafeNumber(value);
  return number;
}
export class UnsafeNumber extends RangeError {
  constructor(value: bigint | string) {
    super(`${value} does not fit in a JavaScript number`);
  }
}

function parsedJson(text: string, exact: Exact): Value {
  // A number of fewer digits always fits.
  if (!/\d{16}/.test(text)) return JSON.parse(text) as Value;
  const reviver = (_: string, value: unknown, context?: { source?: string }) => {
    if (typeof value !== "number" || Math.abs(value) <= Number.MAX_SAFE_INTEGER) return value;
    const source = context?.source ?? String(value);
    if (!/^-?\d+$/.test(source)) return value;
    if (!exact) throw new UnsafeNumber(source);
    return BigInt(source);
  };
  return JSON.parse(text, reviver) as Value;
}

function halfFloat(bits: number): number {
  const sign = bits & 0x8000 ? -1 : 1;
  const exponent = (bits >> 10) & 31;
  const fraction = bits & 1023;
  if (exponent === 31) return fraction ? NaN : sign * Infinity;
  return exponent
    ? sign * 2 ** (exponent - 15) * (1 + fraction / 1024)
    : sign * 2 ** -14 * (fraction / 1024);
}

function decimalText(words: BigUint64Array, scale: number): string {
  let value = 0n;
  for (let i = words.length - 1; i >= 0; i--) value = (value << 64n) | words[i]!;
  value = BigInt.asIntN(64 * words.length, value);
  if (scale < 0) return String(value * 10n ** BigInt(-scale));
  const digits = String(value < 0n ? -value : value).padStart(scale + 1, "0");
  const point = digits.length - scale;
  return `${value < 0n ? "-" : ""}${digits.slice(0, point)}${scale > 0 ? `.${digits.slice(point)}` : ""}`;
}

/** Reads the columns of one batch, in the order that Arrow stores them. */
class BatchReader {
  private readonly body: Uint8Array<ArrayBuffer>;
  private readonly nodes: [number, number][];
  private readonly buffers: [number, number][];
  private node = 0;
  private buffer = 0;

  constructor(header: Table, body: Uint8Array<ArrayBuffer>) {
    if (header.table(3)) throw new TypeError("a compressed Arrow batch is not supported");
    this.body = body;
    this.nodes = header.pairs(1);
    this.buffers = header.pairs(2);
  }

  private bytes(): Uint8Array<ArrayBuffer> {
    const [at, length] = this.buffers[this.buffer++]!;
    return this.body.subarray(at, at + length);
  }
  private array<T extends Numbers>(
    type: (new (buffer: ArrayBuffer, at: number, length: number) => T) & {
      BYTES_PER_ELEMENT: number;
    },
  ): T {
    const bytes = this.bytes();
    const length = Math.floor(bytes.length / type.BYTES_PER_ELEMENT);
    return new type(bytes.buffer, bytes.byteOffset, length);
  }
  private offsets(isLarge: boolean): (row: number) => number {
    if (!isLarge) {
      const offsets = this.array(Int32Array);
      return (row) => offsets[row] ?? 0;
    }
    const offsets = this.array(BigInt64Array);
    return (row) => Number(offsets[row] ?? 0n);
  }

  read({ name, layout, children }: Field): Cells {
    const [length, nulls] = this.nodes[this.node++]!;
    if (layout.kind === "null") return { length, isNull: () => true, value: () => null };
    const validity = this.bytes();
    const isNull =
      nulls === 0 || validity.length === 0
        ? () => false
        : (row: number) => (validity[row >> 3]! & (1 << (row & 7))) === 0;
    const cells = (value: Cells["value"]): Cells => ({ length, isNull, value });
    const nested = (child: Cells) => (row: number, exact: Exact) =>
      child.isNull(row) ? null : child.value(row, exact);

    switch (layout.kind) {
      case "bool": {
        const bits = this.bytes();
        return cells((row) => (bits[row >> 3]! & (1 << (row & 7))) !== 0);
      }
      case "number": {
        const numbers = this.array(layout.array as never) as Numbers;
        const value = (row: number, exact: Exact): Value => {
          const number = numbers[row]!;
          if (!layout.isWhole) return number;
          return exact ? BigInt(number) : safeNumber(number);
        };
        return { ...cells(value), numbers };
      }
      case "half": {
        const bits = this.array(Uint16Array);
        const numbers = Float64Array.from({ length }, (_, row) => halfFloat(bits[row]!));
        return { ...cells((row) => numbers[row]!), numbers };
      }
      case "decimal": {
        const words = this.array(BigUint64Array);
        const { words: width, scale } = layout;
        return cells((row) => decimalText(words.subarray(row * width, (row + 1) * width), scale));
      }
      case "fixed bytes": {
        const bytes = this.bytes();
        const { size } = layout;
        return cells((row) => [...bytes.subarray(row * size, (row + 1) * size)]);
      }
      case "bytes":
      case "text":
      case "json": {
        const offset = this.offsets(layout.isLarge);
        const bytes = this.bytes();
        if (layout.kind === "bytes")
          return cells((row) => [...bytes.subarray(offset(row), offset(row + 1))]);
        // One decode of all is much faster than one for each row, and it
        // keeps the offsets when each character is one byte.
        const from = offset(0);
        const all = TEXT.decode(bytes.subarray(from, offset(length)));
        const isAscii = all.length === offset(length) - from;
        const text = (row: number) =>
          isAscii
            ? all.slice(offset(row) - from, offset(row + 1) - from)
            : TEXT.decode(bytes.subarray(offset(row), offset(row + 1)));
        return cells(layout.kind === "text" ? text : (row, exact) => parsedJson(text(row), exact));
      }
      case "list":
      case "map":
      case "fixed list": {
        const offset =
          layout.kind === "fixed list"
            ? (row: number) => row * layout.size
            : this.offsets(layout.kind === "list" && layout.isLarge);
        const item = nested(this.read(children[0]!));
        const list = (row: number, exact: Exact) => {
          const from = offset(row);
          return Array.from({ length: offset(row + 1) - from }, (_, i) => item(from + i, exact));
        };
        if (layout.kind !== "map") return cells(list);
        return cells((row, exact) =>
          Object.fromEntries(
            list(row, exact).map((entry) => {
              const [key, value] = Object.values(entry as Record<string, Value>);
              return [String(key), value!];
            }),
          ),
        );
      }
      case "struct": {
        const items = children.map((child) => [child.name, nested(this.read(child))] as const);
        return cells((row, exact) =>
          Object.fromEntries(items.map(([key, value]) => [key, value(row, exact)])),
        );
      }
    }
    throw new TypeError(`column ${name} has an unknown layout`);
  }
}

/** The columns and the batches of an Arrow IPC stream. */
export function readArrow(stream: Uint8Array<ArrayBuffer>): { fields: Field[]; batches: Batch[] } {
  const view = new DataView(stream.buffer, stream.byteOffset, stream.byteLength);
  let fields: Field[] = [];
  const batches: Batch[] = [];
  for (let at = 0; at + 8 <= stream.length;) {
    const size = view.getUint32(at + 4, true);
    if (view.getInt32(at, true) !== -1) throw new TypeError("not an Arrow IPC stream");
    if (size === 0) break;
    const message = Table.root(new DataView(stream.buffer, stream.byteOffset + at + 8, size));
    const from = at + 8 + size;
    const end = from + message.long(3);
    const header = message.table(2);
    const kind = message.byte(1);
    if (header && kind === 1) fields = header.tables(1).map(fieldOf);
    else if (header && kind === 3) {
      const reader = new BatchReader(header, stream.subarray(from, end));
      batches.push({
        length: header.long(0),
        columns: fields.map((field) => reader.read(field)),
      });
    } else throw new TypeError(`an Arrow message of kind ${kind} is not supported`);
    at = end;
  }
  return { fields, batches };
}
