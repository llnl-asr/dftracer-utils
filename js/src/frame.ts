// SPDX-License-Identifier: MIT
import { readArrow, safeNumber, UnsafeNumber, type Batch, type Field } from "./arrow.ts";
import type { Row, Value } from "./expr.ts";

/** A column: numbers come as a Float64Array, with NaN where a value is missing. */
export type ColumnData<T> = [NonNullable<T>] extends [number]
  ? Float64Array<ArrayBuffer>
  : number extends T
    ? Float64Array<ArrayBuffer> | T[]
    : T[];

/** A column whose whole numbers are all bigint. Other numbers stay numbers. */
export type ExactColumn<T> = [Extract<T, number>] extends [never] ? T[] : (T | bigint | null)[];

/** A row whose whole numbers are all bigint. */
export type ExactRow<R> = {
  [K in keyof R]: [Extract<R[K], number>] extends [never] ? R[K] : R[K] | bigint;
};

/** Whole numbers over 2^53 are an error, or with `bigint` each one is a bigint. */
export interface NumberOptions {
  bigint?: boolean;
}

/** The answer of a query, or one part of it. It is a copy, free of the engine. */
export class DataFrame<R = Row> {
  readonly numRows: number;
  readonly columns: readonly (keyof R & string)[];
  private readonly bytes: Uint8Array<ArrayBuffer>;
  private readonly fields: readonly Field[];
  private readonly batches: readonly Batch[];

  /** @internal */
  constructor(bytes: Uint8Array<ArrayBuffer>) {
    const { fields, batches } = readArrow(bytes);
    this.bytes = bytes;
    this.fields = fields;
    this.batches = batches;
    this.columns = fields.map((field) => field.name as keyof R & string);
    this.numRows = batches.reduce((rows, batch) => rows + batch.length, 0);
  }

  /** The values of one column. It fails on a whole number over 2^53. */
  column<K extends keyof R & string>(name: K): ColumnData<R[K]>;
  /** The same with each whole number as a bigint. */
  column<K extends keyof R & string>(name: K, options: { bigint: true }): ExactColumn<R[K]>;
  column(name: string, { bigint = false }: NumberOptions = {}): ArrayLike<unknown> {
    const at = this.fields.findIndex((field) => field.name === name);
    const field = this.fields[at];
    if (!field)
      throw new RangeError(`no column ${name}; the columns are ${this.columns.join(", ")}`);
    const { kind } = field.layout;
    return bigint || (kind !== "half" && kind !== "number")
      ? this.values(at, bigint)
      : this.numbers(at);
  }

  /** One object for each row. */
  rows(): R[];
  /** The same with each whole number as a bigint. */
  rows(options: { bigint: true }): ExactRow<R>[];
  rows({ bigint = false }: NumberOptions = {}): unknown[] {
    const columns = this.fields.map((_, at) => this.values(at, bigint));
    // A field of the trace can have any name, also `__proto__`.
    return Array.from({ length: this.numRows }, (_, row) =>
      Object.fromEntries(columns.map((values, at) => [this.columns[at], values[row]])),
    );
  }

  /** The same table as one Arrow IPC stream, for another library. */
  arrow(): Uint8Array<ArrayBuffer> {
    return this.bytes;
  }

  private values(at: number, exact: boolean): Value[] {
    return this.named(at, () =>
      this.batches.flatMap(({ length, columns }) => {
        const cells = columns[at]!;
        return Array.from({ length }, (_, row) =>
          cells.isNull(row) ? null : cells.value(row, exact),
        );
      }),
    );
  }

  private numbers(at: number): Float64Array<ArrayBuffer> {
    return this.named(at, () => {
      const all = new Float64Array(this.numRows);
      let next = 0;
      for (const { length, columns } of this.batches) {
        const cells = columns[at]!;
        const numbers = cells.numbers!;
        for (let row = 0; row < length; row++, next++)
          all[next] = cells.isNull(row) ? NaN : safeNumber(numbers[row]!);
      }
      return all;
    });
  }

  /** Runs `read`, and says which column an error is about. */
  private named<T>(at: number, read: () => T): T {
    try {
      return read();
    } catch (error) {
      if (!(error instanceof UnsafeNumber)) throw error;
      throw new RangeError(
        `column ${this.columns[at]}: ${error.message}. Ask for { bigint: true }, or make the numbers smaller in the query`,
        { cause: error },
      );
    }
  }
}
