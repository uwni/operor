import type { Frame } from "./protocol.gen";

/**
 * The frames of a run held as numbers per column, for plotting. Used both for
 * live `run.frames` streams and for historical persisted rows loaded via
 * `run.data` (CSV or SQLite). Only the newest `limit` frames are kept.
 */
export class FrameSeries {
  readonly columns: string[];
  readonly limit: number;
  #x: number[] = [];
  #values: (number | null)[][];
  #index = new Map<string, number>();
  #oldest = 0;
  #next: number;
  #listeners = new Set<() => void>();

  constructor(columns: string[], firstFrame: number, limit = 50_000) {
    this.columns = columns;
    this.limit = limit;
    this.#values = columns.map((name, i) => {
      this.#index.set(name, i);
      return [];
    });
    this.#next = firstFrame;
  }

  /** Builds a series from persisted tabular cells returned by `run.data`. */
  static fromTable(columns: string[], rows: (string | null)[][], offset = 0, stride = 1): FrameSeries {
    const step = Math.max(1, stride);
    const series = new FrameSeries(columns, offset, Math.max(50_000, rows.length));
    for (let i = 0; i < rows.length; i++) {
      const row = rows[i] ?? [];
      series.#x.push(offset + i * step);
      for (let col = 0; col < columns.length; col++) {
        series.#values[col]?.push(toNumber(row[col]));
      }
    }
    series.#next = offset + rows.length * step;
    return series;
  }

  get length(): number {
    return this.#x.length;
  }

  // uPlot needs chronological arrays. Linearize only visible columns when
  // a plot is redrawn, never the entire history on receipt of a live batch.
  #ordered<T>(data: T[]): T[] {
    if (this.#oldest === 0) return data;
    return data.slice(this.#oldest).concat(data.slice(0, this.#oldest));
  }

  get x(): number[] {
    return this.#ordered(this.#x);
  }

  column(name: string): (number | null)[] {
    const i = this.#index.get(name);
    return i === undefined ? [] : this.#ordered(this.#values[i] ?? []);
  }

  add(frames: Frame[]): void {
    for (const frame of frames) {
      const x = this.#next++;
      if (this.limit <= 0) continue;
      const full = this.length === this.limit;
      const pos = full ? this.#oldest : this.length;
      this.#x[pos] = x;
      if (full) this.#oldest = (pos + 1) % this.limit;
      // Fields can be missing or reordered. Clear the overwritten cells
      // before filling the supplied columns using the run's stable index.
      for (const values of this.#values) values[pos] = null;
      for (const field of frame.fields) {
        const i = this.#index.get(field.name);
        if (i !== undefined) this.#values[i]![pos] = toNumber(field.value);
      }
    }
    for (const listener of this.#listeners) listener();
  }

  hasNumericData(column: string): boolean {
    const i = this.#index.get(column);
    return i !== undefined && (this.#values[i]?.some((value) => value !== null) ?? false);
  }

  /** Calls `listener` after frames were added. Returns a function that stops it. */
  subscribe(listener: () => void): () => void {
    this.#listeners.add(listener);
    return () => this.#listeners.delete(listener);
  }
}

/** A frame's value as a number, or null when it is not one. */
export function toNumber(value: string | null | undefined): number | null {
  if (value === undefined || value === null || value.trim() === "") return null;
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}

/** Formats tabular `run.data` columns and rows as RFC-4180 CSV text. */
export function formatCsv(columns: string[], rows: (string | null)[][]): string {
  const quote = (cell: string): string => `"${cell.replaceAll('"', '""')}"`;
  const lines = [columns.map(quote).join(",")];
  for (const row of rows) {
    lines.push(columns.map((_, i) => (row[i] === null || row[i] === undefined ? "" : quote(row[i]))).join(","));
  }
  return `${lines.join("\n")}\n`;
}
