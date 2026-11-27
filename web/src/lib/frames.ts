import type { Frame } from "./protocol.gen";

/**
 * The frames of a run held as numbers per column, for plotting. Used both for
 * live `run.frames` streams and for historical persisted rows loaded via
 * `run.data` (CSV or PostgreSQL). Only the newest `limit` frames are kept.
 */
export class FrameSeries {
  readonly columns: string[];
  readonly limit: number;
  /** Frame numbers aligned with `values`. */
  readonly x: number[] = [];
  /** One array per column, aligned with `x`; null where a frame had no number. */
  readonly values: (number | null)[][];
  #next: number;
  #listeners = new Set<() => void>();

  constructor(columns: string[], firstFrame: number, limit = 50_000) {
    this.columns = columns;
    this.limit = limit;
    this.values = columns.map(() => []);
    this.#next = firstFrame;
  }

  /** Builds a series from persisted tabular cells returned by `run.data`. */
  static fromTable(columns: string[], rows: (string | null)[][], offset = 0, stride = 1): FrameSeries {
    const step = Math.max(1, stride);
    const series = new FrameSeries(columns, offset, Math.max(50_000, rows.length));
    for (let i = 0; i < rows.length; i++) {
      const row = rows[i] ?? [];
      series.x.push(offset + i * step);
      for (let col = 0; col < columns.length; col++) {
        series.values[col]?.push(toNumber(row[col]));
      }
    }
    series.#next = offset + rows.length * step;
    return series;
  }

  add(frames: Frame[]): void {
    for (const frame of frames) {
      this.x.push(this.#next++);
      const row = new Map(frame.fields.map((field) => [field.name, field.value]));
      this.columns.forEach((column, i) => this.values[i]?.push(toNumber(row.get(column))));
    }
    const excess = this.x.length - this.limit;
    if (excess > 0) {
      this.x.splice(0, excess);
      for (const series of this.values) series.splice(0, excess);
    }
    for (const listener of this.#listeners) listener();
  }

  /** True when `column` has at least one finite numeric value in the series. */
  hasNumericData(column: string): boolean {
    const idx = this.columns.indexOf(column);
    if (idx < 0) return false;
    return this.values[idx]?.some((value) => value !== null) ?? false;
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
