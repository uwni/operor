import type { Frame } from "./protocol.gen";

/**
 * The frames of a run that the page received, as numbers per column, for
 * plotting. operord sends only the frames produced while the page is
 * subscribed, so the series start when the page opened the run. Only the
 * newest `limit` frames are kept.
 */
export class FrameSeries {
  readonly columns: string[];
  readonly limit: number;
  /** Frame numbers: the run's frame count when the page started, counting up. */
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

  /** Calls `listener` after frames were added. Returns a function that stops it. */
  subscribe(listener: () => void): () => void {
    this.#listeners.add(listener);
    return () => this.#listeners.delete(listener);
  }
}

/** A frame's value as a number, or null when it is not one. */
export function toNumber(value: string | undefined): number | null {
  if (value === undefined || value.trim() === "") return null;
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}
