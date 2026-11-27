import { describe, expect, it } from "vitest";
import { formatCsv, FrameSeries, toNumber } from "./frames";

describe("FrameSeries.fromTable", () => {
  it("hydrates strided persisted rows and skips non-numeric cells", () => {
    const series = FrameSeries.fromTable(
      ["seq", "recorded_at", "voltage", "label"],
      [
        ["1", "2026-11-27 00:00:00+00", "1.5", "ok"],
        ["3", "2026-11-27 00:00:01+00", null, ""],
        ["5", "2026-11-27 00:00:02+00", "3.25", "hi"],
      ],
      0,
      2,
    );
    expect(series.x).toEqual([0, 2, 4]);
    expect(series.values[0]).toEqual([1, 3, 5]);
    expect(series.values[1]).toEqual([null, null, null]);
    expect(series.values[2]).toEqual([1.5, null, 3.25]);
    expect(series.hasNumericData("voltage")).toBe(true);
    expect(series.hasNumericData("recorded_at")).toBe(false);
    expect(series.hasNumericData("label")).toBe(false);
  });

  it("handles null and blank strings in toNumber", () => {
    expect(toNumber(null)).toBeNull();
    expect(toNumber(undefined)).toBeNull();
    expect(toNumber("   ")).toBeNull();
    expect(toNumber("NaN")).toBeNull();
    expect(toNumber("-4.5e-2")).toBeCloseTo(-0.045);
  });
});

describe("formatCsv", () => {
  it("escapes quotes and preserves null cells as empty unquoted fields", () => {
    const csv = formatCsv(
      ["v", "note"],
      [
        ["1.25", 'a,"b"\nc'],
        [null, ""],
      ],
    );
    expect(csv).toBe('"v","note"\n"1.25","a,""b""\nc"\n,""\n');
  });
});
