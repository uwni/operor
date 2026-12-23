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
    expect(series.column("seq")).toEqual([1, 3, 5]);
    expect(series.column("recorded_at")).toEqual([null, null, null]);
    expect(series.column("voltage")).toEqual([1.5, null, 3.25]);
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

it("wraps live columns across batches without carrying over missing values", () => {
  const series = new FrameSeries(["a", "b"], 100, 3);
  const row = (v: string) => ({ fields: [{ name: "b", value: v }, { name: "a", value: v }] });
  series.add([row("1"), row("2"), row("3")]);
  series.add([row("4"), row("5")]);
  expect(series.x).toEqual([102, 103, 104]);
  expect(series.column("a")).toEqual([3, 4, 5]);
  series.add([{ fields: [] }, { fields: [{ name: "b", value: "7" }] }, { fields: [{ name: "unknown", value: "8" }] }]);
  expect(series.x).toEqual([105, 106, 107]);
  expect(series.column("b")).toEqual([null, 7, null]);
  expect(series.hasNumericData("a")).toBe(false);
  expect(series.column("unknown")).toEqual([]);
});
