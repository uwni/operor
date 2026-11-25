import { describe, expect, it } from "vitest";
import { dataBytes, dataString } from "./files";

describe("files", () => {
  it("hold text as UTF-8 and other bytes in base64", () => {
    expect(Array.from(dataBytes({ text: "µ" }))).toEqual([0xc2, 0xb5]);
    expect(Array.from(dataBytes({ base64: btoa("\x01\xff") }))).toEqual([0x01, 0xff]);
    expect(dataString({ text: "a: 1\n" })).toBe("a: 1\n");
    expect(dataString({ base64: btoa("ok \xff") })).toBe("ok �");
  });
});
