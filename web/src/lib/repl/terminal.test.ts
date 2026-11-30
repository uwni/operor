import { describe, expect, it } from "vitest";
import { terminalTheme, Transcript } from "./terminal";

/** WCAG's contrast ratio of two `#rrggbb` colors. */
function contrast(a: string, b: string): number {
  const luminance = (hex: string) => {
    const [r, g, b] = [1, 3, 5].map((i) => {
      const value = Number.parseInt(hex.slice(i, i + 2), 16) / 255;
      return value <= 0.03928 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4;
    });
    return 0.2126 * r! + 0.7152 * g! + 0.0722 * b!;
  };
  const [la, lb] = [luminance(a), luminance(b)];
  return (Math.max(la, lb) + 0.05) / (Math.min(la, lb) + 0.05);
}

describe("the REPL terminal's colors", () => {
  it("keep text, selected text and the cursor legible on light and dark pages", () => {
    for (const dark of [false, true]) {
      const theme = terminalTheme(dark);
      expect(contrast(theme.foreground!, theme.background!)).toBeGreaterThanOrEqual(4.5);
      // ghostty-web draws all selected text in one color, #1e1e1e unless set.
      expect(contrast(theme.selectionForeground!, theme.selectionBackground!)).toBeGreaterThanOrEqual(4.5);
      expect(contrast(theme.cursor!, theme.background!)).toBeGreaterThanOrEqual(3);
    }
  });
});

describe("the transcript of the REPL terminal", () => {
  const text = (bytes: Uint8Array) => new TextDecoder().decode(bytes);
  const bytes = (s: string) => new TextEncoder().encode(s);

  it("keeps the newest lines within its limit, from the start of a line unless one is longer", () => {
    const transcript = new Transcript(16);
    expect(transcript.bytes).toEqual(new Uint8Array(0));
    transcript.append(bytes("one\ntwo\n"));
    expect(text(transcript.bytes)).toBe("one\ntwo\n");
    // Past the limit, the lines in its newer half.
    transcript.append(bytes("three\nfour\n"));
    expect(text(transcript.bytes)).toBe("four\n");
    transcript.append(bytes("a long line that does not fit\n"));
    expect(text(transcript.bytes)).toBe("not fit\n");
  });
});
