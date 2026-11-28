// Files that operord sends as `Data`, such as the recipe and adapters a run
// kept (`run.file`): their bytes, their text, and saving them.
import type { Data } from "./protocol.gen";

/** The bytes `data` holds. */
export function dataBytes(data: Data): Uint8Array<ArrayBuffer> {
  if ("text" in data) return new TextEncoder().encode(data.text);
  return Uint8Array.from(atob(data.base64), (char) => char.charCodeAt(0));
}

/** `data` as text; bytes that are not UTF-8 show as "�". */
export function dataString(data: Data): string {
  return "text" in data ? data.text : new TextDecoder().decode(dataBytes(data));
}

/** Lets the browser save `blob` as a file named `name`. */
export function downloadBlob(name: string, blob: Blob): void {
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = name;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url));
}

/** Lets the browser save `data` as a file named `name`. */
export function saveFile(name: string, data: Data): void {
  downloadBlob(name, new Blob([dataBytes(data)]));
}
