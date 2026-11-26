/** A time in milliseconds since the Unix epoch, as local date and time. */
export function dateTime(ms: number): string {
  const date = new Date(ms);
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}

/** How long from `start` to `end`, e.g. "1 h 02 min" or "12.3 s". */
export function duration(start: number, end: number): string {
  const seconds = Math.max(0, (end - start) / 1000);
  if (seconds < 60) return `${seconds.toFixed(1)} s`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes} min ${String(Math.floor(seconds % 60)).padStart(2, "0")} s`;
  return `${Math.floor(minutes / 60)} h ${String(minutes % 60).padStart(2, "0")} min`;
}

/**
 * The number text shows for the index of a task or step. Indices count from
 * 0, as operord sends them; people count from 1, so step 0 is "step 1"
 * wherever operor or the page writes it (`ordinal` in src/protocol/root.zig).
 */
export function ordinal(index: number): number {
  return index + 1;
}

/** The last part of a path, on any platform. */
export function baseName(path: string): string {
  return path.split(/[\\/]/).pop() ?? path;
}

/** The directory a path is in, on any platform; the root is its own directory. */
export function dirName(path: string): string {
  const end = Math.max(path.lastIndexOf("/"), path.lastIndexOf("\\"));
  if (end < 0) return path;
  // Keep the separator of a root, "/" or "C:\".
  return path.slice(0, end === 0 || path[end - 1] === ":" ? end + 1 : end);
}

/** `name` inside directory `dir`, with the directory's separator. */
export function joinPath(dir: string, name: string): string {
  const separator = dir.includes("\\") && !dir.includes("/") ? "\\" : "/";
  return dir.endsWith(separator) ? `${dir}${name}` : `${dir}${separator}${name}`;
}
