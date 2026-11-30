// The terminal of the REPL page (ghostty-web), in the page's colors, and the
// page's REPL in it. Both stay while other pages show, so the instruments
// the REPL opened stay open until `quit`, a reload or closing the page.
import { FitAddon, init, Terminal, type IDisposable, type ITheme } from "ghostty-web";
import { info, token } from "../app.svelte";
import { replUrl } from "../gateway";
import { Repl, type ReplTerminal } from "./session.svelte";

/** The 16 terminal colors on light and dark pages; the REPL uses a few of them (src/tty.zig). */
const palettes: Record<"light" | "dark", ITheme> = {
  light: {
    black: "#1c1e21",
    red: "#b91c1c",
    green: "#15803d",
    yellow: "#a16207",
    blue: "#1d4ed8",
    magenta: "#a21caf",
    cyan: "#0e7490",
    white: "#6a6f76",
    brightBlack: "#6a6f76",
    brightRed: "#dc2626",
    brightGreen: "#16a34a",
    brightYellow: "#b45309",
    brightBlue: "#2563eb",
    brightMagenta: "#c026d3",
    brightCyan: "#0891b2",
    brightWhite: "#1c1e21",
  },
  dark: {
    black: "#9aa0a6",
    red: "#f87171",
    green: "#4ade80",
    yellow: "#facc15",
    blue: "#60a5fa",
    magenta: "#e879f9",
    cyan: "#22d3ee",
    white: "#e4e6e9",
    brightBlack: "#9aa0a6",
    brightRed: "#fb7185",
    brightGreen: "#86efac",
    brightYellow: "#fde047",
    brightBlue: "#93c5fd",
    brightMagenta: "#f0abfc",
    brightCyan: "#67e8f9",
    brightWhite: "#ffffff",
  },
};

/** A CSS custom property from the document root (e.g. `--font-mono`). */
function pageValue(name: string): string {
  return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
}

/** The terminal's colors on a light or dark page. */
export function terminalTheme(dark: boolean): ITheme {
  const background = dark ? "#262626" : "#f5f5f5";
  const foreground = dark ? "#fafafa" : "#0a0a0a";
  return {
    ...palettes[dark ? "dark" : "light"],
    background,
    foreground,
    cursor: foreground,
    cursorAccent: background,
    selectionBackground: dark ? "#404040" : "#e5e5e5",
    // ghostty-web draws all selected text in this one color, #1e1e1e unless set.
    selectionForeground: foreground,
  };
}

let ready: Promise<void> | null = null;

/** Loads ghostty-web's WebAssembly, once for the page; after a failure, the next call tries again. */
function ensureInit(): Promise<void> {
  ready ??= init().catch((error: unknown) => {
    ready = null;
    throw error;
  });
  return ready;
}

/** Replaces `\n` with `\r\n`: the REPL ends its lines with `\n` alone, as a terminal not in raw mode takes them. */
export function convertEolBytes(bytes: Uint8Array): Uint8Array {
  let newlines = 0;
  for (const byte of bytes) if (byte === 0x0a) newlines++;
  if (newlines === 0) return bytes;
  const out = new Uint8Array(bytes.length + newlines);
  let i = 0;
  for (const byte of bytes) {
    if (byte === 0x0a) out[i++] = 0x0d;
    out[i++] = byte;
  }
  return out;
}

/**
 * The last of what the REPL drew, to draw again in a terminal in new colors:
 * at most `limit` bytes, from the start of a line unless one line is longer.
 * Past the limit it keeps the newer half, so that it moves the bytes it
 * keeps only once in a while.
 */
export class Transcript {
  #bytes = new Uint8Array(0);
  #length = 0;

  constructor(readonly limit: number) {}

  /** What it keeps, oldest first, until the next `append`. */
  get bytes(): Uint8Array {
    return this.#bytes.subarray(0, this.#length);
  }

  append(data: Uint8Array): void {
    let length = this.#length + data.length;
    if (length > this.#bytes.length) {
      const grown = new Uint8Array(Math.max(length, 2 * this.#bytes.length));
      grown.set(this.bytes);
      this.#bytes = grown;
    }
    this.#bytes.set(data, this.#length);
    if (length > this.limit) {
      const keepFrom = length - Math.floor(this.limit / 2);
      // From the first line that starts there or later, before the end; in a
      // line too long for that, from there.
      const newline = this.#bytes.subarray(0, length - 1).indexOf(0x0a, keepFrom - 1);
      const start = newline === -1 ? keepFrom : newline + 1;
      this.#bytes.copyWithin(0, start, length);
      length -= start;
    }
    this.#length = length;
  }
}

/** What the REPL drew that a terminal in new colors draws again: more than its 5000 lines of scrollback usually take. */
const transcriptLimit = 2 * 1024 * 1024;

const encoder = new TextEncoder();
/** Clears the screen and puts the cursor at its top left, as ghostty-web's `clear()` does. */
const clearScreen = encoder.encode("\x1b[2J\x1b[H");

type ListenerEntry = { listener: (keys: string) => void; subscription: IDisposable | null };

interface PageTerminal extends ReplTerminal {
  focus(): void;
}

/** A page that shows the terminal, and hears why it could not start. */
type Shown = { problem: (error: unknown) => void };

/** An element for a terminal to open in; the REPL page sizes it. */
function terminalElement(): HTMLDivElement {
  const element = document.createElement("div");
  element.className = "repl-terminal";
  return element;
}

/**
 * The page's terminal. ghostty-web (0.4.0) keeps each cell in the RGB colors
 * of the theme the terminal opened with, and changes none of them for a new
 * theme or for OSC 4/10/11, so the view keeps what the REPL drew and draws it
 * again in a new terminal when the page turns light or dark.
 */
class TerminalView {
  readonly terminal: PageTerminal;
  /** The terminal, in `#dark`'s colors, once ghostty-web has loaded and a page showed it. */
  #inner: { terminal: Terminal; fit: FitAddon } | null = null;
  #dark = false;
  #transcript = new Transcript(transcriptLimit);
  #listeners = new Set<ListenerEntry>();
  #shown: Shown | null = null;
  /** Holds the terminal, and moves into the REPL page while it shows. */
  #element = terminalElement();

  constructor() {
    const view = this;
    this.terminal = {
      buffer: {
        active: {
          get cursorX(): number {
            return view.#inner?.terminal.buffer.active.cursorX ?? 0;
          },
        },
      },
      write: (data) => this.#write(typeof data === "string" ? encoder.encode(data) : data),
      onData: (listener) => {
        const entry: ListenerEntry = { listener, subscription: this.#inner?.terminal.onData(listener) ?? null };
        this.#listeners.add(entry);
        return {
          dispose: () => {
            this.#listeners.delete(entry);
            entry.subscription?.dispose();
            entry.subscription = null;
          },
        };
      },
      // Through the transcript, so that a terminal in new colors clears it too.
      clear: () => this.#write(clearScreen),
      focus: () => this.#inner?.terminal.focus(),
    };
  }

  #write(data: Uint8Array): void {
    const bytes = convertEolBytes(data);
    // ghostty-web cannot write nothing: its WebAssembly has no memory to give for 0 bytes.
    if (bytes.length === 0) return;
    this.#transcript.append(bytes);
    this.#inner?.terminal.write(bytes);
  }

  /** Shows the terminal in a light or a dark page's colors. */
  setDark(dark: boolean): void {
    if (dark === this.#dark) return;
    this.#dark = dark;
    if (this.#inner === null) return;
    this.#close();
    if (this.#shown !== null) void this.#show(this.#shown);
  }

  /** Shows the terminal in `host`, sized to it, until the function returned takes it out. */
  attach(host: HTMLElement, problem: (error: unknown) => void): () => void {
    const shown: Shown = { problem };
    this.#shown = shown;
    host.append(this.#element);
    const resize = new ResizeObserver(() => this.#inner?.fit.fit());
    resize.observe(host);
    void this.#show(shown);
    return () => {
      if (this.#shown === shown) this.#shown = null;
      resize.disconnect();
      this.#element.remove();
    };
  }

  /** Opens the terminal for the page that shows it, once ghostty-web has loaded, or sizes it to the page. */
  async #show(shown: Shown): Promise<void> {
    try {
      await ensureInit();
      if (this.#shown !== shown) return;
      if (this.#inner === null) this.#open();
      else this.#inner.fit.fit();
      this.#inner?.terminal.focus();
    } catch (error) {
      if (this.#shown === shown) shown.problem(error);
    }
  }

  /** Opens a terminal in `#dark`'s colors, sized to the page, and draws in it what the REPL drew. */
  #open(): void {
    // A new element for each terminal: ghostty-web leaves listeners on the one it opened in.
    const element = terminalElement();
    this.#element.replaceWith(element);
    this.#element = element;
    const terminal = new Terminal({
      fontFamily: pageValue("--font-mono") || "ui-monospace, monospace",
      fontSize: 13,
      scrollback: 5000,
      cursorBlink: true,
      theme: terminalTheme(this.#dark),
    });
    const fit = new FitAddon();
    terminal.loadAddon(fit);
    try {
      terminal.open(element);
    } catch (error) {
      terminal.dispose();
      throw error;
    }
    this.#inner = { terminal, fit };
    fit.fit();
    // Before the REPL listens: the terminal answers some sequences it draws,
    // and the REPL must not hear those answers again.
    const drawn = this.#transcript.bytes;
    if (drawn.length > 0) terminal.write(drawn);
    for (const entry of this.#listeners) entry.subscription = terminal.onData(entry.listener);
  }

  #close(): void {
    for (const entry of this.#listeners) {
      entry.subscription?.dispose();
      entry.subscription = null;
    }
    this.#inner?.terminal.dispose();
    this.#inner = null;
  }
}

let page: { repl: Repl; view: TerminalView } | null = null;

/** The page's REPL and its terminal, which start the first time they are asked for. */
export function pageRepl(): { repl: Repl; view: TerminalView } {
  if (page === null) {
    const view = new TerminalView();
    const url = replUrl(token());
    const repl = new Repl(view.terminal, () => new WebSocket(url), info().exe_name);
    repl.start();
    page = { repl, view };
  }
  return page;
}
