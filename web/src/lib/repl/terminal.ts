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

const darkScheme = matchMedia("(prefers-color-scheme: dark)");

/** A CSS custom property from the document root (e.g. `--font-mono`). */
function pageValue(name: string): string {
  return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
}

function theme(): ITheme {
  const dark = darkScheme.matches;
  return {
    ...palettes[dark ? "dark" : "light"],
    background: dark ? "#262626" : "#f5f5f5",
    foreground: dark ? "#fafafa" : "#0a0a0a",
    cursor: dark ? "#fafafa" : "#0a0a0a",
    selectionBackground: dark ? "#404040" : "#e5e5e5",
  };
}

let ready: Promise<void> | null = null;

/** Loads ghostty-web's WASM module once for the page. */
function ensureInit(): Promise<void> {
  return (ready ??= init());
}

/** Replaces `\n` with `\r\n` in raw bytes; ghostty-web's `convertEol` only handles strings. */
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

type PendingWrite = { data: string | Uint8Array; callback?: () => void };
type ListenerEntry = { listener: (keys: string) => void; subscription: IDisposable | null };

interface PageTerminal extends ReplTerminal {
  clear(): void;
  focus(): void;
}

class TerminalView {
  readonly terminal: PageTerminal;
  #inner: Terminal | null = null;
  #fit = new FitAddon();
  #pending: PendingWrite[] = [];
  #listeners = new Set<ListenerEntry>();
  /** Holds the terminal, and moves into the REPL page while it shows. */
  #element = document.createElement("div");

  constructor() {
    this.#element.className = "repl-terminal";
    const view = this;
    this.terminal = {
      buffer: {
        active: {
          get cursorX(): number {
            return view.#inner?.buffer.active.cursorX ?? 0;
          },
        },
      },
      write(data: string | Uint8Array, callback?: () => void): void {
        const normalized = data instanceof Uint8Array ? convertEolBytes(data) : data;
        if (view.#inner?.element) {
          view.#inner.write(normalized, callback);
        } else {
          view.#pending.push({ data: normalized, callback });
        }
      },
      onData(listener: (keys: string) => void): IDisposable {
        const entry: ListenerEntry = {
          listener,
          subscription: view.#inner ? view.#inner.onData(listener) : null,
        };
        view.#listeners.add(entry);
        return {
          dispose() {
            view.#listeners.delete(entry);
            entry.subscription?.dispose();
            entry.subscription = null;
          },
        };
      },
      clear(): void {
        if (view.#inner?.element) {
          view.#inner.clear();
        } else {
          view.#pending.length = 0;
        }
      },
      focus(): void {
        view.#inner?.focus();
      },
    };
    darkScheme.addEventListener("change", () => {
      if (!this.#inner) return;
      const next = theme();
      this.#inner.renderer?.setTheme(next);
      if (this.#inner.wasmTerm) {
        this.#inner.renderer?.render(this.#inner.wasmTerm, true, this.#inner.viewportY, this.#inner);
      }
    });
  }

  #open(): void {
    const inner = new Terminal({
      fontFamily: pageValue("--font-mono") || "ui-monospace, monospace",
      fontSize: 13,
      scrollback: 5000,
      cursorBlink: true,
      // The REPL ends its lines with \n alone, as a terminal not in raw mode takes them.
      convertEol: true,
      theme: theme(),
    });
    inner.loadAddon(this.#fit);
    for (const entry of this.#listeners) {
      entry.subscription = inner.onData(entry.listener);
    }
    inner.open(this.#element);
    this.#inner = inner;
    for (const item of this.#pending.splice(0)) {
      inner.write(item.data, item.callback);
    }
  }

  /** Shows the terminal in `host`, sized to it, until the function returned takes it out. */
  attach(host: HTMLElement): () => void {
    let detached = false;
    let resize: ResizeObserver | null = null;
    host.append(this.#element);
    const mount = () => {
      resize = new ResizeObserver(() => this.#fit.fit());
      resize.observe(host);
      this.#fit.fit();
      this.#inner?.focus();
    };
    if (this.#inner?.element) {
      mount();
    } else {
      void ensureInit().then(() => {
        if (detached) return;
        if (!this.#inner) this.#open();
        mount();
      });
    }
    return () => {
      detached = true;
      resize?.disconnect();
      this.#element.remove();
    };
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
