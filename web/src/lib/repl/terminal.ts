// The terminal of the REPL page (xterm.js), in the page's colors, and the
// page's REPL in it. Both stay while other pages show, so the instruments
// the REPL opened stay open until `quit`, a reload or closing the page.
import "@xterm/xterm/css/xterm.css";
import { FitAddon } from "@xterm/addon-fit";
import { Terminal, type ITheme } from "@xterm/xterm";
import { info, token } from "../app.svelte";
import { replUrl } from "../gateway";
import { Repl } from "./session.svelte";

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

class TerminalView {
  readonly terminal: Terminal;
  #fit = new FitAddon();
  /** Holds the terminal, and moves into the REPL page while it shows. */
  #element = document.createElement("div");

  constructor() {
    this.terminal = new Terminal({
      fontFamily: pageValue("--font-mono") || "ui-monospace, monospace",
      fontSize: 13,
      scrollback: 5000,
      cursorBlink: true,
      // The REPL ends its lines with \n alone, as a terminal not in raw mode takes them.
      convertEol: true,
      theme: theme(),
    });
    this.terminal.loadAddon(this.#fit);
    this.#element.className = "repl-terminal";
    darkScheme.addEventListener("change", () => {
      this.terminal.options.theme = theme();
    });
  }

  /** Shows the terminal in `host`, sized to it, until the function returned takes it out. */
  attach(host: HTMLElement): () => void {
    host.append(this.#element);
    // xterm.js measures its font in the page, so it opens there.
    if (this.terminal.element === undefined) this.terminal.open(this.#element);
    const resize = new ResizeObserver(() => this.#fit.fit());
    resize.observe(host);
    this.terminal.focus();
    return () => {
      resize.disconnect();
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
