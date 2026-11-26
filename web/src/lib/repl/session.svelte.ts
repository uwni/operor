// The REPL that `operor web` runs for the page on the WebSocket `/repl`
// (src/web/Gateway/repl.zig), in a terminal on the page. The terminal sends
// the keys typed, and the REPL edits its lines from them as `operor repl`
// does on a terminal, so the page passes keys one way and what the REPL
// draws the other.
import type { Terminal } from "@xterm/xterm";
import { exeName } from "../gateway.gen";

type ReplState =
  | { status: "connecting" }
  | { status: "open" }
  /** `reason` says why, in the gateway's words when it closed the WebSocket; null after `quit`. */
  | { status: "ended"; reason: string | null };

/** What the REPL needs of the terminal. */
export type ReplTerminal = Pick<Terminal, "write" | "onData"> & {
  readonly buffer: { readonly active: { readonly cursorX: number } };
};

export class Repl {
  state = $state<ReplState>({ status: "connecting" });
  #socket: WebSocket | null = null;

  /** `connect` opens a WebSocket to a new REPL. */
  constructor(
    readonly terminal: ReplTerminal,
    readonly connect: () => WebSocket,
    readonly gatewayExeName: string = exeName,
  ) {
    terminal.onData((keys) => {
      if (this.state.status === "open") this.#socket?.send(keys);
    });
  }

  /** Connects to a new REPL, the first time or after one ended. */
  start(): void {
    const socket = this.connect();
    socket.binaryType = "arraybuffer";
    this.#socket = socket;
    this.state = { status: "connecting" };
    socket.onopen = () => {
      this.state = { status: "open" };
    };
    // What the REPL draws, which may hold bytes that are not UTF-8.
    socket.onmessage = (event: MessageEvent<ArrayBuffer>) => {
      this.terminal.write(new Uint8Array(event.data));
    };
    socket.onclose = (event) => {
      if (this.#socket !== socket) return;
      this.#socket = null;
      // The next REPL starts on a line of its own, once the terminal drew
      // what came before, which it does later.
      this.terminal.write("", () => {
        if (this.terminal.buffer.active.cursorX > 0) this.terminal.write("\r\n");
      });
      // 1000: the REPL ended, as it does after `quit`.
      const reason = event.code === 1000 ? null : event.reason || `the connection to ${this.gatewayExeName} web broke`;
      this.state = { status: "ended", reason };
    };
  }
}
