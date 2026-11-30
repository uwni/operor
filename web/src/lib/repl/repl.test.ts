import { describe, expect, it } from "vitest";
import { Repl, type ReplTerminal } from "./session.svelte";

/** What the page's REPL needs of a WebSocket. */
class FakeSocket {
  binaryType = "blob";
  sent: string[] = [];
  onopen: (() => void) | null = null;
  onmessage: ((event: { data: ArrayBuffer }) => void) | null = null;
  onclose: ((event: { code: number; reason: string }) => void) | null = null;

  send(keys: string): void {
    this.sent.push(keys);
  }
}

/** A terminal that keeps what was written to it, and types keys. */
class FakeTerminal implements ReplTerminal {
  written: (string | Uint8Array)[] = [];
  cleared = 0;
  buffer = { active: { cursorX: 0 } };
  #typed: ((keys: string) => void) | null = null;

  write(data: string | Uint8Array): void {
    // As ghostty-web's, whose WebAssembly has no memory to give for 0 bytes.
    if (data.length === 0) throw new RangeError("offset is out of bounds");
    this.written.push(data);
  }

  clear(): void {
    this.cleared++;
  }

  onData(listener: (keys: string) => void): { dispose(): void } {
    this.#typed = listener;
    return { dispose: () => (this.#typed = null) };
  }

  type(keys: string): void {
    this.#typed?.(keys);
  }
}

function startRepl(): { repl: Repl; terminal: FakeTerminal; sockets: FakeSocket[] } {
  const sockets: FakeSocket[] = [];
  const terminal = new FakeTerminal();
  const repl = new Repl(terminal as unknown as ReplTerminal, () => {
    const socket = new FakeSocket();
    sockets.push(socket);
    return socket as unknown as WebSocket;
  });
  repl.start();
  return { repl, terminal, sockets };
}

describe("the REPL", () => {
  it("sends the keys typed, and draws what the REPL sends as bytes", () => {
    const { repl, terminal, sockets } = startRepl();
    const socket = sockets[0]!;
    expect(socket.binaryType).toBe("arraybuffer");
    // Keys typed before the WebSocket opens go nowhere.
    terminal.type("x");
    socket.onopen?.();
    expect(repl.state).toEqual({ status: "open" });

    terminal.type("query *IDN?\r");
    expect(socket.sent).toEqual(["query *IDN?\r"]);
    const drawn = new Uint8Array([0x4f, 0xff, 0x0a]);
    socket.onmessage?.({ data: drawn.buffer });
    expect(terminal.written).toEqual([drawn]);
  });

  it("says why it stopped, ends the line it stopped on, and starts a new REPL on request", () => {
    const { repl, terminal, sockets } = startRepl();
    sockets[0]!.onopen?.();
    // The connection breaks while a prompt shows.
    terminal.buffer.active.cursorX = 6;
    sockets[0]!.onclose?.({ code: 1001, reason: "lost the connection to operord" });
    expect(repl.state).toEqual({ status: "ended", reason: "lost the connection to operord" });
    expect(terminal.written).toEqual(["\r\n"]);
    terminal.type("list\r");
    expect(sockets[0]!.sent).toEqual([]);

    terminal.buffer.active.cursorX = 0;
    repl.start();
    expect(repl.state).toEqual({ status: "connecting" });
    sockets[1]!.onopen?.();
    terminal.type("quit\r");
    expect(sockets[1]!.sent).toEqual(["quit\r"]);
    sockets[1]!.onclose?.({ code: 1000, reason: "the REPL ended" });
    expect(repl.state).toEqual({ status: "ended", reason: null });
    expect(terminal.written).toEqual(["\r\n"]);

    repl.start();
    sockets[2]!.onclose?.({ code: 1006, reason: "" });
    expect(repl.state).toEqual({ status: "ended", reason: "the connection to operor web broke" });
  });

  it("clears the screen through an open REPL, which draws its prompt again, and the terminal otherwise", () => {
    const { repl, terminal, sockets } = startRepl();
    sockets[0]!.onopen?.();
    repl.clear();
    // Ctrl+L, for the REPL's line editor.
    expect(sockets[0]!.sent).toEqual(["\x0c"]);
    expect(terminal.cleared).toBe(0);

    sockets[0]!.onclose?.({ code: 1000, reason: "the REPL ended" });
    repl.clear();
    expect(sockets[0]!.sent).toEqual(["\x0c"]);
    expect(terminal.cleared).toBe(1);
  });
});
