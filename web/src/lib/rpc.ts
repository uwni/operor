import { protocolVersion, type HelloResult, type Methods, type Notifications, type RpcError } from "./protocol.gen";

/** Where a connection to operord stands. */
export type ConnectionState =
  | { status: "connecting" }
  | { status: "open"; operord: HelloResult }
  | { status: "closed"; reason: string };

/** A request that operord answered with an error. */
export class RpcFailure extends Error {
  constructor(readonly error: RpcError) {
    super(error.message);
    this.name = "RpcFailure";
  }
}

/** The connection was not open, or was lost before the answer came. */
export class Disconnected extends Error {
  constructor() {
    super("not connected to operord");
    this.name = "Disconnected";
  }
}

type Listener = (params: never) => void;

interface Pending {
  resolve: (result: unknown) => void;
  reject: (error: Error) => void;
}

const firstRetryDelay = 500;
const maxRetryDelay = 10_000;

/**
 * A JSON-RPC connection to operord through the WebSocket of `operor web`,
 * which passes messages through unchanged. It says hello by itself and
 * connects again when the connection is lost. operord forgets a client's
 * subscriptions and sessions with its connection, so code that keeps them
 * registers with `onOpen`, which runs again after every reconnection.
 */
export class Rpc {
  readonly #url: string;
  readonly #client: string;
  #socket: WebSocket | null = null;
  #nextId = 1;
  readonly #pending = new Map<number, Pending>();
  readonly #listeners = new Map<string, Set<Listener>>();
  readonly #openHandlers = new Set<() => void>();
  #retryDelay = firstRetryDelay;
  #retryTimer: ReturnType<typeof setTimeout> | null = null;
  #stopped = false;
  #state: ConnectionState = { status: "connecting" };
  /** Called whenever `state` changes. */
  onState: (state: ConnectionState) => void = () => {};

  /** `client` is how operord names this page, e.g. to a run that wants an instrument the page has. */
  constructor(url: string, client: string) {
    this.#url = url;
    this.#client = client;
  }

  get state(): ConnectionState {
    return this.#state;
  }

  connect(): void {
    this.#stopped = false;
    this.#open();
  }

  /** Closes the connection for good. */
  close(): void {
    this.#stopped = true;
    if (this.#retryTimer !== null) clearTimeout(this.#retryTimer);
    this.#socket?.close(1000);
  }

  /** Sends a request once the connection is open, and resolves with its result. */
  call<M extends keyof Methods>(method: M, params: Methods[M]["params"]): Promise<Methods[M]["result"]> {
    if (this.#state.status !== "open") return Promise.reject(new Disconnected());
    return this.#send(method, params);
  }

  /** Calls `listener` with each notification `method`. Returns a function that stops it. */
  on<N extends keyof Notifications>(method: N, listener: (params: Notifications[N]) => void): () => void {
    let listeners = this.#listeners.get(method);
    if (!listeners) {
      listeners = new Set();
      this.#listeners.set(method, listeners);
    }
    const entry = listener as Listener;
    listeners.add(entry);
    return () => listeners.delete(entry);
  }

  /**
   * Calls `handler` whenever the connection opens, and now if it is open.
   * Returns a function that stops it.
   */
  onOpen(handler: () => void): () => void {
    this.#openHandlers.add(handler);
    if (this.#state.status === "open") handler();
    return () => this.#openHandlers.delete(handler);
  }

  #open(): void {
    this.#setState({ status: "connecting" });
    const socket = new WebSocket(this.#url);
    this.#socket = socket;
    socket.onopen = () => void this.#greet();
    socket.onmessage = (event: MessageEvent<string>) => this.#receive(event.data);
    socket.onclose = (event) => this.#lost(socket, event.reason || "lost the connection to operor web");
  }

  async #greet(): Promise<void> {
    try {
      const operord = await this.#send("hello", { protocol: protocolVersion, client: this.#client });
      this.#retryDelay = firstRetryDelay;
      this.#setState({ status: "open", operord });
      for (const handler of this.#openHandlers) handler();
    } catch (error) {
      // For example a protocol mismatch with an older operord.
      const reason = error instanceof Error ? error.message : String(error);
      this.#socket?.close(1000, reason.slice(0, 120));
      this.#setState({ status: "closed", reason });
    }
  }

  #send<M extends keyof Methods>(method: M, params: Methods[M]["params"]): Promise<Methods[M]["result"]> {
    const socket = this.#socket;
    if (!socket || socket.readyState !== WebSocket.OPEN) return Promise.reject(new Disconnected());
    const id = this.#nextId++;
    return new Promise((resolve, reject) => {
      this.#pending.set(id, { resolve: resolve as (result: unknown) => void, reject });
      socket.send(JSON.stringify({ jsonrpc: "2.0", id, method, params }));
    });
  }

  #receive(text: string): void {
    const message = JSON.parse(text) as {
      id?: number | null;
      method?: string;
      params?: unknown;
      result?: unknown;
      error?: RpcError;
    };
    if (message.method !== undefined) {
      for (const listener of this.#listeners.get(message.method) ?? []) listener(message.params as never);
      return;
    }
    if (message.id === undefined || message.id === null) return;
    const pending = this.#pending.get(message.id);
    if (!pending) return;
    this.#pending.delete(message.id);
    if (message.error) pending.reject(new RpcFailure(message.error));
    else pending.resolve(message.result);
  }

  #lost(socket: WebSocket, reason: string): void {
    if (socket !== this.#socket) return;
    this.#socket = null;
    for (const pending of this.#pending.values()) pending.reject(new Disconnected());
    this.#pending.clear();
    // A failed hello already said why.
    if (this.#state.status !== "closed") this.#setState({ status: "closed", reason });
    if (this.#stopped) return;
    this.#retryTimer = setTimeout(() => this.#open(), this.#retryDelay);
    this.#retryDelay = Math.min(this.#retryDelay * 2, maxRetryDelay);
  }

  #setState(state: ConnectionState): void {
    this.#state = state;
    this.onState(state);
  }
}

/** A short text for an error from `call`. */
export function errorText(error: unknown): string {
  if (error instanceof Error) return error.message;
  return String(error);
}
