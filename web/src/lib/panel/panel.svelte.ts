// An instrument panel's state (docs/daemon/web-ui-pages.md, 8.3.6). The
// panel has a connection to operord of its own, so that a slow instrument
// holds up nothing else on the page, and a session on it that holds the
// instrument until it is released. Its requests go one at a time, the
// user's before the periodic reads.
import { info, token } from "../app.svelte";
import { messageText } from "../events";
import { joinPath } from "../format";
import { FileFailure, readFile, rpcUrl, writeFile } from "../gateway";
import type { AdapterInfo, CommandInfo, Methods, ReadValue } from "../protocol.gen";
import { Rpc, RpcFailure, errorText, type ConnectionState } from "../rpc";
import { generateLayout, initialInputs, newWidget, panelFileName, parseLayout, printLayout, unplaced, type Control, type Reading, type Widget } from "./layout";
import { callArgs, dataText, partOf, type ArgInput, type Shown } from "./values";

/** A widget on the panel; the ID keeps its state while widgets move. */
interface Placed {
  id: number;
  widget: Widget;
}

/** What the panel knows about a widget's requests. */
interface RequestState {
  /** A request is waiting or under way. */
  pending: boolean;
  /** Why the last one failed. */
  error: string | null;
  /** When the last one ended, in ms since the epoch. */
  at: number | null;
  /** What a reading read last. */
  value: ReadValue | null;
  /** The numbers it showed lately, oldest first, for trends. */
  history: number[];
}

/** Where the session stands: "released" after the user let the instrument go. */
type SessionState = "closed" | "opening" | "open" | "released";

/** How many numbers a trend keeps. */
const historyLength = 120;
const idle: RequestState = Object.freeze({ pending: false, error: null, at: null, value: null, history: [] });
/** How often the panel looks for readings that are due. */
const tick = 100;

export class InstrumentPanel {
  readonly adapterDir: string;
  readonly adapterName: string;
  readonly resource: string;
  readonly layoutPath: string;

  adapter = $state.raw<AdapterInfo | null>(null);
  /** Why the panel cannot be shown, e.g. the adapter cannot be described. */
  problem = $state<string | null>(null);
  connection = $state<ConnectionState>({ status: "connecting" });
  session = $state<number | null>(null);
  sessionState = $state<SessionState>("closed");
  /** Why the session could not be opened, e.g. a run uses the instrument. */
  sessionProblem = $state<string | null>(null);

  placed = $state<Placed[]>([]);
  /** The layout as its file has it; "" before it is loaded. */
  savedText = $state("");
  /** Whether the file exists; without it the layout is the adapter's. */
  hasFile = $state(false);
  layoutProblem = $state<string | null>(null);
  editing = $state(false);
  requests = $state<Record<number, RequestState>>({});
  /** What the inputs of each control hold, by widget ID and argument. */
  inputs = $state<Record<number, Record<string, ArgInput>>>({});
  /** Requests waiting for their turn. */
  waiting = $state(0);
  /** The time, every second, for how long ago things happened. */
  now = $state(Date.now());

  text = $derived(printLayout({ widgets: this.placed.map((entry) => entry.widget) }));
  dirty = $derived(this.savedText !== "" && this.text !== this.savedText);
  unplaced = $derived(this.adapter ? unplaced({ widgets: this.placed.map((entry) => entry.widget) }, this.adapter) : []);

  #rpc: Rpc | null = null;
  #nextId = 1;
  #userJobs: (() => Promise<void>)[] = [];
  #periodicJobs: (() => Promise<void>)[] = [];
  #running = false;
  /** When each periodic reading is due next, by widget ID. */
  #due = new Map<number, number>();
  #ticker: ReturnType<typeof setInterval> | undefined;
  #clock: ReturnType<typeof setInterval> | undefined;

  constructor(adapterDir: string, adapterName: string, resource: string) {
    this.adapterDir = adapterDir;
    this.adapterName = adapterName;
    this.resource = resource;
    // The page shows panels once it has the gateway's info.
    this.layoutPath = joinPath(adapterDir, panelFileName(adapterName, info().panel_suffix));
  }

  /** Connects, describes the adapter, loads the layout and opens the session. */
  start(): void {
    const gatewayInfo = info();
    const rpc = new Rpc(rpcUrl(token()), gatewayInfo.client_name, {
      exeName: gatewayInfo.exe_name,
      daemonExeName: gatewayInfo.daemon_exe_name,
    });
    this.#rpc = rpc;
    rpc.onState = (state) => {
      this.connection = state;
      // operord closed the session with the connection.
      if (state.status !== "open") this.#sessionGone();
    };
    rpc.onOpen(() => void this.#connected());
    rpc.connect();
    this.#clock = setInterval(() => (this.now = Date.now()), 1000);
  }

  /** Stops reading, releases the instrument and closes the connection. */
  stop(): void {
    clearInterval(this.#clock);
    this.#stopReading();
    // Closing the connection closes the session too.
    this.#rpc?.close();
    this.#rpc = null;
  }

  command(name: string): CommandInfo | null {
    return this.adapter?.commands.find((command) => command.name === name) ?? null;
  }

  /** What the widget's requests did; nothing yet for a widget that made none. */
  state(id: number): RequestState {
    return this.requests[id] ?? idle;
  }

  /** The widget's state, made when it makes its first request: templates only read states. */
  #stateFor(id: number): RequestState {
    this.requests[id] ??= { pending: false, error: null, at: null, value: null, history: [] };
    // The proxy that `requests` keeps, which changes reach the page through;
    // the assignment's value is the object it wraps.
    return this.requests[id];
  }

  async #connected(): Promise<void> {
    if (this.adapter === null && !(await this.#describe())) return;
    if (this.savedText === "") await this.#loadLayout();
    if (this.sessionState !== "released") await this.use();
  }

  async #describe(): Promise<boolean> {
    try {
      const result = await this.#call("adapters.describe", { adapter_dir: this.adapterDir });
      const adapter = result.adapters.find((found) => found.name === this.adapterName);
      if (adapter) {
        this.adapter = adapter;
        this.problem = null;
        return true;
      }
      const reason = result.events.find((event) => event.type === "diagnostic");
      const gatewayInfo = info();
      this.problem = `${this.adapterName} is not an adapter ${gatewayInfo.daemon_exe_name} can use${reason?.type === "diagnostic" ? `: ${messageText(reason.data.item.message, gatewayInfo.diagnostics)}` : ""}.`;
    } catch (error) {
      this.problem = failureText(error);
    }
    return false;
  }

  async #loadLayout(): Promise<void> {
    const adapter = this.adapter;
    if (adapter === null) return;
    let widgets = generateLayout(adapter).widgets;
    try {
      const text = await readFile(token(), this.layoutPath);
      widgets = parseLayout(text, adapter).widgets;
      this.hasFile = true;
    } catch (error) {
      this.hasFile = false;
      if (!(error instanceof FileFailure && error.status === 404)) this.layoutProblem = `${this.layoutPath} could not be read, so this is the adapter's layout: ${errorText(error)}`;
    }
    this.placed = [];
    for (const widget of widgets) this.#place(widget);
    this.savedText = this.text;
  }

  /** Opens the session, which holds the instrument until it is released. */
  async use(): Promise<void> {
    if (this.sessionState === "opening" || this.sessionState === "open") return;
    this.sessionState = "opening";
    this.sessionProblem = null;
    try {
      const { session } = await this.#call("session.open", { resource: this.resource, adapter_dir: this.adapterDir, adapter: this.adapterName });
      this.session = session;
      this.sessionState = "open";
      this.#startReading();
    } catch (error) {
      this.session = null;
      this.sessionState = "closed";
      this.sessionProblem = failureText(error);
    }
  }

  /** Lets the instrument go, e.g. for a run that needs it. */
  async release(): Promise<void> {
    const session = this.session;
    this.#sessionGone();
    this.sessionState = "released";
    if (session !== null) await this.#call("session.close", { session }).catch(() => {});
  }

  /** Sends the control's command with what its inputs hold. */
  send(id: number): void {
    const control = this.#widget(id, "control");
    const command = control && this.command(control.command);
    if (!control || !command) return;
    const state = this.#stateFor(id);
    try {
      const args = callArgs(command.args, this.inputs[id] ?? {});
      this.#request(state, async (session) => {
        await this.#call("session.call", { session, command: command.name, args });
      });
    } catch (error) {
      state.error = errorText(error);
    }
  }

  /** Reads the reading's command, now or, when `periodic`, after what the user asked for. */
  read(id: number, periodic = false): void {
    const reading = this.#widget(id, "reading");
    const command = reading && this.command(reading.command);
    if (!reading || !command) return;
    const state = this.#stateFor(id);
    if (state.pending) return;
    try {
      const args = callArgs(command.args, reading.values);
      this.#request(
        state,
        async (session) => {
          const { value } = await this.#call("session.call", { session, command: command.name, args });
          state.value = value;
          const shown = value === null ? null : shownPart(reading, value);
          if (typeof shown === "number") state.history = [...state.history, shown].slice(-historyLength);
        },
        periodic,
      );
    } catch (error) {
      state.error = errorText(error);
    }
  }

  /** Reads every reading once. */
  readAll(): void {
    for (const entry of this.placed) if (entry.widget.kind === "reading") this.read(entry.id);
  }

  /** Sends a command that the adapter does not have; resolves with the response of a query or read. */
  raw(kind: "write" | "query" | "read", text: string): Promise<string | null> {
    return new Promise((resolve, reject) => {
      this.#enqueue(false, async () => {
        const session = this.session;
        if (session === null) return reject(new Error("the instrument is not in use"));
        try {
          if (kind === "write") {
            await this.#call("session.write", { session, data: { text } });
            resolve(null);
          } else {
            const { data } = kind === "query" ? await this.#call("session.query", { session, data: { text } }) : await this.#call("session.read", { session });
            resolve(dataText(data));
          }
        } catch (error) {
          reject(new Error(failureText(error)));
        }
      });
    });
  }

  /** Writes the layout to its file. */
  async save(): Promise<void> {
    const text = this.text;
    await writeFile(token(), this.layoutPath, text);
    this.savedText = text;
    this.hasFile = true;
  }

  add(command: CommandInfo): void {
    this.#place(newWidget(command));
  }

  addRaw(): void {
    this.#place({ kind: "raw" });
  }

  #place(widget: Widget): void {
    const id = this.#nextId++;
    const command = widget.kind === "control" ? this.command(widget.command) : null;
    if (command) this.inputs[id] = initialInputs(command);
    this.placed.push({ id, widget });
  }

  remove(id: number): void {
    this.placed = this.placed.filter((entry) => entry.id !== id);
    delete this.requests[id];
    delete this.inputs[id];
    this.#due.delete(id);
  }

  /** Moves the widget to `index` among the others. */
  move(id: number, index: number): void {
    const entry = this.placed.find((found) => found.id === id);
    if (!entry) return;
    const others = this.placed.filter((found) => found.id !== id);
    others.splice(Math.max(0, Math.min(index, others.length)), 0, entry);
    this.placed = others;
  }

  #widget<K extends "control" | "reading">(id: number, kind: K): Extract<Widget, { kind: K }> | null {
    const widget = this.placed.find((entry) => entry.id === id)?.widget;
    return widget?.kind === kind ? (widget as Extract<Widget, { kind: K }>) : null;
  }

  /** Queues `call` for the widget whose state is `state`; it gets the session that is open when its turn comes. */
  #request(state: RequestState, call: (session: number) => Promise<void>, periodic = false): void {
    state.pending = true;
    this.#enqueue(periodic, async () => {
      try {
        if (this.session === null) throw new Error("the instrument is not in use");
        await call(this.session);
        state.error = null;
      } catch (error) {
        state.error = failureText(error);
      } finally {
        state.pending = false;
        state.at = Date.now();
      }
    });
  }

  #enqueue(periodic: boolean, job: () => Promise<void>): void {
    (periodic ? this.#periodicJobs : this.#userJobs).push(job);
    this.waiting = this.#userJobs.length + this.#periodicJobs.length;
    void this.#pump();
  }

  async #pump(): Promise<void> {
    if (this.#running) return;
    this.#running = true;
    for (;;) {
      const job = this.#userJobs.shift() ?? this.#periodicJobs.shift();
      this.waiting = this.#userJobs.length + this.#periodicJobs.length;
      if (!job) break;
      await job();
    }
    this.#running = false;
  }

  #call<M extends keyof Methods>(method: M, params: Methods[M]["params"]): Promise<Methods[M]["result"]> {
    if (this.#rpc === null) return Promise.reject(new Error("the panel is closed"));
    return this.#rpc.call(method, params);
  }

  #startReading(): void {
    this.#stopReading();
    this.#ticker = setInterval(() => this.#readDue(), tick);
  }

  #stopReading(): void {
    clearInterval(this.#ticker);
    this.#ticker = undefined;
    this.#due.clear();
  }

  #readDue(): void {
    const now = Date.now();
    for (const entry of this.placed) {
      if (entry.widget.kind !== "reading" || entry.widget.interval <= 0) continue;
      const due = this.#due.get(entry.id) ?? now;
      if (due > now) continue;
      this.#due.set(entry.id, now + entry.widget.interval);
      this.read(entry.id, true);
    }
  }

  #sessionGone(): void {
    this.#stopReading();
    this.session = null;
    if (this.sessionState === "open" || this.sessionState === "opening") this.sessionState = "closed";
  }
}

/** The value the reading shows: its part of the value, or a scalar's whole value; null when it shows all parts. */
export function shownPart(reading: Reading, value: ReadValue): Shown | null {
  if (reading.part !== null) return partOf(value, reading.part);
  return "scalar" in value ? partOf(value, "") : null;
}

/** An error in words; for arguments that do not fit, with what is wrong with them. */
function failureText(error: unknown): string {
  if (!(error instanceof RpcFailure)) return errorText(error);
  const diagnostic = error.error.data?.events.find((event) => event.type === "diagnostic");
  if (diagnostic?.type !== "diagnostic") return error.message;
  const item = diagnostic.data.item;
  const argument = item.context?.argument_name;
  return `${messageText(item.message, info().diagnostics)}${argument ? ` (${argument})` : ""}`;
}
