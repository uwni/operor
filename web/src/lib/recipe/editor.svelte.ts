// The recipe editor's state (docs/daemon/web-ui-pages.md, 8.3.5): the open
// file's YAML document, which every edit changes; the adapters its
// instruments use; and what operord says about the edited content, which is
// checked while editing. Saving writes the file; runs always use the file.
import type { Document } from "yaml";
import { app, rpc, token } from "../app.svelte";
import { parseValue } from "../args";
import { messageText } from "../events";
import { dirName, joinPath, ordinal } from "../format";
import { readFile, writeFile } from "../gateway";
import type { AdapterInfo, ArgScalar, ArgValue, CommandInfo, Event, RecipeOutline, StepOutline, TaskOutline } from "../protocol.gen";
import { RpcFailure, errorText } from "../rpc";
import { href } from "../route.svelte";
import * as edit from "./edit";
import type { NewStep } from "./edit";
import { dropTarget, layoutRecipe, taskIndexAt } from "./layout";
import { allSteps, comparePaths, diagnosticNode, nodeId, parseRecipe, pathOf, printRecipe, readRecipe, type Path } from "./model";

/** Coalesces synchronous edits within one tick before asking operord to check and outline the recipe. */
const checkDelay = 0;

export class RecipeEditor {
  readonly path: string;
  #doc: Document | null = null;
  /** Changes with every edit of `#doc`, which is not reactive itself. */
  #version = $state(0);
  #checkTimer: ReturnType<typeof setTimeout> | undefined;
  /** The tasks and parallel groups shown folded, by their YAML node, which stays the same while they move. */
  #folded = new WeakSet<object>();
  /** Changes when `#folded` does. */
  #foldVersion = $state(0);
  #checkCount = 0;

  /** The document as it would be saved. */
  text = $state("");
  savedText = $state("");
  /** Why the file cannot be edited here: it could not be read, or its YAML is broken. */
  problem = $state<string | null>(null);

  adapterDir = $state("");
  adapters = $state.raw<AdapterInfo[]>([]);
  /** Problems operord found in the adapters. */
  adapterEvents = $state.raw<Event[]>([]);
  /** Why no adapters are shown. */
  adapterProblem = $state<string | null>(null);

  /** What the last check of the edited recipe found. */
  events = $state.raw<Event[]>([]);
  /** The recipe's structure as precompile sees it; null before the first check or when unparseable. */
  outline = $state.raw<RecipeOutline | null>(null);
  checking = $state(false);
  /** Why the recipe could not be checked at all, e.g. operord is not reachable. */
  checkProblem = $state<string | null>(null);

  /** Saving or starting a run. */
  busy = $state(false);
  actionProblem = $state<string | null>(null);

  recipe = $derived.by(() => {
    void this.#version;
    return this.#doc ? readRecipe(this.#doc) : null;
  });
  dirty = $derived(this.text !== this.savedText);
  /** The problems of each node, by node ID. */
  problems = $derived(problemsByNode(this.events));
  layout = $derived(
    this.recipe
      ? layoutRecipe(this.recipe, this.outline, (instrument, command) => this.command(instrument, command), this.problems, (path) => this.isFolded(path))
      : null,
  );
  /** Whether the last check found nothing that stops a run. */
  valid = $derived(this.checkProblem === null && !this.events.some(isFatal));
  /** The names an expression can use, for hints, straight from precompile's outline. */
  variables = $derived(this.outline?.variables ?? []);
  /** Scalar variables declared in `vars`, which may be axes of a `cross_join`. */
  scalarVars = $derived((this.recipe?.vars ?? []).filter((entry) => "scalar" in entry.value));

  constructor(path: string) {
    this.path = path;
  }

  /** Reads the file. */
  async load(): Promise<void> {
    let text: string;
    try {
      text = await readFile(token(), this.path);
    } catch (error) {
      this.problem = errorText(error);
      return;
    }
    this.text = this.savedText = text;
    const doc = parseRecipe(text);
    if (doc.errors.length > 0) {
      this.problem = `The YAML has errors; fix them in a text editor first.\n${doc.errors.map((error) => error.message).join("\n")}`;
      return;
    }
    this.#doc = doc;
    this.#version++;
  }

  /**
   * Finds the adapters and checks the recipe, once the connection to
   * operord is open, and again whenever it opens anew.
   */
  async connected(preferredAdapters: string | null): Promise<void> {
    if (this.#doc === null) return;
    if (this.adapterDir === "") await this.findAdapters(preferredAdapters);
    else this.scheduleCheck(0);
  }

  /**
   * Uses the first directory operord can describe: the one asked for, the one
   * used last for this recipe or by its last run, or an `adapters` directory
   * next to the recipe or where `operor web` runs.
   */
  async findAdapters(preferred: string | null): Promise<void> {
    const recipeDir = dirName(this.path);
    const lastRun = app.runs.filter((run) => run.recipe === this.path).at(-1);
    const candidates = [preferred, remembered(this.path), lastRun?.adapter_dir ?? null, app.info?.adapter_dir ?? null, joinPath(recipeDir, "adapters"), joinPath(dirName(recipeDir), "adapters"), app.info ? joinPath(app.info.cwd, "adapters") : null];
    for (const dir of new Set(candidates)) {
      if (dir !== null && (await this.useAdapters(dir, false))) return;
    }
    this.adapterProblem = "No adapter directory was found next to the recipe; enter one.";
  }

  /** Describes the adapters in `dir` and uses them. Returns whether operord could. */
  async useAdapters(dir: string, report = true): Promise<boolean> {
    try {
      const result = await rpc().call("adapters.describe", { adapter_dir: dir });
      this.adapterDir = dir;
      this.adapters = result.adapters;
      this.adapterEvents = result.events;
      this.adapterProblem = null;
      remember(this.path, dir);
      this.scheduleCheck(0);
      return true;
    } catch (error) {
      if (report) {
        this.adapterProblem = errorText(error);
        this.adapterEvents = error instanceof RpcFailure ? (error.error.data?.events ?? []) : [];
      }
      return false;
    }
  }

  /** The adapter's command `command` on the recipe's instrument `instrument`. */
  command(instrument: string, command: string): CommandInfo | null {
    return this.commands(instrument).find((candidate) => candidate.name === command) ?? null;
  }

  /** The `call` string for `command` on `instrument`, as precompile formats it. */
  callName(instrument: string, command: string): string | null {
    return this.outline?.instruments.find((entry) => entry.name === instrument)?.commands.find((entry) => entry.name === command)?.call ?? null;
  }

  /** Precompile's outline for the step at node `id`. */
  stepOutline(id: string): StepOutline | null {
    return this.outline?.steps.find((step) => diagnosticNode(step.path) === id) ?? null;
  }

  /** Precompile's outline for the task at node `id`. */
  taskOutline(id: string): TaskOutline | null {
    return this.outline?.tasks.find((task) => nodeId(["tasks", task.index]) === id) ?? null;
  }

  /** The commands of the recipe's instrument `name`. */
  commands(name: string): CommandInfo[] {
    const instrument = this.recipe?.instruments.find((candidate) => candidate.name === name);
    return this.adapters.find((adapter) => adapter.name === instrument?.adapter)?.commands ?? [];
  }

  /** Whether the task, the teardown (`["teardown"]`) or the parallel group at `path` shows only its header. */
  isFolded(path: Path): boolean {
    void this.#foldVersion;
    const node: unknown = this.#doc?.getIn(path, true);
    return typeof node === "object" && node !== null && this.#folded.has(node);
  }

  toggleFold(path: Path): void {
    const node: unknown = this.#doc?.getIn(path, true);
    if (typeof node !== "object" || node === null) return;
    if (!this.#folded.delete(node)) this.#folded.add(node);
    this.#foldVersion++;
  }

  scheduleCheck(delay = checkDelay): void {
    clearTimeout(this.#checkTimer);
    this.#checkTimer = setTimeout(() => void this.check(), delay);
  }

  /** Asks operord to precompile the edited recipe, as a run would. */
  async check(): Promise<void> {
    if (this.adapterDir === "" || this.#doc === null) return;
    const count = ++this.#checkCount;
    this.checking = true;
    try {
      const result = await rpc().call("recipe.preview", { adapter_dir: this.adapterDir, recipe: this.path, source: this.text });
      if (count !== this.#checkCount) return;
      this.events = result.events;
      this.outline = result.outline;
      this.checkProblem = null;
    } catch (error) {
      if (count !== this.#checkCount) return;
      // A recipe with problems comes back as a failure that lists them, along
      // with whatever outline precompile could inspect.
      const data = error instanceof RpcFailure ? error.error.data : undefined;
      this.events = data?.events ?? [];
      this.outline = data?.outline ?? null;
      this.checkProblem = data?.events ? null : errorText(error);
    } finally {
      if (count === this.#checkCount) this.checking = false;
    }
  }

  dispose(): void {
    clearTimeout(this.#checkTimer);
  }

  /** Applies `edit` to the document and checks the result. */
  change(edit: (doc: Document) => void): void {
    if (this.#doc === null) return;
    edit(this.#doc);
    this.#version++;
    this.text = printRecipe(this.#doc);
    this.scheduleCheck();
  }

  /** Sets the value at `path`, or removes it when `value` is null or "". */
  set(path: Path, value: unknown): void {
    this.change((doc) => edit.setValue(doc, path, value));
  }

  /** Sets argument `arg` of the step at `step` to `value`, as `parseArg` reads it from what the user typed; null removes it. */
  setArg(step: Path, arg: string, value: ArgValue | null): void {
    this.change((doc) => edit.setValue(doc, [...step, "args", arg], value && edit.valueNode(doc, value)));
  }

  /** Sets a guard or loop condition from what the user typed; empty removes it. */
  setCondition(path: Path, input: string): void {
    this.set(path, input.trim() === "" ? null : edit.conditionValue(input));
  }

  /** Sets a whole number from what the user typed; empty removes it. */
  setNumber(path: Path, input: string): void {
    const number = Number.parseInt(input, 10);
    this.set(path, Number.isFinite(number) ? number : null);
  }

  /**
   * Sets a constant or variable from what the user typed, as YAML reads it:
   * a number, a boolean or text, or a list such as "1, 2" when it is one or
   * the text has commas.
   */
  setNamed(section: "vars" | "consts", name: string, input: string, list: boolean): void {
    const value = parseValue(input, list || input.includes(",")) ?? (list ? { list: [] } : { scalar: { int: 0 } });
    this.change((doc) => edit.setValue(doc, [section, name], edit.valueNode(doc, value)));
  }

  /** Declares a new constant or variable. */
  addNamed(section: "vars" | "consts"): void {
    if (!this.recipe) return;
    const name = edit.uniqueName(this.recipe, section === "vars" ? "value" : "constant");
    this.set([section, name], 0);
  }

  addInstrument(): void {
    if (!this.recipe) return;
    const used = new Set(this.recipe.instruments.map((instrument) => instrument.name));
    let name = "instrument";
    for (let n = 2; used.has(name); n++) name = `instrument_${n}`;
    this.set(["instruments", name], { adapter: this.adapters[0]?.name ?? "", resource: "" });
  }

  /** Puts a new step where it was dropped, or into a new task when not on one. */
  dropStep(step: NewStep, point: { x: number; y: number }): void {
    const target = this.layout ? dropTarget(this.layout, point) : null;
    if (target) {
      if (step.kind === "parallel" && !target.allowsParallel) return;
      this.change((doc) => edit.insertStep(doc, target.list, target.index, step));
      return;
    }
    this.#addTaskWith(step);
  }

  /** Adds a step at the end of the last task, or of a new task when there is none. */
  appendStep(step: NewStep): void {
    const tasks = this.recipe?.tasks ?? [];
    const last = tasks.at(-1);
    if (last) this.change((doc) => edit.insertStep(doc, [...last.path, "steps"], last.steps.length, step));
    else this.#addTaskWith(step);
  }

  /** Adds a task at the end, with `step` in it when given. */
  addTask(): void {
    this.#addTaskWith(null);
  }

  #addTaskWith(step: NewStep | null): void {
    const tasks = this.recipe?.tasks.length ?? 0;
    this.change((doc) => {
      edit.insertTask(doc, tasks, `Task ${ordinal(tasks)}`);
      if (step) edit.insertStep(doc, ["tasks", tasks, "steps"], 0, step);
    });
  }

  /**
   * Moves the node `id`, which the user dropped with its middle at `point`:
   * a step to the list under it, a task among the tasks. Returns whether the
   * recipe changed; when not, the layout puts the node back.
   */
  moveNode(id: string, point: { x: number; y: number }): boolean {
    const path = pathOf(id);
    const layout = this.layout;
    if (!layout || !this.recipe) return false;
    if (path.length === 2 && path[0] === "tasks") {
      const from = path[1] as number;
      const index = taskIndexAt(layout, id, point);
      if (index === from) return false;
      this.change((doc) => edit.moveTask(doc, from, index >= from ? index + 1 : index));
      return true;
    }
    const step = allSteps(this.recipe).find((candidate) => nodeId(candidate.path) === id);
    if (!step) return false;
    const target = dropTarget(layout, point, step.kind === "parallel" ? step.path : undefined);
    if (!target) return false;
    if (step.kind === "parallel" && !target.allowsParallel) return false;
    const list = path.slice(0, -1);
    const index = path.at(-1) as number;
    const same = list.length === target.list.length && list.every((key, i) => key === target.list[i]);
    if (same && (target.index === index || target.index === index + 1)) return false;
    this.change((doc) => edit.moveStep(doc, path, target.list, target.index));
    return true;
  }

  /** Removes the steps and tasks with these node IDs. */
  removeNodes(ids: string[]): void {
    // Later items first, so that the earlier paths stay valid.
    const paths = ids.map(pathOf).sort(comparePaths).reverse();
    if (paths.length > 0) this.change((doc) => paths.forEach((path) => edit.remove(doc, path)));
  }

  /** Switches a task between `while` and `cross_join` mode. */
  setTaskMode(taskPath: Path, mode: "while" | "cross_join"): void {
    const initial = mode === "cross_join" ? (edit.nextCrossJoinAxis(this.recipe, taskPath) ?? undefined) : undefined;
    this.change((doc) => edit.setCrossJoin(doc, taskPath, mode === "cross_join", initial));
  }

  /** Adds a cross-join axis, pre-filled with the first unused scalar variable or blank. */
  addCrossJoinAxis(taskPath: Path): void {
    const next = edit.nextCrossJoinAxis(this.recipe, taskPath) ?? { name: "", values: [] };
    this.change((doc) => edit.addCrossJoinAxis(doc, taskPath, next.name, next.values));
  }

  /** Renames a cross-join axis in place; returns false when another axis already has `name`. */
  renameCrossJoinAxis(taskPath: Path, index: number, name: string): boolean {
    if (this.#doc === null || !edit.renameCrossJoinAxis(this.#doc, taskPath, index, name)) return false;
    this.change(() => {});
    return true;
  }

  /** Replaces the values of a cross-join axis. */
  setCrossJoinValues(taskPath: Path, index: number, values: ArgScalar[]): void {
    this.change((doc) => edit.setCrossJoinValues(doc, taskPath, index, values));
  }

  /** Removes the cross-join axis at `index`. */
  removeCrossJoinAxis(taskPath: Path, index: number): void {
    this.change((doc) => edit.removeCrossJoinAxis(doc, taskPath, index));
  }

  /**
   * Makes argument `arg` of node `target` refer to a step's result (`result`
   * or `result:<field>`) or a task's cross-join axis (`axis:<name>`).
   */
  connect(source: string, sourceHandle: string, target: string, arg: string): void {
    if (sourceHandle.startsWith("axis:")) {
      const name = sourceHandle.slice("axis:".length);
      const axis = this.taskOutline(source)?.cross_join?.axes.find((entry) => entry.name === name);
      if (axis) this.change((doc) => edit.connectAxis(doc, axis, pathOf(target), arg));
      return;
    }
    const recipe = this.recipe;
    const step = recipe ? allSteps(recipe).find((candidate) => nodeId(candidate.path) === source) : undefined;
    const outline = this.stepOutline(source);
    if (!recipe || !step || !outline?.connect) return;
    const field = sourceHandle.startsWith("result:") ? sourceHandle.slice("result:".length) : null;
    const read =
      step.kind === "call" && outline.instrument !== null && outline.command !== null ? (this.command(outline.instrument, outline.command)?.read ?? null) : null;
    this.change((doc) => edit.connectResult(doc, recipe, step, outline.connect, read, field, pathOf(target), arg));
  }

  async save(): Promise<boolean> {
    this.busy = true;
    this.actionProblem = null;
    try {
      const text = this.text;
      await writeFile(token(), this.path, text);
      this.savedText = text;
      return true;
    } catch (error) {
      this.actionProblem = `Could not save: ${errorText(error)}`;
      return false;
    } finally {
      this.busy = false;
    }
  }

  /** Saves the recipe if needed, starts a run of the file and shows it. */
  async start(dryRun: boolean): Promise<void> {
    if (this.dirty && !(await this.save())) return;
    this.busy = true;
    this.actionProblem = null;
    try {
      const { run } = await rpc().call("run.start", { adapter_dir: this.adapterDir, recipe: this.path, dry_run: dryRun });
      location.hash = href({ name: "run", id: run });
    } catch (error) {
      this.actionProblem = `Could not start: ${errorText(error)}`;
      const events = error instanceof RpcFailure ? error.error.data?.events : undefined;
      if (events) this.events = events;
    } finally {
      this.busy = false;
    }
  }
}

function isFatal(event: Event): boolean {
  return event.type === "setup_error" || (event.type === "diagnostic" && event.data.item.severity === "fatal");
}

/** Each diagnostic's message, by the node it is about. */
function problemsByNode(events: Event[]): Map<string, string[]> {
  const problems = new Map<string, string[]>();
  for (const event of events) {
    if (event.type !== "diagnostic") continue;
    const id = diagnosticNode(event.data.item.context);
    if (id === null) continue;
    const text = messageText(event.data.item.message, app.info!.diagnostics);
    problems.set(id, [...(problems.get(id) ?? []), text]);
  }
  return problems;
}

const rememberKey = (path: string) => `operor-adapters:${path}`;

function remembered(path: string): string | null {
  try {
    return localStorage.getItem(rememberKey(path));
  } catch {
    return null;
  }
}

function remember(path: string, dir: string): void {
  try {
    localStorage.setItem(rememberKey(path), dir);
  } catch {
    // The editor finds the directory again next time.
  }
}

