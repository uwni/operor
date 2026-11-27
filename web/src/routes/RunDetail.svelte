<script lang="ts">
  import Plot from "../components/Plot.svelte";
  import StatusBadge from "../components/StatusBadge.svelte";
  import { app, hasEnded, info, removeRun, rpc, stopRun } from "../lib/app.svelte";
  import { logLines, type LogLine, type Texts } from "../lib/events";
  import { dataString, saveFile } from "../lib/files";
  import { baseName, dateTime, duration, ordinal } from "../lib/format";
  import { FrameSeries } from "../lib/frames";
  import { Code, finalStatuses, type Data, type Live, type RunInfo } from "../lib/protocol.gen";
  import { errorText, RpcFailure } from "../lib/rpc";
  import { href } from "../lib/route.svelte";

  let { id }: { id: string } = $props();

  /** Most log lines kept; a long dry run logs every command. */
  const maxLines = 5000;

  const run = $derived<RunInfo | undefined>(app.runs.find((known) => known.id === id));
  let lines = $state<LogLine[]>([]);
  let hiddenLines = $state(0);
  let live = $state<Live | null>(null);
  let series = $state<FrameSeries | null>(null);
  /** Frames operord dropped because the page read too slowly. */
  let dropped = $state(0);
  let problem = $state<string | null>(null);
  let gone = $state(false);
  let log: HTMLDivElement | undefined = $state();
  /** The file the run writes its frames to. */
  let dataFile = $state<string | null>(null);
  /** The database table (`<schema>.<table>`) the run writes its frames to. */
  let databaseTable = $state<string | null>(null);
  /** The recipe and adapters as they were compiled for the run; none for runs recorded before operord kept them. */
  let files = $state<string[]>([]);
  /** The kept file shown, with its text. */
  let shown = $state<{ name: string; text: string } | null>(null);
  let copied = $state<string | null>(null);
  /** The kept files fetched so far. */
  const fetched = new Map<string, Data>();
  /** The next event to ask for when subscribing (again). */
  let nextSeq = 1;
  const texts: Texts = $derived(info());

  $effect(() => {
    const connection = rpc();
    const stopEvents = connection.on("run.event", (params) => {
      if (params.run !== id) return;
      if (params.seq === null) {
        if (params.event.type === "live") live = params.event.data;
        return;
      }
      if (params.seq < nextSeq) return;
      nextSeq = params.seq + 1;
      if (params.event.type === "state" && finalStatuses.includes(params.event.data.status)) live = null;
      append(logLines(params.event, texts));
    });
    const stopFrames = connection.on("run.frames", (params) => {
      if (params.run !== id || series === null) return;
      dropped = params.dropped;
      series.add(params.frames);
    });
    const stopOpen = connection.onOpen(() => void follow());
    return () => {
      stopOpen();
      stopEvents();
      stopFrames();
      connection.call("run.unsubscribe", { run: id }).catch(() => {});
    };
  });

  /** Gets the run's state and subscribes from the first event not seen yet. */
  async function follow(): Promise<void> {
    try {
      const got = await rpc().call("run.get", { run: id });
      dataFile = got.data_file ?? null;
      databaseTable = got.database_table ?? null;
      files = got.files ?? [];
      if (series === null) {
        series = new FrameSeries(got.columns, got.frame_count - (got.latest_frame ? 1 : 0));
        if (got.latest_frame) series.add([got.latest_frame]);
      }
      await rpc().call("run.subscribe", { run: id, from_seq: nextSeq, frames: true });
      problem = null;
    } catch (error) {
      if (error instanceof RpcFailure && error.error.code === Code.run_not_found) gone = true;
      else problem = errorText(error);
    }
  }

  function append(added: LogLine[]): void {
    if (added.length === 0) return;
    const atBottom = log !== undefined && log.scrollHeight - log.scrollTop - log.clientHeight < 24;
    lines.push(...added);
    const excess = lines.length - maxLines;
    if (excess > 0) {
      lines.splice(0, excess);
      hiddenLines += excess;
    }
    if (atBottom) requestAnimationFrame(() => log?.scrollTo({ top: log.scrollHeight }));
  }

  async function keptFile(name: string): Promise<Data> {
    let data = fetched.get(name);
    if (data === undefined) {
      data = (await rpc().call("run.file", { run: id, name })).data;
      fetched.set(name, data);
    }
    return data;
  }

  async function view(name: string): Promise<void> {
    if (shown?.name === name) {
      shown = null;
      return;
    }
    try {
      shown = { name, text: dataString(await keptFile(name)) };
    } catch (error) {
      problem = errorText(error);
    }
  }

  async function download(name: string): Promise<void> {
    try {
      saveFile(baseName(name), await keptFile(name));
    } catch (error) {
      problem = errorText(error);
    }
  }

  async function copyText(text: string): Promise<void> {
    try {
      await navigator.clipboard.writeText(text);
      copied = text;
      setTimeout(() => {
        if (copied === text) copied = null;
      }, 1500);
    } catch (error) {
      problem = errorText(error);
    }
  }

  async function stop(): Promise<void> {
    try {
      await stopRun(id);
    } catch (error) {
      problem = errorText(error);
    }
  }

  async function remove(): Promise<void> {
    try {
      if (await removeRun(id)) location.hash = "#/";
    } catch (error) {
      problem = errorText(error);
    }
  }
</script>

<p><a href="#/">← Runs</a></p>

{#if gone}
  <p class="muted">There is no run <code>{id}</code>; it may have been removed.</p>
{:else}
  <div class="head">
    <h1><code>{id}</code></h1>
    {#if run}
      <StatusBadge status={run.status} />
      {#if run.dry_run}<span class="tag">dry run</span>{/if}
      <span class="spacer"></span>
      {#if hasEnded(run)}
        <button class="danger" onclick={remove}>Remove</button>
      {:else}
        <button onclick={stop} disabled={run.status === "stopping"}>Stop</button>
      {/if}
    {/if}
  </div>

  {#if run}
    <dl>
      <dt>Recipe</dt>
      <dd><code>{run.recipe}</code> <a href={href({ name: "recipe", path: run.recipe, adapters: run.adapter_dir })}>Open in the flowchart</a></dd>
      <dt>Adapters</dt>
      <dd><code>{run.adapter_dir}</code></dd>
      {#if run.owner}
        <dt>Owner</dt>
        <dd>{run.owner}</dd>
      {/if}
      {#if run.note}
        <dt>Note</dt>
        <dd>{run.note}</dd>
      {/if}
      <dt>Started</dt>
      <dd>{dateTime(run.created_at)}</dd>
      {#if run.finished_at !== null}
        <dt>Ended</dt>
        <dd>{dateTime(run.finished_at)} <span class="muted">({duration(run.created_at, run.finished_at)})</span></dd>
      {/if}
      {#if run.err}
        <dt>Error</dt>
        <dd class="err">{run.err}</dd>
      {/if}
    </dl>
  {/if}

  {#if files.length > 0 || databaseTable !== null}
    <section>
      <h2>Files</h2>
      <dl>
        <dt>Data file</dt>
        <dd>
          {#if dataFile !== null}
            {@const path = dataFile}
            <code>{path}</code>
            <button onclick={() => copyText(path)}>{copied === path ? "Copied" : "Copy path"}</button>
          {:else}
            <span class="muted">none: {run?.dry_run ? "dry runs write no data" : "the recipe has no pipeline.file_path"}</span>
          {/if}
        </dd>
        {#if databaseTable !== null}
          {@const table = databaseTable}
          <dt>Database table</dt>
          <dd>
            <code>{table}</code>
            <button onclick={() => copyText(table)}>{copied === table ? "Copied" : "Copy name"}</button>
          </dd>
        {/if}
        {#if files.length > 0}
          <dt>As compiled</dt>
          <dd>
            <ul class="kept">
              {#each files as name (name)}
                <li>
                  <code>{name}</code>
                  <button onclick={() => view(name)}>{shown?.name === name ? "Hide" : "View"}</button>
                  <button onclick={() => download(name)}>Download</button>
                </li>
              {/each}
            </ul>
          </dd>
        {/if}
      </dl>
      {#if shown}
        <pre class="file">{shown.text}</pre>
      {/if}
    </section>
  {/if}

  {#if problem}
    <p class="err">{problem}</p>
  {/if}

  {#if live}
    <section class="panel live">
      <h2>Live · task {ordinal(live.task_index)} · {live.task_name}</h2>
      <table>
        <tbody>
          {#each live.values as value (value.name)}
            <tr><th>{value.name}</th><td><code>{value.value}</code></td></tr>
          {/each}
        </tbody>
      </table>
    </section>
  {/if}

  {#if series && series.columns.length > 0}
    <section class="panel">
      {#if run && hasEnded(run) && series.x.length < 2}
        <h2>Data</h2>
        <p class="muted">
          The page plots the frames it receives while a run is in progress, and this run had ended before the page opened it.
          {#if dataFile !== null && databaseTable !== null}
            Its data are in <code>{dataFile}</code> and table <code>{databaseTable}</code>.
          {:else if dataFile !== null}
            Its data are in <code>{dataFile}</code>.
          {:else if databaseTable !== null}
            Its data are in table <code>{databaseTable}</code>.
          {:else if run.dry_run}
            Dry runs write no data file.
          {:else}
            Its data are in the file its recipe writes (<code>pipeline.file_path</code>).
          {/if}
        </p>
      {:else}
        <h2>
          Data
          <span class="muted">
            · frames from when this page opened the run{#if dropped > 0}; {dropped} dropped because the page read too slowly{/if}
          </span>
        </h2>
        <Plot {series} />
      {/if}
    </section>
  {/if}

  <section>
    <h2>Log</h2>
    <div class="log" bind:this={log}>
      {#if hiddenLines > 0}
        <div class="muted">… {hiddenLines} earlier lines are not shown</div>
      {/if}
      {#each lines as line, i (i + hiddenLines)}
        <div class="line {line.level}">{line.text}</div>
      {/each}
    </div>
  </section>
{/if}

<style>
  .head {
    display: flex;
    align-items: center;
    gap: 12px;
  }

  h1 {
    font-size: 20px;
    margin: 0;
  }

  h2 {
    font-size: 14px;
    margin: 0 0 8px;
  }

  .spacer {
    flex: 1;
  }

  .tag {
    font-size: 12px;
    color: var(--dry);
  }

  dl {
    display: grid;
    grid-template-columns: max-content 1fr;
    gap: 4px 16px;
    margin: 16px 0;
  }

  dt {
    color: var(--muted);
  }

  dd {
    margin: 0;
    overflow-wrap: anywhere;
  }

  section {
    margin: 16px 0;
  }

  .live table {
    width: auto;
  }

  .kept {
    list-style: none;
    margin: 0;
    padding: 0;
  }

  .kept li {
    display: flex;
    align-items: center;
    gap: 8px;
    margin-bottom: 4px;
  }

  .file {
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 10px 14px;
    margin: 0;
    max-height: 60vh;
    overflow: auto;
  }

  .log {
    font-family: var(--mono);
    font-size: 13px;
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 10px 14px;
    max-height: 60vh;
    overflow: auto;
    white-space: pre-wrap;
    overflow-wrap: anywhere;
  }

  .line.warning {
    color: var(--warn);
  }

  .line.error,
  .err {
    color: var(--err);
  }

  .line.dry_run {
    color: var(--dry);
  }

  .line.state {
    color: var(--muted);
    font-style: italic;
  }
</style>
