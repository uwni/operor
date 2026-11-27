<script lang="ts">
  import StatusBadge from "../components/StatusBadge.svelte";
  import { app, hasEnded, info, removeRun, stopRun } from "../lib/app.svelte";
  import { baseName, dateTime, duration } from "../lib/format";
  import type { RunInfo } from "../lib/protocol.gen";
  import { href } from "../lib/route.svelte";
  import { errorText } from "../lib/rpc";

  const runs = $derived([...app.runs].reverse());
  const showOwner = $derived(runs.some((run) => run.owner != null));
  let problem = $state<string | null>(null);

  async function stop(run: RunInfo): Promise<void> {
    try {
      await stopRun(run.id);
    } catch (error) {
      problem = `Could not stop ${run.id}: ${errorText(error)}`;
    }
  }

  async function remove(run: RunInfo): Promise<void> {
    try {
      await removeRun(run.id);
    } catch (error) {
      problem = `Could not remove ${run.id}: ${errorText(error)}`;
    }
  }
</script>

<h1>Runs</h1>

{#if problem}
  <p class="problem">{problem} <button onclick={() => (problem = null)}>Dismiss</button></p>
{/if}

{#if app.runsProblem}
  <p class="problem">{info().daemon_exe_name} did not list the runs: {app.runsProblem}</p>
{:else if runs.length === 0}
  <p class="muted">
    No runs yet. Runs started with <code>{info().exe_name} submit -d &lt;adapters&gt; &lt;recipe&gt;</code> show up here.
  </p>
{:else}
  <table>
    <thead>
      <tr>
        <th>Run</th>
        <th>Recipe</th>
        {#if showOwner}<th>Owner</th>{/if}
        <th>Status</th>
        <th>Started</th>
        <th>Took</th>
        <th></th>
      </tr>
    </thead>
    <tbody>
      {#each runs as run (run.id)}
        <tr>
          <td><a href={href({ name: "run", id: run.id })}><code>{run.id}</code></a></td>
          <td title={run.recipe}>
            <a href={href({ name: "recipe", path: run.recipe, adapters: run.adapter_dir })} title="Open in the flowchart">{baseName(run.recipe)}</a>
            {#if run.dry_run}<span class="tag">dry run</span>{/if}
          </td>
          {#if showOwner}<td class="muted">{run.owner ?? "—"}</td>{/if}
          <td>
            <StatusBadge status={run.status} />
            {#if run.err}<span class="err" title={run.err}>{run.err}</span>{/if}
          </td>
          <td>{dateTime(run.created_at)}</td>
          <td class="muted">{run.finished_at !== null ? duration(run.created_at, run.finished_at) : ""}</td>
          <td class="actions">
            {#if hasEnded(run)}
              <button class="danger" onclick={() => remove(run)}>Remove</button>
            {:else}
              <button onclick={() => stop(run)} disabled={run.status === "stopping"}>Stop</button>
            {/if}
          </td>
        </tr>
      {/each}
    </tbody>
  </table>
{/if}

<style>
  h1 {
    font-size: 20px;
    margin: 0 0 16px;
  }

  .tag {
    margin-left: 6px;
    font-size: 12px;
    color: var(--dry);
  }

  .err {
    margin-left: 6px;
    color: var(--err);
    font-size: 12px;
  }

  .actions {
    text-align: right;
  }

  .problem {
    color: var(--err);
  }
</style>
