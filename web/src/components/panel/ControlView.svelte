<!-- A control: a command that reads nothing, sent with what its inputs hold
     when a switch, an option or a slider changes, on Enter in a text field,
     or with the button. -->
<script lang="ts">
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import SendIcon from "@lucide/svelte/icons/send";
  import * as Alert from "$lib/components/ui/alert";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import * as Field from "$lib/components/ui/field";
  import { Spinner } from "$lib/components/ui/spinner";
  import { defaultInput, type Control } from "../../lib/panel/layout";
  import type { InstrumentPanel } from "../../lib/panel/panel.svelte";
  import { formatAge } from "../../lib/panel/values";
  import ArgField from "./ArgField.svelte";

  let { panel, id, control }: { panel: InstrumentPanel; id: number; control: Control } = $props();

  const command = $derived(panel.command(control.command));
  const request = $derived(panel.state(id));
  const usable = $derived(panel.sessionState === "open");
  /** Made with the widget, for a command the adapter has. */
  const inputs = $derived(panel.inputs[id] ?? {});
</script>

<Card.Header>
  <Card.Title class="truncate font-mono text-xs" title={command?.description ?? undefined}>
    {control.label || control.command}
  </Card.Title>
</Card.Header>

<Card.Content class="flex flex-col gap-2.5">
  {#if command === null}
    <Alert.Root variant="destructive">
      <CircleAlertIcon />
      <Alert.Description class="text-xs">The adapter has no command {control.command} any more.</Alert.Description>
    </Alert.Root>
  {:else}
    {#if command.args.length > 0}
      <Field.FieldGroup class="gap-2">
        {#each command.args as arg (arg.name)}
          <ArgField
            {arg}
            bind:value={inputs[arg.name]}
            style={control.inputs[arg.name] ?? defaultInput(arg)}
            range={control.ranges[arg.name]}
            disabled={!usable}
            oncommit={() => panel.send(id)}
          />
        {/each}
      </Field.FieldGroup>
    {/if}
    <div class="flex min-w-0 items-center gap-2">
      <Button variant="outline" size="sm" disabled={!usable || request.pending} onclick={() => panel.send(id)}>
        {#if request.pending}
          <Spinner data-icon="inline-start" />
        {:else}
          <SendIcon data-icon="inline-start" />
        {/if}
        {command.args.length > 0 ? "Send" : control.label || control.command}
      </Button>
      {#if request.error}
        <span class="truncate text-xs text-destructive" title={request.error}>{request.error}</span>
      {:else if request.pending}
        <span class="truncate text-xs text-muted-foreground">Sending…</span>
      {:else if request.at !== null}
        <span class="truncate text-xs tabular-nums text-muted-foreground">Sent {formatAge(request.at, panel.now)}</span>
      {/if}
    </div>
  {/if}
</Card.Content>
