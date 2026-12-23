<script lang="ts">
  import TriangleAlertIcon from "@lucide/svelte/icons/triangle-alert";
  import * as AlertDialog from "$lib/components/ui/alert-dialog";
  import { Input } from "$lib/components/ui/input";
  import { Label } from "$lib/components/ui/label";

  let {
    runId,
    onconfirm,
    oncancel,
  }: {
    runId: string | null;
    onconfirm: (id: string) => void;
    oncancel: () => void;
  } = $props();

  let typed = $state("");
  const confirmed = $derived(runId !== null && typed.trim() === runId);

  $effect(() => {
    if (runId !== null) typed = "";
  });

  function submit(): void {
    if (confirmed && runId !== null) onconfirm(runId);
  }
</script>

<AlertDialog.Root open={runId !== null} onOpenChange={(open) => !open && oncancel()}>
  <AlertDialog.Content>
    <AlertDialog.Header>
      <AlertDialog.Title class="flex items-center gap-2 text-destructive">
        <TriangleAlertIcon class="size-4" />
        Permanently delete run?
      </AlertDialog.Title>
      <AlertDialog.Description class="space-y-2">
        <p>
          This permanently deletes run <code class="font-mono text-foreground">{runId}</code>, its event log, and its compiled snapshots. This action cannot be undone.
        </p>
        <p class="text-xs">
          This also deletes the run’s SQLite file. External CSV files are kept. If you only want to hide this run from the list, use <strong>Archive</strong> instead.
        </p>
      </AlertDialog.Description>
    </AlertDialog.Header>
    <div class="flex flex-col gap-2 py-2">
      <Label for="confirm-delete-run-id" class="text-xs text-muted-foreground">
        Type <code class="rounded bg-muted px-1 py-0.5 font-mono text-foreground select-all">{runId}</code> to confirm
      </Label>
      <Input
        id="confirm-delete-run-id"
        class="font-mono text-xs"
        placeholder={runId ?? ""}
        autocomplete="off"
        bind:value={typed}
        onkeydown={(e) => {
          if (e.key === "Enter" && confirmed) {
            e.preventDefault();
            submit();
          }
        }}
      />
    </div>
    <AlertDialog.Footer>
      <AlertDialog.Cancel onclick={oncancel}>Cancel</AlertDialog.Cancel>
      <AlertDialog.Action variant="destructive" disabled={!confirmed} onclick={submit}>
        Delete permanently
      </AlertDialog.Action>
    </AlertDialog.Footer>
  </AlertDialog.Content>
</AlertDialog.Root>
