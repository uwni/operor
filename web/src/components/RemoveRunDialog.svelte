<script lang="ts">
  import * as AlertDialog from "$lib/components/ui/alert-dialog";

  let {
    runId,
    onconfirm,
    oncancel,
  }: {
    runId: string | null;
    onconfirm: (id: string) => void;
    oncancel: () => void;
  } = $props();
</script>

<AlertDialog.Root open={runId !== null} onOpenChange={(open) => !open && oncancel()}>
  <AlertDialog.Content>
    <AlertDialog.Header>
      <AlertDialog.Title>Remove run?</AlertDialog.Title>
      <AlertDialog.Description>
        Remove run <code class="font-mono text-foreground">{runId}</code> and its log? Measurement data are kept.
      </AlertDialog.Description>
    </AlertDialog.Header>
    <AlertDialog.Footer>
      <AlertDialog.Cancel onclick={oncancel}>Cancel</AlertDialog.Cancel>
      <AlertDialog.Action variant="destructive" onclick={() => runId && onconfirm(runId)}>Remove</AlertDialog.Action>
    </AlertDialog.Footer>
  </AlertDialog.Content>
</AlertDialog.Root>
