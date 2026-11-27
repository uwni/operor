<script lang="ts">
  import { Badge } from "$lib/components/ui/badge";
  import { cn } from "$lib/utils";
  import type { Status } from "../lib/protocol.gen";

  let { status }: { status: Status } = $props();

  const variant = $derived(status === "failed" ? "destructive" : status === "cancelled" ? "secondary" : "outline");

  const dotClass = $derived.by(() => {
    switch (status) {
      case "ready":
        return "bg-primary";
      case "running":
        return "bg-primary animate-pulse";
      case "stopping":
        return "bg-status-warn";
      case "finished":
        return "bg-status-ok";
      case "failed":
        return "bg-destructive";
      case "cancelled":
        return "bg-muted-foreground";
    }
  });
</script>

<Badge {variant} class="font-mono">
  <span class={cn("size-1.5 shrink-0 rounded-full", dotClass)} aria-hidden="true"></span>
  {status}
</Badge>
