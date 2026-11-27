<script lang="ts" module>
  export type StatusTone = "ok" | "error" | "warn" | "loading" | "muted";
</script>

<script lang="ts">
  import BanIcon from "@lucide/svelte/icons/ban";
  import CircleCheckIcon from "@lucide/svelte/icons/circle-check";
  import CircleXIcon from "@lucide/svelte/icons/circle-x";
  import LoaderIcon from "@lucide/svelte/icons/loader";
  import TriangleAlertIcon from "@lucide/svelte/icons/triangle-alert";
  import { Badge } from "$lib/components/ui/badge";
  import { cn } from "$lib/utils";
  import type { Status } from "../lib/protocol.gen";

  type Props =
    | { status: Status; tone?: never; label?: never; class?: string }
    | { status?: never; tone: StatusTone; label: string; class?: string };

  let { status, tone, label, class: className }: Props = $props();

  const resolvedTone = $derived.by((): StatusTone => {
    if (tone !== undefined) return tone;
    switch (status) {
      case "finished":
        return "ok";
      case "failed":
        return "error";
      case "cancelled":
        return "muted";
      default:
        return "loading";
    }
  });

  const text = $derived(label ?? status ?? "");
</script>

<Badge variant="outline" class={cn("px-1.5 text-muted-foreground", status && "capitalize", className)}>
  {#if resolvedTone === "ok"}
    <CircleCheckIcon class="fill-green-500 text-background [&>circle]:stroke-green-500 dark:fill-green-400 dark:[&>circle]:stroke-green-400" />
  {:else if resolvedTone === "error"}
    <CircleXIcon class="fill-destructive text-background [&>circle]:stroke-destructive" />
  {:else if resolvedTone === "warn"}
    <TriangleAlertIcon class="text-amber-500 dark:text-amber-400" />
  {:else if resolvedTone === "muted"}
    <BanIcon />
  {:else}
    <LoaderIcon />
  {/if}
  <span class="truncate">{text}</span>
</Badge>
