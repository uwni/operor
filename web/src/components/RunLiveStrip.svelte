<script lang="ts">
  import ActivityIcon from "@lucide/svelte/icons/activity";
  import { Badge } from "$lib/components/ui/badge";
  import * as Card from "$lib/components/ui/card";
  import { ordinal } from "../lib/format";
  import type { Live } from "../lib/protocol.gen";

  let { live }: { live: Live } = $props();
</script>

<Card.Root size="sm">
  <Card.Header>
    <Card.Title class="flex items-center gap-2 text-sm">
      <ActivityIcon class="size-4 text-primary" />
      Live values
    </Card.Title>
    <Card.Action>
      <Badge variant="secondary" class="font-mono">Task {ordinal(live.task_index)} · {live.task_name}</Badge>
    </Card.Action>
  </Card.Header>
  <Card.Content>
    <div class="grid grid-cols-2 gap-2.5 sm:grid-cols-3 md:grid-cols-4 lg:grid-cols-5">
      {#each live.values as item (item.name)}
        <div class="flex min-w-0 flex-col gap-0.5 rounded-lg border bg-muted/30 px-3 py-2">
          <span class="truncate font-mono text-[11px] text-muted-foreground" title={item.name}>{item.name}</span>
          <output class="truncate font-mono text-base font-semibold tabular-nums text-foreground" title={String(item.value)}>
            {item.value}
          </output>
        </div>
      {/each}
    </div>
  </Card.Content>
</Card.Root>
