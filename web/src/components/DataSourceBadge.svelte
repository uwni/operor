<script lang="ts">
  import DatabaseIcon from "@lucide/svelte/icons/database";
  import FileSpreadsheetIcon from "@lucide/svelte/icons/file-spreadsheet";
  import { Badge } from "$lib/components/ui/badge";
  import type { ActualDataSource } from "../lib/protocol.gen";

  let { source }: { source: ActualDataSource } = $props();
</script>

<Badge variant="outline" class="px-1.5 text-muted-foreground">
  {#if source === "database"}
    <DatabaseIcon />
    PostgreSQL
  {:else}
    <FileSpreadsheetIcon />
    CSV
  {/if}
</Badge>
