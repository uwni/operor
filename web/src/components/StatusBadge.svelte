<script lang="ts">
  import type { Status } from "../lib/protocol.gen";

  let { status }: { status: Status } = $props();
</script>

<span class="badge {status}">{status}</span>

<style>
  .badge {
    display: inline-block;
    padding: 1px 8px;
    border-radius: 10px;
    font-size: 12px;
    border: 1px solid currentColor;
  }

  .ready,
  .running {
    color: var(--accent);
  }

  .stopping {
    color: var(--warn);
  }

  .finished {
    color: var(--ok);
  }

  .failed {
    color: var(--err);
  }

  .cancelled {
    color: var(--muted);
  }
</style>
