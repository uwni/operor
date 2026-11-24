<!-- The handles every step has: the order of the steps (top and bottom), and
     `refs` on the left, where the variables its expression or guard reads arrive. -->
<script lang="ts">
  import { Handle, Position } from "@xyflow/svelte";
</script>

<Handle type="target" position={Position.Top} id="in" class="flow-order" isConnectable={false} />
<Handle type="target" position={Position.Left} id="refs" class="flow-order" style="top: 17px" isConnectable={false} />
<Handle type="source" position={Position.Bottom} id="out" class="flow-order" isConnectable={false} />
