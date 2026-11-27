<script lang="ts">
  import { Input } from "$lib/components/ui/input";
  import * as Select from "$lib/components/ui/select";
  import type { SerialFlowControl, SerialParity, SerialStopBits } from "../../lib/protocol.gen";
  import { getEditor } from "../../lib/recipe/context";
  import type { InstrumentSerial } from "../../lib/recipe/model";

  let { instrumentName, serial }: { instrumentName: string; serial: InstrumentSerial | null } = $props();

  const editor = getEditor();
  const defaultSentinel = "__default__";

  const dataBitsOptions = ["5", "6", "7", "8"] as const;
  const parityOptions: readonly SerialParity[] = ["none", "odd", "even", "mark", "space"];
  const stopBitsOptions: readonly SerialStopBits[] = ["1", "1.5", "2"];
  const flowControlOptions: readonly SerialFlowControl[] = ["none", "xon_xoff", "rts_cts", "dtr_dsr"];

  function setSerialField(field: string, value: unknown): void {
    editor.set(["instruments", instrumentName, "serial", field], value);
  }

  function commitBaudRate(raw: string): void {
    const trimmed = raw.trim();
    if (trimmed === "") {
      setSerialField("baud_rate", null);
      return;
    }
    const parsed = Number(trimmed);
    setSerialField("baud_rate", Number.isInteger(parsed) ? parsed : trimmed);
  }

  function commitNumberOption(field: string, next: string): void {
    setSerialField(field, next === defaultSentinel ? null : Number(next));
  }

  function commitStringOption(field: string, next: string): void {
    setSerialField(field, next === defaultSentinel ? null : next);
  }
</script>

<div class="flex flex-col gap-1.5 border-t pt-2">
  <span class="text-[11px] font-medium text-muted-foreground">Serial (ASRL)</span>
  <div class="grid grid-cols-2 gap-1.5">
    <div class="col-span-2 flex flex-col gap-1">
      <label for="serial-baud-{instrumentName}" class="text-[11px] text-muted-foreground">Baud rate</label>
      <Input
        id="serial-baud-{instrumentName}"
        type="text"
        inputmode="numeric"
        class="h-7 font-mono text-xs"
        placeholder="default (e.g. 115200)"
        value={serial?.baudRate ?? ""}
        onchange={(event) => commitBaudRate(event.currentTarget.value)}
      />
    </div>

    <div class="flex flex-col gap-1">
      <span class="text-[11px] text-muted-foreground">Data bits</span>
      <Select.Root
        type="single"
        value={serial?.dataBits || defaultSentinel}
        onValueChange={(next) => commitNumberOption("data_bits", next)}
      >
        <Select.Trigger size="sm" aria-label="Data bits for {instrumentName}" class="w-full font-mono text-xs">
          {serial?.dataBits || "default"}
        </Select.Trigger>
        <Select.Content>
          <Select.Group>
            <Select.Item value={defaultSentinel} label="default" />
            {#each dataBitsOptions as option (option)}
              <Select.Item value={option} label={option} />
            {/each}
          </Select.Group>
        </Select.Content>
      </Select.Root>
    </div>

    <div class="flex flex-col gap-1">
      <span class="text-[11px] text-muted-foreground">Stop bits</span>
      <Select.Root
        type="single"
        value={serial?.stopBits || defaultSentinel}
        onValueChange={(next) => commitNumberOption("stop_bits", next)}
      >
        <Select.Trigger size="sm" aria-label="Stop bits for {instrumentName}" class="w-full font-mono text-xs">
          {serial?.stopBits || "default"}
        </Select.Trigger>
        <Select.Content>
          <Select.Group>
            <Select.Item value={defaultSentinel} label="default" />
            {#each stopBitsOptions as option (option)}
              <Select.Item value={option} label={option} />
            {/each}
          </Select.Group>
        </Select.Content>
      </Select.Root>
    </div>

    <div class="flex flex-col gap-1">
      <span class="text-[11px] text-muted-foreground">Parity</span>
      <Select.Root
        type="single"
        value={serial?.parity || defaultSentinel}
        onValueChange={(next) => commitStringOption("parity", next)}
      >
        <Select.Trigger size="sm" aria-label="Parity for {instrumentName}" class="w-full font-mono text-xs">
          {serial?.parity || "default"}
        </Select.Trigger>
        <Select.Content>
          <Select.Group>
            <Select.Item value={defaultSentinel} label="default" />
            {#each parityOptions as option (option)}
              <Select.Item value={option} label={option} />
            {/each}
          </Select.Group>
        </Select.Content>
      </Select.Root>
    </div>

    <div class="flex flex-col gap-1">
      <span class="text-[11px] text-muted-foreground">Flow control</span>
      <Select.Root
        type="single"
        value={serial?.flowControl || defaultSentinel}
        onValueChange={(next) => commitStringOption("flow_control", next)}
      >
        <Select.Trigger size="sm" aria-label="Flow control for {instrumentName}" class="w-full font-mono text-xs">
          {serial?.flowControl || "default"}
        </Select.Trigger>
        <Select.Content>
          <Select.Group>
            <Select.Item value={defaultSentinel} label="default" />
            {#each flowControlOptions as option (option)}
              <Select.Item value={option} label={option} />
            {/each}
          </Select.Group>
        </Select.Content>
      </Select.Root>
    </div>
  </div>
</div>
