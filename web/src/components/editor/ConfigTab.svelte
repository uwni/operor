<script lang="ts">
  import PlusIcon from "@lucide/svelte/icons/plus";
  import XIcon from "@lucide/svelte/icons/x";
  import * as Accordion from "$lib/components/ui/accordion";
  import { Badge } from "$lib/components/ui/badge";
  import { Button } from "$lib/components/ui/button";
  import * as Field from "$lib/components/ui/field";
  import { Input } from "$lib/components/ui/input";
  import { Separator } from "$lib/components/ui/separator";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import { argText } from "../../lib/args";
  import { getEditor, variablesList } from "../../lib/recipe/context";

  const editor = getEditor();
  const recipe = $derived(editor.recipe);
  const defaultMode = "__default__";

  const record = $derived.by(() => {
    const value = recipe?.pipeline.record;
    return Array.isArray(value) ? value.join(", ") : value === undefined ? "" : String(value);
  });

  function setRecord(input: string): void {
    const text = input.trim();
    editor.set(
      ["pipeline", "record"],
      text === "" || text === "all"
        ? text
        : text
            .split(",")
            .map((name) => name.trim())
            .filter((name) => name !== ""),
    );
  }
</script>

{#if recipe}
  {@const modeValue = recipe.pipeline.mode ? String(recipe.pipeline.mode) : defaultMode}
  <Accordion.Root type="multiple" value={["vars", "pipeline", "run"]}>
    <Accordion.Item value="vars">
      <Accordion.Trigger class="py-2 text-xs font-semibold tracking-wide text-muted-foreground uppercase hover:no-underline">
        <span class="flex items-center gap-1.5">
          <span>Variables &amp; Constants</span>
          <Badge variant="secondary" class="font-mono text-[10px]">{recipe.vars.length + recipe.consts.length}</Badge>
        </span>
      </Accordion.Trigger>
      <Accordion.Content class="flex flex-col gap-3 pb-3">
        {#each [{ section: "vars", title: "Variables", items: recipe.vars }, { section: "consts", title: "Constants", items: recipe.consts }] as const as group, idx (group.section)}
          {#if idx > 0}
            <Separator />
          {/if}
          <div class="flex flex-col gap-1.5">
            <div class="flex items-center justify-between gap-2">
              <span class="text-xs font-medium text-muted-foreground">{group.title}</span>
              <Button variant="outline" size="xs" onclick={() => editor.addNamed(group.section)}>
                <PlusIcon data-icon="inline-start" />
                Add
              </Button>
            </div>
            {#each group.items as item (item.name)}
              <div class="flex items-center gap-1.5">
                <code class="w-24 shrink-0 truncate font-mono text-xs" title={item.name}>{item.name}</code>
                <Input
                  class="h-7 flex-1 font-mono text-xs"
                  value={argText(item.value)}
                  onchange={(event) => editor.setNamed(group.section, item.name, event.currentTarget.value, "list" in item.value)}
                />
                <Button
                  variant="ghost"
                  size="icon-xs"
                  aria-label="Remove {item.name}"
                  onclick={() => editor.set([group.section, item.name], null)}
                >
                  <XIcon />
                </Button>
              </div>
            {:else}
              <p class="text-xs text-muted-foreground">None declared.</p>
            {/each}
          </div>
        {/each}
      </Accordion.Content>
    </Accordion.Item>

    <Accordion.Item value="pipeline">
      <Accordion.Trigger class="py-2 text-xs font-semibold tracking-wide text-muted-foreground uppercase hover:no-underline">
        Pipeline
      </Accordion.Trigger>
      <Accordion.Content class="pb-3">
        <Field.FieldGroup class="gap-2.5">
          <Field.Field>
            <Field.FieldLabel for="pipe-record" class="text-xs">Record</Field.FieldLabel>
            <Input
              id="pipe-record"
              class="h-7 font-mono text-xs"
              value={record}
              placeholder="all, or comma-separated names"
              onchange={(event) => setRecord(event.currentTarget.value)}
            />
          </Field.Field>
          <Field.Field>
            <Field.FieldLabel for="pipe-csv" class="text-xs">CSV file</Field.FieldLabel>
            <Input
              id="pipe-csv"
              class="h-7 font-mono text-xs"
              value={String(recipe.pipeline.file_path ?? "")}
              placeholder="relative to recipe"
              onchange={(event) => editor.set(["pipeline", "file_path"], event.currentTarget.value.trim())}
            />
          </Field.Field>
          <Field.Field>
            <Field.FieldTitle class="text-xs">Mode</Field.FieldTitle>
            <ToggleGroup.Root
              type="single"
              variant="outline"
              size="sm"
              class="w-full"
              value={modeValue}
              onValueChange={(value) => {
                if (value) editor.set(["pipeline", "mode"], value === defaultMode ? "" : value);
              }}
            >
              <ToggleGroup.Item value={defaultMode} class="flex-1 text-xs">default</ToggleGroup.Item>
              <ToggleGroup.Item value="safe" class="flex-1 font-mono text-xs">safe</ToggleGroup.Item>
              <ToggleGroup.Item value="realtime" class="flex-1 font-mono text-xs">realtime</ToggleGroup.Item>
            </ToggleGroup.Root>
          </Field.Field>
          <div class="grid grid-cols-2 gap-2">
            <Field.Field>
              <Field.FieldLabel for="pipe-buf" class="text-xs">Buffer size</Field.FieldLabel>
              <Input
                id="pipe-buf"
                class="h-7 font-mono text-xs"
                value={String(recipe.pipeline.buffer_size ?? "")}
                inputmode="numeric"
                placeholder="default"
                onchange={(event) => editor.setNumber(["pipeline", "buffer_size"], event.currentTarget.value)}
              />
            </Field.Field>
            <Field.Field>
              <Field.FieldLabel for="pipe-port" class="text-xs">API port</Field.FieldLabel>
              <Input
                id="pipe-port"
                class="h-7 font-mono text-xs"
                value={String(recipe.pipeline.api_port ?? "")}
                inputmode="numeric"
                placeholder="none"
                onchange={(event) => editor.setNumber(["pipeline", "api_port"], event.currentTarget.value)}
              />
            </Field.Field>
          </div>
        </Field.FieldGroup>
      </Accordion.Content>
    </Accordion.Item>

    <Accordion.Item value="run">
      <Accordion.Trigger class="py-2 text-xs font-semibold tracking-wide text-muted-foreground uppercase hover:no-underline">
        Run
      </Accordion.Trigger>
      <Accordion.Content class="pb-3">
        <Field.FieldGroup class="gap-2.5">
          <Field.Field>
            <Field.FieldLabel for="run-stop" class="text-xs">Stop when</Field.FieldLabel>
            <Input
              id="run-stop"
              class="h-7 font-mono text-xs"
              value={recipe.stopWhen ?? ""}
              list={variablesList}
              placeholder="e.g. $ITER >= 100"
              onchange={(event) => editor.setCondition(["stop_when"], event.currentTarget.value)}
            />
          </Field.Field>
          <div class="grid grid-cols-2 gap-2">
            <Field.Field>
              <Field.FieldLabel for="run-iters" class="text-xs">Iterations</Field.FieldLabel>
              <Input
                id="run-iters"
                class="h-7 font-mono text-xs"
                value={String(recipe.expectedIterations ?? "")}
                inputmode="numeric"
                placeholder="expected"
                onchange={(event) => editor.setNumber(["expected_iterations"], event.currentTarget.value)}
              />
            </Field.Field>
            <Field.Field>
              <Field.FieldLabel for="run-prec" class="text-xs">Precision</Field.FieldLabel>
              <Input
                id="run-prec"
                class="h-7 font-mono text-xs"
                value={String(recipe.floatPrecision ?? "")}
                inputmode="numeric"
                placeholder="adapter's"
                onchange={(event) => editor.setNumber(["float_precision"], event.currentTarget.value)}
              />
            </Field.Field>
          </div>
        </Field.FieldGroup>
      </Accordion.Content>
    </Accordion.Item>
  </Accordion.Root>
{/if}
