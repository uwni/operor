<script lang="ts">
  import PlusIcon from "@lucide/svelte/icons/plus";
  import XIcon from "@lucide/svelte/icons/x";
  import * as Accordion from "$lib/components/ui/accordion";
  import { Badge } from "$lib/components/ui/badge";
  import { Button } from "$lib/components/ui/button";
  import * as Field from "$lib/components/ui/field";
  import { Input } from "$lib/components/ui/input";
  import { Separator } from "$lib/components/ui/separator";
  import { Switch } from "$lib/components/ui/switch";
  import * as ToggleGroup from "$lib/components/ui/toggle-group";
  import OptionalInput from "../OptionalInput.svelte";
  import { argText } from "../../lib/args";
  import { getEditor, variablesList } from "../../lib/recipe/context";
  import { columnListValue, setPipelineDatabase } from "../../lib/recipe/edit";
  import { formatColumnList, readPipelineDatabase } from "../../lib/recipe/model";

  const editor = getEditor();
  const recipe = $derived(editor.recipe);
  const defaultMode = "__default__";

  const record = $derived(formatColumnList(recipe?.pipeline.record));
  const echo = $derived(formatColumnList(recipe?.pipeline.echo));
  const db = $derived(readPipelineDatabase(recipe?.pipeline.database));

  function updateDatabase(patch: { enabled?: boolean; schema?: string; prefix?: string }): void {
    const next = {
      enabled: patch.enabled ?? db.enabled,
      schema: patch.schema ?? db.schema,
      prefix: patch.prefix ?? db.prefix,
    };
    editor.change((doc) => setPipelineDatabase(doc, next));
  }
</script>

{#if recipe}
  {@const modeValue = recipe.pipeline.mode ? String(recipe.pipeline.mode) : defaultMode}
  <Accordion.Root type="multiple" value={["vars", "pipeline", "run"]}>
    <Accordion.Item value="vars">
      <Accordion.Trigger>
        <span class="flex items-center gap-1.5">
          <span>Variables &amp; Constants</span>
          <Badge variant="outline" class="px-1.5 text-muted-foreground tabular-nums">{recipe.vars.length + recipe.consts.length}</Badge>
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
                  class="flex-1 font-mono"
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
      <Accordion.Trigger>
        Pipeline
      </Accordion.Trigger>
      <Accordion.Content class="pb-3">
        <Field.FieldGroup class="gap-2.5">
          <Field.Field>
            <Field.FieldLabel for="pipe-record" class="text-xs">Record</Field.FieldLabel>
            <OptionalInput
              id="pipe-record"
              value={record}
              placeholder="none (all, or comma-separated)"
              clearLabel="Clear record"
              oncommit={(value) => editor.set(["pipeline", "record"], columnListValue(value))}
            />
          </Field.Field>
          <Field.Field>
            <Field.FieldLabel for="pipe-echo" class="text-xs">Echo</Field.FieldLabel>
            <OptionalInput
              id="pipe-echo"
              value={echo}
              placeholder="none (all, or comma-separated)"
              clearLabel="Clear echo"
              oncommit={(value) => editor.set(["pipeline", "echo"], columnListValue(value))}
            />
          </Field.Field>
          <Field.Field>
            <Field.FieldLabel for="pipe-csv" class="text-xs">CSV file</Field.FieldLabel>
            <OptionalInput
              id="pipe-csv"
              value={String(recipe.pipeline.file_path ?? "")}
              placeholder="none (e.g. data/&#123;recipe&#125;-&#123;run&#125;.csv)"
              clearLabel="Clear CSV file"
              oncommit={(value) => editor.set(["pipeline", "file_path"], value.trim())}
            />
          </Field.Field>

          <Field.Field>
            <div class="flex items-center justify-between gap-2">
              <Field.FieldLabel for="pipe-db" class="text-xs">Database (PostgreSQL)</Field.FieldLabel>
              <Switch
                id="pipe-db"
                size="sm"
                checked={db.enabled}
                onCheckedChange={(checked) => updateDatabase({ enabled: checked })}
              />
            </div>
            {#if db.enabled}
              <div class="grid grid-cols-2 gap-2 pt-1">
                <Field.Field>
                  <Field.FieldLabel for="pipe-db-schema" class="text-xs text-muted-foreground">Schema</Field.FieldLabel>
                  <OptionalInput
                    id="pipe-db-schema"
                    value={db.schema}
                    placeholder="default"
                    clearLabel="Clear database schema"
                    oncommit={(value) => updateDatabase({ schema: value })}
                  />
                </Field.Field>
                <Field.Field>
                  <Field.FieldLabel for="pipe-db-prefix" class="text-xs text-muted-foreground">Table prefix</Field.FieldLabel>
                  <OptionalInput
                    id="pipe-db-prefix"
                    value={db.prefix}
                    placeholder="default (r_)"
                    clearLabel="Clear table prefix"
                    oncommit={(value) => updateDatabase({ prefix: value })}
                  />
                </Field.Field>
              </div>
            {/if}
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
              <OptionalInput
                id="pipe-buf"
                value={String(recipe.pipeline.buffer_size ?? "")}
                inputmode="numeric"
                placeholder="default"
                clearLabel="Clear buffer size"
                oncommit={(value) => editor.setNumber(["pipeline", "buffer_size"], value)}
              />
            </Field.Field>
            <Field.Field>
              <Field.FieldLabel for="pipe-warn" class="text-xs">Warn usage %</Field.FieldLabel>
              <OptionalInput
                id="pipe-warn"
                value={String(recipe.pipeline.warn_usage_percent ?? "")}
                inputmode="numeric"
                placeholder="85"
                clearLabel="Clear warn usage percent"
                oncommit={(value) => editor.setNumber(["pipeline", "warn_usage_percent"], value)}
              />
            </Field.Field>
          </div>

          <Field.Field>
            <Field.FieldLabel for="pipe-port" class="text-xs">API port</Field.FieldLabel>
            <OptionalInput
              id="pipe-port"
              value={String(recipe.pipeline.api_port ?? "")}
              inputmode="numeric"
              placeholder="none"
              clearLabel="Clear API port"
              oncommit={(value) => editor.setNumber(["pipeline", "api_port"], value)}
            />
          </Field.Field>
        </Field.FieldGroup>
      </Accordion.Content>
    </Accordion.Item>

    <Accordion.Item value="run">
      <Accordion.Trigger>
        Run
      </Accordion.Trigger>
      <Accordion.Content class="pb-3">
        <Field.FieldGroup class="gap-2.5">
          <Field.Field>
            <Field.FieldLabel for="run-stop" class="text-xs">Stop when</Field.FieldLabel>
            <OptionalInput
              id="run-stop"
              value={recipe.stopWhen ?? ""}
              list={variablesList}
              placeholder="none (e.g. $ITER >= 100)"
              clearLabel="Clear stop condition"
              oncommit={(value) => editor.setCondition(["stop_when"], value)}
            />
          </Field.Field>
          <div class="grid grid-cols-2 gap-2">
            <Field.Field>
              <Field.FieldLabel for="run-iters" class="text-xs">Iterations</Field.FieldLabel>
              <OptionalInput
                id="run-iters"
                value={String(recipe.expectedIterations ?? "")}
                inputmode="numeric"
                placeholder="none"
                clearLabel="Clear expected iterations"
                oncommit={(value) => editor.setNumber(["expected_iterations"], value)}
              />
            </Field.Field>
            <Field.Field>
              <Field.FieldLabel for="run-prec" class="text-xs">Precision</Field.FieldLabel>
              <OptionalInput
                id="run-prec"
                value={String(recipe.floatPrecision ?? "")}
                inputmode="numeric"
                placeholder="adapter's"
                clearLabel="Clear float precision"
                oncommit={(value) => editor.setNumber(["float_precision"], value)}
              />
            </Field.Field>
          </div>
        </Field.FieldGroup>
      </Accordion.Content>
    </Accordion.Item>
  </Accordion.Root>
{/if}
