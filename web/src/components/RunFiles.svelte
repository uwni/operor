<script lang="ts">
  import CopyIcon from "@lucide/svelte/icons/copy";
  import DownloadIcon from "@lucide/svelte/icons/download";
  import EyeIcon from "@lucide/svelte/icons/eye";
  import FileCode2Icon from "@lucide/svelte/icons/file-code-2";
  import FileTextIcon from "@lucide/svelte/icons/file-text";
  import FolderOpenIcon from "@lucide/svelte/icons/folder-open";
  import { toast } from "svelte-sonner";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import * as CodeBlock from "$lib/components/ui/code-block";
  import * as Empty from "$lib/components/ui/empty";
  import * as Field from "$lib/components/ui/field";
  import * as InputGroup from "$lib/components/ui/input-group";
  import * as Sheet from "$lib/components/ui/sheet";
  import * as Table from "$lib/components/ui/table";
  import { useHighlightedCode } from "$lib/hooks/use-highlighted-code.svelte";
  import { rpc } from "../lib/app.svelte";
  import { dataString, saveFile } from "../lib/files";
  import { baseName } from "../lib/format";
  import type { Data } from "../lib/protocol.gen";
  import { errorText } from "../lib/rpc";

  let {
    runId,
    dryRun,
    dataFile,
    databaseTable,
    files,
    onproblem,
  }: {
    runId: string;
    dryRun: boolean;
    dataFile: string | null;
    databaseTable: string | null;
    files: string[];
    onproblem: (message: string) => void;
  } = $props();

  let preview = $state<{ name: string; text: string } | null>(null);
  const fetched = new Map<string, Data>();

  const previewLang = $derived(preview?.name.endsWith(".json") ? "json" : "yaml");
  const highlighted = useHighlightedCode(
    () => preview?.text ?? "",
    () => previewLang,
  );

  async function keptFile(name: string): Promise<Data> {
    let data = fetched.get(name);
    if (data === undefined) {
      data = (await rpc().call("run.file", { run: runId, name })).data;
      fetched.set(name, data);
    }
    return data;
  }

  async function inspect(name: string): Promise<void> {
    try {
      preview = { name, text: dataString(await keptFile(name)) };
    } catch (error) {
      onproblem(errorText(error));
    }
  }

  async function download(name: string): Promise<void> {
    try {
      saveFile(baseName(name), await keptFile(name));
    } catch (error) {
      onproblem(errorText(error));
    }
  }

  async function copyText(text: string, label: string): Promise<void> {
    try {
      await navigator.clipboard.writeText(text);
      toast.success(label);
    } catch (error) {
      onproblem(errorText(error));
    }
  }
</script>

<Card.Root size="sm">
  <Card.Header>
    <Card.Title>Files &amp; compiled snapshots</Card.Title>
    <Card.Description>Measurement output path and the exact recipe and adapter sources compiled for this run.</Card.Description>
  </Card.Header>
  <Card.Content class="flex flex-col gap-4">
    <Field.FieldGroup>
      <Field.Field>
        <Field.FieldLabel for="run-data-file">Output data file</Field.FieldLabel>
        {#if dataFile !== null}
          <InputGroup.Root>
            <InputGroup.Input id="run-data-file" class="font-mono text-xs" readonly value={dataFile} />
            <InputGroup.Addon align="inline-end">
              <InputGroup.Button onclick={() => void copyText(dataFile, "Data path copied")}>
                <CopyIcon data-icon="inline-start" />
                Copy path
              </InputGroup.Button>
            </InputGroup.Addon>
          </InputGroup.Root>
        {:else}
          <Field.FieldDescription>
            None ({dryRun ? "dry runs write no data" : "the recipe has no pipeline.file_path"}).
          </Field.FieldDescription>
        {/if}
      </Field.Field>
      {#if databaseTable !== null}
        <Field.Field>
          <Field.FieldLabel for="run-db-table">Database table</Field.FieldLabel>
          <InputGroup.Root>
            <InputGroup.Input id="run-db-table" class="font-mono text-xs" readonly value={databaseTable} />
            <InputGroup.Addon align="inline-end">
              <InputGroup.Button onclick={() => void copyText(databaseTable, "Table name copied")}>
                <CopyIcon data-icon="inline-start" />
                Copy table
              </InputGroup.Button>
            </InputGroup.Addon>
          </InputGroup.Root>
        </Field.Field>
      {/if}
    </Field.FieldGroup>

    {#if files.length === 0}
      <Empty.Root class="py-8">
        <Empty.Header>
          <Empty.Media variant="icon">
            <FolderOpenIcon />
          </Empty.Media>
          <Empty.Title>No compiled snapshots recorded</Empty.Title>
          <Empty.Description>Runs recorded with snapshot retention show their compiled recipe and adapter files here.</Empty.Description>
        </Empty.Header>
      </Empty.Root>
    {:else}
      <div class="overflow-hidden rounded-lg border">
        <Table.Root>
          <Table.Header>
            <Table.Row>
              <Table.Head class="pl-4">Snapshot file</Table.Head>
              <Table.Head class="pr-4 text-right">Actions</Table.Head>
            </Table.Row>
          </Table.Header>
          <Table.Body>
            {#each files as name (name)}
              <Table.Row>
                <Table.Cell class="pl-4 font-mono text-xs">
                  <div class="flex items-center gap-2">
                    <FileTextIcon class="size-3.5 shrink-0 text-muted-foreground" />
                    <span>{name}</span>
                  </div>
                </Table.Cell>
                <Table.Cell class="pr-4 text-right">
                  <div class="inline-flex items-center gap-1.5">
                    <Button variant="outline" size="xs" onclick={() => void inspect(name)}>
                      <EyeIcon data-icon="inline-start" />
                      Inspect
                    </Button>
                    <Button variant="ghost" size="xs" onclick={() => void download(name)}>
                      <DownloadIcon data-icon="inline-start" />
                      Download
                    </Button>
                  </div>
                </Table.Cell>
              </Table.Row>
            {/each}
          </Table.Body>
        </Table.Root>
      </div>
    {/if}
  </Card.Content>
</Card.Root>

<Sheet.Root open={preview !== null} onOpenChange={(open) => !open && (preview = null)}>
  <Sheet.Content side="right" class="flex flex-col data-[side=right]:sm:max-w-2xl">
    <Sheet.Header>
      <Sheet.Title class="font-mono text-sm">{preview?.name ?? "Snapshot"}</Sheet.Title>
      <Sheet.Description>Compiled source recorded with run {runId}.</Sheet.Description>
    </Sheet.Header>
    {#if preview}
      <div class="flex min-h-0 flex-1 flex-col px-4">
        <CodeBlock.Root size="sm" class="min-h-0 flex-1">
          <CodeBlock.Header class="border-b pb-2">
            <CodeBlock.Title class="font-mono">
              <FileCode2Icon />
              {baseName(preview.name)}
            </CodeBlock.Title>
            <CodeBlock.Actions>
              <CodeBlock.CopyButton value={preview.text} onclick={() => toast.success("Source copied")} />
            </CodeBlock.Actions>
          </CodeBlock.Header>
          <CodeBlock.Content lineNumbers class="min-h-0 flex-1">
            {#each highlighted.current as line, index (index)}
              <CodeBlock.Line code={line} />
            {/each}
          </CodeBlock.Content>
        </CodeBlock.Root>
      </div>
      <Sheet.Footer class="flex-row justify-end gap-2">
        <Button size="sm" onclick={() => preview && void download(preview.name)}>
          <DownloadIcon data-icon="inline-start" />
          Download
        </Button>
      </Sheet.Footer>
    {/if}
  </Sheet.Content>
</Sheet.Root>
