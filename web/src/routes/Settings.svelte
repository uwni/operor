<script lang="ts">
  import CircleAlertIcon from "@lucide/svelte/icons/circle-alert";
  import Code2Icon from "@lucide/svelte/icons/code-2";
  import CopyIcon from "@lucide/svelte/icons/copy";
  import InfoIcon from "@lucide/svelte/icons/info";
  import RotateCcwIcon from "@lucide/svelte/icons/rotate-ccw";
  import SaveIcon from "@lucide/svelte/icons/save";
  import SlidersHorizontalIcon from "@lucide/svelte/icons/sliders-horizontal";
  import { onMount } from "svelte";
  import { toast } from "svelte-sonner";
  import * as Alert from "$lib/components/ui/alert";
  import { Badge } from "$lib/components/ui/badge";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import { Skeleton } from "$lib/components/ui/skeleton";
  import { Spinner } from "$lib/components/ui/spinner";
  import * as Tabs from "$lib/components/ui/tabs";
  import { Textarea } from "$lib/components/ui/textarea";
  import SettingsForm from "../components/settings/SettingsForm.svelte";
  import { info, token } from "../lib/app.svelte";
  import { fetchSettings, saveSettings, type SettingsResponse, type SettingsWriteRequest } from "../lib/gateway";
  import { errorText } from "../lib/rpc";
  import { configFromDraft, draftEquals, draftFromConfig, type SettingsDraft } from "../lib/settings";

  let response = $state<SettingsResponse | null>(null);
  let loading = $state(true);
  let saving = $state(false);
  let loadProblem = $state<string | null>(null);
  let saveProblem = $state<string | null>(null);
  let restartNeeded = $state(false);

  let mode = $state<"form" | "toml">("form");
  let draft = $state<SettingsDraft>(draftFromConfig(null));
  let savedDraft = $state<SettingsDraft>(draftFromConfig(null));
  let rawText = $state("");

  const canUseForm = $derived(response !== null && response.config !== null);
  const dirty = $derived(
    response !== null && (mode === "toml" ? rawText !== response.raw : !draftEquals(draft, savedDraft)),
  );

  async function load(): Promise<void> {
    loading = true;
    loadProblem = null;
    try {
      const got = await fetchSettings(token());
      applyResponse(got);
      if (got.config === null) mode = "toml";
    } catch (error) {
      loadProblem = errorText(error);
    } finally {
      loading = false;
    }
  }

  function applyResponse(got: SettingsResponse): void {
    response = got;
    rawText = got.raw;
    const nextDraft = draftFromConfig(got.config);
    draft = nextDraft;
    savedDraft = draftFromConfig(got.config);
  }

  function reset(): void {
    if (!response) return;
    saveProblem = null;
    if (mode === "toml") {
      rawText = response.raw;
    } else {
      draft = draftFromConfig(response.config);
    }
  }

  async function save(): Promise<void> {
    if (!response || saving) return;
    saveProblem = null;
    let payload: SettingsWriteRequest;
    if (mode === "toml") {
      payload = { raw: rawText };
    } else {
      const built = configFromDraft(draft);
      if ("error" in built) {
        saveProblem = built.error;
        return;
      }
      payload = { config: built.config };
    }
    saving = true;
    try {
      const updated = await saveSettings(token(), payload);
      applyResponse(updated);
      restartNeeded = true;
      toast.success("Settings saved to config.toml");
    } catch (error) {
      saveProblem = errorText(error);
    } finally {
      saving = false;
    }
  }

  async function copyPath(): Promise<void> {
    if (!response?.path) return;
    try {
      await navigator.clipboard.writeText(response.path);
      toast.success("Settings path copied");
    } catch (error) {
      toast.error(errorText(error));
    }
  }

  function onKeydown(event: KeyboardEvent): void {
    if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "s") {
      event.preventDefault();
      if (dirty && !saving) void save();
    }
  }

  onMount(() => {
    void load();
  });
</script>

<svelte:window onkeydown={onKeydown} />

<div class="flex flex-col gap-4">
  {#if loading && response === null}
    <Card.Root>
      <Card.Content class="flex flex-col gap-3">
        <Skeleton class="h-6 w-1/3" />
        <Skeleton class="h-10 w-full" />
        <Skeleton class="h-10 w-full" />
      </Card.Content>
    </Card.Root>
  {:else if loadProblem}
    <Alert.Root variant="destructive">
      <CircleAlertIcon />
      <Alert.Title>Cannot load settings</Alert.Title>
      <Alert.Description>{loadProblem}</Alert.Description>
      <Alert.Action>
        <Button variant="outline" size="xs" onclick={() => void load()}>Retry</Button>
      </Alert.Action>
    </Alert.Root>
  {:else if response}
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div class="flex min-w-0 flex-wrap items-center gap-2">
        {#if response.path}
          <code class="max-w-xl truncate font-mono text-xs text-muted-foreground" title={response.path}>{response.path}</code>
          <Button type="button" variant="ghost" size="icon-xs" aria-label="Copy settings path" onclick={() => void copyPath()}>
            <CopyIcon />
          </Button>
        {:else}
          <span class="text-xs text-muted-foreground">No settings path available</span>
        {/if}
        {#if !response.exists}
          <Badge variant="outline" class="px-1.5 text-muted-foreground">Not created yet</Badge>
        {/if}
        {#if response.given}
          <Badge variant="outline" class="px-1.5 text-muted-foreground">--config</Badge>
        {/if}
        {#if dirty}
          <Badge variant="outline" class="px-1.5 text-muted-foreground">Unsaved changes</Badge>
        {/if}
      </div>

      <div class="flex items-center gap-2">
        <Tabs.Root
          value={mode}
          onValueChange={(next) => {
            if (next === "form" && canUseForm) mode = "form";
            else if (next === "toml") mode = "toml";
          }}
        >
          <Tabs.List>
            <Tabs.Trigger value="form" disabled={!canUseForm}>
              <SlidersHorizontalIcon data-icon="inline-start" />
              Form
            </Tabs.Trigger>
            <Tabs.Trigger value="toml">
              <Code2Icon data-icon="inline-start" />
              TOML
            </Tabs.Trigger>
          </Tabs.List>
        </Tabs.Root>

        <Button type="button" variant="outline" size="sm" disabled={!dirty || saving} onclick={reset}>
          <RotateCcwIcon data-icon="inline-start" />
          Reset
        </Button>

        <Button type="button" size="sm" disabled={!dirty || saving || response.path === null} onclick={() => void save()}>
          {#if saving}
            <Spinner data-icon="inline-start" />
            Saving…
          {:else}
            <SaveIcon data-icon="inline-start" />
            Save
          {/if}
        </Button>
      </div>
    </div>

    {#if response.parse_error}
      <Alert.Root variant="destructive">
        <CircleAlertIcon />
        <Alert.Title>Current config.toml has an error</Alert.Title>
        <Alert.Description class="font-mono text-xs whitespace-pre-wrap">{response.parse_error}</Alert.Description>
      </Alert.Root>
    {/if}

    {#if saveProblem}
      <Alert.Root variant="destructive">
        <CircleAlertIcon />
        <Alert.Title>Could not save settings</Alert.Title>
        <Alert.Description class="font-mono text-xs whitespace-pre-wrap">{saveProblem}</Alert.Description>
      </Alert.Root>
    {/if}

    <Alert.Root>
      <InfoIcon />
      <Alert.Title>{restartNeeded ? "Settings saved — restart to apply" : "Settings apply on restart"}</Alert.Title>
      <Alert.Description>
        Settings are read at startup. After saving, run <code class="font-mono text-xs">{info().exe_name} daemon stop</code> so the next command starts <code class="font-mono text-xs">{info().daemon_exe_name}</code> with the updated file, and restart <code class="font-mono text-xs">{info().exe_name} web</code> for web or directory changes.
      </Alert.Description>
    </Alert.Root>

    {#if mode === "form" && canUseForm}
      <SettingsForm bind:draft pgEnabled={response.pg_enabled ?? true} />
    {:else}
      <Card.Root>
        <Card.Header>
          <Card.Title>Raw TOML</Card.Title>
          <Card.Description>
            Edit <code class="font-mono text-xs">config.toml</code> directly to keep custom comments and formatting. Validated with the same parser as <code class="font-mono text-xs">{info().exe_name}</code> before saving.
          </Card.Description>
        </Card.Header>
        <Card.Content>
          <Textarea
            class="min-h-96 font-mono text-xs"
            spellcheck={false}
            placeholder="# operor settings (TOML) — leave empty to use all defaults"
            bind:value={rawText}
          />
        </Card.Content>
      </Card.Root>
    {/if}
  {/if}
</div>
