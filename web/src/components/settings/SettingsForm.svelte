<script lang="ts">
  import EyeIcon from "@lucide/svelte/icons/eye";
  import EyeOffIcon from "@lucide/svelte/icons/eye-off";
  import TriangleAlertIcon from "@lucide/svelte/icons/triangle-alert";
  import * as Alert from "$lib/components/ui/alert";
  import * as Card from "$lib/components/ui/card";
  import * as Field from "$lib/components/ui/field";
  import * as InputGroup from "$lib/components/ui/input-group";
  import { Switch } from "$lib/components/ui/switch";
  import DirectoryPicker from "../DirectoryPicker.svelte";
  import OptionalInput from "../OptionalInput.svelte";
  import WebUsersCard from "./WebUsersCard.svelte";
  import type { SettingsDraft } from "../../lib/settings";

  let {
    draft = $bindable(),
    pgEnabled = true,
  }: {
    draft: SettingsDraft;
    pgEnabled?: boolean;
  } = $props();

  let showDbUrl = $state(false);
</script>

<div class="flex flex-col gap-4">
  <Card.Root>
    <Card.Header>
      <Card.Title>Directories &amp; VISA</Card.Title>
      <Card.Description>
        Every setting is optional; leave a field empty to use the platform default. Relative paths are resolved from the directory containing <code class="font-mono text-xs">config.toml</code>.
      </Card.Description>
    </Card.Header>
    <Card.Content>
      <Field.FieldGroup>
        <div class="grid grid-cols-1 gap-4 lg:grid-cols-2">
          <Field.Field>
            <Field.FieldLabel for="cfg-runtime-dir">Runtime directory</Field.FieldLabel>
            <OptionalInput
              id="cfg-runtime-dir"
              live
              value={draft.runtime_dir}
              placeholder="platform default"
              clearLabel="Clear runtime directory"
              oncommit={(value) => (draft.runtime_dir = value)}
            >
              {#snippet trailing()}
                <DirectoryPicker
                  compact
                  title="Choose runtime directory"
                  value={draft.runtime_dir}
                  onselect={(picked) => (draft.runtime_dir = picked)}
                />
              {/snippet}
            </OptionalInput>
            <Field.FieldDescription>
              Holds <code class="font-mono">operord.sock</code> (keep short; overridden by <code class="font-mono">OPEROR_RUNTIME_DIR</code>).
            </Field.FieldDescription>
          </Field.Field>

          <Field.Field>
            <Field.FieldLabel for="cfg-state-dir">State directory</Field.FieldLabel>
            <OptionalInput
              id="cfg-state-dir"
              live
              value={draft.state_dir}
              placeholder="platform default"
              clearLabel="Clear state directory"
              oncommit={(value) => (draft.state_dir = value)}
            >
              {#snippet trailing()}
                <DirectoryPicker
                  compact
                  title="Choose state directory"
                  value={draft.state_dir}
                  onselect={(picked) => (draft.state_dir = picked)}
                />
              {/snippet}
            </OptionalInput>
            <Field.FieldDescription>
              Holds daemon logs and <code class="font-mono">runs/</code> records (overridden by <code class="font-mono">OPEROR_STATE_DIR</code>).
            </Field.FieldDescription>
          </Field.Field>

          <Field.Field>
            <Field.FieldLabel for="cfg-recipe-dir">Recipe directory</Field.FieldLabel>
            <OptionalInput
              id="cfg-recipe-dir"
              live
              value={draft.recipe_dir}
              placeholder="working directory of operor web"
              clearLabel="Clear recipe directory"
              oncommit={(value) => (draft.recipe_dir = value)}
            >
              {#snippet trailing()}
                <DirectoryPicker
                  compact
                  title="Choose recipe directory"
                  value={draft.recipe_dir}
                  onselect={(picked) => (draft.recipe_dir = picked)}
                />
              {/snippet}
            </OptionalInput>
            <Field.FieldDescription>Starting folder for the web UI's Recipes page.</Field.FieldDescription>
          </Field.Field>

          <Field.Field>
            <Field.FieldLabel for="cfg-adapter-dir">Adapter directory</Field.FieldLabel>
            <OptionalInput
              id="cfg-adapter-dir"
              live
              value={draft.adapter_dir}
              placeholder="none (-d required)"
              clearLabel="Clear adapter directory"
              oncommit={(value) => (draft.adapter_dir = value)}
            >
              {#snippet trailing()}
                <DirectoryPicker
                  compact
                  title="Choose adapter directory"
                  value={draft.adapter_dir}
                  onselect={(picked) => (draft.adapter_dir = picked)}
                />
              {/snippet}
            </OptionalInput>
            <Field.FieldDescription>Default adapter directory for <code class="font-mono">run</code>, <code class="font-mono">submit</code>, and the web UI.</Field.FieldDescription>
          </Field.Field>
        </div>

        <Field.Field>
          <Field.FieldLabel for="cfg-visa-lib">VISA library</Field.FieldLabel>
          <OptionalInput
            id="cfg-visa-lib"
            live
            value={draft.visa_lib}
            placeholder="platform VISA library (e.g. /opt/visa/libvisa.so)"
            clearLabel="Clear VISA library"
            oncommit={(value) => (draft.visa_lib = value)}
          />
          <Field.FieldDescription>File path or OS library name (overridden by <code class="font-mono">--visa-lib</code>).</Field.FieldDescription>
        </Field.Field>
      </Field.FieldGroup>
    </Card.Content>
  </Card.Root>

  <Card.Root>
    <Card.Header>
      <Card.Title>Daemon &amp; frame server</Card.Title>
      <Card.Description>
        Idle lifecycle for <code class="font-mono text-xs">[operord]</code> and bind address for <code class="font-mono text-xs">[api]</code> frame servers.
      </Card.Description>
    </Card.Header>
    <Card.Content>
      <Field.FieldGroup>
        <div class="grid grid-cols-1 gap-4 sm:grid-cols-2">
          <Field.Field>
            <Field.FieldLabel for="cfg-idle-timeout">Idle timeout (seconds)</Field.FieldLabel>
            <OptionalInput
              id="cfg-idle-timeout"
              live
              inputmode="numeric"
              value={draft.idle_timeout}
              placeholder="default (600 under service manager, else 0)"
              clearLabel="Clear idle timeout"
              oncommit={(value) => (draft.idle_timeout = value)}
            />
            <Field.FieldDescription>Seconds without clients and runs before <code class="font-mono">operord</code> exits (<code class="font-mono">0</code> = never).</Field.FieldDescription>
          </Field.Field>

          <Field.Field>
            <Field.FieldLabel for="cfg-api-host">Frame API bind host</Field.FieldLabel>
            <OptionalInput
              id="cfg-api-host"
              live
              value={draft.api_host}
              placeholder="127.0.0.1"
              clearLabel="Reset API host to 127.0.0.1"
              oncommit={(value) => (draft.api_host = value)}
            />
            <Field.FieldDescription>IP address for <code class="font-mono">pipeline.api_port</code> servers (use <code class="font-mono">0.0.0.0</code> for LAN access).</Field.FieldDescription>
          </Field.Field>
        </div>
      </Field.FieldGroup>
    </Card.Content>
  </Card.Root>

  <Card.Root>
    <Card.Header>
      <Card.Title>PostgreSQL storage</Card.Title>
      <Card.Description>
        Optional <code class="font-mono text-xs">[database]</code> target for recipes with <code class="font-mono text-xs">pipeline.database</code> enabled.
      </Card.Description>
      <Card.Action>
        <Switch
          id="cfg-db-enabled"
          aria-label="Enable PostgreSQL storage"
          bind:checked={draft.db_enabled}
        />
      </Card.Action>
    </Card.Header>
    {#if !pgEnabled || draft.db_enabled}
      <Card.Content class="flex flex-col gap-4">
        {#if !pgEnabled}
          <Alert.Root>
            <TriangleAlertIcon />
            <Alert.Title>PostgreSQL disabled at build time</Alert.Title>
            <Alert.Description>
              This binary was built with <code class="font-mono">-Dpg=false</code>; runs with <code class="font-mono">[database]</code> configured will fail until rebuilt with PostgreSQL enabled.
            </Alert.Description>
          </Alert.Root>
        {/if}

        {#if draft.db_enabled}
          <Field.FieldGroup>
            <Field.Field>
              <Field.FieldLabel for="cfg-db-url">Connection URL</Field.FieldLabel>
              <OptionalInput
                id="cfg-db-url"
                live
                type={showDbUrl ? "text" : "password"}
                value={draft.db_url}
                placeholder="postgresql://user:password@host:5432/database"
                clearLabel="Clear database URL"
                oncommit={(value) => (draft.db_url = value)}
              >
                {#snippet trailing()}
                  <InputGroup.Button
                    type="button"
                    size="icon-xs"
                    aria-label={showDbUrl ? "Hide connection URL" : "Show connection URL"}
                    onclick={() => (showDbUrl = !showDbUrl)}
                  >
                    {#if showDbUrl}
                      <EyeOffIcon />
                    {:else}
                      <EyeIcon />
                    {/if}
                  </InputGroup.Button>
                {/snippet}
              </OptionalInput>
              <Field.FieldDescription>
                Percent-encode special characters in passwords. Saved with <code class="font-mono">0600</code> permissions on Unix.
              </Field.FieldDescription>
            </Field.Field>

            <div class="grid grid-cols-1 gap-4 sm:grid-cols-3">
              <Field.Field>
                <Field.FieldLabel for="cfg-db-pool">Pool size</Field.FieldLabel>
                <OptionalInput
                  id="cfg-db-pool"
                  live
                  inputmode="numeric"
                  value={draft.db_pool_size}
                  placeholder="4"
                  clearLabel="Reset pool size to default"
                  oncommit={(value) => (draft.db_pool_size = value)}
                />
              </Field.Field>

              <Field.Field>
                <Field.FieldLabel for="cfg-db-meta">Meta schema</Field.FieldLabel>
                <OptionalInput
                  id="cfg-db-meta"
                  live
                  value={draft.db_meta_schema}
                  placeholder="operor"
                  clearLabel="Reset meta schema to default"
                  oncommit={(value) => (draft.db_meta_schema = value)}
                />
              </Field.Field>

              <Field.Field>
                <Field.FieldLabel for="cfg-db-data">Data schema</Field.FieldLabel>
                <OptionalInput
                  id="cfg-db-data"
                  live
                  value={draft.db_data_schema}
                  placeholder="runs"
                  clearLabel="Reset data schema to default"
                  oncommit={(value) => (draft.db_data_schema = value)}
                />
              </Field.Field>
            </div>
          </Field.FieldGroup>
        {/if}
      </Card.Content>
    {/if}
  </Card.Root>

  <WebUsersCard bind:draft />
</div>
