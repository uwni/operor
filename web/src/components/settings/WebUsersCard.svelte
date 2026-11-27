<script lang="ts">
  import CopyIcon from "@lucide/svelte/icons/copy";
  import KeyRoundIcon from "@lucide/svelte/icons/key-round";
  import PlusIcon from "@lucide/svelte/icons/plus";
  import Trash2Icon from "@lucide/svelte/icons/trash-2";
  import { toast } from "svelte-sonner";
  import { Button } from "$lib/components/ui/button";
  import * as Card from "$lib/components/ui/card";
  import * as Field from "$lib/components/ui/field";
  import { Input } from "$lib/components/ui/input";
  import * as InputGroup from "$lib/components/ui/input-group";
  import * as Select from "$lib/components/ui/select";
  import { Separator } from "$lib/components/ui/separator";
  import * as Tooltip from "$lib/components/ui/tooltip";
  import OptionalInput from "../OptionalInput.svelte";
  import { createUserDraft, generateUserToken, type SettingsDraft } from "../../lib/settings";
  import { errorText } from "../../lib/rpc";

  let { draft = $bindable() }: { draft: SettingsDraft } = $props();

  function addUser(): void {
    draft.web_users = [...draft.web_users, createUserDraft()];
  }

  function removeUser(id: number): void {
    draft.web_users = draft.web_users.filter((entry) => entry.id !== id);
  }

  function regenerateToken(id: number): void {
    draft.web_users = draft.web_users.map((entry) => (entry.id === id ? { ...entry, token: generateUserToken() } : entry));
  }

  async function copyToken(tokenValue: string): Promise<void> {
    if (!tokenValue) return;
    try {
      await navigator.clipboard.writeText(tokenValue);
      toast.success("Token copied");
    } catch (error) {
      toast.error(errorText(error));
    }
  }
</script>

<Card.Root>
  <Card.Header>
    <Card.Title>Web server &amp; authentication</Card.Title>
    <Card.Description>
      Configure <code class="font-mono text-xs">[web]</code> port, reverse-proxy header, or static multi-user tokens. Leave authentication empty for the default random single-user token.
    </Card.Description>
  </Card.Header>
  <Card.Content class="flex flex-col gap-5">
    <Field.FieldGroup>
      <div class="grid grid-cols-1 gap-4 sm:grid-cols-2">
        <Field.Field>
          <Field.FieldLabel for="cfg-web-port">Web port</Field.FieldLabel>
          <OptionalInput
            id="cfg-web-port"
            live
            inputmode="numeric"
            value={draft.web_port}
            placeholder="random free port"
            clearLabel="Clear web port"
            oncommit={(value) => (draft.web_port = value)}
          />
          <Field.FieldDescription>Overridden by <code class="font-mono">operor web --port</code>.</Field.FieldDescription>
        </Field.Field>

        <Field.Field>
          <Field.FieldLabel for="cfg-trusted-header">Trusted user header</Field.FieldLabel>
          <OptionalInput
            id="cfg-trusted-header"
            live
            value={draft.trusted_user_header}
            placeholder="none (e.g. X-Auth-User)"
            clearLabel="Clear trusted user header"
            oncommit={(value) => (draft.trusted_user_header = value)}
          />
          <Field.FieldDescription>Set only behind an authenticating reverse proxy.</Field.FieldDescription>
        </Field.Field>
      </div>
    </Field.FieldGroup>

    <Separator />

    <div class="flex flex-col gap-3">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div class="flex flex-col gap-0.5">
          <span class="text-sm font-medium">Static users (<code class="font-mono text-xs">[[web.users]]</code>)</span>
          <span class="text-xs text-muted-foreground">
            Tokens must be at least 16 URL-safe characters (<code class="font-mono">A-Za-z0-9._~-</code>).
          </span>
        </div>
        <Button type="button" variant="outline" size="sm" onclick={addUser}>
          <PlusIcon data-icon="inline-start" />
          Add user
        </Button>
      </div>

      {#if draft.web_users.length === 0}
        <p class="text-xs text-muted-foreground">No static users configured.</p>
      {:else}
        <div class="flex flex-col gap-2.5">
          {#each draft.web_users as entry (entry.id)}
            <div class="grid grid-cols-1 items-center gap-2 rounded-lg border p-3 sm:grid-cols-[minmax(0,1fr)_minmax(0,2fr)_7.5rem_auto]">
              <Input
                class="font-mono text-xs"
                placeholder="username"
                aria-label="Username"
                bind:value={entry.user}
              />
              <InputGroup.Root>
                <InputGroup.Input
                  class="font-mono text-xs"
                  placeholder="at least 16 URL-safe chars"
                  aria-label="User token"
                  bind:value={entry.token}
                />
                <InputGroup.Addon align="inline-end">
                  <Tooltip.Root>
                    <Tooltip.Trigger onclick={() => regenerateToken(entry.id)}>
                      {#snippet child({ props })}
                        <InputGroup.Button {...props} type="button" size="icon-xs" aria-label="Generate random token">
                          <KeyRoundIcon />
                        </InputGroup.Button>
                      {/snippet}
                    </Tooltip.Trigger>
                    <Tooltip.Content>Generate random token</Tooltip.Content>
                  </Tooltip.Root>
                  <Tooltip.Root>
                    <Tooltip.Trigger onclick={() => void copyToken(entry.token)}>
                      {#snippet child({ props })}
                        <InputGroup.Button {...props} type="button" size="icon-xs" aria-label="Copy token">
                          <CopyIcon />
                        </InputGroup.Button>
                      {/snippet}
                    </Tooltip.Trigger>
                    <Tooltip.Content>Copy token</Tooltip.Content>
                  </Tooltip.Root>
                </InputGroup.Addon>
              </InputGroup.Root>
              <Select.Root
                type="single"
                value={entry.role}
                onValueChange={(next) => {
                  if (next === "user" || next === "admin") entry.role = next;
                }}
              >
                <Select.Trigger class="w-full capitalize">
                  {entry.role}
                </Select.Trigger>
                <Select.Content>
                  <Select.Item value="user" label="User" />
                  <Select.Item value="admin" label="Admin" />
                </Select.Content>
              </Select.Root>
              <Button
                type="button"
                variant="ghost"
                size="icon"
                aria-label="Remove user {entry.user || entry.id}"
                onclick={() => removeUser(entry.id)}
              >
                <Trash2Icon />
              </Button>
            </div>
          {/each}
        </div>
      {/if}
    </div>
  </Card.Content>
</Card.Root>
