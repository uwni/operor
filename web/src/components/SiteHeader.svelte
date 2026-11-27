<script lang="ts">
  import { Separator } from "$lib/components/ui/separator";
  import * as Sidebar from "$lib/components/ui/sidebar";
  import { route } from "../lib/route.svelte";

  const title = $derived.by(() => {
    switch (route.current.name) {
      case "runs":
        return "Runs";
      case "run":
        return "Run";
      case "recipes":
        return "Recipes";
      case "recipe":
        return "Recipe Editor";
      case "instruments":
        return "Instruments";
      case "panel":
        return "Instrument Panel";
      case "repl":
        return "REPL";
      case "settings":
        return "Settings";
    }
  });
</script>

<header
  class="flex h-(--header-height) shrink-0 items-center gap-2 border-b transition-[width,height] ease-linear group-has-data-[collapsible=icon]/sidebar-wrapper:h-(--header-height)"
>
  <div class="flex w-full items-center gap-1 px-4 lg:gap-2 lg:px-6">
    <Sidebar.Trigger class="-ms-1" />
    <Separator orientation="vertical" class="mx-2 data-vertical:h-4 data-vertical:self-auto" />
    <h1 class="text-base font-medium">{title}</h1>
  </div>
</header>
