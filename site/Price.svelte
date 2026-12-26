<script lang="ts">
  import type { Channel } from "eventradio";
  import { useStatus, useValue } from "eventradio/svelte";

  // This component uses Svelte 5 runes.
  let { quote }: { quote: Channel<number> } = $props();
  const value = useValue(() => quote);
  const status = useStatus(() => quote.status);
</script>

<strong>{value.current?.toFixed(2) ?? "..."}</strong>
<span data-state={status.current.freshness}>
  {status.current.freshness}
</span>
