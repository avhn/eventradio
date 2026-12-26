<script>
  import { useStatus, useValue } from "eventradio/svelte";
  import { derived } from "svelte/store";

  /** @type {import('svelte/store').Readable<import('eventradio').Channel<number> | undefined>} */
  export let unread;
  const status = useStatus(derived(unread, (channel) => channel?.status));
  const value = useValue(unread);
</script>

<p>{$status?.freshness === "current" ? `${$value} unread` : ($status?.freshness ?? "unknown")}</p>
