<script module lang="ts">
  import { createClient, latest } from "eventradio";
  import { webSocket } from "eventradio/websocket";

  function count(raw: unknown) {
    if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0)
      throw new Error("mail.unread: Send a nonnegative integer.");
    return raw;
  }

  /** Use the same decoder for the server's messages and the test source.
   * @example
   * const mail = webSocket("wss://inbox.example/live", inboxEvents);
   */
  export const inboxEvents = { unread: latest(count) };

  /** Create the client once per login and pass it to the inbox.
   * @example
   * const live = createInbox("wss://inbox.example/live");
   */
  export function createInbox(url: string) {
    return createClient({ mail: webSocket(url, inboxEvents) });
  }
</script>

<script lang="ts">
  import { useStatus, useValue } from "eventradio/svelte";

  let { live }: { live: ReturnType<typeof createInbox> } = $props();
  const unread = () => live.events.mail.unread;
  const header = useValue(unread);
  const menu = useValue(unread);
  const health = useStatus(() => unread().status);
</script>

{#snippet badge(value: number | undefined)}
  <span>
    {value !== undefined && health.current.freshness === "current"
      ? `${value} unread`
      : health.current.freshness}
  </span>
{/snippet}

<header>Inbox: {@render badge(header.current)}</header>
<nav>Mail: {@render badge(menu.current)}</nav>
