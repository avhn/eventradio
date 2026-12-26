<script lang="ts">
import { createClient, latest } from "eventradio";
import { webSocket } from "eventradio/websocket";

/** Use the same decoder for live messages and tests.
 * @example
 * const mail = webSocket("wss://inbox.example/live", inboxEvents);
 */
export const inboxEvents = {
  unread: latest((raw) => {
    if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0)
      throw new Error("mail.unread: Send a nonnegative integer.");
    return raw;
  }),
};

/** Create one client per login and pass it to the inbox as the live prop.
 * @example
 * const live = createInbox("wss://inbox.example/live");
 */
export function createInbox(url: string) {
  return createClient({ mail: webSocket(url, inboxEvents) });
}
</script>

<script setup lang="ts">
import { computed } from "vue";
import { useStatus, useValue } from "eventradio/vue";

const props = defineProps<{ live: ReturnType<typeof createInbox> }>();

function useBadge() {
  const unread = () => props.live.events.mail.unread;
  const count = useValue(unread);
  const status = useStatus(() => unread().status);
  return computed(() => {
    const { freshness } = status.value;
    return freshness === "current" ? `${count.value} unread` : freshness;
  });
}

const header = useBadge();
const menu = useBadge();
</script>

<template>
  <header>
    Inbox: <span>{{ header }}</span>
  </header>
  <nav>
    Mail: <span>{{ menu }}</span>
  </nav>
</template>
